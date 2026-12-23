"""Put an imf_*_direct store that holds two key forms back on its pinned form (ledger R1725).

WHY. On 2026-10-28 one new attribute gave every GFS_SOO key one more slot. The store now holds the
August rows under the catalogued 6-slot keys and the October rows under 7-slot keys that no catalogue
id reaches. This tool gives the 7-slot rows the key they would have had if the pin had existed that day.

THE RULE IS THE MERGE'S OWN RULE. Where both forms hold a (series, date), the newer pull (the longer key)
wins, as in each normal merge. A date that only the older pull holds stays (never-shrink). Each row of
the newer pull is kept. The replaced values are counted, and the whole old file is backed up first.

IT REFUSES, and writes nothing, when: a key has neither slot count; two long keys would become one key
(then the extra slot IS identity and a person must decide); the long form is not the pin plus the slots
named with --extra; or the result does not pass its own checks.

    python tools/fold_imf_key_form.py --source imf_gfssoo_direct --extra METHODOLOGY --in COPY.parquet \
        --out FOLDED.parquet --changed-ids CHANGED.txt --report REPORT.json      # offline, no credentials
    python tools/fold_imf_key_form.py --source imf_gfssoo_direct --extra METHODOLOGY --report R.json   # dry run, store
    ... --apply                                     # backup, publish, read back, sidecar

Exit: 0 done (or a clean dry run), 1 refused, 2 published but the read-back differs.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from jobs import ingest_imf_direct as ing                              # noqa: E402
from updater import key_form                                           # noqa: E402

COLUMNS = ["series_key", "obs_date", "value"]


class Refused(RuntimeError):
    pass


def key_map(keys, pins: list, extra: list) -> dict:
    """{stored key: (pinned key, is_long)} for every key, or Refused."""
    if not extra or set(extra) & set(pins):
        raise Refused(f"--extra {extra} must name slots that the pin does not have")
    long_dims = sorted([*pins, *extra])
    if [d for d in long_dims if d not in extra] != list(pins):
        raise Refused("the pin is not in sorted order, so the long form cannot be read from it")
    keep = [i for i, d in enumerate(long_dims) if d not in extra]
    out, owner = {}, {}
    for k in keys:
        head, parts, qual = key_form.split_key(k)
        if qual or len(parts) == len(pins):
            out[k] = (k, False)
        elif len(parts) == len(long_dims):
            base = head + ".".join(parts[i] for i in keep)
            if base in owner:
                raise Refused(f"two long keys become one: {owner[base]} and {k} -> {base}. The extra slot "
                              f"tells them apart, so it is identity and a person must decide")
            owner[base] = k
            out[k] = (base, True)
        else:
            raise Refused(f"key with {len(parts)} slots, expected {len(pins)} or {len(long_dims)}: {k}")
    if not owner:
        raise Refused("no key has the long form - nothing to fold")
    return out


def fold(tbl: pa.Table, pins: list, extra: list, temp_dir: str | None = None):
    """(folded table, report, sorted keys whose served rows change). Pure: reads and writes no store."""
    if tbl.column_names != COLUMNS:
        raise Refused(f"unexpected columns {tbl.column_names}")
    if any(tbl.column(c).null_count for c in ("series_key", "obs_date")):
        raise Refused("null series_key or obs_date")
    m = key_map(pc.unique(tbl.column("series_key")).to_pylist(), pins, extra)
    con = duckdb.connect()
    try:
        con.execute("SET threads=4; SET memory_limit='12GB'")
        if temp_dir:
            con.execute(f"SET temp_directory='{temp_dir}'")
        con.register("src", tbl)
        con.register("m", pa.table({"k": pa.array(list(m), pa.string()),
                                    "b": pa.array([v[0] for v in m.values()], pa.string()),
                                    "l": pa.array([v[1] for v in m.values()], pa.bool_())}))
        con.execute("CREATE TEMP TABLE o AS SELECT m.b k, s.obs_date d, s.value v FROM src s JOIN m ON "
                    "s.series_key=m.k WHERE NOT m.l")
        con.execute("CREATE TEMP TABLE n AS SELECT m.b k, s.obs_date d, s.value v FROM src s JOIN m ON "
                    "s.series_key=m.k WHERE m.l")

        def one(q):
            return con.execute(q).fetchone()[0]
        for t in ("o", "n"):
            dup = one(f"SELECT count(*) FROM (SELECT k, d FROM {t} GROUP BY k, d HAVING count(*) > 1)")
            if dup:
                raise Refused(f"{dup:,} (key, date) pair(s) stored twice within one key form")
        con.execute("CREATE TEMP TABLE f AS SELECT * FROM n UNION ALL "
                    "SELECT o.* FROM o ANTI JOIN n ON o.k=n.k AND o.d=n.d")
        r = {
            "rows_in": tbl.num_rows, "rows_old_form": one("SELECT count(*) FROM o"),
            "rows_long_form": one("SELECT count(*) FROM n"), "rows_out": one("SELECT count(*) FROM f"),
            "keys_old_form": one("SELECT count(DISTINCT k) FROM o"),
            "keys_long_form": one("SELECT count(DISTINCT k) FROM n"),
            "keys_out": one("SELECT count(DISTINCT k) FROM f"),
            "keys_in_both": one("SELECT count(*) FROM (SELECT DISTINCT k FROM o) SEMI JOIN "
                                "(SELECT DISTINCT k FROM n) USING (k)"),
            "pairs_in_both_same_value": one("SELECT count(*) FROM o JOIN n USING (k, d) WHERE o.v IS NOT "
                                            "DISTINCT FROM n.v"),
            "pairs_in_both_new_value_wins": one("SELECT count(*) FROM o JOIN n USING (k, d) WHERE o.v IS "
                                                "DISTINCT FROM n.v"),
            "dates_only_old_form_of_a_twin": one("SELECT count(*) FROM (SELECT * FROM o SEMI JOIN n USING (k)) "
                                                 "ANTI JOIN n USING (k, d)"),
            "newest_date_old_form": str(one("SELECT max(d) FROM o")),
            "newest_date_out": str(one("SELECT max(d) FROM f")),
            "keys_newer_last_date": one("SELECT count(*) FROM (SELECT k, max(d) a FROM o GROUP BY k) x JOIN "
                                        "(SELECT k, max(d) b FROM n GROUP BY k) y USING (k) WHERE b > a"),
        }
        both = r["pairs_in_both_same_value"] + r["pairs_in_both_new_value_wins"]
        # NO DOUBLE ROW, NO LOST ROW - each checked against the inputs, not against the query above.
        checks = {
            "every_input_row_is_in_one_form": r["rows_old_form"] + r["rows_long_form"] == r["rows_in"],
            "no_double_row": one("SELECT count(*) FROM (SELECT k, d FROM f GROUP BY k, d "
                                 "HAVING count(*) > 1)") == 0,
            "every_new_row_kept_with_its_value": one("SELECT count(*) FROM n ANTI JOIN f ON n.k=f.k AND n.d=f.d "
                                                     "AND n.v IS NOT DISTINCT FROM f.v") == 0,
            "every_old_date_kept": one("SELECT count(*) FROM o ANTI JOIN f USING (k, d)") == 0,
            "every_old_key_kept": one("SELECT count(*) FROM (SELECT DISTINCT k FROM o) ANTI JOIN f USING (k)") == 0,
            "row_count_adds_up": r["rows_out"] == r["rows_in"] - both,
        }
        r["checks"] = checks
        if not all(checks.values()):
            raise Refused(f"the result fails its own checks: {[c for c, ok in checks.items() if not ok]}")
        changed = [x[0] for x in con.execute(
            "SELECT DISTINCT k FROM (SELECT * FROM n EXCEPT SELECT * FROM o) ORDER BY k").fetchall()]
        r["keys_changed"] = len(changed)
        out = con.execute("SELECT k series_key, d obs_date, v AS value FROM f ORDER BY k, d").arrow()
        if isinstance(out, pa.RecordBatchReader):
            out = out.read_all()
        return out.cast(tbl.schema.remove_metadata()), r, changed
    finally:
        con.close()


def digest(tbl: pa.Table) -> str:
    """One digest of the (key, date, value) content in key-date order; chunking does not matter."""
    t = tbl.select(COLUMNS).sort_by([("series_key", "ascending"), ("obs_date", "ascending")])
    h = hashlib.sha256()
    for b in t.to_batches(max_chunksize=1 << 18):
        for k, d, v in zip(*(b.column(i).to_pylist() for i in range(3))):
            h.update(f"{k}\t{d}\t{v!r}\n".encode())
    return h.hexdigest()


def _apply(source: str, path: str, before: pa.Table, out: pa.Table, pins: list, flow_meta: dict) -> int:
    from updater import blob, merge                                    # noqa: PLC0415
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    now = blob.read_table(path)
    if now.num_rows != before.num_rows or digest(now) != digest(before):
        raise Refused("the store changed since it was read")
    want = digest(out)
    side = path + ".dims.json"
    if blob.read_bytes(side) is not None:
        print("backup " + blob.backup_store_object(side, f"_backup/fold_imf_key_form/{stamp}/{os.path.basename(side)}"))
    where = blob.backup_store_object(path, f"_backup/fold_imf_key_form/{stamp}/{os.path.basename(path)}")
    print(f"backup {where}")
    merge.merge_and_write(path, out, mode="overwrite", min_ratio=out.num_rows / before.num_rows * 0.999999)
    blob.write_bytes_atomic(side, json.dumps({**flow_meta, "key_dims": pins}, indent=1).encode("utf-8"))
    back = blob.read_table(path)
    if back.num_rows != out.num_rows or digest(back) != want:
        print(f"READ-BACK DIFFERS. Restore {where} to {path}.")
        return 2
    print(f"PUBLISHED {out.num_rows:,} rows, read back equal (sha256 {want[:16]}); backup {where}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--source", required=True)
    ap.add_argument("--extra", action="append", required=True, help="slot name that the long form has and the pin has not")
    ap.add_argument("--in", dest="infile", help="a local parquet copy; then the store is not touched")
    ap.add_argument("--out", help="write the folded table here (with --in)")
    ap.add_argument("--changed-ids", help="write the catalogue ids whose rows change, one per line")
    ap.add_argument("--report", required=True)
    ap.add_argument("--temp", help="spill folder for DuckDB")
    ap.add_argument("--apply", action="store_true", help="back up and publish to the store")
    a = ap.parse_args(argv)
    if a.apply and (a.infile or a.out):
        ap.error("--apply works on the store; do not give --in or --out")
    pins = ing.pinned_key_dims(a.source)
    if not pins:
        print(f"REFUSED: {a.source} has no pin")
        return 1
    try:
        if a.infile:
            tbl = pq.read_table(a.infile)
            path = a.infile
        else:
            from updater import blob, config                           # noqa: PLC0415
            from tools._store_banner import banner                     # noqa: PLC0415
            out_dir = config.source_dir(a.source)
            banner(a.source, out_dir)
            path = os.path.join(out_dir, f"{a.source}.parquet")
            tbl = blob.read_table(path)
        out, rep, changed = fold(tbl, pins, a.extra, a.temp)
        rep.update(source=a.source, store=path, applied=False,
                   utc=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"))
        with open(a.report, "w", encoding="utf-8") as fh:
            json.dump(rep, fh, indent=1)
        print(json.dumps(rep, indent=1))
        if a.changed_ids:
            with open(a.changed_ids, "w", encoding="utf-8", newline="\n") as fh:
                fh.writelines(f"{a.source}:{k}\n" for k in changed)
        if a.out:
            pq.write_table(out, a.out, compression="zstd")
        if not a.apply:
            print("DRY RUN - the store was not changed.")
            return 0
        from core import catalog_path                                  # noqa: PLC0415
        from tools.prune_series_cursors import runs_in_flight          # noqa: PLC0415
        busy = runs_in_flight()
        if busy:
            raise Refused(f"the store is not idle: {busy}")
        blob.refuse_unless_live_checkout("fold_imf_key_form --apply")
        raw = blob.read_bytes(path + ".dims.json")
        old = json.loads(raw.decode("utf-8")) if raw else {}
        meta = {k: old[k] for k in ("flow", "agency") if k in old}
        with catalog_path.write_session():
            rc = _apply(a.source, path, tbl, out, pins, meta)
        rep["applied"] = rc == 0
        with open(a.report, "w", encoding="utf-8") as fh:
            json.dump(rep, fh, indent=1)
        return rc
    except Refused as e:
        print(f"REFUSED: {e}. Nothing was published.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
