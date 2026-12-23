"""Copy the rows of a retired key form to the public keys of an imf_*_direct store (ledger R1725). It removes nothing.

WHY. On 2026-10-28 one new attribute gave every GFS_SOO key one more slot. The store now holds the August rows under
the catalogued 6-slot keys and the October rows under 7-slot keys that no catalogue id reaches. This tool merges the
7-slot rows onto the key they would have had if the pin had existed that day. The 7-slot rows STAY in the store: to
remove them is a separate decision of the owner. They are then a copy, named in jobs/imf_direct_key_dims.json
(`retired_key_dims`), and updater/key_form.split_retired keeps them out of the cursors, the counts, the catalogue and
the CSV files.

NOT AFTER A PULL WITH THE PIN. "The longer key is the newer pull" is true only until a pull writes the public keys again.
After that the copy is the OLD one, and a fold would put October values over January values. So the tool refuses when
the key record beside the store already names the pinned slots, when there is no record, when a tag record or the hold of
a merged pull is there (only a pull with the pin writes them, so they show a pull whose key record was not saved), or
when a public key ends later than its copy. A few public keys can end later because the publisher withdrew their last
period: read them, then give their exact number with --later-public.

THE RULE IS THE MERGE'S OWN RULE. Where both forms hold a (series, date), the newer pull (the longer key) wins, as in
each normal merge. A date that only the older pull holds stays. The replaced values are counted, and the old file is
backed up first.

IT REFUSES, and writes nothing, when: the source has no retired form; a key has neither slot count; two long keys
would become one key (then the extra slot IS identity and a person must decide); or the result does not pass its own
checks. --apply and --restore also refuse outside the live checkout, beside a running update, and when the store or
any number is not the one in the REVIEWED report of a dry run.

    python tools/fold_imf_key_form.py --source S --in COPY.parquet --out NEW.parquet --report R.json     # offline
    python tools/fold_imf_key_form.py --source S --report R.json --changed-ids C.txt                     # dry run, store
    python tools/fold_imf_key_form.py --source S --apply R.json --report DONE.json
    python tools/fold_imf_key_form.py --source S --restore R.json

A STOP IS NO HARM. The steps of --apply are: backup, merge, key record, tag record. Run the same command again after a
stop at any point: the digest of the store says which steps are done, and the others are done then.

Exit: 0 done (or a clean dry run), 1 refused, 2 published but the read-back differs, 3 the rows are done but a record
is not: run the same command again.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import io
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
NOT_COMPARED = ("utc", "store", "sidecar_in", "later_public_accepted")    # in a report, not measured by the fold


class Refused(RuntimeError):
    pass


def key_map(keys, pins: list, retired: list) -> dict:
    """{stored key: (public key, is_long)} for every key, or Refused."""
    out, owner = {}, {}
    for k in keys:
        base = key_form.public_form(k, pins, retired)
        if base is None:
            parts, qual = key_form.split_key(k)[1:]
            if not qual and len(parts) != len(pins):
                raise Refused(f"key with {len(parts)} slots, expected {len(pins)} or {len(retired)}: {k}")
            out[k] = (k, False)
            continue
        if base in owner:
            raise Refused(f"two long keys become one: {owner[base]} and {k} -> {base}. The extra slot "
                          f"tells them apart, so it is identity and a person must decide")
        owner[base] = k
        out[k] = (base, True)
    if not owner:
        raise Refused("no key has the long form - nothing to fold")
    return out


def tags_of(keys, pins: list, retired: list) -> dict:
    """{public key: ["METHODOLOGY=GFSM14"]}: what the extra slots of the long keys say. Empty slots say nothing."""
    out = {}
    for k in keys:
        base = key_form.public_form(k, pins, retired)
        if base is not None:
            t = ";".join(f"{d}={p}" for d, p in zip(retired, key_form.split_key(k)[1]) if p and d not in pins)
            if t:
                out[base] = [t]
    return out


def fold(tbl: pa.Table, pins: list, retired: list, temp_dir: str | None = None):
    """(the store after the fold, the rows to merge, report, sorted public keys whose rows change). Pure."""
    if tbl.column_names != COLUMNS:
        raise Refused(f"unexpected columns {tbl.column_names}")
    if any(tbl.column(c).null_count for c in ("series_key", "obs_date")):
        raise Refused("null series_key or obs_date")
    keys = pc.unique(tbl.column("series_key")).to_pylist()
    m = key_map(keys, pins, retired)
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

        def table(q):
            t = con.execute(q).arrow()
            t = t.read_all() if isinstance(t, pa.RecordBatchReader) else t
            return t.cast(tbl.schema.remove_metadata())
        for t in ("o", "n"):
            dup = one(f"SELECT count(*) FROM (SELECT k, d FROM {t} GROUP BY k, d HAVING count(*) > 1)")
            if dup:
                raise Refused(f"{dup:,} (key, date) pair(s) stored twice within one key form")
        con.execute("CREATE TEMP TABLE f AS SELECT * FROM n UNION ALL "
                    "SELECT o.* FROM o ANTI JOIN n ON o.k=n.k AND o.d=n.d")
        con.execute("CREATE TEMP TABLE s AS SELECT k, d, v FROM f UNION ALL SELECT s.series_key, s.obs_date, s.value "
                    "FROM src s JOIN m ON s.series_key=m.k WHERE m.l")
        r = {
            "rows_in": tbl.num_rows, "rows_old_form": one("SELECT count(*) FROM o"),
            "rows_long_form": one("SELECT count(*) FROM n"), "rows_public": one("SELECT count(*) FROM f"),
            "rows_stored": one("SELECT count(*) FROM s"),
            "keys_old_form": one("SELECT count(DISTINCT k) FROM o"),
            "keys_long_form": one("SELECT count(DISTINCT k) FROM n"),
            "keys_public": one("SELECT count(DISTINCT k) FROM f"),
            "keys_in_both": one("SELECT count(*) FROM (SELECT DISTINCT k FROM o) SEMI JOIN "
                                "(SELECT DISTINCT k FROM n) USING (k)"),
            "keys_long_form_with_a_tag": len(tags_of(keys, pins, retired)),
            "pairs_in_both_same_value": one("SELECT count(*) FROM o JOIN n USING (k, d) WHERE o.v IS NOT "
                                            "DISTINCT FROM n.v"),
            "pairs_in_both_new_value_wins": one("SELECT count(*) FROM o JOIN n USING (k, d) WHERE o.v IS "
                                                "DISTINCT FROM n.v"),
            "dates_only_old_form_of_a_twin": one("SELECT count(*) FROM (SELECT * FROM o SEMI JOIN n USING (k)) "
                                                 "ANTI JOIN n USING (k, d)"),
            "newest_date_old_form": str(one("SELECT max(d) FROM o")),
            "newest_date_public": str(one("SELECT max(d) FROM f")),
            "keys_public_later_than_copy": one("SELECT count(*) FROM (SELECT k, max(d) a FROM o GROUP BY k) x JOIN "
                                               "(SELECT k, max(d) b FROM n GROUP BY k) y USING (k) WHERE a > b"),
            "keys_newer_last_date": one("SELECT count(*) FROM (SELECT k, max(d) a FROM o GROUP BY k) x JOIN "
                                        "(SELECT k, max(d) b FROM n GROUP BY k) y USING (k) WHERE b > a"),
        }
        both = r["pairs_in_both_same_value"] + r["pairs_in_both_new_value_wins"]
        # NO DOUBLE ROW, NO LOST ROW - each checked against the inputs, not against the query above.
        checks = {
            "every_input_row_is_in_one_form": r["rows_old_form"] + r["rows_long_form"] == r["rows_in"],
            "no_double_row": one("SELECT count(*) FROM (SELECT k, d FROM s GROUP BY k, d "
                                 "HAVING count(*) > 1)") == 0,
            "every_new_row_kept_with_its_value": one("SELECT count(*) FROM n ANTI JOIN f ON n.k=f.k AND n.d=f.d "
                                                     "AND n.v IS NOT DISTINCT FROM f.v") == 0,
            "every_old_date_kept": one("SELECT count(*) FROM o ANTI JOIN f USING (k, d)") == 0,
            "every_old_key_kept": one("SELECT count(*) FROM (SELECT DISTINCT k FROM o) ANTI JOIN f USING (k)") == 0,
            "row_count_adds_up": r["rows_public"] == r["rows_in"] - both,
            "nothing_is_removed": one("SELECT count(*) FROM src ANTI JOIN s ON src.series_key=s.k AND "
                                      "src.obs_date=s.d") == 0 and r["rows_stored"] == r["rows_public"]
            + r["rows_long_form"],
        }
        r["checks"] = checks
        if not all(checks.values()):
            raise Refused(f"the result fails its own checks: {[c for c, ok in checks.items() if not ok]}")
        changed = [x[0] for x in con.execute(
            "SELECT DISTINCT k FROM (SELECT * FROM n EXCEPT SELECT * FROM o) ORDER BY k").fetchall()]
        r["keys_changed"] = len(changed)
        return (table("SELECT k series_key, d obs_date, v AS value FROM s ORDER BY k, d"),
                table("SELECT k series_key, d obs_date, v AS value FROM n ORDER BY k, d"), r, changed)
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


def measure(source: str, tbl: pa.Table, pins: list, retired: list, temp: str | None = None):
    """(stored, rows to merge, the report with both digests, changed keys)."""
    out, add, rep, changed = fold(tbl, pins, retired, temp)
    rep.update(source=source, pins=pins, retired=retired, digest_in=digest(tbl), digest_out=digest(out),
               changed_ids_sha256=hashlib.sha256("\n".join(changed).encode()).hexdigest())
    return out, add, rep, changed


def refuse_late(rep: dict, record: "str | None", accepted: int, path: str) -> None:
    """Refused unless the copy is newer than the public rows: else the fold would undo a later pull."""
    if rep["digest_in"] == rep["digest_out"]:
        return                                                         # folded already: there is nothing to put over
    try:
        dims = json.loads(record)["key_dims"] if record is not None else None
    except (ValueError, KeyError, TypeError):
        dims = None
    if dims != rep["retired"]:
        raise Refused(f"the key record beside the store names {dims}, not the retired slots. With the pinned slots there, a "
                      f"later pull wrote the public keys AFTER the copy: the fold would put old values over newer ones")
    from updater.errors import DefinitiveError, TransientError         # noqa: PLC0415
    from updater.strategies.fetchers._key_hold import KeyHold          # noqa: PLC0415
    hold = KeyHold(os.path.dirname(path), rep["source"])
    try:
        tags, held = hold.tags(), hold.hold()
    except (DefinitiveError, TransientError) as e:
        raise Refused(f"cannot tell if a later pull ran: {e}") from e
    if tags is not None:
        raise Refused("a tag record is beside a store that is not folded: a later pull with the pinned slots wrote the "
                      "public keys. This tool has no way from here: a person must design one")
    if held and not held.get("refused"):
        raise Refused("the hold of a MERGED pull is beside a store that is not folded: a later pull with the pinned slots "
                      "wrote the public keys. This tool has no way from here: a person must design one")
    if rep["keys_public_later_than_copy"] != accepted:
        raise Refused(f"{rep['keys_public_later_than_copy']:,} public key(s) end later than their copy (accepted: "
                      f"{accepted:,}). If a later pull wrote them, the copy is old. If the publisher withdrew the last "
                      f"period of each, give the exact number with --later-public")


# ---- the store ------------------------------------------------------------------------------------------------

def backup_key(rv: dict) -> str:
    """The same name for each run of one fold, so a second run after a stop finds the first run's backup."""
    return f"_backup/fold_imf_key_form/{rv['source']}-{rv['digest_in'][:16]}.parquet"


def _read_backup(rv: dict) -> "bytes | None":
    from core import cutover                                           # noqa: PLC0415
    from updater import blob                                           # noqa: PLC0415
    if not cutover.is_cut_over():
        return blob.R2Blob().get(backup_key(rv))
    p = blob._local_backup_path(backup_key(rv))
    if not os.path.exists(p):
        return None
    with open(p, "rb") as fh:
        return fh.read()


def _is_the_input(raw: "bytes | None", rv: dict) -> bool:
    """Does the backup hold the store as the reviewed report saw it? Content, not size and not "it exists"."""
    if raw is None:
        return False
    try:
        return digest(pq.read_table(io.BytesIO(raw))) == rv["digest_in"]
    except (pa.ArrowException, KeyError, OSError):
        return False


def _records(source: str, path: str, tbl: pa.Table, pins: list, retired: list) -> int:
    """The key record, the tag record and the end of a hold. Each can be done again without harm."""
    from updater import blob                                           # noqa: PLC0415
    from updater.strategies.fetchers._key_hold import KeyHold          # noqa: PLC0415
    side = path + ".dims.json"
    raw = blob.read_bytes(side)
    old = json.loads(raw.decode("utf-8")) if raw else {}
    want = {**{k: old[k] for k in ("flow", "agency") if k in old}, "key_dims": pins}
    if old != want:
        blob.write_bytes_atomic(side, json.dumps(want, indent=1).encode("utf-8"))
    hold = KeyHold(os.path.dirname(path), source)
    if hold.tags() is None:                                            # a later pull's record is newer than October's
        hold.save_tags(tags_of(pc.unique(tbl.column("series_key")).to_pylist(), pins, retired))
    hold.clear()
    ok = (json.loads(blob.read_bytes(side).decode("utf-8")) == want and hold.tags() is not None and not hold.hold())
    print("key record, tag record and hold: " + ("done" if ok else "NOT DONE - run the same command again"))
    return 0 if ok else 3


def apply(source: str, path: str, rv: dict, pins: list, retired: list, temp: str | None = None) -> int:
    from updater import blob, merge                                    # noqa: PLC0415
    tbl = blob.read_table(path)
    have = digest(tbl)
    if have == rv["digest_out"] != rv["digest_in"]:
        print("the rows of the reviewed fold are in the store already - only the records are checked")
        return _records(source, path, tbl, pins, retired)
    if have != rv["digest_in"]:
        raise Refused("the store is not the one that the reviewed report measured. Make a new dry run")
    _, add, rep, _ = measure(source, tbl, pins, retired, temp)
    diff = sorted(k for k in {*rep, *rv} - set(NOT_COMPARED) if rep.get(k) != rv.get(k))
    if diff:
        raise Refused("not the reviewed numbers: " + ", ".join(f"{k} {rv.get(k)!r} -> {rep.get(k)!r}" for k in diff))
    side = blob.read_bytes(path + ".dims.json")
    if side is None or side.decode("utf-8") != rv["sidecar_in"]:
        raise Refused("the key record is not the reviewed one")
    refuse_late(rep, rv["sidecar_in"], rv.get("later_public_accepted") or 0, path)
    raw = _read_backup(rv)
    if raw is None:
        print("backup " + blob.backup_store_object(path, backup_key(rv)))
        raw = _read_backup(rv)
    if not _is_the_input(raw, rv):
        raise Refused(f"the backup {backup_key(rv)} does not hold the rows of the store")
    print(f"backup {backup_key(rv)} read back: equal to the store (sha256 {have[:16]})")
    if digest(blob.read_table(path)) != have:
        raise Refused("the store changed during this run")
    refuse_busy()                                                      # the backup and the digests take minutes
    merge.merge_and_write(path, add, mode="merge", dedup_keys=("series_key", "obs_date"))
    back = blob.read_table(path)
    if digest(back) != rv["digest_out"]:
        print("READ-BACK DIFFERS from the reviewed result. The key record is not written. Way back: the backup named "
              "above. --restore refuses here, because the store holds rows that no report describes: look first.")
        return 2
    print(f"PUBLISHED {back.num_rows:,} rows, read back equal (sha256 {rv['digest_out'][:16]})")
    return _records(source, path, back, pins, retired)


def restore(source: str, path: str, rv: dict) -> int:
    """Put the backup back. Only over the exact result of the fold: rows of a later pull are never thrown away."""
    from updater import blob                                           # noqa: PLC0415
    from updater.strategies.fetchers._key_hold import KeyHold          # noqa: PLC0415
    if rv.get("refused"):
        raise Refused("the report is of a refused dry run: there was no fold to take back")
    have = digest(blob.read_table(path))
    if have not in (rv["digest_in"], rv["digest_out"]):
        raise Refused("the store holds neither the input nor the result of this fold: something wrote after it, and "
                      "a restore would lose that")
    if have != rv["digest_in"]:
        raw = _read_backup(rv)
        if not _is_the_input(raw, rv):
            raise Refused(f"the backup {backup_key(rv)} is absent or does not hold the rows of the report")
        tmp = f"{path}.{os.getpid()}.restore.tmp"
        with open(tmp, "wb") as fh:
            fh.write(raw)
        blob.commit_local_file(tmp, path)
        if digest(blob.read_table(path)) != rv["digest_in"]:
            print("READ-BACK DIFFERS after the restore. Look before any other step.")
            return 2
    blob.write_bytes_atomic(path + ".dims.json", rv["sidecar_in"].encode("utf-8"))
    # the tag record goes too: beside a store that is not folded it means "a later pull ran" (refuse_late)
    blob.write_bytes_atomic(KeyHold(os.path.dirname(path), source).tags_path, b"{}")
    print(f"RESTORED: the store holds the rows from before the fold (sha256 {rv['digest_in'][:16]}). The CSV files "
          f"made after the fold must be made again.")
    return 0


def refuse_busy() -> None:
    from tools.prune_series_cursors import runs_in_flight              # noqa: PLC0415
    busy = runs_in_flight()
    if busy:
        raise Refused(f"the store is not idle: {busy}")


def refuse_wrong_backend() -> None:
    from core import cutover                                           # noqa: PLC0415
    r2 = os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower() == "r2"
    if r2 == cutover.is_cut_over():
        raise Refused("before T0 users get the R2 store: set AQUEDUCT_BACKEND=r2" if not r2 else
                      "after T0 the store is local: AQUEDUCT_BACKEND must not be r2")


def refuse_unless_live() -> None:
    """--apply and --restore change what users get: only from the live checkout, only on the store that is served, and
    never beside an update."""
    from core import catalog_path                                      # noqa: PLC0415
    from updater import blob, config                                   # noqa: PLC0415
    live = os.path.normcase(os.path.realpath(catalog_path.LIVE_STORE_ROOT))
    for name, p in (("this code", ROOT), ("ECONDL_ROOT", config.ROOT)):
        if os.path.normcase(os.path.realpath(p)) != live:
            raise Refused(f"{name} is {p}, not the live checkout {catalog_path.LIVE_STORE_ROOT}")
    refuse_wrong_backend()
    refuse_busy()
    blob.refuse_unless_live_checkout("fold_imf_key_form")


def _dump(path: str, rep: dict) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({**rep, "utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}, fh, indent=1)


def _reviewed(path: str, source: str, pins: list, retired: list) -> dict:
    with open(path, encoding="utf-8") as fh:
        rv = json.load(fh)
    if (rv.get("source"), rv.get("pins"), rv.get("retired")) != (source, pins, retired):
        raise Refused(f"{path} is a report for {rv.get('source')} with other key slots")
    if not rv.get("sidecar_in"):
        raise Refused(f"{path} has no key record (made with --in?): --restore could not put it back. Measure the store")
    if not rv.get("digest_in") or not rv.get("digest_out") or not all((rv.get("checks") or {"": False}).values()):
        raise Refused(f"{path} is not the report of a clean dry run")
    return rv


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--source", required=True)
    ap.add_argument("--in", dest="infile", help="a local parquet copy; then the store is not touched")
    ap.add_argument("--out", help="write the resulting table here (dry run)")
    ap.add_argument("--changed-ids", help="write the catalogue ids whose rows change, one per line (dry run)")
    ap.add_argument("--report", help="write the numbers here; the reviewer reads this file")
    ap.add_argument("--temp", help="spill folder for DuckDB")
    ap.add_argument("--later-public", type=int, default=0, metavar="N",
                    help="dry run: exactly N public keys end later than their copy, and a person has read why")
    do = ap.add_mutually_exclusive_group()
    do.add_argument("--apply", metavar="REVIEWED.json", help="back up and publish; the report of the reviewed dry run")
    do.add_argument("--restore", metavar="REVIEWED.json", help="put the backup of that fold back")
    a = ap.parse_args(argv)
    if (a.apply or a.restore) and (a.infile or a.out or a.changed_ids):
        ap.error("--apply and --restore work on the store; do not give --in, --out or --changed-ids")
    if not (a.apply or a.restore or a.report):
        ap.error("a dry run needs --report")
    try:
        pins, retired = ing.key_forms(a.source)
        if not retired:
            raise Refused(f"{a.source} has no retired key form in {os.path.basename(ing.KEY_DIMS_FILE)}")
        if a.infile:
            path = a.infile
        else:
            from updater import blob, config                           # noqa: PLC0415
            from tools._store_banner import banner                     # noqa: PLC0415
            out_dir = config.source_dir(a.source)
            banner(a.source, out_dir)
            path = os.path.join(out_dir, f"{a.source}.parquet")
        if a.apply or a.restore:
            from core import catalog_path                              # noqa: PLC0415
            rv = _reviewed(a.apply or a.restore, a.source, pins, retired)
            refuse_unless_live()
            with catalog_path.write_session():
                rc = apply(a.source, path, rv, pins, retired, a.temp) if a.apply else restore(a.source, path, rv)
            if a.report:
                _dump(a.report, {**rv, "did": "apply" if a.apply else "restore", "exit": rc, "store": path})
            return rc
        if a.infile:
            tbl, side = pq.read_table(path), None
        else:
            tbl, side = blob.read_table(path), blob.read_bytes(path + ".dims.json")
        out, _, rep, changed = measure(a.source, tbl, pins, retired, a.temp)
        rep.update(store=path, sidecar_in=None if side is None else side.decode("utf-8"),
                   later_public_accepted=a.later_public)
        if not a.infile:
            try:
                refuse_late(rep, rep["sidecar_in"], a.later_public, path)
            except Refused as e:
                _dump(a.report, {**rep, "refused": str(e)})            # the numbers stay readable; --apply asks again
                raise
        _dump(a.report, rep)
        print(json.dumps(rep, indent=1))
        if a.changed_ids:
            with open(a.changed_ids, "w", encoding="utf-8", newline="\n") as fh:
                fh.writelines(f"{a.source}:{k}\n" for k in changed)
        if a.out:
            pq.write_table(out, a.out, compression="zstd")
        print("DRY RUN - the store was not changed.")
        return 0
    except Refused as e:
        print(f"REFUSED: {e}. Nothing was published.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
