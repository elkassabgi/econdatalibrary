"""Bulk per-table CSV derive for eia — one streaming pass per dataset file.

Same design as tools/derive_usda_bulk.py (proven byte-exact 30/30 before its full run):
`_resolve.native_to_tidy` sorts by (series_id, obs_date), so `ORDER BY sid, obs_date`
reproduces the served bytes exactly; verify-before-write refuses to PUT unless a random
sample byte-matches `core.derive_csv._series_csv_bytes` — the path users' downloads
actually come from.

eia specifics (all measured, see tools/catalog_eia_tables.py):
  * one parquet per dataset; the table id is a DOT-PREFIX of the native series_id at a
    per-dataset depth (DEPTH map imported from the catalogue tool — one source of truth);
  * IEO.parquet is EXCLUDED: it is a redundant union of the four IEO.<year>.parquet
    files (identical id sets), whose tables are derived from the vintage files;
  * datasets are prefix-disjoint (AEO.2025 vs AEO.IEO2 vs COAL ...), so per-file
    streaming cannot split a table across passes;
  * the 7 legacy series-grain CSVs already exist in R2 and are untouched — this pass
    emits table ids only.
  * NULL value/obs_date rows are dropped, matching the resolver's predicate.

    python tools/derive_eia_tables.py --verify 40 --dry-run
    python tools/derive_eia_tables.py --verify 40 --bucket econ-data

THAT RUN ONLY FILLS GAPS: it skips every CSV that exists, however old, so it pays no debt and clears none. To write the
CSVs again (2026-12-23):

    python tools/derive_eia_tables.py --bucket econ-data --rewrite             # the whole source
    python tools/derive_eia_tables.py --bucket econ-data --ids-file ids.txt    # catalogue ids, one per line
    python tools/derive_eia_tables.py --clear-only

  * An existing CSV is no proof. Every owed id is derived and handed to the store, and counts as written only when
    put_atomic returned. (put_atomic does not upload bytes that the object holds already: that is a comparison.)
  * The dataset files must be the stored ones, before the first CSV and after the last.
  * written = owed, or the run fails and names the others in logs/eia_csv_not_written.txt (an --ids-file as it is).
  * The full_rederive_owed row of eia names no ids, so it owes the whole source. Only a complete --rewrite clears it, and
    only when the row was booked before that run started. An --ids-file run never clears it. If the clear is refused
    because another writer is due, --clear-only repeats the clear with the receipt of that run.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import sys
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import catalog_path  # noqa: E402 - the one catalogue resolver (plan step 1)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from tools.catalog_eia_tables import DEPTH, SKIP, STORE  # noqa: E402  (one source of truth)

SRC = "eia"


def _catalogued() -> set:
    con = catalog_path.connect()
    con.execute("PRAGMA busy_timeout = 180000")
    return {r[0] for r in con.execute(
        "select series_id from series where source_id=?", (SRC,))}


def _csv_bytes(rows) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["series_id", "obs_date", "value"])
    for sid, d, v in rows:
        w.writerow([sid, d, v])
    return buf.getvalue().encode("utf-8")


def _prefix_sql(depth: int) -> str:
    # first `depth` dot-segments of series_id (DuckDB lists are 1-based, slice inclusive)
    return f"array_to_string(list_slice(string_split(series_id, '.'), 1, {depth}), '.')"


def _stream(q, path, depth):
    """Yield (catalog_id, [(sid, obs_date, value)...]) one table at a time from one file."""
    q.execute(f"""
        select {_prefix_sql(depth)} as tbl, series_id, obs_date, value
        from read_parquet(?)
        where value is not null and obs_date is not null
        order by tbl, series_id, obs_date""", [path])
    cur, acc = None, []
    while True:
        batch = q.fetchmany(50_000)
        if not batch:
            break
        for tbl, sid, d, v in batch:
            if tbl != cur:
                if cur is not None:
                    yield f"{SRC}:{cur}", acc
                cur, acc = tbl, []
            acc.append((sid, d, v))
    if cur is not None:
        yield f"{SRC}:{cur}", acc


def _dataset_files():
    files = sorted(f for f in os.listdir(STORE) if f.endswith(".parquet"))
    out = []
    for fn in files:
        name = fn[:-len(".parquet")]
        if name in SKIP:
            continue
        out.append((name, os.path.join(STORE, fn).replace(os.sep, "/"), DEPTH[name]))
    return out


def _receipt_path() -> str:
    return os.path.join(ROOT, "logs", "eia_rewrite_receipt.json")


def _stored_versions(paths, bucket) -> tuple:
    """({path: the stored object's ETag}, [why a file is not shown to be the stored one]). After T0 the local file IS
    the store: then its size and time are its version."""
    from core import cutover, derive_csv, r2_util                       # noqa: PLC0415
    if cutover.is_cut_over():
        return {p: [os.stat(p).st_size, os.stat(p).st_mtime_ns] for p in paths}, []
    s3, got, bad = r2_util.client(), {}, []
    for p in paths:
        c = derive_csv._compare_one(s3, bucket, p, os.path.dirname(STORE))
        if c["verdict"] == "equal":
            got[p] = c["rec"][3]
        else:
            bad.append(f"{c['verdict']}: {c['local']}; R2 {c['r2']}")
    return got, bad


def _dataset_of(cid, sets) -> "tuple | None":
    """The dataset file of an id, routed as the resolver does it: the longest file name that is a prefix."""
    native = cid.split(":", 1)[1]
    cand = [s for s in sets if native == s[0] or native.startswith(s[0] + ".")]
    return max(cand, key=lambda s: len(s[0])) if cand else None


def _rewrite(a, store, q, sets, cat) -> int:
    """Write every owed CSV again. 0 only when each one was written (and, for the whole source, the debt is cleared or
    was not asked to be)."""
    from core.derive_csv import _put_with_backoff, _series_csv_bytes    # noqa: PLC0415
    from econdl import _resolve                                         # noqa: PLC0415
    from updater import blob as _blob                                   # noqa: PLC0415
    from updater.state import now_utc                                   # noqa: PLC0415
    started = now_utc()
    owed = set(cat)
    if a.ids_file:
        with open(a.ids_file, encoding="utf-8") as f:
            owed = {x.strip() for x in f if x.strip() and not x.startswith("#")}
        unknown = sorted(owed - cat)
        if unknown:
            print(f"REFUSING: {len(unknown):,} id(s) of {a.ids_file} are not in the catalogue, e.g. {unknown[:3]}")
            return 2
    if not owed:
        print("REFUSING: no id is owed - a run that writes nothing proves nothing")
        return 2
    if os.path.exists(os.path.join(ROOT, "logs", "local_heavy.lock")):
        print("REFUSING: local_heavy.lock is present - a heavy pass may replace these files")
        return 2
    if os.path.abspath(_resolve.default_data_root()) != os.path.abspath(os.path.dirname(STORE)):
        print("REFUSING: ECONDL_DATA names another store than the one that this tool reads")
        return 2
    route = {cid: _dataset_of(cid, sets) for cid in owed}
    used = [s for s in sets if s in set(route.values())]
    versions, bad = _stored_versions([p for _n, p, _d in used], a.bucket)
    if bad:
        print("REFUSING: these files are not shown to be the stored ones; a CSV from them can be older than the store:")
        print("\n".join(f"    {b}" for b in bad))
        return 2

    if not a.ids_file and os.path.exists(_receipt_path()):
        os.remove(_receipt_path())                                      # it speaks for an earlier run
    written, tried, same0 = set(), set(), _blob.SKIPPED_IDENTICAL[0]

    def put(cid, body):
        tried.add(cid)
        try:
            _put_with_backoff(store, f"{a.prefix}/" + urllib.parse.quote(cid, safe="") + ".csv", body)
        except Exception as e:                                          # noqa: BLE001 - counted below as not written
            print(f"   NOT WRITTEN {cid}: {type(e).__name__}: {str(e)[:120]}", flush=True)
            return
        written.add(cid)
        if len(written) % 5000 == 0:
            print(f"   written {len(written):,} of {len(owed):,}", flush=True)

    for s in used:
        name, path, depth = s
        print(f" {name} (depth {depth})", flush=True)
        for cid, rows in _stream(q, path, depth):
            if route.get(cid) == s:
                put(cid, _csv_bytes(rows))
    # ids below the table grain (the legacy series ids): one read each, by the resolver itself
    for cid in sorted(c for c in owed - written if route[c] and c.count(".") + 1 > route[c][2]):
        try:
            body = _series_csv_bytes(cid)
        except Exception as e:                                          # noqa: BLE001 - counted below as not written
            print(f"   NOT WRITTEN {cid}: {type(e).__name__}: {str(e)[:120]}", flush=True)
            continue
        put(cid, body)

    missing = sorted(owed - written)
    print(f"done: owed {len(owed):,}, written {len(written):,}, not written {len(missing):,}. Of the written ones "
          f"{_blob.SKIPPED_IDENTICAL[0] - same0:,} were compared and are the same bytes, so not uploaded.", flush=True)
    if missing:
        left = os.path.join(ROOT, "logs", "eia_csv_not_written.txt")
        os.makedirs(os.path.dirname(left), exist_ok=True)
        with open(left, "w", encoding="utf-8") as f:
            f.write("\n".join(missing) + "\n")
        print(f"NOT COMPLETE, so no debt is cleared. The ids are in {left}, e.g. {missing[:3]}. "
              f"{len(set(missing) - tried):,} of them have no row in the store: a new run does not help those, the "
              f"catalogue offers a series that is gone.")
        return 1
    if _stored_versions(list(versions), a.bucket)[0] != versions:
        print("NOT COMPLETE, so no debt is cleared: a dataset file changed during the run")
        return 1
    if a.ids_file:
        print("Every id of the list is written. The full_rederive_owed row owes the whole source, so it stands.")
        return 0
    os.makedirs(os.path.dirname(_receipt_path()), exist_ok=True)
    with open(_receipt_path(), "w", encoding="utf-8") as f:
        json.dump({"started": started, "finished": now_utc(), "owed": len(owed), "written": len(written)}, f)
    return 0 if a.no_clear else _clear()


def _clear() -> int:
    """Clear the debt with the receipt of a complete rewrite of the whole source."""
    try:
        with open(_receipt_path(), encoding="utf-8") as f:
            r = json.load(f)
        ok = r["written"] == r["owed"] > 0 and bool(r["started"])
    except (OSError, ValueError, KeyError, TypeError):
        ok = False
    if not ok:
        print(f"REFUSING to clear: {_receipt_path()} does not show a complete --rewrite run")
        return 2
    from tools import derive_csv_bulk                                   # noqa: PLC0415
    return 0 if derive_csv_bulk._durable_clear(SRC, booked_before=r["started"],
                                               manual="py tools/derive_eia_tables.py --clear-only") else 1


def main() -> int:
    ap = argparse.ArgumentParser()
    what = ap.add_mutually_exclusive_group()
    what.add_argument("--rewrite", action="store_true", help="write every CSV of the source again, then clear the debt")
    what.add_argument("--ids-file", help="write again the CSVs of these catalogue ids; clears nothing")
    what.add_argument("--clear-only", action="store_true", help="repeat the clear after a complete --rewrite")
    ap.add_argument("--no-clear", action="store_true", help="with --rewrite: leave the debt for --clear-only")
    ap.add_argument("--bucket")
    ap.add_argument("--prefix", default="series")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--verify", type=int, default=40,
                    help="byte-compare this many RANDOM table ids against the resolver "
                         "FIRST; refuse to write unless every one matches")
    a = ap.parse_args()
    if a.clear_only:
        if a.dry_run:
            print("dry run: nothing cleared")
            return 0
        return _clear()

    import duckdb
    sets = _dataset_files()
    cat = _catalogued()
    table_ids = {c for c in cat if c.count(":") == 1}  # includes the 7 legacy series ids too
    print(f"{len(sets)} dataset file(s); {len(cat):,} catalogued eia id(s)", flush=True)

    if a.verify:
        from core.derive_csv import _series_csv_bytes
        q = duckdb.connect(); q.execute("PRAGMA memory_limit='6GB'")
        # Sample TABLE ids only (exclude the 7 legacy full-series ids: this pass never
        # writes them; they stay served from their original derive).
        legacy = {c for c in cat if len(c.split(":", 1)[1].split(".")) >
                  DEPTH.get(c.split(":", 1)[1].split(".")[0], 99)}
        pool = sorted(cat - legacy)
        sample = random.Random(20260808).sample(pool, min(a.verify, len(pool)))
        bad = 0
        for i, sid in enumerate(sample, 1):
            native = sid.split(":", 1)[1]
            # route to the dataset file exactly like the resolver: longest filename prefix
            cand = [(n, p, d) for (n, p, d) in sets if native == n or native.startswith(n + ".")]
            n, p, d = max(cand, key=lambda t: len(t[0]))
            rows = q.execute(f"""
                select series_id, obs_date, value from read_parquet(?)
                where ({_prefix_sql(d)}) = ? and value is not null and obs_date is not null
                order by series_id, obs_date""", [p, native]).fetchall()
            if _csv_bytes(rows) != _series_csv_bytes(sid):
                bad += 1
                print(f"   MISMATCH {sid}")
            if i % 10 == 0:
                print(f"   verified {i}/{len(sample)}", flush=True)
        print(f"verify: {len(sample) - bad}/{len(sample)} byte-identical to the resolver")
        if bad:
            print("REFUSING to write — this path does not reproduce what users download.")
            return 1

    if a.dry_run:
        print("dry run — nothing written")
        return 0
    if not a.bucket:
        print("pass --bucket to write")
        return 2

    from core.derive_csv import _put_with_backoff
    from updater import blob as _blob
    # plan step 1: the CSV store - R2 before T0, the self-hosted blob store after it; gzip at rest as before
    store = _blob.csv_store(a.bucket)
    q = duckdb.connect()
    # EBA is a 147.5M-row single file: its ORDER BY under a bare 6GB memory_limit
    # SEGFAULTED (exit 139) because DuckDB had nowhere to spill. Give it a disk spill
    # path and drop insertion-order preservation (irrelevant — we ORDER BY explicitly).
    tmp = os.path.join(ROOT, "data", "_duckdb_spill")
    os.makedirs(tmp, exist_ok=True)
    q.execute("PRAGMA memory_limit='6GB'")
    q.execute(f"PRAGMA temp_directory='{tmp.replace(os.sep, '/')}'")
    q.execute("SET preserve_insertion_order=false")

    if a.rewrite or a.ids_file:
        return _rewrite(a, store, q, sets, cat)

    # RESUMABLE: list existing eia table objects once (prefix carries the encoded colon,
    # R129) and skip tables already written by an earlier interrupted pass.
    listing_prefix = f"{a.prefix}/" + urllib.parse.quote("eia:", safe="")
    existing: set = set(store.list_keys(listing_prefix))
    print(f"resume: {len(existing):,} eia objects already in the CSV store (skipped)", flush=True)

    put = skipped = resumed = 0
    for name, path, depth in sets:
        print(f" {name} (depth {depth})", flush=True)
        for cid, rows in _stream(q, path, depth):
            if cid not in table_ids:
                skipped += 1
                continue
            key = f"{a.prefix}/" + urllib.parse.quote(cid, safe="") + ".csv"
            if key in existing:
                resumed += 1
                continue
            _put_with_backoff(store, key, _csv_bytes(rows))
            put += 1
            if put % 5000 == 0:
                print(f"   put {put:,}", flush=True)
    print(f"done: put {put:,} table CSVs; {resumed:,} pre-existing skipped; "
          f"{skipped:,} store tables have no catalogue row")
    if resumed:
        print("The skipped CSVs were not compared and can be old: this run pays no debt (see --rewrite).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
