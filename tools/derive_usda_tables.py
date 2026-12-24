"""Materialise one CSV per usda TABLE to R2 — the only grain this source can be served at.

WHY NOT PER SERIES. usda holds 57,629,841 observations across 15,534,339 series: 3.7
observations each. That is the CSO pathology — a publisher of many short cross-sections — and
hosting it per series means 15.5 million near-trivial CSVs. Measured alternatives:

    grain                              units      obs/unit
    series (as stored)            15,534,339           3.7
    SHORT_DESC alone                  36,066       1,597.9
    SHORT_DESC x agg level            69,488         829.3
    SHORT_DESC x agg x source         72,046         799.9   <- CHOSEN
    + domain category                603,877          95.4

TABLE = (SOURCE_DESC, SHORT_DESC, AGG_LEVEL_DESC). SHORT_DESC is USDA's own one-line name for
the measure ("MILK - FAT TEST, MEASURED IN PCT"), so the unit is one a human recognises, and
LOCATION_DESC / DOMAINCAT_DESC / REFERENCE_PERIOD_DESC stay as ROWS inside it. Nothing is lost
by not keying on them: each table becomes a tidy panel of ~800 observations. This is the cso
(7,896 tables) and insee_melodi (139 flows) precedent.

THE EMITTED ROW ID IS REPAIRED, NOT NATIVE, AND THAT IS DELIBERATE. The stored series_key OMITS
REFERENCE_PERIOD_DESC, which is a real dimension: Maryland winter wheat area harvested for 2020
carries SIX values under one key — MAY, JUN, JUL and AUG FORECAST, JUN ACREAGE, and the final
YEAR estimate. 213,135 (key, obs_date) groups conflict for this reason. Emitting the native key
would put six different numbers on the same id and date in one CSV, and a reader would have no
way to tell a forecast vintage from the final figure. So the row id carries it:

    <native series_key>|REFERENCE_PERIOD_DESC=<value>

matching the pipe-delimited shape the key already uses.

A RESIDUE REMAINS AND IS DISCLOSED, NOT HIDDEN. Even with the reference period and every
geography column in the parquet (STATE_ALPHA, COUNTY_CODE, ASD_DESC, WATERSHED_DESC,
CONGR_DISTRICT_CODE, ZIP_5, REGION_DESC), 2,062 groups still hold more than one value — e.g.
SHEEP OPERATIONS at ZIP CODE level in USDA's '99999' unknown-ZIP bucket, eight values with
nothing in the data to separate them. That is 0.0036% of the source. Those rows are deduped by
keeping the LAST value in sorted order, deterministically, and the count is printed and written
to the run summary. Reporting a clean key would be a lie about data I cannot disambiguate.

ONE SORTED PASS OVER EVERYTHING, NOT PER FILE — and this is not caution, it is measured.
61,644 of the 72,046 tables (86%) have rows in more than one parquet; ('CENSUS', 'HOGS - SALES,
MEASURED IN $', 'COUNTY') is spread across 11. A per-file PUT loop would therefore have written
each of those tables 11 times, each PUT replacing the last, leaving 86% of this source served as
a fragment with no error anywhere — the exact failure tools/derive_pxweb_flowgrain.py documents
and guards. Sorting by the table key makes the grouping correct regardless of how the store is
partitioned; DuckDB spills, so memory stays flat.

    python tools/derive_usda_tables.py --dry-run --limit 20     # inspect, no R2
    python tools/derive_usda_tables.py --bucket econ-data --skip-existing
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import queue
import sys
import threading
import time
import urllib.parse

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import atexit
import shutil

from core import csv_proof, duck_spill  # noqa: E402  (after the sys.path insert above)
from core.store_files import data_files  # noqa: E402 - never a loader's working file


SOURCE = "usda"
STORE = os.path.join(ROOT, "data", "clean_full", SOURCE)
HEADER = ["series_id", "obs_date", "value"]
TABLE_COLS = ["SOURCE_DESC", "AGG_LEVEL_DESC", "SHORT_DESC"]


def table_id(source_desc, agg, short) -> str:
    """`usda:<SOURCE_DESC>|<AGG_LEVEL_DESC>|<SHORT_DESC>` — pipe-delimited, matching the shape
    usda's own series_key already uses, so an id reads as USDA describes its own data."""
    return f"{SOURCE}:{source_desc}|{agg}|{short}"


def csv_key(prefix: str, sid: str) -> str:
    return f"{prefix}/{urllib.parse.quote(sid, safe='')}.csv"


def _rows_csv(rows) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    for sid, d, v in rows:
        w.writerow([sid, d, v])
    return buf.getvalue().encode("utf-8")


def count_empty(con, files) -> int:
    """Tables of the store with no usable row (every value or date NULL): they get no CSV. Its own query, because
    iter_tables' SQL removes those rows before it groups them (the old counter there was always 0)."""
    lst = "[" + ",".join(f"'{f}'" for f in files) + "]"
    return con.execute(f"""
        SELECT count(*) FROM (
          SELECT SOURCE_DESC, AGG_LEVEL_DESC, SHORT_DESC FROM read_parquet({lst})
          GROUP BY ALL HAVING count(*) FILTER (WHERE value IS NOT NULL AND obs_date IS NOT NULL) = 0)""").fetchone()[0]


def iter_tables(con, files, stats, skip=()):
    """Yield (table id, [(row id, ISO date, value), ...]) for every table that has a usable row, in one sorted
    scan of `files`. THE ONE DEFINITION of what a usda CSV holds: this derive writes it and
    tools/clear_usda_retries.py proves served objects against it. `stats["dropped"]` is counted up. `skip`: ids
    that are finished; their rows are left out before the sort."""
    lst = "[" + ",".join(f"'{f}'" for f in files) + "]"
    unfinished = ""
    if skip:
        con.execute("CREATE OR REPLACE TEMP TABLE finished_ids(id VARCHAR)")
        con.execute("INSERT INTO finished_ids SELECT unnest(?::VARCHAR[])", [list(skip)])
        # a NULL in the key makes the comparison NULL, so such a table is rendered again, never lost
        unfinished = (f" AND NOT EXISTS (SELECT 1 FROM finished_ids f WHERE f.id = "
                      f"'{SOURCE}:' || SOURCE_DESC || '|' || AGG_LEVEL_DESC || '|' || SHORT_DESC)")
    # ONE sorted scan. Ordering by the table key groups a table's rows together no matter which
    # file they came from; ordering by (row id, date) inside it makes the CSV deterministic and
    # makes the duplicate check a comparison with the previous row rather than a set.
    cur = con.execute(f"""
        SELECT SOURCE_DESC, AGG_LEVEL_DESC, SHORT_DESC,
               series_key || '|REFERENCE_PERIOD_DESC=' || COALESCE(REFERENCE_PERIOD_DESC,'')
                 AS row_id,
               obs_date, value
        FROM read_parquet({lst})
        WHERE value IS NOT NULL AND obs_date IS NOT NULL{unfinished}
        ORDER BY SOURCE_DESC, AGG_LEVEL_DESC, SHORT_DESC, row_id, obs_date, value""")
    cur_key, rows, last_pair = None, [], None
    while True:
        batch = cur.fetchmany(200_000)
        if not batch:
            break
        for src, agg, short, rid, d, v in batch:
            k = (src, agg, short)
            if k != cur_key:
                if rows:
                    yield table_id(*cur_key), rows
                cur_key, rows, last_pair = k, [], None
            pair = (rid, d)
            if pair == last_pair:
                # Same row id AND date twice: the 2,062 residual conflicts no column in the
                # store can separate. Keeping "the last row" is only DETERMINISTIC because
                # `value` is the final ORDER BY term, so the survivor is the MAXIMUM value.
                # Without that tiebreak the sort leaves equal keys in an unspecified order and
                # a re-derive could publish a different number for the same id and date — a
                # difference nobody would ever see, on 2,062 rows, forever.
                stats["dropped"] += 1
                rows[-1] = (rid, d.isoformat(), v)
                continue
            last_pair = pair
            rows.append((rid, d.isoformat(), v))
    if rows:
        yield table_id(*cur_key), rows


def _alive(pid_and_start: str) -> bool:
    """Whether the process "pid:start time" still runs (a pid alone can be reused, R600)."""
    import psutil                                                         # noqa: PLC0415
    pid, start = pid_and_start.split(":")
    try:
        return abs(psutil.Process(int(pid)).create_time() - float(start)) < 2.0
    except psutil.NoSuchProcess:
        return False


def render_to(con, files, work: str, skip_file: str, parent: str) -> int:
    """RENDER ONLY, for updater/usda_csv_batch.py: every unfinished table goes to segment files in `work`. No object
    store is opened and no lock is taken here: the pass that started this process does the PUTs, because after T0 it
    holds the single-writer lock."""
    from updater import usda_csv_batch                                    # noqa: PLC0415
    with open(skip_file, encoding="utf-8") as fh:
        skip = json.load(fh)
    stats = {"rows": 0, "dropped": 0, "finished_before": len(skip), "tables_with_no_usable_row": count_empty(con, files)}

    def bodies():
        for sid, rows in iter_tables(con, files, stats, skip):
            stats["rows"] += len(rows)
            yield sid, _rows_csv(rows)
    usda_csv_batch.write_segments(work, bodies(), stats, lambda: _alive(parent))
    return 0


def run_scope(a) -> str:
    """Was this run evidence about the WHOLE store, or only part of it?

    THE SAME FUNCTION AS `derive_statcan_tables.run_scope`, deliberately duplicated.

    NOT because an import would fail -- a review checked and it would not: `from core import
    r2_util` was at MODULE level in all four derives when this was written, and every cataloguer imports its
    derive at module level after `sys.path.insert(0, .../tools)`. The first version of this
    docstring claimed otherwise and was wrong. The real reason is coupling: importing this from
    `derive_statcan_tables` would make three unrelated sources fail to start if statcan's module
    did, and a shared `tools/_derive_scope.py` buys one definition at the price of a fifth file
    in every deployment path. `tests/test_derive_scope_all.py` holds all four to ONE behaviour
    table, which is the mechanism that makes duplication safe -- prose is not (CLAUDE.md).

    The summary is written unconditionally - by dry runs and by scoped runs too - and three
    cataloguers read it: for the `refused` list, and for statcan the `max_rows` cap it adopts as
    fact. A `--only` run over 11 of 2,442 flows must not read as a statement about the store
    (R843 addendum, and R832/R833 for what a wrong cap costs).

    `--dry-run` is checked FIRST: a dry run is not evidence whatever else was passed. `--limit`
    defaults to 0 and `--only` to "" - both falsy - so an unused flag reads as `full`, and an
    EXPLICIT `--limit 0` or `--only ""` also reads as full, which is correct: neither restricts
    anything. `getattr` throughout, because not every derive has every flag.

    Named rather than inlined in the summary dict so it can be tested without running a derive
    over a store (R840 - a branch nothing calls is a branch nothing tests).
    """
    if getattr(a, "dry_run", False):
        return "dry_run"
    if getattr(a, "only", None):
        return "only"
    if getattr(a, "limit", None):
        return "limit"
    return "full"

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket")
    ap.add_argument("--prefix", default="series")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--skip-existing", action="store_true")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--limit", type=int, default=0, help="stop after N tables (inspection)")
    ap.add_argument("--memory-limit", default="12GB")
    csv_proof.add_missing_ok(ap)
    g = ap.add_argument_group("render only (started by updater/usda_csv_batch.py, not by hand)")
    g.add_argument("--render-to", help="work folder for the segment files; nothing is stored")
    g.add_argument("--store", help="the store directory to read")
    g.add_argument("--skip-ids", help="JSON list of the finished tables")
    g.add_argument("--parent", help="pid:start time of the pass; the render ends when it is gone")
    a = ap.parse_args()
    if a.render_to and not (a.store and a.skip_ids and a.parent):
        ap.error("--render-to needs --store, --skip-ids and --parent")
    if a.store and not a.render_to:
        ap.error("--store is for --render-to only: a writing run reads this checkout's store")
    if not a.dry_run and not a.bucket and not a.render_to:
        ap.error("--bucket is required unless --dry-run")

    store_dir = a.store or STORE
    files = sorted(f.replace("\\", "/") for f in data_files(store_dir))
    if not files:
        raise SystemExit(f"no parquet under {store_dir} — refusing to report an empty derive")
    n_store = len(files)          # parquet SHARDS, not tables -- see the summary comment
    print(f"{len(files)} parquet file(s)", flush=True)

    # ONE spill directory PER PROCESS (R612): DuckDB names spill files by block size
    # with no instance id, so two runs sharing a directory open each other's files and
    # exit 139. atexit, not try/finally, so an early return or a crash still cleans up -
    # 32 orphaned spill files, 73.37 GB, were measured in logs/ on 2026-09-22.
    spill = duck_spill.ensure_spill("derive_usda")
    atexit.register(shutil.rmtree, spill, True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{a.memory_limit}'")
    con.execute(f"SET temp_directory='{spill}'")
    con.execute("SET preserve_insertion_order=false")
    if a.render_to:
        return render_to(con, files, a.render_to, a.skip_ids, a.parent)

    existing = set()
    store = None
    from updater import blob as _blob_mod, usda_csv_batch                  # noqa: PLC0415
    identical0 = _blob_mod.SKIPPED_IDENTICAL[0]
    fp = None
    if not a.dry_run:
        # THE CSV STORE (plan step 1): R2 before T0, the self-hosted blob store after it - never local files
        from updater import blob as _blob, derive as _derive              # noqa: PLC0415
        store = _blob.csv_store(a.bucket)
        # HOLD THE usda STORE REGION from here to exit (updater/writer_lock.py): jobs/ingest_usda.py
        # takes the same lock while it rebuilds and swaps cubes, so no CSV is written from a cube
        # that is being replaced, and no rebuild starts under a writing derive. Taken after the
        # store (and its bucket check) is built and before the first write; writer_lock.hold is
        # re-entrant for a process that already holds it.
        from updater import writer_lock                                      # noqa: PLC0415
        writer_lock.hold("usda_writer", "tools/derive_usda_tables.py (a writing run)")
        csv_proof.refuse_missing([SOURCE], a.bucket, os.path.dirname(STORE), a.missing_here_ok)
        fp = usda_csv_batch.fingerprint(STORE)       # under the lock: the parts this run renders
        if a.skip_existing:
            pref = f"{a.prefix}/{urllib.parse.quote(SOURCE + ':', safe='')}"
            existing.update(store.list_keys(pref))
            print(f"skip-existing: {len(existing):,} already in the store", flush=True)

    q: queue.Queue = queue.Queue(maxsize=2000)
    counts = {"put": 0, "skip": 0, "err": 0}
    lock = threading.Lock()
    STOP = object()

    def worker():
        while True:
            item = q.get()
            if item is STOP:
                q.task_done()
                return
            key, body = item
            try:
                # PLAIN at rest, as this tool always stored it (R1206: gzip changes what the worker serves)
                if not _derive._put_with_retry(store, key, body, plain=True):
                    raise RuntimeError(f"PUT failed (refused at once, or {_derive.PUT_TRIES} tries used up - see the line above)")
                with lock:
                    counts["put"] += 1
                    if counts["put"] % 5_000 == 0:
                        print(f"  put {counts['put']:,} (skip {counts['skip']:,})", flush=True)
            except Exception as e:                             # noqa: BLE001
                with lock:
                    counts["err"] += 1
                    if counts["err"] <= 5:
                        print(f"  PUT FAILED {key}: {str(e)[:90]}", flush=True)
            finally:
                q.task_done()

    threads = []
    if not a.dry_run:
        for _ in range(a.workers):
            t = threading.Thread(target=worker, daemon=True)
            t.start()
            threads.append(t)

    t0 = time.time()
    n_tables, n_rows_written, sids = 0, 0, []
    stats = {"dropped": 0}
    for sid, rows in iter_tables(con, files, stats):
        n_rows_written += len(rows)
        n_tables += 1
        sids.append(sid)
        key = csv_key(a.prefix, sid)
        if a.dry_run:
            if n_tables <= 3:
                print(f"  would PUT {key} ({len(rows):,} rows, {len(_rows_csv(rows)):,} B)")
        elif key in existing:
            with lock:
                counts["skip"] += 1
        else:
            q.put((key, _rows_csv(rows)))
        if a.limit and n_tables >= a.limit:
            break
    dropped = stats["dropped"]

    if not a.dry_run:
        for _ in threads:
            q.put(STOP)
        q.join()

    dt = time.time() - t0
    n_empty = count_empty(con, files)
    print(f"\ntables: {n_tables:,}   put {counts['put']:,}   skipped {counts['skip']:,}   "
          f"errors {counts['err']:,}   {dt:,.0f}s")
    # Percentage OF THE ROWS WRITTEN, which is the only denominator that means anything here.
    # The first version divided by (dropped + 1) and printed "99.9942%" for 17,299 collapsed
    # rows out of 53.5 million — a figure that would have read as "almost everything was a
    # duplicate" in a summary nobody would re-derive.
    pct = (100.0 * dropped / n_rows_written) if n_rows_written else 0.0
    # "put" COUNTS WHAT THE STORE NOW HOLDS, NOT UPLOADS (csvq plan F4): an object that already held these bytes is
    # not uploaded again and keeps its old LastModified. So the uploads are their own figure, and LastModified
    # proves nothing about this run.
    identical = _blob_mod.SKIPPED_IDENTICAL[0] - identical0
    print(f"of those {counts['put']:,}: uploaded {counts['put'] - identical:,}, already identical {identical:,}")
    print(f"rows written: {n_rows_written:,}")
    print(f"duplicate (row_id, obs_date) rows collapsed: {dropped:,} ({pct:.4f}% of rows "
          f"written) — the residual conflicts no column in the store can separate")
    print(f"tables with no usable row (every value or date NULL), so no CSV: {n_empty:,}")
    summary = os.path.join(ROOT, "logs", "usda_tables_summary.json")
    json.dump({"tables": n_tables, "rows_written": n_rows_written,
               "put": counts["put"], "already_identical": identical, "skipped": counts["skip"], "errors": counts["err"],
               "duplicates_collapsed": dropped, "duplicate_pct": round(pct, 4),
               "tables_with_no_usable_row": n_empty,
               "seconds": round(dt),
               # THE SCOPE OF THE RUN, RECORDED WHERE ITS READER CAN SEE IT (R843
               # addendum). A cataloguer that reads `refused` from a `--only` summary
               # reads "nothing was refused" when the truth is "this run looked at part
               # of the store". `store_files` is the denominator that makes that
               # visible without any tag at all.
               "scope": run_scope(a),
               "dry_run": bool(a.dry_run),
               # SHARDS, NOT TABLES, and the distinction is three orders of magnitude:
               # `files` here is 63 parquet PARTS, while `tables` counts distinct
               # (SOURCE_DESC, AGG_LEVEL_DESC, SHORT_DESC) groups -- ~72,046 of them.
               # Calling this `store_files` invited a `tables / store_files` ratio that
               # reads 114,358% on a full run and 48% on a 0.04% one. No table-grain
               # denominator exists without a full pass, so none is offered.
               "store_shards": n_store,
               "processed_tables": n_tables,
               }, open(summary, "w"), indent=1)
    print(f"summary -> {summary}")
    if counts["err"]:
        return 1
    # THE RECEIPT (updater/usda_csv_batch.py): only for a run that rendered and checked EVERY table at the served
    # prefix. --skip-existing leaves old bytes in place, --limit stops early, so neither is evidence.
    if run_scope(a) == "full" and not a.skip_existing and a.prefix == "series":
        if not n_tables:
            print("no table rendered from a store that holds parquet - no receipt")
            return 1
        if usda_csv_batch.fingerprint(STORE) != fp:
            print("the store's parts changed during this run - no receipt; run it again")
            return 1
        target = usda_csv_batch.written_target(store, a.bucket)
        usda_csv_batch.write_done(STORE, fp, target, sids)
        print("receipt -> " + usda_csv_batch.write_receipt(
            STORE, fp, target, tables=n_tables, rows_written=n_rows_written, already_identical=identical))
    return 0


if __name__ == "__main__":
    sys.exit(main())
