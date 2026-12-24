"""Materialise istat at FLOW grain to R2 — one CSV per dataflow, giants split by a dimension.

WHY NOT PER SERIES. istat holds 398,619,720 observations across 43,564,079 series: 9.2
observations each. Hosting it per series means 43.5 million CSVs — four and a half times the
ENTIRE library's current 9,518,924 served series, for one source. Flow grain gives 1,226 units,
which is what ISTAT itself publishes and titles.

FLOW GRAIN ALONE IS NOT ENOUGH, and ROW COUNT is what says where — not series count. Measured:
110 flows exceed 500,000 rows, holding 178,762,007 rows between them, and 183_277 by itself is
52,957,388 rows. My first attempt split the ten flows with the most SERIES and missed most of
that: `111_263` is 7,332,532 rows, roughly half a gigabyte of CSV, and is nowhere near the top
ten by series.

So any flow over --max-rows is split, and its splitter is DISCOVERED per flow. istat keys are
colon-joined NAME=VALUE pairs,

    FREQ=A:ATECO_2007=68:ADDETTI=W0_9:FORMGIUR=1230:ITTER107=ITC48:CAR_ART=0:TIPO_DATO=AEN

so each dimension's cardinality is measured in that flow's own keys and the SMALLEST one that
still divides the flow below the bound wins — the coarsest split that works, giving fewer and
more meaningful units rather than maximal shredding. Where no single dimension suffices, a
hierarchical truncation of the widest is tried (ISTAT territory codes nest: IT > ITC > ITC1 >
ITC48, so a prefix is a real geography). A flow that neither can divide is REFUSED and named,
never quietly emitted as one enormous object.

DUPLICATE (series_key, obs_date) ROWS ARE COLLAPSED DETERMINISTICALLY AND COUNTED. Sorting puts
`value` last, so the survivor is the maximum rather than whichever row the sort happened to
leave last — the same non-determinism that would have shipped in the usda derive. The per-flow
count is printed and totalled, never silent.

    python tools/derive_istat_flows.py --dry-run --limit 5
    python tools/derive_istat_flows.py --bucket econ-data --skip-existing
"""
from __future__ import annotations

import argparse
import csv
import glob
import io
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.parse

import duckdb
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import crawl_out  # noqa: E402
from core import csv_proof  # noqa: E402
from core.store_files import is_working_file  # noqa: E402 - never a loader's working file


SOURCE = "istat"
STORE = os.path.join(ROOT, "data", "clean_full", SOURCE)
HEADER = ["series_id", "obs_date", "value"]

# THE SPLIT IS CHOSEN PER FLOW, AT RUN TIME, FROM ROW COUNT — not from a hardcoded list.
#
# My first version hardcoded the ten flows with the most SERIES. That was the wrong measure:
# a CSV's size follows its ROW count, and measuring rows showed 110 flows above 500,000 rows
# that the series-based list missed, holding 178,762,007 rows between them. `111_263` alone is
# 7,332,532 rows — roughly half a gigabyte of CSV — and it is not in the top ten by series.
#
# So: any flow over --max-rows is split, and its splitter is discovered by measuring each named
# dimension's cardinality in that flow's own keys. Preference goes to the SMALLEST cardinality
# that still divides the flow below the bound, so the split is as coarse as it can be while
# still working — fewer, more meaningful units rather than maximal shredding.
#
# If no single dimension divides it enough, a hierarchical TRUNCATION of the widest dimension is
# tried (ISTAT territory codes nest: IT > ITC > ITC1 > ITC48, so a prefix is a real geography).
# If that still fails the flow is REFUSED and named, never silently emitted as one huge object.
MAX_ROWS_DEFAULT = 500_000


def choose_split(con, path: str, n_rows: int, max_rows: int):
    """-> (dimension, truncate_chars, n_parts) or (None, 0, 1) when no split is needed.

    CARDINALITY IS NOT BALANCE, and assuming it is produced a split that did not split. A first
    version picked the smallest dimension with at least ceil(n_rows/max_rows) distinct values,
    which is only sufficient if the rows are spread evenly across them. They are not: flow
    101_1015 has a DESTINATION_WINEGRAPES dimension with 4 values, comfortably "enough", whose
    parts came out at 775,206 / 191 / 81 rows. The big part was still over the bound, so the
    flow was split into an unusable object plus three trivia.

    So each candidate is CHECKED: group by the candidate and take the largest part. The first
    candidate whose largest part fits is used. Candidates are tried from lowest cardinality up,
    so the accepted split is the coarsest one that actually works.
    """
    if n_rows <= max_rows:
        return None, 0, 1
    sample = con.execute(
        f"select series_key from read_parquet('{path}') limit 1").fetchone()
    if not sample:
        return None, 0, 1
    dims = [p.split("=", 1)[0] for p in sample[0].split(":") if "=" in p]
    card = {}
    for d in dims:
        try:
            card[d] = con.execute(
                f"select count(distinct regexp_extract(series_key, '{d}=([^:]*)', 1)) "
                f"from read_parquet('{path}')").fetchone()[0]
        except Exception:                            # noqa: BLE001
            continue

    def largest_part(expr):
        return con.execute(
            f"select max(n) from (select count(*) n from read_parquet('{path}') "
            f"where value is not null and obs_date is not null group by {expr})").fetchone()[0]

    # plain dimensions, coarsest first
    for c, d in sorted((c, d) for d, c in card.items() if 2 <= c <= 2000):
        try:
            if largest_part(f"regexp_extract(series_key, '{d}=([^:]*)', 1)") <= max_rows:
                return d, 0, c
        except Exception:                            # noqa: BLE001
            continue
    # hierarchical truncations of the widest dimension (ISTAT codes nest)
    if card:
        widest = max(card, key=card.get)
        for t in (3, 4, 5, 6):
            expr = f"substr(regexp_extract(series_key, '{widest}=([^:]*)', 1), 1, {t})"
            try:
                c = con.execute(f"select count(distinct {expr}) "
                                f"from read_parquet('{path}')").fetchone()[0]
                if 2 <= c <= 2000 and largest_part(expr) <= max_rows:
                    return widest, t, c
            except Exception:                        # noqa: BLE001
                continue

    # PAIRS. A flow of 52.9M rows needs >=106 balanced parts, and no single ISTAT dimension has
    # to be that wide -- 183_277 has none, which is why the first version of this refused it and
    # dropped 96.7M rows across three flows (R219). derive_census_tables solves the same problem
    # the same way: cross two dimensions and the part count multiplies while each part shrinks.
    # Ordered by the PRODUCT of cardinalities so the coarsest workable cross wins, and capped at
    # 20,000 parts because past that the objects are too small to be worth fetching one at a time.
    if len(card) >= 2:
        usable = sorted((c, d) for d, c in card.items() if c >= 2)
        pairs = sorted(
            ((c1 * c2, d1, d2) for i, (c1, d1) in enumerate(usable)
             for c2, d2 in usable[i + 1:] if 2 <= c1 * c2 <= 20_000))
        for prod, d1, d2 in pairs:
            e1 = f"regexp_extract(series_key, '{d1}=([^:]*)', 1)"
            e2 = f"regexp_extract(series_key, '{d2}=([^:]*)', 1)"
            expr = f"{e1} || '~' || {e2}"
            try:
                if largest_part(expr) > max_rows:
                    continue
                # '~' MUST BE ABSENT FROM BOTH VOCABULARIES OR THE LABEL IS AMBIGUOUS: the
                # resolver splits the part id on the first '~' to recover (v1, v2), so a value
                # containing one would silently resolve to the wrong slice. Checked, not assumed.
                if con.execute(f"select count(*) from read_parquet('{path}') "
                               f"where {e1} like '%~%' or {e2} like '%~%'").fetchone()[0]:
                    continue
                return f"{d1}+{d2}", 0, prod
            except Exception:                        # noqa: BLE001
                continue
    return "", 0, 0                                  # refused; the caller names it


def part_expr(dim: str, trunc: int) -> str:
    """SQL for the part label of a chosen split. ONE definition, imported by the catalogue and
    the resolver, because a split id whose expression is reimplemented elsewhere is a 404
    waiting for the first drifted character."""
    if "+" in dim:
        d1, d2 = dim.split("+", 1)
        return (f"regexp_extract(series_key, '{d1}=([^:]*)', 1) || '~' || "
                f"regexp_extract(series_key, '{d2}=([^:]*)', 1)")
    e = f"regexp_extract(series_key, '{dim}=([^:]*)', 1)"
    return f"substr({e}, 1, {trunc})" if trunc else e


def flow_id(stem: str, part: str | None = None) -> str:
    """`istat:<flow>` or `istat:<flow>#<dimension-value>` for a split giant.

    '#' separates the split because it cannot occur in an ISTAT flow id or dimension value, so
    an id round-trips unambiguously — unlike ':' or '|', which the keys already use.
    """
    return f"{SOURCE}:{stem}" + (f"#{part}" if part else "")


def csv_key(prefix: str, sid: str) -> str:
    return f"{prefix}/{urllib.parse.quote(sid, safe='')}.csv"


def _rows_csv(rows) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(HEADER)
    for sid, d, v in rows:
        w.writerow([sid, d, v])
    return buf.getvalue().encode("utf-8")


def merged_refused(summary_path: str, key: str, examined, refused, full_run: bool):
    """(list, scope) for the summary's `refused` field, merging a scoped run into the record.

    A `--only` run knows the truth for the stems it examined and NOTHING about the rest, so
    replacing the whole list throws away a previous full run's verdicts -- which is what the
    cataloguers print as their own remediation command, so the guard destroys its own evidence
    every time an operator follows it (R843 addendum).

    Returns `scope` = "full" when the merged list is still a statement about the whole store:
    either this run was full, or a previous full-scoped record existed and we updated only the
    stems this run looked at. Otherwise "partial" -- and a reader must then treat the list as
    UNKNOWN rather than as empty.

    Deliberately NOT keyed off the summary's `scope` field, because that one describes the CAP's
    provenance and the two have opposite risk asymmetries: an unknown cap must never be adopted
    (R833), while a merged refusal list from a previous full run is sound.

    Fails SAFE, never silently: if the old summary cannot be read or carries no scope, the merge
    is skipped and the scope returned is "partial", so a reader is told it does not know.
    """
    mine = [{key: st, "rows": nr} for st, nr in refused]
    if full_run:
        return mine, "full"
    try:
        old = json.load(open(summary_path, encoding="utf-8"))
        prev = old.get("refused")
        prev_scope = old.get("refused_scope") or ("full" if old.get("scope") == "full" else None)
        if not isinstance(prev, list) or prev_scope != "full":
            return mine, "partial"
        kept = [r for r in prev if isinstance(r, dict) and r.get(key) not in set(examined)]
        return kept + mine, "full"
    except (OSError, ValueError, TypeError, AttributeError):
        return mine, "partial"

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
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--memory-limit", default="10GB")
    ap.add_argument("--max-rows", type=int, default=MAX_ROWS_DEFAULT,
                    help="split any flow larger than this many rows")
    ap.add_argument("--only", default="",
                    help="comma-separated flow stems to derive; the split map is MERGED, not "
                         "replaced, so a targeted re-run cannot orphan the other flows' parts")
    csv_proof.add_missing_ok(ap)
    a = ap.parse_args()
    if not a.dry_run and not a.bucket:
        ap.error("--bucket is required unless --dry-run")
    if not a.dry_run and not crawl_out.may_send(SOURCE):
        ap.error(f"nothing of {SOURCE} is sent between its preparation ({crawl_out.closed_since(SOURCE)}) and the switch: the "
                 f"local store and the cloud store are proved with each other in that time (tools/crawl_waiting.py)")

    files = sorted(f.replace("\\", "/") for f in glob.glob(os.path.join(STORE, "*.parquet"))
                   if not f.endswith("__series.parquet") and not is_working_file(f, STORE))
    n_store = len(files)          # BEFORE --only filters it. NOTE --limit narrows nothing here: it breaks
                                 # the LOOP, which is why `processed` exists below
    n_done = 0                    # what the loop ACTUALLY processed; --limit breaks it
    _examined_stems = []          # and WHICH ones - the merge drops only these
    if a.only:
        want = {s.strip() for s in a.only.split(",") if s.strip()}
        files = [f for f in files
                 if os.path.splitext(os.path.basename(f))[0] in want]
        got = {os.path.splitext(os.path.basename(f))[0] for f in files}
        if got != want:
            # Fail fast rather than silently deriving a subset of what was named: a typo'd flow
            # would otherwise look like a clean run that just happened to emit less.
            raise SystemExit(f"--only names {len(want)} flow(s); {len(got)} exist under {STORE}. "
                             f"Missing: {', '.join(sorted(want - got))}")
    if not files:
        raise SystemExit(f"no parquet under {STORE} — refusing to report an empty derive")
    print(f"{len(files)} dataflow file(s); splitting any over {a.max_rows:,} rows",
          flush=True)

    spill = os.path.join(ROOT, "logs", "_duckspill", f"pid{os.getpid()}")
    os.makedirs(spill, exist_ok=True)

    existing = set()
    store = None
    if not a.dry_run:
        # THE CSV STORE (plan step 1): R2 before T0, the self-hosted blob store after it - never local files
        from updater import blob as _blob, derive as _derive              # noqa: PLC0415
        store = _blob.csv_store(a.bucket)
        csv_proof.refuse_missing([SOURCE], a.bucket, os.path.dirname(STORE), a.missing_here_ok,
                                 csv_proof.stems(want) if a.only else None)
        if a.skip_existing:
            pref = f"{a.prefix}/{urllib.parse.quote(SOURCE + ':', safe='')}"
            existing.update(store.list_keys(pref))
            print(f"skip-existing: {len(existing):,} already in the store", flush=True)

    q: queue.Queue = queue.Queue(maxsize=1000)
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
                # GZIP AT REST (Ahmed, 2026-08-18), through the SHARED helper rather
                # than a fourth private copy: it also carries the magic-byte check
                # that R560 was written about - 188 objects shipped double-gzipped
                # and served as text/csv because one uploader lacked it. This tool
                # was still writing plain CSV while statcan gzipped and 284 of 502
                # objects in this very prefix already carried ContentEncoding: gzip.
                # since plan step 1 through the CSV store: put_atomic runs that same helper
                # (series_csv_put_args) and adds the updater's 7 app-level tries
                if not _derive._put_with_retry(store, key, body):
                    raise RuntimeError(f"PUT failed (refused at once, or {_derive.PUT_TRIES} tries used up - see the line above)")
                with lock:
                    counts["put"] += 1
                    if counts["put"] % 200 == 0:
                        print(f"  put {counts['put']:,}", flush=True)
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
    n_units = 0
    dropped_total = 0
    refused = []
    # THE SPLIT CHOICE MUST BE RECORDED OR THE IDS CANNOT BE RESOLVED. The dimension is picked
    # at run time from this flow's own data, so nothing else can reconstruct it: without this
    # sidecar `istat:101_1015#ART` is an id whose meaning died with the process that wrote it.
    split_map: dict = {}
    for i, f in enumerate(sorted(files), 1):
        stem = os.path.splitext(os.path.basename(f))[0]
        # RECORDED HERE, AT THE TOP, because "examined" means "this run looked at it and
        # formed a verdict" - which includes REFUSED and SCAN FAILED. Recording it at the
        # BOTTOM put it after two `continue`s, so a refused stem was in `refused` and not
        # in `examined`; the merge then KEPT the previous entry for that stem and added
        # the new one, duplicating it and double-counting `refused_rows`.
        _examined_stems.append(stem)
        con = duckdb.connect()
        con.execute(f"SET memory_limit='{a.memory_limit}'")
        con.execute(f"SET temp_directory='{spill}'")
        con.execute("SET preserve_insertion_order=false")
        n_rows_flow = pq.ParquetFile(f).metadata.num_rows
        dim, trunc, n_parts = choose_split(con, f, n_rows_flow, a.max_rows)
        if dim:
            split_map[stem] = {"dim": dim, "trunc": trunc, "parts": n_parts,
                               "rows": n_rows_flow}
        if dim == "":
            refused.append((stem, n_rows_flow))
            print(f"  [{i}/{len(files)}] {stem}: REFUSED — {n_rows_flow:,} rows and no "
                  f"dimension divides it below {a.max_rows:,}; NOT emitted", flush=True)
            con.close()
            continue
        # `value` LAST in the ORDER BY so a collapsed duplicate is the MAXIMUM, deterministically.
        if dim:
            expr = part_expr(dim, trunc)
            sel = f"{expr} AS part, series_key, obs_date, value"
            order = "part, series_key, obs_date, value"
        else:
            sel = "'' AS part, series_key, obs_date, value"
            order = "series_key, obs_date, value"
        try:
            cur = con.execute(f"""
                SELECT {sel} FROM read_parquet('{f}')
                WHERE value IS NOT NULL AND obs_date IS NOT NULL
                ORDER BY {order}""")
        except Exception as e:                                 # noqa: BLE001
            print(f"  [{i}/{len(files)}] {stem}: SCAN FAILED {type(e).__name__} "
                  f"{str(e)[:70]}", flush=True)
            con.close()
            continue

        cur_part, rows, last, dropped = None, [], None, 0

        def flush(part):
            nonlocal n_units
            if not rows:
                return
            sid = flow_id(stem, part or None)
            n_units += 1
            if a.dry_run:
                if n_units <= 3:
                    print(f"  would PUT {csv_key(a.prefix, sid)} ({len(rows):,} rows)")
                return
            key = csv_key(a.prefix, sid)
            if key in existing:
                with lock:
                    counts["skip"] += 1
                return
            q.put((key, _rows_csv(rows)))

        while True:
            batch = cur.fetchmany(200_000)
            if not batch:
                break
            for part, k, d, v in batch:
                if part != cur_part:
                    flush(cur_part)
                    cur_part, rows, last = part, [], None
                if (k, d) == last:
                    dropped += 1
                    rows[-1] = (k, d.isoformat(), v)
                    continue
                last = (k, d)
                rows.append((k, d.isoformat(), v))
        flush(cur_part)
        con.close()
        dropped_total += dropped
        if i % 100 == 0 or i == len(files) or dim:
            print(f"  [{i}/{len(files)}] {stem}{' split by ' + dim if dim else ''}: "
                  f"{n_units:,} units so far, {dropped_total:,} dup rows collapsed, "
                  f"{time.time()-t0:,.0f}s", flush=True)
        # WHAT THIS RUN ACTUALLY LOOKED AT. `--limit` breaks this loop; it does NOT filter
        # `files`, so `considered` (len(files)) would report the whole store for a run that
        # stopped after five. Against `store_files` that renders as 100% coverage of a 0.2%
        # run -- a summary contradicting its own `scope` tag, with the wrong half readable.
        n_done = i
        if a.limit and i >= a.limit:
            break

    if not a.dry_run:
        for _ in threads:
            q.put(STOP)
        q.join()

    dt = time.time() - t0
    print(f"\nunits: {n_units:,}   put {counts['put']:,}   skipped {counts['skip']:,}   "
          f"errors {counts['err']:,}   {dt:,.0f}s")
    print(f"duplicate (series_key, obs_date) rows collapsed: {dropped_total:,}")
    if refused:
        print(f"REFUSED (too large, no usable splitter) — {len(refused)}:")
        for st, nr in refused:
            print(f"   {st:44s} {nr:>12,} rows")
    # Written next to the STORE, not into logs/, because it is part of the published layout:
    # the resolver needs it to turn `istat:<flow>#<part>` back into a predicate.
    smap = os.path.join(STORE, "_split_map.json")
    if a.dry_run:
        # A DRY RUN MUST NOT TOUCH THE STORE. Writing here would replace a complete map with one
        # describing whatever subset the rehearsal looked at -- a rehearsal that breaks the real
        # thing. (`--limit` alone still writes, which is what a resumable partial run needs.)
        print(f"(dry run: split map NOT written; this run chose {len(split_map)} split(s))")
    else:
        out_map = split_map
        if a.only:
            # MERGE. A targeted run sees only the named flows, so writing its map wholesale would
            # delete every other flow's split entry -- and a part id whose entry is gone is a
            # 404 the resolver cannot even explain. Entries for the named flows are dropped
            # first, so a flow that no longer needs splitting loses its stale entry too.
            try:
                out_map = json.load(open(smap, encoding="utf-8"))
            except (OSError, ValueError) as _e:
                # FAIL CLOSED ON A SCOPED RUN (R503). Starting from {} here writes a
                # map holding ONLY this run's stems, and every other split flow then
                # has no entry - the resolver raises "never split" for every part id
                # already catalogued. A transient read error must stop the run, not
                # silently narrow the map to what one --only run happened to touch.
                raise SystemExit(
                    f"REFUSING: --only was given but the existing split map at {smap} "
                    f"could not be read ({type(_e).__name__}: {_e}). Merging is "
                    f"impossible, and writing a fresh map would orphan every other "
                    f"split flow. Restore the map (a .20260907.bak sits beside it) "
                    f"and re-run.") from _e
            for stem in {os.path.splitext(os.path.basename(f))[0] for f in files}:
                out_map.pop(stem, None)
            out_map.update(split_map)
        with open(smap, "w", encoding="utf-8") as fh:
            json.dump(out_map, fh, indent=1, sort_keys=True)
        print(f"split map ({len(out_map):,} flow(s)"
              f"{f', {len(split_map)} from this run' if a.only else ''}) -> {smap}")

    # MERGE, DO NOT REPLACE, when this run looked at only part of the store. The
    # cataloguers print `--only <ids>` as their own fix; without this, following that
    # instruction erases every other stem's verdict (R843 addendum).
    # WHAT THE RUN PROCESSED, not what it globbed. `--only` filters `files`, but
    # `--limit` does NOT - it breaks the loop - so using `files` here would drop
    # every stem in the store from the previous record while having examined five.
    _examined = _examined_stems
    _ref_list, _ref_scope = merged_refused(
        os.path.join(ROOT, "logs", "istat_flows_summary.json"), "flow", _examined, refused,
        run_scope(a) == "full")
    summary = os.path.join(ROOT, "logs", "istat_flows_summary.json")
    # `refused` IS IN THE SUMMARY (R219). A run that emits nothing for a flow because no splitter
    # divides it is neither an error nor a skip, so a summary carrying only those two keys reads
    # as complete while whole flows are on the floor. Every terminal disposition gets a key, and
    # `considered` lets a consumer check that they add up.
    json.dump({"considered": len(files), "units": n_units, "put": counts["put"],
               "skipped": counts["skip"], "errors": counts["err"],
               "refused": _ref_list,
               "refused_scope": _ref_scope,
               # SUMS THE MERGED LIST, not just this run's - `refused` above is merged,
               # and two keys describing one set must not disagree (R219).
               "refused_rows": sum(r.get("rows", 0) for r in _ref_list),
               "duplicates_collapsed": dropped_total,
               "seconds": round(dt),
               # THE SCOPE OF THE RUN, RECORDED WHERE ITS READER CAN SEE IT (R843
               # addendum). A cataloguer that reads `refused` from a `--only` summary
               # reads "nothing was refused" when the truth is "this run looked at part
               # of the store". `store_files` is the denominator that makes that
               # visible without any tag at all.
               "scope": run_scope(a),
               "dry_run": bool(a.dry_run),
               "store_files": n_store,
               # THE LENGTH OF WHAT WAS EXAMINED, not the loop index:
               # trailing refusals never reached the index assignment.
               "processed": len(_examined_stems),
               "max_rows": int(a.max_rows)}, open(summary, "w"), indent=1)
    print(f"summary -> {summary}")
    return 1 if counts["err"] else 0


if __name__ == "__main__":
    sys.exit(main())
