"""Series/observations census -> _aqueduct/stats.json (the /v1/stats source of truth).

The worker's /v1/stats REFUSES to serve compiled-in numbers (owner rule: counts
must never go stale in code) and reads this object from R2 instead. The previous
census (as_of 2026-07-02: 7,730,440,157 series / 79,782,631,887 obs / 309 sources)
was produced by throwaway scripts that were not retained; five weeks of serves
(noaa, bea, the UNCTAD giants) and 34 retirements later, this makes the census a
TOOL, not an artifact.

METHOD (as first built; the published "method" string is the authority - it now says which sources were
counted exactly and which by HyperLogLog, and after T0 which rule decided what is served):
  * observations       — exact parquet metadata row counts (pq.read_metadata,
                         no data read), every .parquet under data/clean_full and
                         data/clean_grouped, minus exclusions below.
  * individual_series  — per source, DuckDB approx_count_distinct(series_key)
                         (HyperLogLog, ~1%% error) across that source's uniform
                         files; summed over sources. Files WITHOUT a series_key
                         column are counted for obs but not series, and REPORTED.
  * sources_catalogued — live COUNT(DISTINCT source_id) from catalog.db.

EXCLUSIONS (each mirrors the serving layer, not an opinion):
  * wid.parquet monolith beside its 412 shards — superseded; the resolver and
    derive_csv_bulk both exclude it (R384's near-miss corruption); counting it
    would double its rows.
  * *__series.parquet sidecars, *checkpoint*/*ckpt* files — derived/bookkeeping.
  * the rows of a retired key form that are also stored under the public key (retired_copy; today
    imf_gfssoo_direct) — the same series a second time, which no catalogue id reaches.
  * a loader's working files (core/store_files.py): they hold series that are counted already.

Writes stats.json locally (logs/stats-<date>.json kept as history), uploads to
r2://econ-data/_aqueduct/stats.json, then verifies the LIVE endpoint flips its
as_of. Run time is dominated by the giant key scans; threads capped at 24 so
concurrent pulls keep breathing room.

SCOPE (settled 2026-08-23, superseding the R420 caveat below): this counts what a user can
actually DOWNLOAD - objects present on R2 that api/worker/src/util.ts will resolve. Local
disk is not the product (statcan has 175 GB here and 0 bytes on R2), and presence in the
bucket is not the product either (a gated source is gated and 404s). Where R2 and local differ the
R2 object wins and is read over s3://, because for cloud-run sources CI updates R2 and the
local mirror lags. The R2-resident blind spot described below is CLOSED; the note is kept
because the reasoning still explains why the number moved.

R420 — TWO LESSONS THIS TOOL'S FIRST RUN PUBLISHED THE HARD WAY:
  1. LOCAL DISK IS NOT THE COMPLETE STORE. The US census source's ~7.73B-series
     grouped store lives on R2 ONLY (local clean_full/census is a 2.4 GB tail),
     so a local-roots scan under-measures it by ~5 orders of magnitude. Until
     this tool reads the R2-resident stores too, its totals are NOT comparable
     to the 2026-07-02 census and MUST NOT be published.
     [RESOLVED 2026-08-23: the tool reads R2 directly, and the giant grouped census store
     this warned about no longer exists - the bucket holds 81 objects / 2.54 GB for census,
     essentially the same as local. The 7.73B figure it refers to is not reproducible from
     the current store and should not be requoted.]
  2. statcan's keys are store-true but hero-hostile: the 2021 census-profile
     tables carry ~32.85B one-observation coordinate cells (98100620.parquet:
     894M rows, ~1.3B distinct keys). Whether those count as "series" in the
     public number is the metric owner's call, not a scan default.
AFTER T0 (docs/ECON_SELF_HOSTING_PLAN.md; core/cutover.py): R2 is a frozen copy of the past, and the parquet
store is the LOCAL one under the live checkout. So served_keys() lists local files, nothing is read over
s3:// (the R2 credentials are not handed to DuckDB at all), and stats.json is published through
updater.blob.csv_store() - the self-hosted blob store /v1/stats reads, under its single-writer rule (the live
checkout and the writer lock, taken at the publish). WHAT COUNTS CHANGES AT T0 (see _keep_served_after_t0),
and the size of the change is not the point: R1226 estimated it at about +0.5% observations (statcan has
been on R2 since its 2026-09-05 restore - an earlier version of this note said it never was), far under
R420's 20% gate. So the RULE is marked in the object ("served_rule"), and a publish that would change the
rule the live object was counted under is refused until someone decides it and passes --force-publish.
PUBLISH GATE (mechanical, per R420): before uploading, fetch the CURRENTLY
published object; if individual_series or observations moves >20%, REFUSE
unless --force-publish. Running without --publish computes and writes history
only — publishing is an explicit act, never a side effect of measuring.
"""
from __future__ import annotations

import datetime as dt
import glob
import json
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

import duckdb                      # noqa: E402
import pyarrow.parquet as pq       # noqa: E402

from core.store_files import is_working_file  # noqa: E402


ROOTS = [os.path.join(ROOT, "data", "clean_full"),
         os.path.join(ROOT, "data", "clean_grouped")]
BUCKET = "econ-data"
EXACT_MAX_ROWS = 500_000_000      # above this, COUNT(DISTINCT) spills for hours...
EXACT_MAX_DISTINCT = 50_000_000   # ...unless the source is known to be NARROW (see below)


def _load_prior_series() -> dict:
    """Last run's per-source series counts, used only to predict cardinality."""
    import glob as _glob                                            # noqa: PLC0415
    files = sorted(_glob.glob(os.path.join(ROOT, "logs", "stats-*.json")))
    for p in reversed(files):
        try:
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
            if d.get("per_source_series"):
                return d["per_source_series"]
        except Exception:                                           # noqa: BLE001
            continue
    return {}


_PRIOR_SERIES: dict = {}
_REMOTE_CHUNK = 750   # objects per remote query; bounds concurrent connections to R2
_S3 = f"s3://{BUCKET}/"
KEY = "_aqueduct/stats.json"


def served_keys() -> dict[str, int]:
    """Every parquet object on R2 under the served roots -> its size.

    WHY THIS EXISTS (R449/R450). This tool measured LOCAL DISK and its output is what
    /v1/stats publishes to the public. Those are not the same store. On 2026-08-23 the
    local scan reported 36.9B series / 93.3B observations while statcan - 175.1 GB, 8,207
    files, 56.8B of those observations - had ZERO bytes uploaded, and cbs_nl and gus_dbw
    were 15% and 8% uploaded. A reader who believed the published figure and tried to
    download statcan would have found nothing there.

    "We computed it" and "a user can download it" are different claims, and only the
    second one belongs on a public page. The served surface is the bucket, so the bucket
    is what gets counted.

    AFTER T0 the served parquet store IS the local one (the bucket is frozen), so it lists
    the local files - with their sizes, which keep_served() then finds equal, so every
    source is read locally and nothing goes over s3://.
    """
    from core import cutover                                          # noqa: PLC0415
    if cutover.is_cut_over():
        out: dict[str, int] = {}
        for files in source_files().values():
            for f in files:
                key = _r2_key(f)
                if key:
                    out[key] = os.path.getsize(f)
        return out
    from updater.blob import R2Blob                                   # noqa: PLC0415
    r2 = R2Blob()
    out: dict[str, int] = {}
    pag = r2.client.get_paginator("list_objects_v2")
    for prefix in ("clean_full/", "clean_grouped/"):
        for page in pag.paginate(Bucket=r2.bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                if o["Key"].endswith(".parquet"):
                    out[o["Key"]] = o["Size"]
    return out


def resolvable_sources() -> set:
    """Source ids the WORKER will actually answer for, read from api/worker/src/util.ts.

    The second half of the same lesson as served_keys(). Being on R2 is necessary and not
    sufficient: a source can sit in the bucket and still be unreachable because the worker
    has no entry for it, which is exactly how a deliberately GATED source is held back.
    Gated sources are the clearest example: objects and observations on R2, a licence not cleared,
    removal from the catalogue, no util.ts entry, and a correct
    404 to any user who asks. Counting them in a public total would advertise data nobody can
    download.

    Measured 2026-08-23: some sources in the bucket are not resolvable. cbs_nl
    and gus_dbw are mid-backfill,
    edgar_13f/edgar_insider/cftc carry no series_key at all.

    The extraction is validated against known-served controls on every run rather than
    trusted: if eurostat, oecd, bls, bea and worldbank do not all appear, the parse has
    drifted and the number it would produce is worthless (R112 - a matcher that silently
    stops matching looks exactly like data that disappeared).
    """
    import re                                                       # noqa: PLC0415
    path = os.path.join(ROOT, "api", "worker", "src", "util.ts")
    with open(path, encoding="utf-8") as f:
        ids = set(re.findall(r'"([a-z0-9_]+)"', f.read()))
    controls = {"eurostat", "oecd", "bls", "bea", "worldbank"}
    missing = controls - ids
    if missing:
        raise SystemExit(
            f"FATAL: util.ts parse looks broken - known-served {sorted(missing)} absent "
            f"from {len(ids)} extracted ids. Refusing to report a served total built on it.")
    return ids


def _r2_key(path: str) -> str:
    """Local parquet path -> the object key the worker would resolve it from."""
    ap = os.path.abspath(path)
    for root in ROOTS:
        ar = os.path.abspath(root)
        if ap.startswith(ar + os.sep):
            return os.path.basename(ar) + "/" + os.path.relpath(ap, ar).replace(os.sep, "/")
    return ""


def keep_served(srcs: dict[str, list[str]]) -> tuple[dict[str, list[str]], dict[str, int]]:
    """Keep only what R2 serves, reading from R2 itself wherever it differs from local.

    ABSENT from R2 -> dropped. It is not downloadable, so it is not ours to count.

    PRESENT but a different size -> the R2 object wins and the whole source is read over
    s3://. Do NOT read the local copy and do NOT drop the file. For every cloud-run source
    CI updates R2 and the local mirror lags: sampled on 2026-08-23, R2 was newer in 8 of 8
    mismatches and local newer in none (ilostat 08-19 vs 08-07, ecb 08-23 vs 08-07,
    treasury 19:09 vs 08-03). Counting local would report stale data; dropping the file
    would discard 4,417 files that are served perfectly well and are FRESHER than the copy
    on this disk. DuckDB reads the objects directly from R2.

    Identical size -> read the local copy; the bytes are the same and local is faster.
    """
    from core import cutover                                          # noqa: PLC0415
    if cutover.is_cut_over():
        return _keep_served_after_t0(srcs)
    on_r2 = served_keys()
    resolvable = resolvable_sources()
    kept: dict[str, list[str]] = {}
    dropped: dict[str, int] = {}
    unresolvable: dict[str, int] = {}
    for src, files in srcs.items():
        if src not in resolvable:
            # In the bucket but the worker will not answer for it - gated, mid-backfill,
            # or retired. Not downloadable, so not counted.
            unresolvable[src] = len(files)
            continue
        keep, mismatched = [], False
        for f in files:
            key = _r2_key(f)
            if not key or key not in on_r2:
                dropped[src] = dropped.get(src, 0) + 1      # absent: not downloadable
                continue
            keep.append((f, key))
            try:
                if on_r2[key] != os.path.getsize(f):
                    mismatched = True
            except OSError:
                mismatched = True
        if not keep:
            continue
        # One filesystem per source: mixing local paths and s3:// in a single
        # read_parquet list is not worth relying on, and a source is small enough
        # to read whole.
        kept[src] = ([_S3 + k for _f, k in keep] if mismatched
                     else [f for f, _k in keep])
    # A source the worker WILL answer for, whose parquet is entirely absent from R2, is
    # still reachable through the per-series CSV surface (series/<id>.csv) - that is a
    # second serving surface this tool does not measure. statcan is the live case: its
    # parquet was deleted on 2026-08-18 as a cost decision and 213,916 gzipped CSVs are
    # served in its place. Counting the CSVs here would double-count every source that has
    # both, so they stay out - but staying silent about it reads as "not served", which is
    # how I came to tell Ahmed statcan was a gap and quote him money for it (R452).
    csv_only = sorted(sid for sid in resolvable
                      if sid not in kept and dropped.get(sid, 0) > 0)
    if csv_only:
        print("  served through the per-series CSV surface only, so NOT counted in these "
              "totals (their parquet is absent from R2): " + ", ".join(csv_only), flush=True)
    if unresolvable:
        worst = sorted(unresolvable.items(), key=lambda kv: -kv[1])[:8]
        print("  in the bucket but NOT resolvable by the worker (gated, mid-backfill or "
              "retired), so not counted: "
              + ", ".join(f"{k} {v:,}" for k, v in worst), flush=True)
    return kept, dropped


_CSV_COUNTS: dict[str, int] = {}                     # after T0: served CSVs per counted source
# the name of the rule _keep_served_after_t0 applies, published in stats.json; a change of name is a decision
SERVED_RULE_AFTER_T0 = "selfhost-csv-per-source-v1"


def _keep_served_after_t0(srcs: dict[str, list[str]]) -> tuple[dict[str, list[str]], dict[str, int]]:
    """keep_served() after T0. The worker serves no parquet: a user downloads a source's SERIES CSVs, which
    live in the self-hosted blob store. So a source counts when the worker resolves it AND the served store
    holds CSVs for it; one with none is not downloadable and is dropped.
    WHAT THIS DOES NOT DO (R1225): the judgement is per SOURCE, because which parquet file a CSV came from is
    not recorded (and a flow-grain CSV is a whole table, not one series). A source with even ONE served CSV
    counts every local parquet file it has - so this does NOT keep out local-only files inside a served
    source, which is where the 2026-08-26 census's 10,883 local-only files were (statcan, istat, cbs_nl and
    others, all with CSVs). The CSV count per source goes to the console and the history file, and the
    published method string says the rule. Whether this is the right public number is Ahmed's decision; the
    R420 gate refuses the first post-T0 publish until someone decides and passes --force-publish.
    Every file is read LOCALLY: nothing is sent to R2, whatever the sizes say (R1221 finding 2: a file
    rewritten mid-run sent DuckDB to s3:// with the write key)."""
    from updater import blob                                          # noqa: PLC0415
    from core.licence_targets import csv_prefix                       # noqa: PLC0415
    resolvable = resolvable_sources()
    store = blob.SelfhostBlob()
    kept: dict[str, list[str]] = {}
    dropped: dict[str, int] = {}
    unresolvable: dict[str, int] = {}
    for src, files in srcs.items():
        if src not in resolvable:
            unresolvable[src] = len(files)
            continue
        n_csv = store.count_keys(csv_prefix(src))
        if not n_csv:
            dropped[src] = len(files)                     # no CSV in the served store: not downloadable
            continue
        kept[src] = list(files)
        _CSV_COUNTS[src] = n_csv                          # into the history file: the evidence per source
        print(f"  {src}: {len(files):,} local parquet file(s), {n_csv:,} served CSV(s)", flush=True)
    if dropped:
        print("  NOT counted - the worker resolves them, but the served store holds no CSV for them: "
              + ", ".join(f"{k} ({v:,} files)" for k, v in sorted(dropped.items())), flush=True)
    if unresolvable:
        worst = sorted(unresolvable.items(), key=lambda kv: -kv[1])[:8]
        print("  in the local store but NOT resolvable by the worker (gated, mid-backfill or retired), so not "
              "counted: " + ", ".join(f"{k} {v:,}" for k, v in worst), flush=True)
    return kept, dropped


def source_files() -> dict[str, list[str]]:
    from econdl._resolve import without_replaced_file                 # noqa: PLC0415
    out: dict[str, list[str]] = {}
    for root in ROOTS:
        if not os.path.isdir(root):
            continue
        for entry in sorted(os.scandir(root), key=lambda e: e.name.lower()):
            if not entry.is_dir():
                continue
            files = []
            for dp, _dn, fns in os.walk(entry.path):
                for f in fns:
                    lf = f.lower()
                    if (not f.endswith(".parquet") or f.endswith("__series.parquet")
                            or "checkpoint" in lf or is_working_file(os.path.join(dp, f), entry.path)):
                        continue
                    files.append(os.path.join(dp, f))
            if entry.name == "wid":
                mono = os.path.join(entry.path, "wid.parquet")
                rest = [f for f in files if os.path.abspath(f) != os.path.abspath(mono)]
                if rest and len(rest) != len(files):
                    files = rest
            files = without_replaced_file(entry.name, files)
            if files:
                out.setdefault(entry.name, []).extend(files)
    return out


def _wire_r2(con) -> None:
    """Point DuckDB at the bucket so read_parquet can take s3:// keys. Refused after T0: it hands the R2 key to
    DuckDB, whose httpfs makes its own S3 calls outside r2_util's guard, and R2 is then a frozen copy that
    must not be counted as current (R1221 finding 2)."""
    from core import cutover                                          # noqa: PLC0415
    if cutover.is_cut_over():
        raise cutover.CutoverRefused("refused: after T0 the census reads the local store only - no R2 "
                                     "credentials go to DuckDB (R1221)")
    from updater.blob import R2Blob                                   # noqa: PLC0415
    r2 = R2Blob()
    creds = r2.client._request_signer._credentials
    ep = r2.client.meta.endpoint_url.split("//", 1)[-1]
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{ep}'")
    con.execute("SET s3_region='auto'")
    con.execute(f"SET s3_access_key_id='{creds.access_key}'")
    con.execute(f"SET s3_secret_access_key='{creds.secret_key}'")
    con.execute("SET s3_url_style='path'")
    # HTTP-level resilience, which is where the failure actually lives. Retrying the whole
    # QUERY (as _retry_remote does) cannot help when one object out of 17,322 refuses a
    # connection - the retry just re-runs all 17,322 and trips again, which is exactly what
    # happened twice on sec_edgar. DuckDB retries the individual request instead, so a single
    # refused HEAD costs one backoff rather than the entire source.
    con.execute("SET http_retries=8")
    con.execute("SET http_retry_backoff=4")
    con.execute("SET http_timeout=120")
    con.execute("SET http_keep_alive=true")


def _retry_remote(fn, what: str, tries: int = 4):
    """Run a remote DuckDB query, retrying transient R2 connection failures.

    One dropped TCP connection out of tens of thousands of range reads killed a run that
    had already measured 162 sources, including every giant (2026-08-23:
    "IO Error: Could not connect to server ... HTTP HEAD" on one sec_edgar object out of
    17,322). A network blip is not a measurement result, and a census that cannot survive
    one is a census that never finishes. R222: an identical call succeeding moments later
    means the first failure was transient, not a wall.
    """
    import time as _time                                            # noqa: PLC0415
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except Exception as e:                                      # noqa: BLE001
            msg = str(e)
            transient = ("Could not connect" in msg or "HTTP HEAD" in msg
                         or "timeout" in msg.lower() or "Connection" in msg
                         or "503" in msg or "500" in msg)
            if not transient or attempt == tries:
                raise
            back = 5 * attempt
            print(f"    transient on {what} (attempt {attempt}/{tries}): "
                  f"{msg.splitlines()[0][:110]} - retrying in {back}s", flush=True)
            _time.sleep(back)
    raise AssertionError("unreachable")


def _distinct_keys(con, files, src, obs=0):
    """(distinct series_key, method) - EXACT where it completes, HLL only as a fallback.

    This tool used approx_count_distinct everywhere and published "HyperLogLog estimate,
    ~1% error; conservative floor" on /v1/stats. Measured against exact COUNT(DISTINCT)
    over the same files on 2026-08-24, neither half held:

        whr      2,086 vs     1,749  +19.3%      faostat 16,515,284 vs 15,760,362  +4.8%
        wid  3,307,575 vs 2,858,393  +15.7%      insee   21,861,356 vs 21,266,215  +2.8%
        noaa 3,399,206 vs 3,138,159   +8.3%      usda    13,360,904 vs 15,538,000  -14.0%

    The error is far larger than 1% and runs in BOTH directions, so the figure was neither
    accurate nor a floor. Reproduced on one file to rule out file selection: over
    whr_fig21.parquet, COUNT(DISTINCT) gives 1,749 and approx_count_distinct gives 2,086.

    Exact is affordable: with a memory limit and a temp directory DuckDB spills instead of
    growing, and 29.4M distinct keys counted in 99s, 21.3M in 45s. Only the handful of
    billion-key giants need the estimate, and now the output SAYS which was used per source
    instead of labelling everything an estimate.
    """
    # SIZE GUARD. Exact is affordable up to a point and ruinous past it: eurostat holds
    # 8.6 BILLION rows, and COUNT(DISTINCT) over that builds a hash table of every distinct
    # key, spilling for hours and starving the derives sharing this machine. The fallback
    # below catches an exact count that FAILS; it cannot catch one that merely never
    # finishes. So the handful of giants take the estimate by choice, labelled as such,
    # and everything else - the great majority of sources - is counted exactly.
    # THE COST IS DISTINCT CARDINALITY, NOT ROWS. COUNT(DISTINCT) builds a hash table of
    # every distinct value: rows drive scan time, distinct values drive memory. Gating on
    # rows alone misclassified noaa - 550M rows but only 3.1M distinct keys, whose exact
    # count measured 99 SECONDS - so it took the estimate and kept a +261,047 error for no
    # reason. The previous run's per-source figure is the best cheap predictor of
    # cardinality available before counting, so a source known to be narrow is counted
    # exactly however many rows it has.
    prior = _PRIOR_SERIES.get(src)
    narrow = prior is not None and prior <= EXACT_MAX_DISTINCT
    if obs > EXACT_MAX_ROWS and not narrow:
        print(f"    {src}: {obs:,} rows exceeds the exact-count ceiling "
              f"({EXACT_MAX_ROWS:,}); using HyperLogLog", flush=True)
        n = _retry_remote(
            lambda: con.execute(
                "SELECT approx_count_distinct(series_key) FROM read_parquet(?, "
                "union_by_name=true)", [files]),
            f"{src} approx distinct").fetchone()[0]
        return n, "approx"
    try:
        n = _retry_remote(
            lambda: con.execute(
                "SELECT COUNT(DISTINCT series_key) FROM read_parquet(?, union_by_name=true)",
                [files]),
            f"{src} exact distinct").fetchone()[0]
        return n, "exact"
    except Exception as e:                                          # noqa: BLE001
        # Out of memory / spill exhausted on a giant. Say so rather than silently
        # downgrading: a number's provenance is part of the number.
        print(f"    {src}: exact distinct failed ({type(e).__name__}), "
              f"falling back to HyperLogLog", flush=True)
        n = _retry_remote(
            lambda: con.execute(
                "SELECT approx_count_distinct(series_key) FROM read_parquet(?, "
                "union_by_name=true)", [files]),
            f"{src} approx distinct").fetchone()[0]
        return n, "approx"


def _rows_and_key_batch(con, files: list[str]) -> tuple[int, list[str], int]:
    """(total rows, files carrying series_key, files without) for one source's file list.

    Local files are read one footer at a time through parquet metadata - no data read and
    no network, so per-file is already optimal.

    Remote files are counted in ONE query over the whole list. Per-file was the obvious
    first shape and it is unusably slow: two round trips per object means 34,644 queries
    for sec_edgar's 17,322 files, and the first attempt sat on cbs_nl for the better part
    of an hour without finishing a single source. DuckDB reads the same footers in
    parallel when handed the list, and union_by_name tolerates the schema drift that
    accumulates across a source's vintages.
    """
    if not files:
        return 0, [], 0
    if not files[0].startswith("s3://"):
        obs = 0
        keyed, unkeyed = [], 0
        for f in files:
            md = pq.read_metadata(f)
            obs += md.num_rows
            if "series_key" in md.schema.names:
                keyed.append(f)
            else:
                unkeyed += 1
        return obs, keyed, unkeyed
    # Probe a SPREAD SAMPLE, not every object and not just the first. Opening all of them
    # merely to learn column names is what overwhelmed the connection pool; trusting one
    # would silently zero a source whose schema drifts partway through its file list.
    # union_by_name over a handful returns the union of their columns, which is the
    # question being asked. (sec_edgar legitimately has no series_key at all - its columns
    # are metric/obs_date/value/vintage_date - and is counted for observations only, which
    # is the tool's documented behaviour for keyless files.)
    n = len(files)
    probe = sorted({0, n // 4, n // 2, (3 * n) // 4, n - 1})
    sample = [files[i] for i in probe]
    cols = [d[0] for d in _retry_remote(
        lambda: con.execute(
            "SELECT * FROM read_parquet(?, union_by_name=true) LIMIT 0", [sample]),
        "schema probe").description]
    # COUNT is summable, so chunk it. A single read_parquet over 17,322 remote objects opens
    # far more concurrent connections than R2 will hold, and the failure is a refused HEAD
    # rather than anything wrong with the data.
    obs = 0
    for i in range(0, len(files), _REMOTE_CHUNK):
        part = files[i:i + _REMOTE_CHUNK]
        obs += _retry_remote(
            lambda p=part: con.execute(
                "SELECT COUNT(*) FROM read_parquet(?, union_by_name=true)", [p]),
            f"row count [{i}:{i+len(part)}]").fetchone()[0]
    if "series_key" in cols:
        return obs, files, 0
    return obs, [], len(files)


def retired_copy(con, src: str, files: list) -> tuple:
    """(rows, distinct keys) of `src` that are a second copy under a retired key form; (0, 0) for other sources.

    imf_gfssoo_direct holds the October rows of 2026 two times: under the public keys, and under the wrong 7-slot
    keys that the fold left in the store (R1725). A copy is not one more series. Only a key whose public key is in
    the store too is a copy; a key without it is data that is held once, and it stays in the count."""
    from jobs import ingest_imf_direct as ing                        # noqa: PLC0415
    from updater import key_form                                     # noqa: PLC0415
    pins, retired = ing.key_forms(src)
    if not retired:
        return 0, 0
    n = dict(_retry_remote(
        lambda: con.execute("SELECT series_key, count(*) FROM read_parquet(?, union_by_name=true) "
                            "WHERE series_key IS NOT NULL GROUP BY 1", [files]), f"{src} retired keys").fetchall())
    _, copies = key_form.split_retired(list(n), pins, retired)
    twice = [k for k, p in copies.items() if p in n]
    return sum(n[k] for k in twice), len(twice)


def impossible_sources(obs_by_src: dict, ser_by_src: dict) -> list:
    """Sources reporting more distinct series than observations - arithmetically impossible.

    A series is a set of observations, so distinct keys can never exceed rows. When this fires the figure is
    not "surprising", it is WRONG, and the cause is upstream of any publish decision. Measured 2026-09-16:
    approx_count_distinct reported 1,307,042,927 distinct keys over 893,928,960 rows for one statcan cube.

    Deliberately NOT part of the R420 step-change gate. That gate asks whether the number MOVED and can be
    overridden with --force-publish; this asks whether the number is POSSIBLE, and nothing overrides it.

    KNOWN LIMIT, stated because it was measured: this works at SOURCE granularity and would NOT have caught the
    2026-09-16 run. There, statcan reported 32,854,575,488 series over 56,846,068,336 observations - series
    below obs, so it passes here - while the impossibility sat in individual FILES (98100620.parquet:
    893,928,960 rows against approx_count_distinct 1,307,042,927). The census never computes per-file distincts,
    so no source-level check can see that. `one_observation_sources` below is what surfaces that case.
    """
    out = []
    for src, ser in sorted(ser_by_src.items()):
        obs = obs_by_src.get(src, 0) or 0
        if ser and obs and ser > obs:
            out.append((src, obs, ser))
    return out


# A series with about one observation is a CELL, not a time series. This does not refuse anything - the module
# docstring above already records that the 2021 census-profile tables carry ~32.85B one-observation coordinate
# cells and that whether they count as "series" in the public number is the metric owner's call. The point is
# that the call should be made knowingly: measured 2026-09-16, statcan sat at 1.73 obs/series against 8.97 for
# the rest of the fleet, and nothing in the run said so.
ONE_OBS_RATIO = 2.0


def one_observation_sources(obs_by_src: dict, ser_by_src: dict, ratio: float = ONE_OBS_RATIO) -> list:
    """Sources averaging fewer than `ratio` observations per series, largest series count first.

    Returns (src, obs, series, obs_per_series). Sources with no series are skipped - that is a different
    condition, not a thin one.
    """
    out = []
    for src, ser in ser_by_src.items():
        obs = obs_by_src.get(src, 0) or 0
        if not ser or not obs:
            continue
        r = obs / ser
        if r < ratio:
            out.append((src, obs, ser, r))
    return sorted(out, key=lambda t: -t[2])


def _publish_store():
    """Where stats.json is published: R2 before T0, the self-hosted blob store after (csv_store decides). Opened
    BEFORE the counting, so a store that is missing fails in seconds, not after hours (R1221 finding 5)."""
    from updater import blob                                         # noqa: PLC0415
    return blob.csv_store(BUCKET)


def _own_the_store_waiting(max_wait_s: float = 1800.0, step_s: float = 30.0) -> None:
    """After T0 the publish needs the single-writer lock. The updater may hold it for a while; a refusal after
    hours of counting would throw the count away (R1221 advisory), so wait for it - bounded - as the swap does."""
    import time as _time                                             # noqa: PLC0415
    from core import cutover                                         # noqa: PLC0415
    from updater import blob                                         # noqa: PLC0415
    end = _time.monotonic() + max_wait_s
    while True:
        try:
            blob._refuse_or_own_store_write("series_census --publish")
            return
        except cutover.CutoverRefused as e:
            if "another process holds" not in str(e) or _time.monotonic() >= end:
                raise
            print(f"  the writer lock is held by another process; waiting {step_s:.0f}s", flush=True)
            _time.sleep(step_s)


def main() -> int:
    from core import cutover                                         # noqa: PLC0415
    selfhosted = cutover.is_cut_over()
    if selfhosted:
        # after T0 the store measured is THIS checkout's (ROOTS), and only the live checkout may publish: say
        # which, and refuse a publish before hours of counting rather than after (updater.blob's rule)
        print(f"measuring the local store under {', '.join(ROOTS)}", flush=True)
        if "--publish" in sys.argv:
            from updater.blob import refuse_unless_live_checkout     # noqa: PLC0415
            refuse_unless_live_checkout("series_census --publish")
    store = _publish_store() if "--publish" in sys.argv else None
    srcs = source_files()
    _local_n = sum(len(v) for v in srcs.values())
    if "--include-unserved" in sys.argv:
        print(f"{_local_n:,} parquet files across {len(srcs)} store sources "
              f"(--include-unserved: counting LOCAL disk, NOT publishable)", flush=True)
    else:
        srcs, dropped = keep_served(srcs)
        n_drop = sum(dropped.values())
        why = ("their source has no CSV in the served store" if selfhosted
               else "absent from R2 or a different size")
        print(f"{sum(len(v) for v in srcs.values()):,} SERVED parquet files across "
              f"{len(srcs)} sources "
              f"({n_drop:,} local file(s) skipped - {why})",
              flush=True)
        if dropped:
            worst = sorted(dropped.items(), key=lambda kv: -kv[1])[:8]
            print("  serving gap (computed locally, NOT downloadable): "
                  + ", ".join(f"{k} {v:,}" for k, v in worst), flush=True)

    con = duckdb.connect()
    global _PRIOR_SERIES
    _PRIOR_SERIES = _load_prior_series()
    con.execute("PRAGMA threads=24")
    # BOUND THE EXACT COUNT. COUNT(DISTINCT) over hundreds of millions of string keys
    # builds a hash table of every distinct value; unbounded across ~330 stores that is the
    # whole machine. tools/audit_store_vs_catalog.py learned this the hard way - "two hours
    # in it held 128 GB of RAM, had produced not one line of output, and was starving the
    # three jobs that actually mattered". With a limit and a temp directory DuckDB SPILLS
    # instead of growing, and a giant that still cannot finish falls back to HyperLogLog and
    # says so.
    con.execute("SET memory_limit='6GB'")
    con.execute(f"SET temp_directory='{tempfile.gettempdir()}'".replace("\\", "/"))
    # only when a source is read over s3:// (before T0, where R2 and local differ): after T0 nothing is, and
    # the R2 key is not handed to DuckDB at all (plan: httpfs makes its own S3 calls, outside r2_util's hook)
    if any(str(f).startswith(_S3) for files in srcs.values() for f in files):
        _wire_r2(con)
    obs_by_src: dict[str, int] = {}
    ser_by_src: dict[str, int] = {}
    method_by_src: dict[str, str] = {}
    no_key_files = 0
    for i, (src, files) in enumerate(sorted(srcs.items()), 1):
        obs, keyed, _unkeyed = _rows_and_key_batch(con, files)
        no_key_files += _unkeyed
        obs_by_src[src] = obs
        if keyed:
            ser_by_src[src], method_by_src[src] = _distinct_keys(con, keyed, src, obs)
            _twice_obs, _twice_ser = retired_copy(con, src, keyed)
            if _twice_ser:
                obs -= _twice_obs
                obs_by_src[src] = obs
                ser_by_src[src] -= _twice_ser
                print(f"    {src}: NOT counted, a copy under a retired key form: {_twice_obs:,} obs, "
                      f"{_twice_ser:,} keys", flush=True)
        else:
            ser_by_src[src] = 0
        print(f"  [{i}/{len(srcs)}] {src}: {obs:,} obs, "
              f"~{ser_by_src[src]:,} series", flush=True)

    from core import catalog_path                                    # noqa: PLC0415 - plan step 1
    cat = catalog_path.connect()                                     # read-only
    n_sources = cat.execute("SELECT COUNT(DISTINCT source_id) FROM series").fetchone()[0]
    cat.close()

    today = dt.date.today().isoformat()
    _n_exact = sum(1 for v in method_by_src.values() if v == "exact")
    _n_approx = sum(1 for v in method_by_src.values() if v == "approx")
    stats = {
        "individual_series": int(sum(ser_by_src.values())),
        "observations": int(sum(obs_by_src.values())),
        "sources_catalogued": n_sources,
        "as_of": today,
        "series_method_exact_sources": _n_exact,
        "series_method_approx_sources": _n_approx,
        # SAY WHICH METHOD PRODUCED THE NUMBER. The previous wording - "HyperLogLog
        # estimate, ~1% error; conservative floor" - was wrong in both halves: measured
        # against exact counts the error ran from -14.0% to +19.3%, in both directions, so
        # it was neither ~1% nor a floor. A published figure carries its published method,
        # and an accuracy claim nobody has tested is worse than no claim.
        "method": ("individual_series = sum over sources of globally distinct series keys "
                   f"on the served store. EXACT COUNT(DISTINCT) for {_n_exact} source(s); "
                   f"HyperLogLog for {_n_approx} source(s) too large to count exactly "
                   "within the memory limit (per-source method in "
                   "per_source_series_method). observations = exact parquet row counts. "
                   + ("The served store: sources the API resolves whose series CSVs the self-hosted "
                      "store holds, each counted over all of its local parquet (a source with any "
                      "served CSV counts whole). " if selfhosted else "") +
                   "Refresh by re-running the census (tools/series_census.py) and "
                   "re-uploading this object."),
    }
    if selfhosted:
        stats["served_rule"] = SERVED_RULE_AFTER_T0              # before T0 the object is as it always was
    print(f"\nTOTALS: {stats['individual_series']:,} series / "
          f"{stats['observations']:,} obs / {n_sources} catalogued sources "
          f"({no_key_files} files had no series_key column; "
          f"{_n_exact} source(s) counted EXACTLY, {_n_approx} estimated)", flush=True)

    os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)
    hist = os.path.join(ROOT, "logs", f"stats-{today}.json")
    detail = {**stats, "per_source_obs": obs_by_src, "per_source_series": ser_by_src,
              "per_source_series_method": method_by_src,
              **({"per_source_served_csvs": dict(_CSV_COUNTS)} if selfhosted else {})}
    with open(hist, "w", encoding="utf-8") as fh:
        json.dump(detail, fh, indent=1)
    print(f"history written: {hist}")

    # SAY IT ON EVERY RUN, not only when publishing. A measurement-only run is exactly where an impossible
    # figure gets read, quoted and carried into a decision, which is what happened on 2026-09-16.
    impossible = impossible_sources(obs_by_src, ser_by_src)
    if impossible:
        print("\nIMPOSSIBLE ARITHMETIC - these sources report more distinct series than observations:")
        for src, obs, ser in impossible:
            print(f"    {src}: {ser:,} series over {obs:,} obs  (+{(ser - obs) / obs:.1%})")
        print("A series is a set of observations, so this cannot be true. The totals above are NOT usable "
              "and must not be quoted or published until it is explained.\n")

    thin = one_observation_sources(obs_by_src, ser_by_src)
    if thin:
        share = sum(t[2] for t in thin) / max(1, sum(ser_by_src.values()))
        print(f"\nFOR REVIEW - {len(thin)} source(s) average fewer than {ONE_OBS_RATIO} observations per "
              f"series, contributing {share:.1%} of the series total:")
        for src, obs, ser, r in thin[:10]:
            print(f"    {src}: {ser:,} series over {obs:,} obs = {r:.2f} obs/series")
        print("A series with about one observation is a CELL, not a time series. Whether these belong in the "
              "public number is the metric owner's call - this only makes the call visible.\n")

    if "--publish" not in sys.argv:
        print("NOT PUBLISHED (measurement-only run; pass --publish to upload). "
              + ("Totals cover the SERVED store: sources the worker resolves whose CSVs the self-hosted store "
                 "holds, read from the local parquet store." if selfhosted else
                 "Totals cover the SERVED store: objects present on R2 that the worker will resolve."))
        return 1 if impossible else 0

    # IMPOSSIBILITY GATE, and --force-publish does NOT lift it. R420 below asks whether the number moved;
    # this asks whether it can be true. A figure that cannot be true is never publishable, however deliberate
    # the operator is being.
    if impossible:
        print(f"REFUSING to publish: {len(impossible)} source(s) report more distinct series than "
              f"observations. This is not a step change and --force-publish does not apply to it. "
              f"Fix the count, then re-run.")
        return 1

    # R420 publish gate: refuse a silent step-change against the live object. The object lives where /v1/stats
    # reads it: R2 before T0, the self-hosted blob store after (csv_store decides, from the cutover flag).
    from updater import blob                                 # noqa: PLC0415
    if selfhosted:
        _own_the_store_waiting()                             # the lock, before reading the object it compares with
    unreadable = None
    try:
        raw = store.get(KEY)
        cur = json.loads(raw) if raw else None
    except Exception as e:                                   # noqa: BLE001
        cur, unreadable = None, f"{type(e).__name__}: {str(e)[:120]}"
    if selfhosted and cur is None and "--force-publish" not in sys.argv:
        # AFTER T0 FAIL CLOSED (R1228): a live object that is absent or cannot be read skipped BOTH gates, and
        # the new served rule went public with no decision. (Before T0 this stays as it always was.)
        print(f"REFUSING to publish: the live {KEY} is "
              + (f"unreadable ({unreadable})" if unreadable else "absent from the self-hosted store")
              + " - the rule and step gates cannot compare with it. Decide, then re-run with --force-publish.")
        return 1
    # THE RULE GATE (R1226): the live object records which "served" rule it was counted under; a publish under
    # another rule is a change to the public number's DEFINITION - whatever its size - and is Ahmed's decision.
    if cur is not None and cur.get("served_rule") != stats.get("served_rule") and "--force-publish" not in sys.argv:
        print(f"REFUSING to publish: the live figure was counted under served_rule "
              f"{cur.get('served_rule')!r}, this run under {stats.get('served_rule')!r}. What counts in the "
              f"public number is a decision, not a side effect: decide it, then re-run with --force-publish.")
        return 1
    if cur and "--force-publish" not in sys.argv:
        for k in ("individual_series", "observations"):
            old_v, new_v = cur.get(k) or 0, stats[k]
            if old_v and abs(new_v - old_v) / old_v > 0.20:
                print(f"REFUSING to publish: {k} moves {old_v:,} -> {new_v:,} "
                      f"({(new_v - old_v) / old_v:+.0%}). Explain the delta, then "
                      f"re-run with --force-publish if it is real.")
                return 1
    # put_atomic stores a .json key plain, as application/json - the same object put_object wrote; after T0 it
    # is refused outside the live checkout and takes the writer lock (updater.blob, R1203)
    store.put_atomic(KEY, json.dumps(stats).encode("utf-8"))
    print(f"uploaded {KEY} to {'the self-hosted blob store' if isinstance(store, blob.SelfhostBlob) else 'r2://' + BUCKET}")

    import urllib.request
    req = urllib.request.Request(
        "https://econdl-api.elkassabgi.workers.dev/v1/stats",
        headers={"User-Agent": "census-verify"})
    live = json.loads(urllib.request.urlopen(req, timeout=60).read())
    ok = live.get("as_of") == today
    print(f"LIVE /v1/stats as_of = {live.get('as_of')} -> {'VERIFIED' if ok else 'STALE?'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
