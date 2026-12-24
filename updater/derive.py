"""Per-series CSV re-derive + publish — step 5 of the update contract (plan §1.1).

WHY this exists: any series whose parquet changed in a run MUST get a fresh CSV
in the same run (UPDATER_BUILD_PLAN.md §5 rule 7 — CSV/parquet coherence). The
byte contract lives in core/derive_csv.py::_series_csv_bytes (byte-identical to
the Worker's /v1/series/{id}.csv response); we IMPORT it — never duplicate the
projection — and core/derive_csv.py itself stays untouched (a long-running
backfill process is using it). This module adds only the update-run concerns:
key encoding, patient PUT retry, and a failure report the orchestrator feeds
into the csv_retry_queue state table instead of crashing the data publish.

CI usage note (plan §1.1 step 5): the derive stack reads LOCAL-ONLY assets and
neither default path exists on a GitHub runner, so both overrides below are
MANDATORY in CI. They are read *inside* econdl at call time — nothing here
touches them; just set the process env before calling derive_and_put:
  ECONDL_DATA    root of the parquet store (econdl/_resolve.py::default_data_root).
                 In CI: the runner scratch dir laid out like the store, holding
                 the just-merged step-3 parquet objects (bytes already in hand —
                 no extra download). Local default: <repo>/data/clean_full.
  ECONDL_CATALOG path to catalog.db (econdl/_catalog.py::default_db). In CI: the
                 copy pulled from R2 '_aqueduct/catalog.db' (~1.8 GB, O-9).
                 Local default: <repo>/data/catalog.db.

Self-check (local store only, zero R2 contact):
  python -m updater.derive --check [--series-id "abs:ANA_AGG:M1.GPM.20.AUS.Q"]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import os
import threading
import time
import urllib.parse

# Importing core.derive_csv also puts clients/python on sys.path (it does so at
# module import), which is what makes `from econdl import ...` work below.
from core.derive_csv import _series_csv_bytes
from econdl._resolve import _EMPTY_VALUES_NOT_IN_CSV, NoNumbers

from . import open_table

PREFIX = "series"
PUT_TRIES = 7


def r2_key(series_id: str) -> str:
    """R2 object key for one series CSV — encoding identical to core/derive_csv.py."""
    return f"{PREFIX}/{urllib.parse.quote(series_id, safe='')}.csv"


def _fence_exc():
    """The orchestrator's hard-fence exception (SIGALRM -> UnitTimeout). derive must let it through: its per-id
    `except Exception` blocks caught it, booked the id failed and carried on, so a fence around a derive never
    ended the phase (review R1246). Imported lazily - orchestrate imports this module lazily too."""
    try:
        from .orchestrate import UnitTimeout                              # noqa: PLC0415
        return UnitTimeout
    except Exception:                                                     # noqa: BLE001 - standalone use: no fence
        class _NoFence(Exception):
            pass
        return _NoFence


def _raise_if_fence_in_disguise(fence, e: BaseException) -> None:
    """Raise the fence when `e` is the orchestrator's alarm arriving in another form. DuckDB takes the signal and
    raises RuntimeError('Query interrupted') (review R1254 item 6, measured: 0.50 s), which `except fence` misses -
    the id was booked failed and the phase carried on. The orchestrator sets UNIT_TIMEOUT_FIRED before it raises;
    merge._unit_timeout_fired reads that flag and is the one predicate for "the alarm has fired"."""
    from . import merge                                                   # noqa: PLC0415
    if merge._unit_timeout_fired():
        raise fence(f"the orchestrator's fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e


def _wait_slice(futs, timeout: float):
    """concurrent.futures.wait for at most `timeout` s, with the orchestrator's alarm DEFERRED while inside it.
    wait() takes every future's condition lock in _AcquireFutures.__enter__; an alarm raised there leaves some held,
    the workers then block in set_result, and interpreter exit joins them - the process hung for ever (review R1254
    item 2, measured). Masking SIGALRM on the main thread did not help (review R1262): the kernel gives a
    process-wide signal to another thread and CPython still runs the handler on the main thread, inside wait().
    So the handler itself is told to wait: orchestrate._DEFER_ALARM makes it record the trip in _ALARM_PENDING
    instead of raising, and this function raises it as soon as wait() has returned - within one slice."""
    try:
        from . import orchestrate as _o                                   # noqa: PLC0415
    except Exception:                                                     # noqa: BLE001 - standalone use: no fence
        _o = None
    if _o is None or threading.current_thread() is not threading.main_thread():
        return concurrent.futures.wait(futs, timeout=timeout, return_when=concurrent.futures.FIRST_COMPLETED)
    _o._DEFER_ALARM = True
    try:
        result = concurrent.futures.wait(futs, timeout=timeout, return_when=concurrent.futures.FIRST_COMPLETED)
    finally:
        _o._DEFER_ALARM = False
    pending, _o._ALARM_PENDING = _o._ALARM_PENDING, None
    if pending is not None:
        raise pending                                                     # the fence, just outside wait()
    return result


def _put_with_retry(blob, key: str, body: bytes, plain: bool = False) -> bool:
    """PUT one object, patiently. True on success, False after PUT_TRIES failures.

    R2 can throw transient ServiceUnavailable/SlowDown throttles that outlast
    boto's built-in retries (killed the 2026-07-02 bulk run at 103k objects —
    see core/derive_csv.py). Same app-level backoff on top: 7 tries, exponential
    2**attempt seconds between them, then report failure — the caller records
    the series id (csv_retry_queue), never crashes the data publish.
    """
    from core.cutover import CutoverRefused                                # noqa: PLC0415
    fence = _fence_exc()
    for attempt in range(PUT_TRIES):
        try:
            # plain=True keeps a CSV uncompressed at rest (blob._refuse_plain_gzip); passed only when set
            blob.put_atomic(key, body, plain=True) if plain else blob.put_atomic(key, body)
            return True
        except fence:
            raise                                     # the orchestrator's fence ends the phase - never retried
        except (ValueError, CutoverRefused) as e:
            # a REFUSAL answers the same on every try: one try, reported as failed (R1222: 63 s per key)
            print(f"  CSV PUT REFUSED {key}: {type(e).__name__}: {str(e)[:100]}", flush=True)
            return False
        except Exception as e:
            if attempt == PUT_TRIES - 1:
                print(f"  CSV PUT FAILED after {PUT_TRIES} tries {key}: {str(e)[:100]}",
                      flush=True)
                return False
            wait = 2 ** attempt  # 1..64s
            print(f"  CSV PUT retry {attempt + 1}/{PUT_TRIES} in {wait}s ({str(e)[:70]})",
                  flush=True)
            time.sleep(wait)
    return False  # unreachable; keeps the contract explicit


FLOW_DERIVE_MAX_ROWS = 50_000_000
"""Row ceiling for a FLOW-grain id on the cloud runner (env AQUEDUCT_FLOW_DERIVE_MAX_ROWS).
A usable-download bound, not a memory bound: the flow path streams through DuckDB with a 3 GB
memory limit, so what this caps is the object a user is handed (NAMQ_10_GDP at 8.3M rows is a
584 MB CSV; hlth_cd_yro's 136,120,337 rows would be ~9 GB). Above it the id is NOT derived here:
it comes back as `deferred_large` and the orchestrator books it in state (csv_desktop_owed).
Per-flag, never fleet-wide: `_series_csv_bytes`' ceiling counts the STORE FILE's rows, and 20
live cloud sources keep a series-grain id inside a >5M-row file (design review 2026-09-07)."""
FLOW_INMEM_MAX_ROWS = 5_000_000
"""Ceiling for a flow-grain id that is NOT eligible for sorted streaming (dedup/stamp/native)
and would therefore take the in-memory path: 335 B/row measured, so 5M rows is ~1.7 GB."""
FLOW_DERIVE_WORKERS = 2
"""Thread cap for flow-grain derives (env AQUEDUCT_FLOW_DERIVE_WORKERS). The default 8 x a
3 GB DuckDB limit does not fit a 16 GB runner beside the orchestrator's own 2.5 GB."""


def _merge_served_sources() -> set:
    """Sources the registry declares `csv_merge_served: true` (ecb, review R1136). Read here, not
    passed by the caller, so BOTH callers - the changed-CSV phase and the csv retry drain - get it.
    Cached; a registry that cannot be read declares nothing."""
    cache = _merge_served_sources.__dict__.setdefault("_cache", None)
    if cache is None:
        fence = _fence_exc()
        try:
            from . import registry                                     # noqa: PLC0415
            cache = {e.get("source_id") for e in registry.load().get("sources", [])
                     if e.get("csv_merge_served") is True}
        except fence:
            # THE FENCE, landing inside the registry read (2026-09-28 merge train): it was swallowed here AND an
            # empty set was cached, which switched ecb's served-CSV merge off for the rest of the process. The
            # fence ends the phase and nothing is cached.
            raise
        except Exception as e:                                         # noqa: BLE001
            _raise_if_fence_in_disguise(fence, e)
            cache = set()
        _merge_served_sources._cache = cache
    return cache


def _merge_with_served(new: bytes, served: bytes):
    """-> (merged CSV bytes, served dates kept) or None when the two cannot be merged safely.

    WHY (review R1136). ecb's resolver serves the union of its whole store directory, and a
    served id lives in a primary file AND an ECB.DISS mirror. A runner holds only the files its
    pass wrote, so a derive there sees part of the union and would drop the dates (or serve the
    values) only the missing files carry. Store rows are only ever added or updated, never
    deleted, so the served CSV is a valid lower bound: NEW rows win on a shared date, and dates
    only the served CSV has are kept. Measured on 27 of 27 served ids over a mirror-only pass
    followed by a primary-only pass: byte-identical to a derive from all 8 holder files.
    Values are kept as their CSV text, never re-formatted. Refuses (None) on a header mismatch,
    a missing obs_date column, a date repeated inside one CSV, or any obs_date that is not exactly
    YYYY-MM-DD (R1142: '2026-09-21 00:00:00' beside '2026-09-21' would give one day two rows, and an
    unpadded date sorts out of order - and a served CSV now only grows, so drift would stay).

    THIS PATH NEVER REMOVES A SERVED DATE. A date ECB withdraws stays served until a FULL desktop
    derive rewrites the id from the whole store (core.derive_csv --only), which first needs the
    desktop ecb store synced from R2."""
    import csv as _csv                                                 # noqa: PLC0415
    import gzip as _gzip                                               # noqa: PLC0415
    import io as _io                                                   # noqa: PLC0415

    def _rows(b):
        if b[:2] == b"\x1f\x8b":
            b = _gzip.decompress(b)
        r = list(_csv.reader(_io.StringIO(b.decode("utf-8"))))
        return (r[0], r[1:]) if r else (None, [])

    h_new, r_new = _rows(new)
    h_old, r_old = _rows(served)
    if not h_new or h_new != h_old or "obs_date" not in h_new:
        return None
    i = h_new.index("obs_date")
    import re as _re                                                   # noqa: PLC0415
    iso = _re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
    by_date = {}
    for rows in (r_old, r_new):                  # new last: it wins on a shared date
        seen_here = set()
        for row in rows:
            if len(row) <= i or row[i] in seen_here or not iso.fullmatch(row[i]):
                return None
            seen_here.add(row[i])
            by_date[row[i]] = row
    kept = len({r[i] for r in r_old} - {r[i] for r in r_new})
    buf = _io.StringIO()
    w = _csv.writer(buf, lineterminator="\n")    # the contract writer (core/derive_csv.py)
    w.writerow(h_new)
    for d in sorted(by_date):                    # ISO dates: string order is date order
        w.writerow(by_date[d])
    return buf.getvalue().encode("utf-8"), kept


MAX_DECLARED_WORKERS = 64      # the registry validator's ceiling for `csv_derive_workers`
POOL_HEADROOM = 8              # connections above the worker count for a declared-width store


def _csv_span(body: bytes):
    """[first, last] obs_date of a CSV series_id,obs_date,value, or None without a row."""
    days = [line.rsplit(",", 2)[1] for line in body.decode("utf-8").splitlines()[1:] if line]
    return [min(days), max(days)] if days else None


def _put_store(blob, workers: int):
    """The store a DECLARED-width derive's threads write to: `blob` itself, or a sibling R2Blob.

    WHY A SIBLING. An R2Blob built without `pool` gets botocore's default of 10 connections
    (core/r2_util._boto3_client), and every thread shares the caller's one client, so concurrency
    above 10 only queues for a connection. Measured on the cloud runner: 17.0 PUT-heavy ids/s at
    8 workers (2.1 per worker), and bea's 64 threads on a 10-connection pool reached ~22/s. So a
    source that declares more workers (registry `csv_derive_workers`, fed_board 24) needs a client
    with workers + POOL_HEADROOM connections - core/derive_csv.py
    does the same with csv_store(pool=).

    THE SAME STORE, THE SAME GUARD (AR-458 r2 (d), R1204). The sibling is an R2Blob on the SAME
    bucket with the same write flag, so every CSV still goes to the store the caller chose. Its
    client comes from R2Blob.client -> core.r2_util.client(pool=), which installs the cutover
    guard (r2_util.guard_client): after T0 every operation of the sibling is refused, exactly as
    the caller's own client is. Built here, never by hand with boto3.

    Any other store (SelfhostBlob after T0 serialises its writes on one connection; LocalBlob; a
    test double) is returned unchanged: the width then changes nothing about the PUT."""
    from . import blob as _blob_mod                                     # noqa: PLC0415
    if type(blob) is not _blob_mod.R2Blob:
        return blob
    want = workers + POOL_HEADROOM
    if blob.pool and blob.pool >= want:
        return blob
    return _blob_mod.R2Blob(bucket=blob.bucket, pool=want, write=blob.write)


def derive_and_put(series_ids: list[str], blob, budget_min: float | None = None, *,
                   flow_grain: bool = False, flow_max_rows: int | None = None,
                   workers: int | None = None) -> dict:
    """Derive the contract CSV for each series id and PUT it via `blob`.

    blob: any updater/blob.py backend — only put_atomic(key, data: bytes) is used.
    Returns {'put': <count>, 'failed': [<series_id>, ...]} — 'failed' holds ids
    (derive errors AND exhausted PUTs) ready for the csv_retry_queue verbatim;
    reasons are printed loudly here, never swallowed (§5 rule 7). Per-series
    problems NEVER raise — a partial CSV publish must not undo a good parquet
    publish; the orchestrator marks the run 'partial' off the failed list.
    Duplicate ids are deduped (re-PUTs would be byte-identical no-ops anyway).

    flow_grain=True (registry `csv_grain: flow`: one catalogue id serves a whole store file)
    switches every id to the flow path: at most FLOW_DERIVE_WORKERS threads, the sorted
    streaming derive, and a row ceiling above which the id is returned in a THIRD outcome,
    `deferred_large` ({series_id: rows}) — not `failed`, not the retry queue, because a retry
    can never succeed on the runner and would re-fail every run (up to 20,000 a run).

    A source declaring `csv_merge_served: true` (ecb) has each new CSV MERGED with the served
    object before the PUT (see _merge_with_served); `served_dates_kept` ({series_id: n}) says how
    many served dates this machine's store files did not hold. A served object that cannot be
    read or merged is a FAILURE (queued for retry), never an unmerged upload.

    workers=N (registry `csv_derive_workers`, passed by the orchestrator ONLY for a source that
    declares it - fed_board 24) replaces the default of 8 for this call (an explicitly set
    AQUEDUCT_DERIVE_WORKERS still caps it), and an R2Blob store is widened to N + POOL_HEADROOM
    connections (_put_store). Not passed, the call is exactly what it was.
    """
    # CONCURRENCY. Each series is an independent derive plus one PUT, and the PUT is
    # almost entirely round-trip latency to R2 — so serial execution ran at about ONE
    # PER SECOND. Measured live on the yale_epi re-derive: 5,596 objects in ~90
    # minutes (~62/min), which put its remaining ~15,700 at ~253 further minutes
    # against a 300-minute job ceiling. That run would have been killed at the
    # ceiling with its state never pushed — hours spent for nothing, the exact
    # failure recorded in M-20260727-07. Threads suit this because the work is
    # I/O-bound, not CPU-bound.
    #
    # Each worker gets its OWN blob handle. boto3 clients are documented thread-safe
    # for most calls, but "most" is not a guarantee worth a corrupted upload, and a
    # per-thread handle costs nothing.
    # WHAT `put` ACTUALLY COUNTS, since 2026-09-02. `R2Blob.put_atomic` now compares the
    # gzipped body against the stored object's ETag and RETURNS WITHOUT UPLOADING when they
    # match, so `put` counts CSVs HANDLED, not bytes sent. A line reading "put 50,000 CSVs"
    # would name one thing and count another — the R628/R652 defect this project keeps
    # repeating — so the skipped share is measured here and reported beside it.
    #
    # Snapshot-and-diff rather than reading the counter directly: it is a module-level list
    # shared by every backend instance, and a second call in the same process would otherwise
    # inherit the first call's total.
    from . import blob as _blob_mod
    _skipped_at_entry = _blob_mod.SKIPPED_IDENTICAL[0]

    declared = workers is not None
    if declared:
        workers = max(1, min(int(workers), MAX_DECLARED_WORKERS))
        # An operator's explicit AQUEDUCT_DERIVE_WORKERS stays a CEILING (to serialise a run, or save
        # memory); unset, the registry's declared width applies.
        _env_w = os.environ.get("AQUEDUCT_DERIVE_WORKERS", "").strip()
        if _env_w:
            workers = max(1, min(workers, int(_env_w)))
    else:
        workers = int(os.environ.get("AQUEDUCT_DERIVE_WORKERS", "8") or 8)
    if flow_grain:
        workers = min(workers, int(os.environ.get("AQUEDUCT_FLOW_DERIVE_WORKERS", "")
                                   or FLOW_DERIVE_WORKERS))
    ids = list(dict.fromkeys(series_ids))        # dedupe, order preserved
    if workers <= 1 or len(ids) < 2:
        workers = 1
    if declared and workers > 1:
        blob = _put_store(blob, workers)
    if declared:
        # The configuration the PUT rate below is measured AT - the first fed_board pass after
        # csv_derive_workers landed books the rate as MEASURED from these lines (DESIGN_v2 §1b).
        print(f"  derive: {len(ids):,} id(s), {workers} worker(s) declared by the registry, store "
              f"connection pool {getattr(blob, 'pool', None) or 'default'}", flush=True)
    _t_start = time.monotonic()

    def _rate(n_handled: int) -> str:
        el = max(time.monotonic() - _t_start, 1e-9)
        return f"{n_handled / el:.1f} ids/s over {el:.0f} s"

    def _rate_and_current(n_handled: int) -> str:
        """'R ids/s over S s, K already current (P%)': the PUT rate AND the share that was only a HEAD.
        A HEAD-heavy pass overstates the PUT-heavy rate (AR-458 round 1, D1), so the two are always
        printed together (the final line carries the share in its own clause)."""
        sk = _blob_mod.SKIPPED_IDENTICAL[0] - _skipped_at_entry
        share = f"{100.0 * sk / n_handled:.1f}%" if n_handled else "n/a"
        return f"{_rate(n_handled)}, {sk:,} already current ({share})"

    def _blob():
        # EVERY THREAD WRITES THE STORE IT WAS GIVEN. This used to build a per-thread store with
        # blob.from_env(), whose default is LocalBlob: with more than one worker and AQUEDUCT_BACKEND
        # unset, the CSVs went to RELATIVE local paths (series/<id>.csv under the current directory)
        # instead of the store the caller chose - the R1200 class, found by a test that left
        # series/zz%3A*.csv in the checkout (R1204). After T0 the caller's store comes from the cutover
        # flag, the variable may be unset, and the served CSVs would have gone to local files. Sharing
        # is safe: R2Blob builds its one boto3 client under a lock (botocore clients are thread-safe),
        # and SelfhostBlob serialises its writes on one connection behind a lock.
        return blob

    # WALL-CLOCK BOUND. Until now this ran to completion however long that took, and this
    # module's own docstring records the cost: the yale_epi re-derive was heading for ~253
    # further minutes against a 300-minute job ceiling — "would have been killed at the
    # ceiling with its state never pushed — hours spent for nothing". The concurrency change
    # made that case survivable and left the ceiling itself unguarded.
    #
    # A budget makes the failure GRADUAL rather than total: ids not reached come back in
    # `failed`, which the caller already feeds verbatim into csv_retry_queue, so they are
    # retried next run instead of lost — and the run keeps its state push. This matters most
    # for the sources that would trip it: usda alone has 69,704 catalogued series and a full
    # re-derive of its monthly vintage is a multi-hour job (task #57).
    #
    # 45 min matches the orchestrator's per-source cap, so a derive cannot outlive the source
    # slot that owns it. AQUEDUCT_DERIVE_BUDGET_MIN=0 disables it for a deliberate backfill.
    # The `budget_min` PARAMETER (run 31466202723's fix) lets the orchestrator cap this call
    # by the RUN ceiling's remaining time — each phase was individually bounded (240 start
    # gate + 2x45 unit SIGALRMs + 45 derive) but their SUM exceeded every step timeout, so
    # three consecutive daily runs were step-killed mid-flight while working as designed.
    if budget_min is None:
        budget_min = float(os.environ.get("AQUEDUCT_DERIVE_BUDGET_MIN", "45") or 45)
    deadline = (time.monotonic() + budget_min * 60.0) if budget_min > 0 else None

    put = 0
    failed: list[str] = []
    # Per-id failure reasons. The queue used to store one SUMMARY string for every id
    # ("csv_derive failed 22/22 series [...]"), so when cso's 22 census series sat
    # queued for 10 days the actual exception was gone and diagnosis required a live
    # reproduction. The reason each id failed is known right here — keep it.
    failed_reasons: dict[str, str] = {}
    deferred = 0
    # WHICH ids were deferred, not merely how many. The caller must queue them for retry
    # (unfinished work) while NOT counting them as failures (budget, not breakage), and it
    # cannot tell the two apart from a count. insee_bdm reported "csv_derive failed
    # 43354/77501" on exactly that conflation and was demoted to `partial` every run for
    # work the budget never reached. Ledger R372.
    deferred_ids: list[str] = []
    # THIRD OUTCOME (flow grain only): too large for the cloud path. {series_id: store rows}.
    large: dict[str, int] = {}
    # FOURTH OUTCOME: every stored value of the id is empty (econdl._resolve.NoNumbers). No CSV is written, a retry
    # cannot help, and it is no failure. {series_id: {"word", "periods"}}; the caller books it (csv_no_numbers).
    no_numbers: dict[str, dict] = {}
    # {series_id: [first, last date]} of the PUT CSVs of these sources: the catalogue dates when a number comes back.
    csv_spans: dict[str, list] = {}
    kept: dict[str, int] = {}            # csv_merge_served: {series_id: served dates kept}
    flow_cap = int(flow_max_rows if flow_max_rows is not None
                   else (os.environ.get("AQUEDUCT_FLOW_DERIVE_MAX_ROWS", "")
                         or FLOW_DERIVE_MAX_ROWS))
    lock = threading.Lock()

    def _store_rows(sid) -> int:
        """Rows of the store file(s) behind this id — a parquet FOOTER read, no data."""
        from econdl import _resolve                                    # noqa: PLC0415
        import pyarrow.parquet as _pq                                  # noqa: PLC0415
        from core.derive_csv import resolved_paths                     # noqa: PLC0415
        return sum(_pq.read_metadata(p).num_rows
                   for p in resolved_paths(_resolve.resolve(sid)))

    fence = _fence_exc()
    from core import coverage_dates                                    # noqa: PLC0415
    _dates_on = coverage_dates.keeping()                               # after T0 only; raises when they would be lost

    def _publish(sid, body) -> bool:
        """PUT the CSV, then remember its first and last date for the catalogue row (core/coverage_dates.py)."""
        ok = _put_with_retry(_blob(), r2_key(sid), body)
        if ok and _dates_on:
            coverage_dates.note(sid, body)
        return ok

    def _one_flow(sid):
        # FLOW PATH: ceiling first (a footer read), then the SORTED STREAMING derive —
        # DuckDB does the read/sort/write with a 3 GB memory limit and spills to disk, and
        # its output is byte-identical to the in-memory path (core/derive_csv.py verified
        # it on three cbs_nl files). The temp object is already gzipped with mtime=0;
        # R2Blob.put_atomic keeps an already-gzipped body as-is (series_csv_put_args).
        import tempfile                                                # noqa: PLC0415
        from core.derive_csv import _series_csv_to_file_sorted as _stream  # noqa: PLC0415
        try:
            n = _store_rows(sid)
        except fence:
            raise
        except Exception as e:                                         # noqa: BLE001
            _raise_if_fence_in_disguise(fence, e)
            return sid, "fail", f"{type(e).__name__}: {str(e)[:90]}", None
        if n > flow_cap:
            return sid, "large", f"{n:,} store rows > flow ceiling {flow_cap:,}", n
        fd, tmp = tempfile.mkstemp(suffix=".csv.gz", prefix="derive_flow_")
        os.close(fd)
        try:
            try:
                _stream(sid, tmp)
                with open(tmp, "rb") as fh:
                    body = fh.read()
            except ValueError:
                # Not eligible for sorted streaming (dedup/stamp/native resolution): the
                # in-memory path, but only inside the ceiling it was measured against.
                if n > FLOW_INMEM_MAX_ROWS:
                    return (sid, "large", f"{n:,} store rows > in-memory ceiling "
                                          f"{FLOW_INMEM_MAX_ROWS:,} and not stream-eligible", n)
                body = _series_csv_bytes(sid)
        except fence:
            raise
        except Exception as e:                                         # noqa: BLE001
            _raise_if_fence_in_disguise(fence, e)             # DuckDB: RuntimeError('Query interrupted')
            return sid, "fail", f"{type(e).__name__}: {str(e)[:90]}", n
        finally:
            try:
                os.remove(tmp)
            except OSError:
                pass
        return ((sid, "ok", None, n) if _publish(sid, body)
                else (sid, "fail", "PUT exhausted", n))

    merge_sources = _merge_served_sources()
    opened = open_table.OpenTables()

    def _one(sid):
        if flow_grain:
            return _one_flow(sid)
        try:
            body = (_series_csv_bytes(sid, opened.rows) if str(sid).split(":", 1)[0] in open_table.SOURCES
                    else _series_csv_bytes(sid))
        except fence:
            raise
        except NoNumbers as e:
            return sid, "no_numbers", str(e), {"word": e.word, "periods": e.periods}
        except Exception as e:  # store-coverage gap or resolver error — loud, queued
            _raise_if_fence_in_disguise(fence, e)
            return sid, "fail", f"{type(e).__name__}: {str(e)[:90]}", None
        if str(sid).split(":", 1)[0] in _EMPTY_VALUES_NOT_IN_CSV:
            span = _csv_span(body)
            if span:
                with lock:
                    csv_spans[str(sid)] = span
        if str(sid).split(":", 1)[0] in merge_sources:
            try:
                served = _blob().get(r2_key(sid))
            except fence:
                raise                                  # the fence ends the phase (#90); a hung fetch is its case
            except Exception as e:                                     # noqa: BLE001
                _raise_if_fence_in_disguise(fence, e)
                return sid, "fail", f"served CSV unreadable for the merge ({type(e).__name__})", None
            if served is not None:
                try:
                    merged = _merge_with_served(body, served)
                except fence:
                    raise
                except Exception as e:                                 # noqa: BLE001
                    # A truncated gzip (EOFError) or a non-UTF-8 byte fails THIS id, never the call (R1142).
                    # Only the orchestrator's fence ends the call (#90, review R1271).
                    _raise_if_fence_in_disguise(fence, e)
                    return sid, "fail", f"served CSV unreadable for the merge ({type(e).__name__})", None
                if merged is None:
                    return sid, "fail", "served CSV cannot be merged (header or dates differ)", None
                body, n_kept = merged
                if n_kept:
                    with lock:
                        kept[sid] = n_kept
        return ((sid, "ok", None, None) if _publish(sid, body)
                else (sid, "fail", "PUT exhausted", None))

    put_ids: list[str] = []          # WHICH ids were PUT: a fence trip must never book one of these as not derived

    def _record(sid, status, why, rows=None):
        nonlocal put
        with lock:
            if status == "ok":
                put += 1
                put_ids.append(sid)
                if _dates_on:
                    coverage_dates.book(coverage_dates.BOOK_EVERY)   # a killed pass keeps them
                if put % 500 == 0:
                    print(f"  derived+put {put:,} CSVs (failed {len(failed):,})...",
                          flush=True)
            elif status == "large":
                # NOT a failure and NOT queued for retry: the caller books it as a debt owed
                # to the desktop derive (csv_desktop_owed), where health surfaces it.
                large[sid] = int(rows or 0)
                print(f"  CSV derive DEFERRED TO DESKTOP {sid}: {why}", flush=True)
            elif status == "no_numbers":
                no_numbers[sid] = dict(rows)
                print(f"  NO CSV WRITTEN {why}", flush=True)
            else:
                failed.append(sid)
                failed_reasons[sid] = str(why)
                print(f"  CSV derive FAILED {sid}: {why}", flush=True)

    def _spent() -> bool:
        return deadline is not None and time.monotonic() >= deadline

    # HEARTBEAT (2026-08-18): run 32054925848's abs csv-phase sat SILENT for 115
    # minutes — no checkpoint (every 500 puts), no failure line — until the
    # 285-min step kill took the whole run. put/fail prints only fire when an id
    # COMPLETES; ids stuck resolving print nothing. A time-based pulse makes a
    # wedged phase visible in the log it is wedging.
    _hb_stop = threading.Event()

    def _heartbeat():
        while not _hb_stop.wait(120):
            with lock:
                print(f"  [derive heartbeat] put {put:,}, failed {len(failed):,}, "
                      f"budget {'spent' if _spent() else 'ok'}; {_rate_and_current(put)}", flush=True)

    _hb = threading.Thread(target=_heartbeat, daemon=True)
    _hb.start()

    # THE FENCE (review R1246). The orchestrator arms a SIGALRM that raises UnitTimeout in the MAIN thread. For it
    # to end this phase, three things must hold, and each failed before:
    #   * no `except Exception` here swallows it (see `fence` above and _put_with_retry);
    #   * the main thread is never parked in one long wait - a blocking wait only returns when a worker finishes
    #     (Windows cannot interrupt it at all: a 1 s alarm surfaced at 12 s behind one wedged PUT), so every wait
    #     below is a 1-second slice the handler can run between;
    #   * on a trip the pool is shut down WITHOUT waiting and with its queue cancelled - the `with` exit used to
    #     wait for every running worker AND run the queued ids.
    # A worker already inside a PUT is not killed (threads cannot be); it finishes in the background, never booked
    # as derived here, and the PROCESS CANNOT EXIT before it returns (interpreter exit joins pool threads), so a
    # truly wedged PUT moves the wait to the end of the run (review R1254 item 3). What WAS done rides on
    # the exception as `derive_partial`, so the caller keeps derived ids out of its retry queue.
    ex = None
    try:
        if workers == 1:
            for i, sid in enumerate(ids):
                if _spent():
                    deferred_ids = list(ids[i:])
                    deferred = len(deferred_ids)
                    failed.extend(deferred_ids)
                    break
                _record(*_one(sid))
        else:
            # submit/as_completed rather than ex.map: map has no way to stop feeding work, so a
            # spent budget could not take effect until the whole iterable had been consumed.
            ex = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
            futs = {}

            def _drain(until_below: int):
                while len(futs) > until_below:
                    done, _ = _wait_slice(futs, 1.0)       # alarm deferred inside wait (R1262)
                    for f in done:
                        _record(*f.result())
                        futs.pop(f, None)
            it = iter(ids)
            for sid in it:
                if _spent():
                    rest = [sid] + list(it)
                    deferred_ids = list(rest)
                    deferred = len(rest)
                    failed.extend(rest)
                    break
                futs[ex.submit(_one, sid)] = sid
                # Keep the queue shallow so the budget is checked often instead of after
                # every id has already been handed to the pool.
                _drain(workers * 4 - 1)
            _drain(0)
            ex.shutdown(wait=True)
            ex = None
    except fence as trip:
        if ex is not None:
            ex.shutdown(wait=False, cancel_futures=True)
        with lock:
            trip.derive_partial = {"put_ids": list(put_ids), "failed": list(failed),
                                   "failed_reasons": dict(failed_reasons), "deferred_large": dict(large),
                                   "no_numbers": dict(no_numbers), "csv_spans": dict(csv_spans)}
        if _dates_on:
            try:
                coverage_dates.book()
            except fence:
                pass                                   # still in memory: the flush after the unit books them
        print(f"  derive stopped by the orchestrator's fence: {len(put_ids):,} of {len(ids):,} id(s) PUT before it; "
              f"the rest are NOT derived (running PUTs finish in the background, unbooked)", flush=True)
        raise
    finally:
        _hb_stop.set()                # the heartbeat must not outlive the phase (R1246 finding 4)

    if _dates_on:
        coverage_dates.book()          # before the caller clears a retry row of what was PUT

    if deferred:
        # Disclosed, never silent: a capped derive that said nothing would read as full
        # coverage, and the caller's `partial` would have no explanation attached to it.
        print(f"  derive budget of {budget_min:.0f} min spent — {deferred:,} id(s) deferred "
              f"to csv_retry_queue (put {put:,}, failed {len(failed) - deferred:,})",
              flush=True)
    for _d in deferred_ids:
        failed_reasons.setdefault(_d, "derive budget spent — deferred, not failed")

    # SAY WHAT THE GUARD SAVED, and say it even when it saved nothing — a line that appears
    # only on a non-zero count cannot distinguish "no redundant uploads" from "the guard is
    # not running", and those need different responses. The share is the number that decides
    # whether the guard is worth its HeadObject per upload.
    skipped = _blob_mod.SKIPPED_IDENTICAL[0] - _skipped_at_entry
    if put:
        print(f"  of {put:,} CSVs handled, {skipped:,} were ALREADY CURRENT and were not "
              f"re-uploaded ({100.0 * skipped / put:.1f}%); {_rate(put)} with {workers} "
              f"worker(s)", flush=True)

    if kept:
        print(f"  {sum(kept.values()):,} served date(s) in {len(kept):,} id(s) KEPT by the served-CSV "
              f"merge - this machine's store files do not hold them (e.g. {sorted(kept)[:3]})",
              flush=True)
    if large:
        print(f"  {len(large):,} flow-grain id(s) DEFERRED TO THE DESKTOP derive (over the "
              f"{flow_cap:,}-row ceiling) — booked as csv_desktop_owed by the caller, not "
              f"queued for retry", flush=True)
    return {"put": put, "put_ids": put_ids, "failed": failed, "deferred": deferred,
            "deferred_ids": deferred_ids, "failed_reasons": failed_reasons,
            "skipped_identical": skipped, "deferred_large": large, "served_dates_kept": kept,
            "no_numbers": no_numbers, "csv_spans": csv_spans}


def _check(series_id: str | None) -> int:
    """Derive ONE series from the local store — no blob, no R2, pure smoke test.

    Without --series-id, tries the first few catalog ids in catalog order and
    passes on the first that derives (a single store-coverage gap must not fail
    the smoke test, but every miss is printed). Exit 0 = derive stack works.
    """
    if series_id:
        candidates = [series_id]
    else:
        from econdl import _catalog  # on sys.path via the core.derive_csv import
        conn = _catalog.connect()
        try:
            candidates = [r["series_id"] for r in conn.execute(
                "SELECT series_id FROM series ORDER BY source_id, series_id LIMIT 5")]
        finally:
            conn.close()
        if not candidates:
            print("CHECK FAILED: catalog has no series rows")
            return 1
    for sid in candidates:
        try:
            body = _series_csv_bytes(sid)
        except Exception as e:
            print(f"  check candidate unresolvable {sid}: {str(e)[:100]}")
            continue
        first_line = body.split(b"\n", 1)[0].decode("utf-8", "replace")
        print(f"CHECK OK: {sid} -> {len(body):,} B (header: {first_line})")
        print(f"  would PUT (not putting): {r2_key(sid)}")
        return 0
    print(f"CHECK FAILED: none of {len(candidates)} candidate series derived")
    return 1


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Update-contract step 5: re-derive changed series CSVs "
                    "(library for the orchestrator; only --check runs standalone)")
    ap.add_argument("--check", action="store_true",
                    help="derive one series from the local store, zero R2 contact")
    ap.add_argument("--series-id",
                    help="series id for --check (default: first resolvable catalog row)")
    a = ap.parse_args()
    if not a.check:
        ap.error("derive_and_put is called by the orchestrator; standalone use is --check only")
    raise SystemExit(_check(a.series_id))


if __name__ == "__main__":
    main()
