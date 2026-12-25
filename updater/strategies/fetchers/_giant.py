"""Shared engine for S4 giant_changed_units fetchers (eurostat, oecd, ...).

A "giant" is a source whose data lives as THOUSANDS of per-flow parquet files in
one directory (~1,400+ files, ~6B obs each for eurostat/oecd). A blind re-crawl is
many hours, so the refresh is a CHANGE-FEED diff:

  1. Re-download the source's catalogue / table-of-contents.
  2. DIFF it against a stored snapshot to pick only the flows whose upstream
     "last update" / version MOVED  (plus genuinely NEW flows).
  3. ALWAYS re-include any flow whose last run was partial / failed / empty /
     absent — else a flow that broke once would freeze forever (the exact
     skip-if-exists freeze bug this whole framework exists to kill).
  4. For each selected flow, fetch INCREMENTALLY (server-side startPeriod tail
     from the flow's stored max obs_date) and merge into that one parquet under
     the never-shrink / dedup-on-(series_key,obs_date) invariant.

Honest status (the dominant correctness rule): a 429 / timeout / 5xx is a
TRANSIENT sub-failure -> the flow stays selected (not bumped), the SOURCE result
is `partial`, the orchestrator does NOT stamp last_success, a later pass re-runs
the flow. A 200 that parsed 0 rows from a non-trivial body is STRUCTURAL. Nothing is
ever laundered into ok/no_change, and merge_and_write means a bad fetch can never
shrink or duplicate good data.

Per-flow change-feed STATE (each flow's upstream token + last status + last
obs_date) lives in a strategy-managed sidecar JSON next to the data
(<source_dir>/_giant_state.json), the same sidecar pattern existing fetchers use
(_catalog.json). It is keyed by flow_id, so it survives across runs and is the
authoritative "did this flow change / did it last succeed?" record. (The
orchestrator's unit_state row is per-SOURCE; per-flow facts need their own home.)

CRITICAL — STABLE series_key: the emitted series_key MUST NOT contain anything
that changes every release, or the flow's parquet duplicates wholesale on each
publish. For eurostat in particular the SDMX-CSV carries a `LAST UPDATE` column
that the legacy ingest leaked into the key (`LAST UPDATE=13/05/26 11:00:00:freq=A:
...`); the eurostat fetcher DROPS it (and the obs-status/flag columns) from the
key and routes lastUpdate to the change-feed sidecar / footer instead. See the
RE-KEY data-op note in giant_changed_units.py — existing files still carry the old
unstable key and need a one-time re-key (designed, NOT executed here).
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import sys
import time

import pyarrow as pa
import requests

from ..base import Result
from ...errors import TransientError, DefinitiveError
from ... import blob, merge
from ._common import Tally, finalize, sane_since

UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}

# A flow is RE-SELECTED regardless of the catalogue diff when its last run ended in
# any of these states — otherwise a once-broken flow is skipped forever ("freeze").
_REDO_STATUSES = {"partial", "transient_fail", "definitive_fail", "empty", "error", "missing", "ask_again", None}

# Selecting / fetching MORE than this many flows in a single tick is almost
# certainly a corrupt catalogue diff (e.g. the stored snapshot was wiped so every
# flow looks "changed"); a full sweep is the giant's force-refresh path, not an
# update tick. We cap, fetch the cap, and never report the source fresh: the rest is selected
# again by a later pass instead of hammering the API for hours. Which status the capped pass
# reports, and so when the unit is due again, is decided at the capped return in run_giant.
DEFAULT_MAX_FLOWS_PER_TICK = 400


def state_path(source_dir: str) -> str:
    return os.path.join(source_dir, "_giant_state.json")


def load_state(source_dir: str) -> dict:
    # BLOB-ROUTED (R533, the fleet-class R190 hole): this used plain open(), so the
    # sidecar NEVER survived an ephemeral CI runner — R2 HEAD 2026-08-31 found it
    # ABSENT for eurostat AND oecd, meaning every CI _giant sweep started state={}
    # and re-walked the SAME first ~selection-cap TOC entries forever. blob.read_bytes
    # is the exact primitive built for this. oecd's populated local sidecar (181,538 B)
    # was pushed to R2 BEFORE this shipped (the review's required migration — under r2
    # read_bytes ignores the local file, so shipping first would have reset oecd's
    # rotation and overwritten its state at the next local pass). eurostat needs no
    # migration: nothing existed on either side, so CI run 1 starts {} exactly as
    # before and run 2 finally RESUMES.
    raw = blob.read_bytes(state_path(source_dir))
    if raw is None:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception:
        # A corrupt sidecar must NOT crash the run; treat as empty (every flow then
        # looks new -> selection cap + partial keeps it honest and bounded).
        return {}


def save_state(source_dir: str, state: dict) -> None:
    """Atomic sidecar publish, BLOB-ROUTED (local tmp+replace AND the R2 PUT under
    the r2 backend — write_bytes_atomic's own contract). run_giant saves ONCE
    per run, so this is a few small PUTs per run — durability of the rotation state is what stops the same-prefix-forever
    re-walk (R190/R533). A failed PUT raises after botocore's retries and escapes to
    the orchestrator's handler as transient_fail — loud, and the cost of the lost
    state is one dedup-protected reselection."""
    blob.write_bytes_atomic(state_path(source_dir),
                            json.dumps(state, separators=(",", ":")).encode("utf-8"))


def http_get(url, accept, timeout, *, retries=4, rate=1.0, session=None, seen=None):
    """GET with the giant failure contract. `seen` (a dict) receives the last answer's HTTP status, for a
    caller that must tell one hard 4xx from another.

    Returns bytes on 200. Raises TransientError on 429 / 5xx / network after
    retries (so the caller can mark the flow transient and re-run). Returns None on
    a hard 400/404/413 (caller decides: structural vs genuine-no-data)."""
    s = session or requests
    hdrs = {**UA, "Accept": accept}
    last = None
    for attempt in range(retries):
        try:
            r = s.get(url, headers=hdrs, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = f"net:{e}"
            time.sleep(min(60, rate * (attempt + 1) * 4))
            continue
        if seen is not None:
            seen["status"] = r.status_code
        if r.status_code == 200:
            return r.content
        if r.status_code in (400, 404, 413):
            return None
        if r.status_code == 429:
            last = "429"
            time.sleep(min(120, 35 * (attempt + 1)))  # honor documented OECD/Eurostat cooldown
            continue
        if r.status_code in (500, 502, 503, 504):
            last = f"http{r.status_code}"
            time.sleep(min(60, rate * (attempt + 1) * 4))
            continue
        # Any other 4xx: hard, definitive (handled by caller as structural).
        return None
    raise TransientError(f"{url[-90:]} -> {last} after {retries} attempts")


def _key_dims(key) -> frozenset:
    """The dimension names in a series_key of the form dim=code:dim=code."""
    return frozenset(p.split("=", 1)[0] for p in str(key).split(":") if "=" in p)


def _stored_key_dims(out_path: str) -> set:
    """The dimension sets seen in a stored flow file: from the first and last series_key of each row group in the
    footer, or from its first batch when the footer has no statistics. Empty when there is no file or no key."""
    if not blob.exists(out_path):
        return set()
    md = blob.read_metadata(out_path)
    keys: list = []
    idx = next((i for i in range(md.num_columns) if md.schema.column(i).name == "series_key"), None)
    if idx is None or md.num_rows == 0:
        return set()
    for g in range(md.num_row_groups):
        st = md.row_group(g).column(idx).statistics
        if st is not None and st.has_min_max:
            keys += [st.min, st.max]
    if not keys:
        for batch in blob.iter_batches(out_path, columns=["series_key"]):
            keys = batch.column(0).unique().to_pylist()
            break
    return {d for d in map(_key_dims, keys) if d}


def _dims_changed(out_path: str, table) -> "str | None":
    """Why `table` must not be merged into the stored file, or None. The two hold different dimensions: the same
    observation would get a second key beside its old one and be served twice (R22, R79). Dimensions that a key
    leaves out because they are empty do not count: it is enough that one stored set equals one new set."""
    stored = _stored_key_dims(out_path)
    col = table.column("series_key")
    new = {d for d in map(_key_dims, (col[0].as_py(), col[len(col) - 1].as_py())) if d}
    if not stored or not new or stored & new:
        return None
    a, b = max(stored, key=len), max(new, key=len)
    return (f"the dimensions changed (gone: {sorted(a - b) or 'none'}, new: {sorted(b - a) or 'none'}); not merged, "
            f"the stored rows need a re-key first")


def _max_obs_date(out_path: str) -> str | None:
    """The flow file's stored max obs_date — the date-tail boundary for the next fetch.

    NEVER MATERIALISE THE FILE TO ANSWER THIS (2026-08-02). This used to be a bare
    `blob.read_table(out_path)`: every column, every row, to take one max. That is the
    same defect fixed on 2026-07-30 in statcan.py and merge._max_obs_date — the SHARED
    giant driver was missed, and it is on the hot path of both callers (oecd, eurostat),
    once per selected flow.

    The cost scales with the LARGEST file in the store, not with the work:
    oecd's OECD.STI.PIE__DSD_TIVA_FDVA@DF_FDVA.parquet is 1,792,000,000 rows over five
    columns (two of them strings) — 15.4 GB compressed on disk and well past 125 GB
    decoded. No runner or workstation we own can hold that, so the read did not merely
    cost memory: it ALWAYS threw, and the bare `except: return None` below turned that
    into `since=None`, which `_since_param` renders as an empty string — i.e. a silent
    FULL-HISTORY re-pull of that flow, reported as success. Self-perpetuating, too: the
    re-pull keeps the file huge, so every later pass fails the same way, forever.

    Two bounded paths, in order:
      1. Row-group statistics from the FOOTER — parquet already stores each row group's
         obs_date min/max, so the answer needs no decode at all (measured: complete stats
         on 8,960/8,960 oecd row groups and 13/13 eurostat).
      2. If any row group lacks stats, fall back to blob.iter_batches — one batch of one
         column in memory, whatever the file size. Never the whole table.
    """
    if not blob.exists(out_path):
        return None
    best = None
    try:
        md = blob.read_metadata(out_path)
        if md.num_rows == 0:
            return None
        names = [md.schema.column(i).name for i in range(md.num_columns)]
        if "obs_date" not in names:
            return None
        idx = names.index("obs_date")
        complete = True
        for g in range(md.num_row_groups):
            st = md.row_group(g).column(idx).statistics
            if st is None or not st.has_min_max:
                complete = False   # one gap and the footer cannot be trusted for a MAX
                break
            if st.max is not None and (best is None or st.max > best):
                best = st.max
        if complete:
            return str(best) if best is not None else None
    except Exception as e:                                   # noqa: BLE001
        if _is_unit_timeout(e):
            raise           # the hard per-unit limit, not an unreadable footer (2026-09-14)
        # Fall through to the batched scan rather than returning None: see below for
        # why a silent None here is expensive, not merely imprecise.
        print(f"[giant] footer stats unusable for {os.path.basename(out_path)} "
              f"({type(e).__name__}: {e}); scanning obs_date in batches", flush=True)

    best = None
    try:
        import pyarrow.compute as pc
        for batch in blob.iter_batches(out_path, columns=["obs_date"]):
            if batch.num_rows == 0:
                continue
            m = pc.max(batch.column("obs_date")).as_py()
            if m is not None and (best is None or m > best):
                best = m
        return str(best) if best is not None else None
    except Exception as e:                                   # noqa: BLE001
        if _is_unit_timeout(e):
            raise           # never "unreadable -> full re-pull" for the hard per-unit limit
        # LOUD, because the caller cannot tell this apart from "no data yet". Returning
        # None is still the right fallback (a full re-pull is correct, just expensive) —
        # but it must never again be invisible. Ledger: every early exit has to answer
        # "does this status let the gate advance?"
        print(f"[giant] WARNING: cannot read max obs_date from "
              f"{os.path.basename(out_path)} ({type(e).__name__}: {e}); falling back to a "
              f"FULL re-pull of this flow (no startPeriod tail)", flush=True)
        return None


def _is_unit_timeout(exc) -> bool:
    """True when `exc` is, or stands in for, the orchestrator's SIGALRM UnitTimeout.

    Three tests, because the exception type alone is not reliable:
      * the class name (not an import: _giant is loaded by the orchestrator's strategies) -
        UnitTimeout subclasses plain Exception, so every `except Exception` in the flow loop
        would otherwise book the hard per-unit limit as one more transient flow;
      * the orchestrator's UNIT_TIMEOUT_FIRED flag, set by the alarm before it raises - DuckDB,
        interrupted mid-query by that alarm, hands back RuntimeError('Query interrupted')
        instead of UnitTimeout (measured by the 2026-09-14 review), and the one-shot timer
        never fires again;
      * an interruption reported by a native library, for the same reason when no orchestrator
        is loaded (Ctrl-C on a desktop run).
    """
    if any(c.__name__ == "UnitTimeout" for c in type(exc).__mro__):
        return True
    orch = sys.modules.get("updater.orchestrate")
    if orch is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False):
        return True
    return merge._interrupted(exc)


def _hard_limit_fired(exc) -> bool:
    """True when the orchestrator's hard per-unit limit is what `exc` reports: its UnitTimeout by
    class name, or any error raised after its alarm set UNIT_TIMEOUT_FIRED.

    Narrower than _is_unit_timeout on purpose. That one also answers True for an interruption a
    native library reports with no orchestrator alarm behind it (Ctrl-C on a desktop run). Such a
    stop must keep ending the run, so run_giant returns its changed set only for this test."""
    if any(c.__name__ == "UnitTimeout" for c in type(exc).__mro__):
        return True
    return _flag_fired()


def _flag_fired() -> bool:
    """True when the orchestrator's alarm for this unit has fired (its UNIT_TIMEOUT_FIRED flag)."""
    orch = sys.modules.get("updater.orchestrate")
    return bool(orch is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False))


def _undelivered_limit(done: int, total: int) -> Exception:
    """The orchestrator's UnitTimeout for an alarm that fired and was not delivered. Called only when
    _flag_fired() is True, so the orchestrator module is loaded."""
    orch = sys.modules["updater.orchestrate"]
    return orch.UnitTimeout(f"the hard limit fired and was not delivered; the sweep stops after "
                            f"{done:,} of {total:,} flows")


def _answer_hard_limit() -> None:
    """Tell the orchestrator that this unit stopped AT its hard limit and returns its work.

    The orchestrator prints a line when a unit's alarm fired and the unit still ended without the
    UnitTimeout. With this flag that line says the unit stopped at the limit, instead of calling
    the alarm swallowed. Set only when the alarm really fired; the orchestrator clears it."""
    orch = sys.modules.get("updater.orchestrate")
    if orch is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False):
        orch.UNIT_TIMEOUT_ANSWERED = True


def select_flows(catalog: dict, state: dict, *, max_flows=DEFAULT_MAX_FLOWS_PER_TICK):
    """catalog: {flow_id: {"vintage": <token>, "filename": <str>, **meta}}.
    state:   {flow_id: {"vintage": <token>, "status": <str>, "last_obs_date": <str>}}.

    Returns (selected_flow_ids, capped: bool). A flow is selected if:
      - it is brand new (absent from state), OR
      - its catalogue vintage token moved vs the stored one, OR
      - its last run status is in _REDO_STATUSES (partial/failed/empty/absent).
    Deterministic order (new+changed first, then redo) so the per-tick cap always
    makes forward progress on real changes before retrying stale partials."""
    changed, redo = [], []
    for fid, meta in catalog.items():
        st = state.get(fid)
        if st is None:
            changed.append(fid)
            continue
        if str(meta.get("vintage")) != str(st.get("vintage")):
            changed.append(fid)
        elif st.get("status") in _REDO_STATUSES:
            redo.append(fid)
    ordered = changed + redo
    capped = len(ordered) > max_flows
    return ordered[:max_flows], capped


# A flow whose LAST attempt ended in one of these finished it: its vintage was recorded. Any other
# status (transient_fail, definitive_fail, partial) means the last attempt failed.
_LAST_ATTEMPT_DONE = {"ok", "empty", "no_time_dimension"}
ASK_AGAIN = "ask_again"     # no failure on the row, but not finished: queued in a pass that ended, or forget_unexplained. Counts as changed


class Queued(TransientError):
    """The publisher took the request and makes the data later ("queued, SUBMITTED"). It is not a failure of the flow:
    run_giant asks it again at the end of the pass, and when it still does not come it waits 12 hours, never longer."""


# A flow that raised Queued is asked again after the last selected flow, at most len(QUEUED_WAITS) times; a request is not
# repeated earlier than so many seconds after the ticket before it.
QUEUED_WAITS = (20, 40, 60)


def _flow_class(meta: dict, st) -> str:
    """The ONE classification of a catalogue flow against its state row, shared by the capped
    count (_beyond_the_cap) and the retry-slice selection (_plan):

      fresh    - never attempted (no row), or the vintage moved after a last attempt that FINISHED, or ASK_AGAIN
      too_big  - booked too big for the runner (status `too_big`)
      failed   - the last attempt failed (any status not in _LAST_ATTEMPT_DONE) and its vintage
                 moved or its status is a redo status. No failure path records a vintage, so such
                 a flow reads "moved" until it succeeds: it is a retry, not a change.
      redo     - finished, vintage equal, status still a redo status (`empty`)
      settled  - finished and current: nothing to do
    """
    if st is None:
        return "fresh"
    status = st.get("status")
    if status == ASK_AGAIN:
        return "fresh"
    if status == "too_big":
        return "too_big"
    moved = str(meta.get("vintage")) != str(st.get("vintage"))
    if status in _LAST_ATTEMPT_DONE:
        if moved:
            return "fresh"
        return "redo" if status in _REDO_STATUSES else "settled"
    if moved or status in _REDO_STATUSES:
        return "failed"
    return "settled"


def _beyond_the_cap(catalog: dict, state: dict, selected) -> tuple:
    """(fresh, retry): the catalogue flows a capped pass does NOT reach, split in two.

    fresh - flows upstream changed since we last FINISHED them: absent from the state (never
            attempted), or with a moved vintage after a last attempt that finished.
    retry - everything else the selection would have taken: flows whose last attempt FAILED (they
            stay "changed" until they succeed, so they are retries, not changes), and the redo
            statuses of select_flows. A `too_big` flow is neither.

    Read from the state as loaded BEFORE the pass. The split decides whether a capped pass asks
    for the next run (fresh changes are waiting) or keeps the partial clock (only retries wait):
    a flow that fails every time must not keep a source on the every-run schedule."""
    sel = set(selected)
    fresh = retry = 0
    for fid, meta in catalog.items():
        if fid in sel:
            continue
        c = _flow_class(meta, state.get(fid))
        if c == "fresh":
            fresh += 1
        elif c in ("failed", "redo"):
            retry += 1
    return fresh, retry


# THE RETRY SLICE (opt-in, eurostat). select_flows puts every flow that failed last time at the
# head of the selection, in catalogue order, so each pass started by fetching the same failures:
# on 2026-10-14 the first 83 of 400 selected flows were exactly the 83 flows that failed last time,
# and five of them (each over the runner's row ceiling) cost 200-260 s apiece. With the slice, failed
# flows enter a pass ONLY through it: at most RETRY_SLICE_FLOWS flows and RETRY_SLICE_SECONDS of
# fetching (checked between flows), oldest failure first, each flow waiting
# min(RETRY_BASE_HOURS * 2**(fails-1) h, RETRY_CAP_DAYS d) after its last failure. Fresh flows follow,
# in catalogue order. A flow whose body is over the runner's row ceiling is booked `too_big` and is
# not fetched again until the ceiling, the parser or the publisher's release changes (see _too_big_rearmed).
RETRY_SLICE_FLOWS = 20
RETRY_SLICE_SECONDS = 300
RETRY_BASE_HOURS = 12
RETRY_CAP_DAYS = 16
_FAILURE_KEYS = ("fails", "failed_at", "failed_vintage", "fail_kind", "error")
_TOO_BIG_KEYS = ("too_big_rows", "too_big_ceiling", "too_big_parser", "too_big_vintage", "too_big_at")


# The clock the retry slice measures its seconds with (a name tests can replace).
_clock = time.time


def _utcnow() -> _dt.datetime:
    return _dt.datetime.now(_dt.timezone.utc)


def _parse_utc(s):
    try:
        t = _dt.datetime.fromisoformat(str(s))
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=_dt.timezone.utc)


def _fails(st) -> int:
    try:
        return max(1, int(st.get("fails") or 1))
    except (TypeError, ValueError):
        return 1


def _backoff(st) -> _dt.timedelta:
    """The wait after the row's last failure: 12 h, 24 h, 2 d, ... capped at 16 days."""
    hours = RETRY_BASE_HOURS * 2 ** min(_fails(st) - 1, 10)
    return min(_dt.timedelta(hours=hours), _dt.timedelta(days=RETRY_CAP_DAYS))


def _retry_due(st, now) -> bool:
    """A failed row is due when its last failure time is unknown or its back-off has passed."""
    t = _parse_utc(st.get("failed_at")) if st.get("failed_at") else None
    return t is None or now >= t + _backoff(st)


def _too_big_rearmed(st, cfg, vintage=None) -> bool:
    """A `too_big` row becomes a due retry again when the answer could now be another one: the publisher
    issued a new release (its size and its filter answer belong to one release), the parser
    version changed, or the runner's row ceiling now covers the size it was refused at (when that
    size is unknown: the ceiling has risen above the one it was refused under)."""
    if vintage and st.get("too_big_vintage") and str(vintage) != str(st.get("too_big_vintage")):
        return True
    parser = cfg.get("parser")
    if parser is not None and st.get("too_big_parser") != parser:
        return True
    ceiling = cfg.get("ceiling")
    if ceiling is None:
        return False
    rows = st.get("too_big_rows")
    if rows:
        return ceiling >= rows
    old = st.get("too_big_ceiling")
    return old is not None and ceiling > old


def _plan(catalog: dict, state: dict, *, max_flows: int, now, cfg: dict) -> dict:
    """The retry-slice selection: (1) due failed flows, oldest failure first (rows with no failure
    time first, in catalogue order), at most RETRY_SLICE_FLOWS; (2) fresh flows in catalogue order;
    (3) redo flows in catalogue order. Failed flows not due, due ones past the slice, and parked
    `too_big` flows are NOT in the ordered list, so they never make a pass `capped`."""
    due, backed_off, too_big, fresh, redo = [], [], [], [], []
    for i, (fid, meta) in enumerate(catalog.items()):
        st = state.get(fid)
        c = _flow_class(meta, st)
        if c == "fresh":
            fresh.append(fid)
        elif c == "redo":
            redo.append(fid)
        elif c == "too_big":
            if _too_big_rearmed(st, cfg, meta.get("vintage")):
                due.append(((0, "", i) if not st.get("failed_at") else (1, str(st.get("failed_at")), i), fid))
            else:
                too_big.append(fid)
        elif c == "failed":
            if _retry_due(st, now):
                due.append(((0, "", i) if not st.get("failed_at") else (1, str(st.get("failed_at")), i), fid))
            else:
                backed_off.append(fid)
    due.sort()
    slice_ids = [fid for _k, fid in due[:RETRY_SLICE_FLOWS]]
    waiting = [fid for _k, fid in due[RETRY_SLICE_FLOWS:]]
    ordered = slice_ids + fresh + redo
    selected = ordered[:max_flows]
    return {"selected": selected, "capped": len(ordered) > max_flows,
            "slice": set(slice_ids) & set(selected), "backed_off": backed_off,
            "waiting": waiting, "too_big": too_big}


def _record_attempt(state: dict, fid: str, meta: dict) -> None:
    """Write the attempt into the row BEFORE the fetch: a failure until the outcome says otherwise.

    The limit handlers save the whole state and raise without recording the flow in flight, so a
    flow that always ran into the limit stayed unrecorded and first in line for ever. Recorded
    first, it is saved as one more failure (`interrupted`) by any checkpoint and backs off.
    `fails` counts on from the previous value only when the previous status was a failure."""
    prior = state.get(fid)
    st = dict(prior or {})
    prev_failed = prior is not None and prior.get("status") not in _LAST_ATTEMPT_DONE | {ASK_AGAIN}
    st.pop("error", None)               # the reason of an older failure is not the reason of this one
    st.update(status="transient_fail", fail_kind="interrupted",
              fails=(_fails(prior) if prev_failed else 0) + 1,
              failed_at=_utcnow().isoformat(timespec="seconds"),
              failed_vintage=meta.get("vintage"))
    state[fid] = st


def _settle_attempt(state: dict, fid: str, tally) -> tuple:
    """After the outcome: on a success drop the failure keys; on a failure set its kind.
    Returns (status, kind) for the log line."""
    st = dict(state.get(fid) or {})
    status = st.get("status")
    if status in _LAST_ATTEMPT_DONE:
        for k in _FAILURE_KEYS + _TOO_BIG_KEYS:
            st.pop(k, None)
        kind = "-"
    elif status == ASK_AGAIN:
        for k in _FAILURE_KEYS:
            st.pop(k, None)
        kind = "no rows" if st.get("no_rows") else "queued"
    elif status == "too_big":
        kind = st["fail_kind"] = "too_big"
    elif status == "definitive_fail":
        kind = st["fail_kind"] = "structural"
    elif status == "partial":
        kind = st["fail_kind"] = "merge_guard"
    elif st.get("fail_kind") == "queued":       # set by run_giant in this attempt (_record_attempt wrote "interrupted")
        kind, st["fails"] = "queued", 1         # 12 hours each time: the publisher works on it, the flow is not broken
    else:
        last = tally.transient_ids[-1] if tally.transient_ids else ""
        kind = st["fail_kind"] = ("unexpected" if (str(last).startswith(f"{fid}:")
                                                  and "UNEXPECTED" in str(last)) else "transient")
    state[fid] = st
    return status, kind


def forget_unexplained(source_dir: str, source: str) -> list:
    """Once: a flow booked definitive_fail with no reason in its row is asked again like a changed one, not through the
    retry slice. Each failure now stores its reason ("error"), so the same call finds nothing in a later pass."""
    state = load_state(source_dir)
    ids = sorted(f for f, s in state.items() if isinstance(s, dict) and s.get("status") == "definitive_fail" and not s.get("error"))
    if ids:
        for f in ids:
            state[f] = {**{k: v for k, v in state[f].items() if k not in _FAILURE_KEYS}, "status": ASK_AGAIN}
        save_state(source_dir, state)
        print(f"[{source}] ONCE: {len(ids):,} flow(s) had failed with no reason on record; their failure is forgotten and "
              f"they are asked again as changed flows: {ids[:10]}", flush=True)
    return ids


def _retry_note(plan: dict, state: dict, catalog: dict, skipped: list,
                too_big_clause: bool = True) -> "tuple":
    """(note, unresolved). `unresolved` is True when failed or too_big flows were not attempted in
    this pass: such a pass must never read `ok`. The note is None when there is nothing to say.
    The wording is its own - never finalize's "deferred by budget" grammar, which health would
    read as a healthy rotation. too_big_clause=False (a caller with no row ceiling, oecd) leaves out
    the "too big for the runner" clause, which such a caller can never fill."""
    def _ids(xs):
        xs = sorted(xs)
        return "[" + ", ".join(xs[:10]) + (f", +{len(xs) - 10} more" if len(xs) > 10 else "") + "]"
    outlasts = sorted(f for f, s in state.items()
                      if f in catalog and s.get("status") not in _LAST_ATTEMPT_DONE
                      and s.get("status") != "too_big" and s.get("fail_kind") == "interrupted"
                      and _fails(s) >= 3)
    too_big = sorted(f for f, s in state.items() if f in catalog and s.get("status") == "too_big")
    b, w, k = len(plan["backed_off"]), len(plan["waiting"]), len(skipped)
    if not (b or w or k or too_big or outlasts):
        return None, False
    note = (f"retry note: {b:,} failed flow(s) wait out their back-off, {w + k:,} due failed flow(s) "
            f"wait for a later retry slice ({k:,} stopped by its {RETRY_SLICE_SECONDS} s limit), "
            f"outlasts the limit: {len(outlasts):,} {_ids(outlasts)}"
            + (f", too big for the runner (not fetched, not served): {len(too_big):,} {_ids(too_big)}"
               if too_big_clause or too_big else ""))
    return note, bool(b or w or k or too_big)


def run_giant(unit, *, source, fetch_catalog, fetch_flow, csv_accept, rate, timeout,
              max_flows=DEFAULT_MAX_FLOWS_PER_TICK, min_ratio=0.97,
              report_changed_flows: bool = False, bounded_merge: bool = False,
              checkpoint_every: int | None = None, retry_slice: "dict | None" = None,
              flow_log: bool = False, owed_marks: bool = False, guard_key_dims: bool = False):
    """Generic S4 driver. Sources supply two callables:

      fetch_catalog() -> {flow_id: {"vintage", "filename", **meta}}   (raises Transient on net fail)
      fetch_flow(flow_id, meta, since, session) -> (table_or_None, status)
          where status in {"ok","no_change","empty","structural","transient"} and
          table is a pyarrow.Table with at least (series_key, obs_date, value) using
          a STABLE series_key. `since` is the flow's stored max obs_date (or None).

    The driver: diffs the catalogue, selects changed+redo flows (cap-bounded),
    incrementally fetches each, merges per-flow under never-shrink/dedup, updates the
    per-flow sidecar state, and returns one honest SOURCE-level Result.

    report_changed_flows=True (opt-in; the default is byte-identical to before) fills
    `Result.changed_keys` with {flow_id: max changed obs_date or None} for exactly the
    flows whose SERVED content this run changed, as MEASURED BY THE MERGE
    (merge_and_write(report_changed_keys=True): a same-period value revision counts, an
    idempotent boundary re-fetch does not). An EMPTY dict is a real statement — "every
    selected flow merged idempotently" — and the orchestrator honours it as coherence met
    (orchestrate §5.7). Without it a giant that merged rows reports no changed set at all,
    so the orchestrator books `full_rederive_owed` on EVERY merging tick and the only way
    out is a manual desktop campaign (ledger R882: eurostat, 2026-09-07). Keys are the
    fetcher's flow ids AS ITS CATALOGUE SPELLS THEM — for a grouped source the flow IS the
    catalogue id suffix (`eurostat:aact_ali01`), which `_catalog_ids_for`'s exact tier
    resolves by primary key. Never `series_cursors` (base.py: three contradictory
    contracts), never derived from LastModified or from `selected`.

    With report_changed_flows=True the changed set is also handed over when the sweep cannot
    finish. If the orchestrator's hard per-unit limit fires in the flow loop and at least one
    changed flow is in hand, the loop ends, the final save runs, and the function RETURNS
    `transient_fail` with the set and an error that names the limit and "k of n flows" - it does
    not raise the limit. If the final save fails with a changed set in hand, it returns
    `transient_fail` with the set and says so. Both were raised before: the unit was recorded as
    transient_fail and no CSV step ran for the flows that pass had merged. The status stays
    transient_fail, so the unit is due again at the next run exactly as before (a `partial` unit
    with no recorded success waits min(cadence, PARTIAL_RETRY_DAYS) days, base.Strategy.is_due);
    the orchestrator derives the CSVs of a transient_fail result only when it carries a non-empty
    changed set (orchestrate._should_derive_csvs). A limit that fires before any
    changed flow is raised as before. If the alarm fired and its raise was swallowed somewhere,
    the sweep stops at the start of the next flow and is handled the same way. A caller
    without the opt-in is not affected.

    A CAPPED pass (more flows selected than max_flows) returns `partial`, so a unit with no
    recorded success would wait min(cadence, PARTIAL_RETRY_DAYS) days. With the opt-in it returns
    `transient_fail` with its changed set instead - due at the next run - when flows that upstream
    changed since we last finished them remain beyond the cap AND the pass merged at least one
    changed flow itself (_beyond_the_cap). Flows that failed last time count as retries, not as
    changes. Every capped pass prints both counts.

    bounded_merge=True (opt-in; default False keeps every other caller byte-identical) merges
    each flow through merge.merge_and_write_bounded, whose peak memory does not grow with the
    stored file. Without it one merge materialises the whole published parquet: eurostat's
    demo_r_mweek3 (83,287,439 stored rows) peaked at 21,057 MB RSS for a 1,656,986-row tail and
    destroyed the 16 GB runner on updater-daily 34780466566 and 34841580535.

    checkpoint_every=N (opt-in) also saves the per-flow sidecar after every N flows. save_state
    otherwise runs once, after the loop, so anything that ENDS the process inside the loop - a
    runner OOM kill, the orchestrator's SIGALRM UnitTimeout, a job timeout - discards every
    flow's recorded progress and the source's next pass re-selects the identical flows in the identical
    order, meeting the identical failure. A failed checkpoint PUT is reported and the sweep goes
    on; the final save still raises loudly.

    retry_slice={"ceiling": <rows>, "parser": <version>} (opt-in; requires report_changed_flows
    and checkpoint_every) selects through _plan instead of select_flows: failed flows only through
    a bounded, backed-off retry slice at the head of the pass, then fresh flows (see the note over
    RETRY_SLICE_FLOWS). Each selected flow's attempt is written into its row before the fetch
    (_record_attempt); a retry-slice flow's row is also saved before the fetch, and each retry-slice
    flow prints one line with its outcome and seconds. fetch_flow may return ({"rows": n},
    "too_big"): the row is booked `too_big` with the ceiling and parser it was refused under, and
    its `vintage` is left as it was (the stored data does not match the new upstream version). A
    pass that left failed or too_big flows unattempted never returns ok: it returns partial with a
    "retry note" naming them. Without the opt-in nothing here changes.

    guard_key_dims=True (opt-in, eurostat): a flow whose fetched keys name other dimensions than its stored keys
    is booked structural with the difference named, and is not merged (_dims_changed).

    flow_log=True (opt-in, oecd; default False keeps every other caller's log byte-identical) prints
    two lines per selected flow: "[<source>] flow k/n start <flow> at <UTC>Z (unit +Ns)" before the
    stored-footer read, and "[<source>] flow k/n done <flow>: <status>, <rows> rows fetched, <s>s"
    when its outcome is in (the rate pause is not counted). Before this the only timing was the
    progress line every 25 flows, so a replay could bound one flow only by the largest 25-flow block,
    and no line covered a single flow at all. A flow that a kill or the hard limit ends has a start
    line and no done line: its start time against the kill time is a lower bound for it. Neither line
    begins "[<source>] <k>/<n> flows", so tools/measure_ci_lag.py's progress-line reader
    (_GIANT_PROGRESS) still reads only the 25-flow lines.

    owed_marks=True (opt-in, oecd; requires report_changed_flows and checkpoint_every; default False
    keeps eurostat byte-identical) makes the changed set survive a KILL. A checkpoint saves a merged
    flow's new vintage, so after a kill (run_local_heavy.ps1's taskkill runs no except, no finally, no
    final save and no CSV step) the flow is not selected again and no later merge reports it changed:
    its served CSVs would stay stale with nothing on record (AR-320 F2, R1562). With the opt-in, a flow
    whose merge changed served data gets `csv_owed` in its sidecar row IN THE SAME UPDATE that advances
    its vintage, so every checkpoint that saves the vintage saves the mark. Each pass starts its changed
    set from the marks it loads (`carried`), and clears them only in its own FINAL save, i.e. only in a
    pass that goes on to return them to the CSV step. What can still be lost: a kill between that final
    save and the end of the CSV step. Local route only: the derive reads the merged file from this
    machine's disk (blob keeps the local copy), which a fresh CI runner does not have (AR-320 F3).
    retry_slice with owed_marks also saves the state before flow 1, so the attempt of a flow killed in
    flight is on record from the first flow on."""
    if retry_slice is not None and not (report_changed_flows and checkpoint_every):
        raise ValueError("run_giant: retry_slice requires report_changed_flows and checkpoint_every")
    if owed_marks and not (report_changed_flows and checkpoint_every):
        raise ValueError("run_giant: owed_marks requires report_changed_flows and checkpoint_every")
    source_dir = (unit.out_paths or [None])[0]
    if source_dir is None:
        raise DefinitiveError(f"{source}: unit has no out_paths (source dir unknown)")
    os.makedirs(source_dir, exist_ok=True)

    catalog = fetch_catalog()  # TransientError propagates -> source transient_fail, nothing touched
    if not catalog:
        raise TransientError(f"{source}: catalogue download returned no flows (treat as transient)")

    state = load_state(source_dir)
    if retry_slice is not None:
        plan = _plan(catalog, state, max_flows=max_flows, now=_utcnow(), cfg=retry_slice)
        selected, capped = plan["selected"], plan["capped"]
    else:
        plan = None
        selected, capped = select_flows(catalog, state, max_flows=max_flows)
    beyond_fresh, beyond_retry = _beyond_the_cap(catalog, state, selected) if capped else (0, 0)
    if plan is not None and capped:
        # flows waiting out their back-off are counted apart: they are not "beyond the cap"
        beyond_retry = max(0, beyond_retry - len(plan["backed_off"]))

    # ANNOUNCE THE SCOPE, then report progress through it. A giant is the longest-running
    # thing in any pass - oecd ran for over three hours on 2026-08-01 - and the orchestrator
    # only prints once per SOURCE, so the run log said nothing at all between ">>> oecd/_all"
    # and its eventual completion. Working and wedged looked identical, and the only way to
    # tell them apart was to go and stat the output directory. That is the same defect as the
    # orchestrator's silent no-adapter skip (R211), one level down.
    print(f"[{source}] catalogue {len(catalog):,} flow(s); selected {len(selected):,} "
          f"changed/new/redo{' (CAPPED - the rest is selected again by a later pass)' if capped else ''}",
          flush=True)
    # A caller with no row ceiling (oecd) can never book a flow too_big: its notes leave the clause out.
    _too_big_clause = retry_slice is not None and retry_slice.get("ceiling") is not None
    if plan is not None:
        _tb = sorted(plan["too_big"])
        print(f"[{source}] retry slice: {len(plan['slice']):,} failed flow(s) due now (at most "
              f"{RETRY_SLICE_FLOWS}, {RETRY_SLICE_SECONDS} s); {len(plan['backed_off']):,} wait out their "
              f"back-off; {len(plan['waiting']):,} due wait for a later slice"
              + (f"; too big for the runner (not fetched, not served): {len(_tb):,} {_tb[:20]}"
                 if _too_big_clause or _tb else ""), flush=True)
    t_start = time.time()

    tally = Tally()
    sess = requests.Session()
    total_rows = 0
    max_last = None
    changed_flows: dict = {}   # {flow_id: max changed obs_date | None}, merge-measured
    merged_n = over_cap_n = 0  # flows that reached the merge; of those, over the report cap
    # owed_marks: flows an earlier pass merged with a change and never handed to the CSV step (it was
    # killed after a checkpoint saved them). They go into this pass's changed set from the start, so
    # every Result below carries them. They are kept APART from changed_flows (what THIS pass merged with
    # a change), and joined only into Result.changed_keys (_report): the capped branch's no-progress
    # guard, the limit hand-over and the merge-measured count read this pass's own work only (AR-404 O4).
    carried: dict = {}
    if owed_marks:
        for fid, st in state.items():
            if isinstance(st, dict) and "csv_owed" in st:
                carried[fid] = st.get("csv_owed") or None
        # Printed on EVERY pass, zero included: on the desktop a pass is usually ended by the HARD STOP
        # before any later line, and this count is the only record of the owed backlog (AR-404 O5).
        print(f"[{source}] owed to the CSV step by an earlier pass that did not reach it: "
              f"{len(carried):,} flow(s) {sorted(carried)[:10]}", flush=True)

    def _report() -> dict:
        """Result.changed_keys: the marks carried in, then this pass's merge-measured changed flows."""
        return {**carried, **changed_flows}

    if bounded_merge and not checkpoint_every:
        # The timeout handling below that keeps a hard per-unit limit from being booked as one
        # more failed flow is tied to checkpointing, so the bounded merge (the path a timeout
        # most often lands in) is refused without it (DeepSeek advisory review F2, 2026-09-15).
        raise ValueError("run_giant: bounded_merge=True requires checkpoint_every")

    def _merge(out_path, table, **kw):
        # bounded_merge=False is the pre-existing call, unchanged.
        if bounded_merge:
            return merge.merge_and_write_bounded(out_path, table, **kw)
        return merge.merge_and_write(out_path, table, mode="merge", **kw)

    def _checkpoint(done: int, why: str) -> None:
        try:
            save_state(source_dir, state)
        except Exception as e:                          # noqa: BLE001
            if _is_unit_timeout(e):
                raise
            print(f"[{source}] checkpoint ({why}) after {done:,} flow(s) NOT saved "
                  f"({type(e).__name__}: {str(e)[:120]}); the sweep continues and the "
                  f"end-of-run save still runs", flush=True)

    # The flow whose attempt _record_attempt wrote (retry_slice only), settled when its outcome is
    # in: every outcome branch below ends with _pause(), the raising paths do not.
    cur: dict = {"fid": None}
    slice_spent = [0.0]
    slice_skipped: list = []
    queue = list(selected)      # the flows of this pass; a queued flow is added again at the end
    queued: dict = {}           # flow -> [tickets, the time of the last one]

    def _settle():
        fid_ = cur["fid"]
        cur["fid"] = None
        status_, kind_ = _settle_attempt(state, fid_, tally)
        if cur.get("slice"):
            dur = _clock() - cur["t0"]
            slice_spent[0] += dur
            print(f"[{source}] retry {fid_}: {status_} ({kind_}), {dur:.1f}s including the state "
                  f"save of {cur['save']:.1f}s", flush=True)

    # The two places in the loop that spend real time OUTSIDE every per-flow handler: the
    # rate pause and the stored-footer read (a whole-object GET under r2). A timeout landing
    # in either used to end the sweep without the timeout checkpoint (2026-09-14 review).
    # Behaviour is otherwise unchanged: everything still propagates.
    # flow_log: the flow whose start line was printed and whose done line is still owed.
    timed: dict = {"fid": None}

    def _flow_done():
        fid_ = timed["fid"]
        timed["fid"] = None
        rows = timed.get("rows")
        print(f"[{source}] flow {timed['k']:,}/{len(queue):,} done {fid_}: "
              f"{(state.get(fid_) or {}).get('status')}, "
              f"{(f'{rows:,}' if isinstance(rows, int) else '-')} rows fetched, "
              f"{time.time() - timed['t0']:.1f}s", flush=True)

    def _pause():
        if flow_log and timed["fid"] is not None:
            _flow_done()
        if cur["fid"] is not None:
            _settle()
        try:
            time.sleep(rate)
        except Exception as e:                          # noqa: BLE001
            if checkpoint_every and _is_unit_timeout(e):
                _checkpoint(n_done, "unit timeout")
            raise

    def _wait_for(fid_):
        """Not earlier than QUEUED_WAITS seconds after the flow's last ticket. A limit that fires here is saved as in _pause."""
        n, at = queued[fid_]
        try:
            time.sleep(max(0.0, QUEUED_WAITS[n - 1] - (_clock() - at)))
        except Exception as e:                          # noqa: BLE001
            if checkpoint_every and _is_unit_timeout(e):
                _checkpoint(n_done - 1, "unit timeout")
            raise

    def _presave():
        # The whole state file is PUT before a retry-slice flow's fetch, so even a hard kill during
        # a known-risky flow leaves its attempt recorded. Timed into the flow's log line.
        t = _clock()
        try:
            _checkpoint(n_done - 1, "retry slice")
        except Exception as e:                          # noqa: BLE001
            if _is_unit_timeout(e):
                _checkpoint(n_done - 1, "unit timeout")
            raise
        finally:
            cur["save"] = _clock() - t

    def _stored_max(out_path):
        try:
            return _max_obs_date(out_path)
        except Exception as e:                          # noqa: BLE001
            if checkpoint_every and _is_unit_timeout(e):
                _checkpoint(n_done - 1, "unit timeout")
            raise

    limit_note = None      # set below when the hard limit ended the sweep and the changed set goes on
    save_note = None       # set below when the final save failed and the changed set goes on
    not_started = None     # the flow the check below stopped BEFORE, when it ends the sweep
    try:
        for n_done, fid in enumerate(queue, 1):
            # A LIMIT THAT FIRED AND WAS NOT DELIVERED ENDS THE SWEEP AT THE NEXT FLOW (report_changed_flows
            # only). The alarm sets the orchestrator's flag before it raises, and a library can swallow the
            # raise (an alarm inside an R2 request can be retried away). The sweep then ran on until some
            # later error ended the unit with nothing derived. Here it ends between two flows instead: the
            # flows done are saved and the UnitTimeout goes to the handler below, as if delivered now.
            if report_changed_flows and n_done > 1 and _flag_fired():
                if checkpoint_every:
                    _checkpoint(n_done - 1, "unit timeout")
                not_started = n_done
                raise _undelivered_limit(n_done - 1, len(queue))
            if fid in queued:
                _wait_for(fid)
            in_slice = plan is not None and fid in plan["slice"] and fid not in queued
            if in_slice and slice_spent[0] >= RETRY_SLICE_SECONDS:
                # the slice's time is spent: this flow stays due, untouched, for a later pass
                slice_skipped.append(fid)
                continue
            if plan is not None:
                # BEFORE the periodic checkpoint, so that checkpoint carries this attempt too
                _record_attempt(state, fid, catalog[fid])
                cur.update(fid=fid, t0=_clock(), save=0.0, slice=in_slice)
            # CHECKPOINT (opt-in): n_done - 1 flows are complete at this point. Without it the only
            # save_state is the one after the loop, which a killed or SIGALRM-interrupted sweep never
            # reaches (see the checkpoint_every note in the docstring).
            if in_slice:
                _presave()                  # a whole-state save, so it also stands for the periodic one
            elif checkpoint_every and n_done > 1 and (n_done - 1) % checkpoint_every == 0:
                _checkpoint(n_done - 1, "periodic")
            elif owed_marks and plan is not None and n_done == 1:
                # THE FIRST FLOW TOO (owed_marks + retry_slice, oecd). The periodic checkpoint first runs
                # before flow 2, so a fresh flow 1 that a kill ends kept its recorded attempt in memory
                # only: it was flow 1 of every later pass, killed in the same place (AR-404 stall_first).
                _checkpoint(0, "before the first flow")
            # Every 25 flows, and always on the last one. Bounded on purpose: one line per flow
            # would bury a 1,400-flow sweep's real events in noise.
            if n_done % 25 == 0 or n_done == len(queue):
                print(f"[{source}] {n_done:,}/{len(queue):,} flows — "
                      f"+{tally.added:,} rows, {tally.empty:,} quiet, "
                      f"{tally.transient:,} transient, {tally.structural:,} structural, "
                      f"{time.time() - t_start:,.0f}s", flush=True)
            meta = catalog[fid]
            out_path = os.path.join(source_dir, meta["filename"])
            if flow_log:
                # The start line comes BEFORE the stored-footer read and the fetch, so a flow that a kill
                # ends is still on record with its start time (see flow_log in the docstring).
                timed.update(fid=fid, k=n_done, t0=time.time(), rows=None)
                print(f"[{source}] flow {n_done:,}/{len(queue):,} start {fid} at "
                      f"{time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(timed['t0']))}Z "
                      f"(unit +{timed['t0'] - t_start:,.0f}s)", flush=True)
            since = sane_since(_stored_max(out_path))
            flow_st = dict(state.get(fid, {}))
            try:
                table, status = fetch_flow(fid, meta, since, sess)
                if flow_log and isinstance(table, pa.Table):
                    timed["rows"] = table.num_rows
            except TransientError as e:
                if checkpoint_every and _is_unit_timeout(e):
                    # Raised after the unit's alarm fired: the timeout in another form, not this flow's
                    # failure (DeepSeek advisory review F2, 2026-09-15).
                    _checkpoint(n_done - 1, "unit timeout")
                    raise
                if isinstance(e, Queued):
                    n = queued.get(fid, (0, 0))[0] + 1
                    queued[fid] = (n, _clock())
                    if n <= len(QUEUED_WAITS):
                        # Not a failure yet, nothing is counted. A pass that ends before the second ask leaves
                        # ASK_AGAIN: the next pass takes the flow as a changed one, not through the retry slice.
                        flow_st["status"] = ASK_AGAIN
                        queue.append(fid)
                    else:
                        flow_st.update(status="transient_fail", fail_kind="queued", error=str(e)[:200])
                        tally.transient_unit(f"{fid}: {str(e)[-60:]}")
                    state[fid] = flow_st
                    _pause()
                    continue
                # NAME THE FLOW. _giant drives the biggest sources (oecd et al) over `selected`
                # flows, so an unlabelled count is the least actionable row in the system: hundreds
                # of flows, one number, five different causes below.
                tally.transient_unit(f"{fid}: {str(e)[-60:]}")
                flow_st.update(status="transient_fail", error=str(e)[:200])  # vintage NOT advanced -> reselected next tick
                state[fid] = flow_st
                _pause()
                continue
            except DefinitiveError as e:
                if checkpoint_every and _is_unit_timeout(e):
                    _checkpoint(n_done - 1, "unit timeout")   # see the TransientError handler
                    raise
                # A structural/hard error on ONE flow must not abort the whole giant.
                tally.structural_unit(f"{fid}: {str(e)[-60:]}")
                flow_st.update(status="definitive_fail", error=str(e)[:200])
                state[fid] = flow_st
                _pause()
                continue
            except Exception as e:                      # noqa: BLE001
                # NEITHER OF THE TWO HANDLERS ABOVE CATCHES AN UNEXPECTED ERROR, AND ONE FLOW
                # THEN KILLS THE SWEEP. On 2026-08-24 a single Eurostat flow raised _csv.Error
                # - not a TransientError, not a DefinitiveError - so it escaped run_giant,
                # skipped save_state below, and surfaced in orchestrate.py's blanket handler as
                # "UNEXPECTED:..." with NO flow id. 50 of 400 flows had been merged; the other
                # ~350 were abandoned, and the log never named the culprit.
                #
                # Transient, not structural, deliberately: the vintage is NOT advanced, so the
                # flow is reselected next tick, and _common.finalize does not downgrade the
                # whole source on a transient count the way it can on a structural one. This
                # recovers no rows by itself - it converts a run-killing crash into one named,
                # retryable flow.
                if checkpoint_every and _is_unit_timeout(e):
                    # The orchestrator's hard per-unit limit is NOT one more transient flow: booking
                    # it here let the sweep run on past the cap (2026-09-14 review). Save what is
                    # done, then let it end the unit as the orchestrator intends.
                    _checkpoint(n_done - 1, "unit timeout")
                    raise
                tally.transient_unit(f"{fid}: UNEXPECTED {type(e).__name__}: {str(e)[-60:]}")
                flow_st.update(status="transient_fail", error=f"{type(e).__name__}: {str(e)}"[:200])
                state[fid] = flow_st
                _pause()
                continue

            if status == "too_big":
                if plan is None:
                    # without the retry slice, as before: one failed flow, fetched again next pass
                    tally.transient_unit(f"{fid}: too big for the runner")
                    flow_st.update(status="transient_fail")
                    state[fid] = flow_st
                    _pause()
                    continue
                # TOO BIG FOR THE RUNNER: booked with the ceiling and parser it was refused under,
                # never fetched again until one of them or the release changes (_too_big_rearmed). `vintage` is NOT
                # written: it means the stored data matches that upstream version, and here it does
                # not - and code without this booking re-fetches a moved vintage and fails loudly.
                info = table if isinstance(table, dict) else {}
                flow_st.update(status="too_big", too_big_rows=info.get("rows"),
                               too_big_ceiling=retry_slice.get("ceiling"),
                               too_big_parser=retry_slice.get("parser"),
                               too_big_vintage=meta.get("vintage"),
                               too_big_at=_utcnow().isoformat(timespec="seconds"))
                state[fid] = flow_st
                _pause()
                continue
            if status == "transient":
                why = (table.get("why") if isinstance(table, dict) else None) or "fetch_flow reported transient"
                tally.transient_unit(f"{fid}: {why}")
                flow_st.update(status="transient_fail", error=why[:200])
                state[fid] = flow_st
                _pause()
                continue
            if status == "ok" and guard_key_dims and table is not None and table.num_rows:
                try:
                    changed_dims = _dims_changed(out_path, table)
                    if changed_dims:
                        table, status = {"why": changed_dims}, "structural"
                except Exception as e:                  # noqa: BLE001
                    if checkpoint_every and _is_unit_timeout(e):
                        _checkpoint(n_done - 1, "unit timeout")
                        raise
                    # Not judged = not merged, and the vintage stays: the flow is tried again. It must end HERE. The
                    # `transient` branch is above, and further down a flow without a table counts as quiet, takes
                    # the new vintage, and the release is never fetched.
                    print(f"[{source}] {fid}: the stored keys could not be read ({type(e).__name__}: "
                          f"{str(e)[:120]}); not merged", flush=True)
                    tally.transient_unit(f"{fid}: stored keys not read: {type(e).__name__}")
                    flow_st.update(status="transient_fail", error=f"stored keys not read: {type(e).__name__}")
                    state[fid] = flow_st
                    _pause()
                    continue
            if status == "structural":
                why = (table.get("why") if isinstance(table, dict) else None) or "fetch_flow reported structural"
                tally.structural_unit(f"{fid}: {why}")
                flow_st.update(status="definitive_fail", error=why[:200])
                state[fid] = flow_st
                _pause()
                continue
            if status == "no_time_dimension":
                # The flow's export has no TIME_PERIOD column — its DSD declares no SDMX
                # TimeDimension. abs.py's predicate decides what that MEANS (R523): on a flow
                # that PREVIOUSLY had rows it is a genuine break (the column vanished from under
                # data we hold); on a flow that never had rows it is a dataset outside the
                # series model, and calling it a break made finalize() raise on every oecd run —
                # 60 permanent flows reddening a 1,545-flow giant for weeks.
                #
                # The predicate reads the store directly (a cheap parquet-footer read through
                # blob). NOT `since`: sane_since() ALSO returns None when a has-rows store's max
                # date is corrupt far-future, which would misfile a genuine break as
                # outside-the-model — the exact conflation this branch exists to avoid.
                if _stored_max(out_path) is not None:
                    tally.structural_unit(
                        f"{fid}: TIME_PERIOD column GONE from a flow that has rows (break)")
                    flow_st.update(status="definitive_fail", error="TIME_PERIOD column gone from a flow that has rows")
                else:
                    tally.no_time_unit(fid)
                    # Advance the vintage: re-probe only when the publisher republishes the
                    # dataset, instead of re-fetching a permanent condition every tick.
                    flow_st.update(status="no_time_dimension", vintage=meta.get("vintage"))
                state[fid] = flow_st
                _pause()
                continue
            if (status != "no_change" and (table is None or table.num_rows == 0) and since is not None
                    and _stored_max(out_path) is not None):
                # WE HOLD ROWS OF IT AND ASKED FROM A DAY THAT WE HOLD, so the answer must have at least one row. Until
                # 2026-12-24 this counted as quiet and took the new vintage: a 404 for a table that moved looked like
                # "no new data". The vintage stays now. The first time a later pass asks again (ASK_AGAIN), the second
                # time in a row it is a named failure, unless a person wrote the flow in _ended_tables.
                said, before = "an answer without a row", tally.missing
                if not flow_st.pop("no_rows", None):
                    print(f"[{source}] {fid}: {said}, stored rows kept; a later pass asks again", flush=True)
                    tally.empty_unit()
                    flow_st.update(status=ASK_AGAIN, no_rows=1)
                else:
                    tally.missing_unit(source, fid, said, held=True)
                    if tally.missing > before:
                        flow_st.update(status="transient_fail", error=said + ", stored rows kept", no_rows=1)
                    else:
                        flow_st.update(status="empty", vintage=meta.get("vintage"))
                state[fid] = flow_st
                _pause()
                continue
            if status in ("empty", "no_change") or table is None or table.num_rows == 0:
                # 200 with no NEW rows in the tail = genuine quiet flow; SAFE to advance the
                # change-feed vintage (we proved upstream's catalogue token == fetched data).
                tally.empty_unit()
                flow_st.update(status="empty", vintage=meta.get("vintage"))
                state[fid] = flow_st
                _pause()
                continue

            # status == "ok": merge the tail into the per-flow parquet (never-shrink/dedup).
            try:
                if report_changed_flows:
                    # MERGE-MEASURED CHANGE, ONE BIT PER FLOW. The report names the keys whose
                    # served value this write changed (merge.py `_same_vals`: bitwise, so a
                    # same-period revision counts and an idempotent re-fetch reports {}). The
                    # flow is the derive unit for a grouped source, so any non-empty report
                    # marks the flow.
                    # PRE-CHECK, NOT A FALLBACK (design review change 2). The report refuses
                    # BEFORE any I/O above merge.CHANGED_KEYS_CAP new rows; asking and catching
                    # would have to tell that ValueError from any other, and a ValueError that
                    # escapes this block skips save_state and books the whole source
                    # transient_fail — the 2026-08-24 class handled above. One call per flow, no
                    # exception path. The dedup-key refusal is unreachable here: every giant
                    # fetch_flow builds (series_key, obs_date, value) itself.
                    if table.num_rows <= merge.CHANGED_KEYS_CAP:
                        n, last, _rep = _merge(out_path, table, min_ratio=min_ratio,
                                               report_changed_keys=True,
                                               changed_keys_cap=merge.CHANGED_KEYS_CAP)
                        _flow_changed = bool(_rep)
                        _when = (max((str(v) for v in _rep.values() if v), default=None)
                                 or (str(last) if last else None))
                        merged_n += 1
                    else:
                        over_cap_n += 1
                        merged_n += 1
                        # OVER-report above the cap: the cost is one identical re-derive of
                        # this flow; a silent under-report is the disease this channel cures.
                        print(f"[{source}] {fid}: {table.num_rows:,} new rows exceed the "
                              f"changed-flow report cap ({merge.CHANGED_KEYS_CAP:,}) — merged "
                              f"without the report; flow treated as CHANGED", flush=True)
                        n, last = _merge(out_path, table, min_ratio=min_ratio)
                        _flow_changed, _when = True, (str(last) if last else None)
                    if _flow_changed:
                        changed_flows[fid] = _when
                        if owed_marks:
                            # IN THE SAME ROW UPDATE AS THE NEW VINTAGE (below): a checkpoint that saves
                            # one saves the other. The value is the changed set's date, "" for None.
                            flow_st["csv_owed"] = _when or ""
                else:
                    n, last = _merge(out_path, table, min_ratio=min_ratio)
            except DefinitiveError as e:
                if checkpoint_every and _is_unit_timeout(e):
                    # A merge refusal raised after the unit's alarm fired (a spill or download error
                    # DuckDB reports instead of the interruption) ends the unit, not one flow.
                    _checkpoint(n_done - 1, "unit timeout")
                    raise
                # A would-shrink / column-drop / 0-row merge: keep old data, surface partial,
                # do NOT advance vintage so it is reattempted (could be a truncated upstream).
                # WHICH guard tripped is the difference between "upstream truncated" and "we broke
                # the schema", so carry the merge's own message.
                tally.transient_unit(f"{fid}: merge guard — {str(e)[-60:]}")
                flow_st.update(status="partial", error=str(e)[:200])
                state[fid] = flow_st
                _pause()
                continue
            except Exception as e:                      # noqa: BLE001
                if checkpoint_every and _is_unit_timeout(e):
                    _checkpoint(n_done - 1, "unit timeout")
                    raise
                if not bounded_merge:
                    raise                               # other callers: unchanged
                # The bounded merge has more ways to fail than the in-memory one: an R2 download,
                # a DuckDB spill that runs out of disk, the Windows replace race. None of them
                # publishes anything, so one flow is retried next tick instead of the sweep ending
                # here and the same flow ending the next sweep too (2026-09-14 review).
                tally.transient_unit(f"{fid}: merge UNEXPECTED {type(e).__name__}: {str(e)[-60:]}")
                flow_st.update(status="transient_fail", error=f"merge {type(e).__name__}: {str(e)}"[:200])
                state[fid] = flow_st
                _pause()
                continue

            added = table.num_rows
            tally.added_unit(added)
            total_rows += n
            if last and (max_last is None or str(last) > str(max_last)):
                max_last = str(last)
            flow_st.pop("no_rows", None)
            flow_st.update(status="ok", vintage=meta.get("vintage"), last_obs_date=last,
                           obs_count=n)
            state[fid] = flow_st
            _pause()
    except Exception as e:                              # noqa: BLE001
        # THE HARD LIMIT ENDS THE SWEEP, NOT THE HAND-OVER (report_changed_flows only). The handlers
        # above save a checkpoint and raise the limit again. The orchestrator then records the unit
        # as transient_fail and runs no CSV step, so the flows this pass had merged with a change
        # were never derived: their saved vintage keeps them out of the next selection, and a
        # re-fetch merges equal rows and reports no change. So when the limit fires and at least one
        # changed flow is in hand, the loop ends here and the function returns `transient_fail` with
        # that set: the CSV step runs in this pass, while the merged files are on this machine.
        # The status is the one a raised limit gets, so the schedule does not change: the unit is
        # due again at the next run. Everything else is raised as before: a caller without the
        # opt-in, a limit with nothing changed yet, and any error that is not the limit.
        if not (report_changed_flows and changed_flows and _hard_limit_fired(e)):
            raise
        if not_started == n_done:
            where = (f"after {n_done - 1:,} of {len(queue):,} flows (flow {n_done:,} was not "
                     f"started)")
        else:
            where = f"in flow {n_done:,} of {len(queue):,}"
        limit_note = (f"hard limit reached {where} ({type(e).__name__}): the sweep stopped there, "
                      f"{len(changed_flows):,} changed flow(s) go to the CSV step and the rest is "
                      f"fetched in a later pass (+{tally.added} rows)")
        print(f"[{source}] {limit_note}", flush=True)

    # Mark flows present in the catalogue but never touched (not selected) so first-ever
    # runs don't perpetually re-select everything: only flows we DIDN'T select keep their
    # prior state; brand-new-but-unselected (cap overflow) stay absent -> reselected.
    if owed_marks:
        # CLEARED ONLY HERE, in the save of a pass that returns them to the CSV step below (every return
        # after this point carries changed_flows). The checkpoints above keep the marks. If this save
        # fails, the stored copy still holds them and a later pass reports them again.
        for fid in _report():
            if isinstance(state.get(fid), dict) and "csv_owed" in state[fid]:
                state[fid] = {k: v for k, v in state[fid].items() if k != "csv_owed"}
    try:
        save_state(source_dir, state)
    except Exception as e:                              # noqa: BLE001
        # A FAILED FINAL SAVE MUST NOT DROP THE CHANGED SET (report_changed_flows only). Raising
        # here books the unit transient_fail with no CSV step, and the set is gone with the
        # process. With a changed set in hand the function returns `transient_fail` with it and says
        # the save failed. The flows whose state was not saved are selected again next tick and merge
        # equal rows. Without the opt-in, or with nothing changed, the error is raised as before.
        if not (report_changed_flows and changed_flows):
            raise
        if limit_note is None and _hard_limit_fired(e):
            limit_note = (f"hard limit reached during the final save, after {len(selected):,} of "
                          f"{len(selected):,} flows ({type(e).__name__}): {len(changed_flows):,} "
                          f"changed flow(s) go to the CSV step (+{tally.added} rows)")
        save_note = (f"the state file was NOT saved ({type(e).__name__}: {str(e)[:120]}), flows "
                     f"since the last saved checkpoint are fetched again in a later pass")
        print(f"[{source}] {save_note}; {len(changed_flows):,} changed flow(s) still go to the "
              f"CSV step", flush=True)

    if queued:
        still = sorted(f for f in queued if (state.get(f) or {}).get("status") not in _LAST_ATTEMPT_DONE)
        print(f"[{source}] queued by the publisher and asked again at the end of the pass: {len(queued):,} flow(s); "
              f"{len(still):,} still without data {still[:20]}", flush=True)

    if report_changed_flows:
        # THE LINE THE ROLLOUT EVIDENCE IS READ FROM (final-diff review, condition 3): the
        # orchestrator prints "mapped N" only on its fallback tier, so without this a clean tick
        # leaves no number to compare the derived count against.
        print(f"[{source}] changed flows (merge-measured): {len(changed_flows):,} of "
              f"{merged_n:,} merged ({over_cap_n:,} over the report cap, reported as changed)"
              + (f"; {len(carried):,} carried from an earlier pass's owed mark" if owed_marks else ""),
              flush=True)

    # retry_slice: what this pass left unattempted among the failed and too_big flows. A pass that
    # left any never returns ok (below): "Nothing is ever laundered into ok" holds with back-off too.
    retry_note, unresolved = (_retry_note(plan, state, catalog, slice_skipped,
                                          too_big_clause=_too_big_clause) if plan is not None
                              else (None, False))
    if retry_note:
        print(f"[{source}] {retry_note}", flush=True)

    def _with_note(text):
        return " - ".join(x for x in (text, retry_note) if x)

    if limit_note or save_note:
        # Only reached with the opt-in and a changed set (see the two handlers above).
        # `transient_fail`, the status these ends were recorded with before: no success, no vintage
        # advance, and due again at the next run. The changed set is what is new: the orchestrator
        # derives its CSVs in this pass (orchestrate._should_derive_csvs).
        if limit_note:
            _answer_hard_limit()
        return Result(status="transient_fail", obs=total_rows, last_obs_date=max_last,
                      new_vintage=_catalog_token(catalog), changed_keys=_report(),
                      error=_with_note(" - ".join(x for x in (limit_note, save_note) if x)))

    if capped:
        # We deliberately fetched only a slice of a very large changed set. Never laundered into
        # ok: the source is not stamped fresh. The fetched slice's changes are real and derivable
        # now; the remainder is selected again by a later pass. A dict here (even empty) is honest
        # for the flows this run merged - it says nothing about the flows it never reached.
        #
        # WHICH LATER PASS. A `partial` unit with no recorded success is due again only after
        # min(cadence, PARTIAL_RETRY_DAYS) days (base.Strategy.is_due) - eurostat waited 6.3 days
        # after the capped pass of 2026-10-06. So, for a caller that reports its changed flows,
        # a capped pass that (1) left FRESH changes beyond the cap and (2) itself merged at least
        # one flow that changed served data returns `transient_fail` with its changed set: the
        # CSV step runs (orchestrate._should_derive_csvs), no success is set, no vintage advances,
        # and the unit is due at the next run. (1) keeps a pass whose remainder is only retries -
        # flows that failed last time - on the partial clock. (2) is a NO-PROGRESS guard: a pass
        # whose selected flows all failed (a head of permanently failing flows, or a publisher
        # outage) must not be due at every run while it advances nothing; such a pass keeps the
        # partial clock, as before this change. "Due at the next run" says when the unit runs
        # again; it does not promise that the next run reaches the flows beyond the cap.
        # changed_flows is filled only with report_changed_flows=True, so a caller without the opt-in
        # (oecd) always takes the partial return below.
        unfinished = bool(beyond_fresh and changed_flows)
        print(f"[{source}] capped at {len(selected):,} flows: beyond the cap {beyond_fresh:,} "
              f"changed or new flow(s) and {beyond_retry:,} retry flow(s); this pass merged "
              f"{len(changed_flows):,} changed flow(s) -> "
              f"{'due at the next run' if unfinished else 'partial'}", flush=True)
        if unfinished:
            return Result(status="transient_fail", obs=total_rows, last_obs_date=max_last,
                          new_vintage=_catalog_token(catalog), changed_keys=_report(),
                          error=_with_note(
                              f"selected>cap: fetched {len(selected):,} flows; {beyond_fresh:,} "
                              f"changed or new and {beyond_retry:,} retry flow(s) wait beyond the "
                              f"cap; the unit is due again at the next run (+{tally.added} rows)"))
        return Result(status="partial", obs=total_rows, last_obs_date=max_last,
                      new_vintage=_catalog_token(catalog),
                      changed_keys=(_report() if report_changed_flows else None),
                      error=_with_note(
                          f"selected>cap: fetched {len(selected):,} flows; {beyond_fresh:,} "
                          f"changed or new and {beyond_retry:,} retry flow(s) wait beyond the "
                          f"cap (+{tally.added} rows)"))

    # finalize() raises structural DefinitiveError if every sub-unit broke; returns
    # partial if any transient; else ok/no_change. empty_window_floor guards a giant
    # where a handful of selected flows all happen to be quiet (legit), but a wholesale
    # all-empty over many flows is a structural break.
    try:
        res = finalize(tally, total_rows, max_last, source=source,
                       empty_window_floor=max(10, len(selected) // 2))
    except DefinitiveError as e:
        # _report(), not changed_flows: a pass that carried owed marks has CLEARED them in its final save
        # above, so it must hand them to the CSV step even when it merged nothing itself (AR-404 O3).
        if not (report_changed_flows and _report()):
            raise
        # THE CHANGED SET MUST SURVIVE finalize()'s STRUCTURAL RAISE (design review change 1).
        # finalize raises on ANY structural sub-unit and the orchestrator maps that to
        # `partial` with no derive — so the flows this run DID merge would stay unserved until
        # a manual campaign. For eurostat that path is the COMMON one, not the edge: its
        # "structural" is mostly a transient publisher response (HTTP 200 + a 381-byte SOAP
        # envelope, then 23.9 MB of CSV seconds later; ~10% of flows per tick, so an n-flow
        # tick is clean with probability 0.9^n). Same recorded outcome as the raise — partial,
        # vintage un-bumped, no last_success, the same error text — plus the derive of what
        # merged. Re-raised unchanged when nothing merged, or without the opt-in.
        print(f"[{source}] finalize raised structural with {len(_report()):,} merged "
              f"flow(s) to derive — returning partial WITH the changed set: {str(e)[:120]}",
              flush=True)
        return Result(status="partial", obs=total_rows, last_obs_date=max_last,
                      new_vintage=_catalog_token(catalog), error=_with_note(str(e)),
                      changed_keys=_report())
    # carry a catalogue-level vintage token so detect_change can cheaply short-circuit
    # next tick when the whole catalogue is unmoved.
    res.new_vintage = _catalog_token(catalog)
    if report_changed_flows:
        res.changed_keys = _report()          # {} when every merge was idempotent — honoured
    if carried and res.status == "no_change":
        # A QUIET PASS THAT CARRIED OWED MARKS (AR-404 O3). no_change runs no CSV step
        # (orchestrate._should_derive_csvs), and this pass's final save has cleared the marks, so the
        # owed flows would be lost. `ok` is the same outcome for the schedule and the success time
        # (both are a clean pass) and it does run the CSV step for the carried flows.
        res.status = "ok"
    if retry_note:
        # NEVER ok WHILE FAILED OR too_big FLOWS WAIT. With the retry slice a backed-off failure is
        # not attempted, so it is not in the tally, and finalize would return ok: last_success set,
        # the monthly clock (28 days) instead of the partial one, and health OK while flows fail.
        if unresolved and res.status in ("ok", "no_change"):
            res.status = "partial"
        res.error = _with_note(res.error)
    return res


def _catalog_token(catalog: dict) -> str:
    """A cheap stable token over the whole catalogue's per-flow vintages — changes iff
    ANY flow's last-update/version moved. Lets detect_change skip a no-op tick."""
    import hashlib
    h = hashlib.sha256()
    for fid in sorted(catalog):
        h.update(fid.encode("utf-8"))
        h.update(b"=")
        h.update(str(catalog[fid].get("vintage")).encode("utf-8"))
        h.update(b";")
    return "cat:" + h.hexdigest()[:16]
