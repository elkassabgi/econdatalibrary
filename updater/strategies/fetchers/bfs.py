"""S3 (sdmx_delta) fetcher — Swiss Federal Statistical Office (BFS/OFS), PxWeb. No key.

Layout (set by jobs/ingest_bfs.py): a SINGLE parquet under clean_full/bfs/bfs.parquet
with schema (series_key, obs_date, value).  series_key is the composite the ingester
wrote: "BFS:{dbid}:{varcode}={valcode}:{varcode}={valcode}:..." (every non-time
dimension, in declaration order), obs_date = the parsed time period (annual codes ->
Dec-31, monthly "YYYYMnn" -> 1st, quarterly "YYYYQn"/"YYYYKn" -> quarter-start, ...).

SUB-UNIT = one PxWeb table (dbid).  BFS exposes ~654 tables via the catalog
  GET /api/v1/en/                                      -> [{dbid, text}, ...]
and serves table metadata + data from the GERMAN endpoint (the EN endpoint 400s on
individual tables):
  GET  /api/v1/de/{dbid}/{dbid}.px/                    -> {title, variables:[...]}
  POST /api/v1/de/{dbid}/{dbid}.px/  {query, response} -> JSON-stat2

DATE-TAIL (PxWeb has no ?startPeriod; the time DIMENSION is restricted in the POST
query instead).  For each dbid we read the existing parquet's max(obs_date) for that
dbid's series_key prefix, then build the query EXACTLY as the ingester did — the
selection branch (all-cells vs aggregate-only) is decided on the FULL cell count so
the produced series_key matches the on-disk key byte-for-byte — but the TIME variable
is restricted to only the period codes whose parsed date is >= the stored max (the
boundary period is re-requested so an in-place revision of the latest value is caught;
merge dedups the overlap).  A table whose time variable has NO code >= our stored max
is legitimately quiet (upstream hasn't published a newer period) -> empty, no request.

REUSE: catalog enumeration, metadata/data endpoints, MAX_CELLS branch, is_time_dim,
parse_date and parse_jsonstat2_bfs are taken verbatim from jobs/ingest_bfs.py (imported
by file path) so this fetcher never re-discovers structure or re-implements the parser.

MERGE: all new rows across all dbids are accumulated and published with ONE
merge.merge_and_write(path, tbl, mode="merge", dedup_keys=("series_key","obs_date")) —
atomic, dedup (new wins on revision), never-shrink.  The fetcher never writes parquet
itself.

HONEST STATUS (Tally + finalize):
  per dbid (sub-unit) we record on a Tally:
    added_unit(n)     rows merged / a 200 that parsed rows for a new period
    empty_unit()      no time code >= stored max (quiet), or a new-table full fetch
                      that legitimately returned no usable rows / 400 too-large after
                      backing off, or a refused query for a table with no stored rows
    missing_unit()    a refused query (400/403/404) for a table that we hold -> named, partial
    transient_unit()  timeout / 5xx / 429 / network on the meta GET or data POST
    structural_unit() a 200 whose JSON-stat2 envelope is present but parses 0 rows
                      from a non-trivial selection (schema/structural break)
  finalize() -> 'ok'/'no_change' only when nothing transient/structural-failed;
  'partial' on any transient (orchestrator does NOT stamp success; unit re-runs);
  DefinitiveError on a structural break or a large all-empty window.

series_cursors: {dbid: 'YYYY-MM-DD'} seeded from the on-disk frontier so a frozen
table reports its real cursor and can't hide behind the unit-level max.
"""
from __future__ import annotations
import datetime as dt
import importlib.util
import os
import re
import time

import pyarrow as pa
import pyarrow.compute as pc
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._table_width import Narrow, Width
from ._common import (Deadline, Tally, finalize, load_rotation, parse_retry_after_s,
                      rotate_after, sane_since, save_rotation,
                      structural_on_zero_rows)

import sys
# The shared value-first PxWeb time-axis resolver lives in this repo's core/ package
# (core/pxweb.py). Derive the repo root from __file__ — updater/strategies/fetchers/ is
# four levels below it — so `from core import pxweb` resolves to THIS checkout's copy both
# when the updater imports this fetcher as a package and if it is loaded standalone. No
# hardcoded ROOT: only the worktree carries core/pxweb.py on this branch (same __file__
# convention as jobs/ingest_hagstofa.py and tools/pxweb_regression.py).
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
from core import pxweb as _pxweb

UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
BASE_EN = "https://www.pxweb.bfs.admin.ch/api/v1/en"   # table listing
BASE_DE = "https://www.pxweb.bfs.admin.ch/api/v1/de"   # metadata + data queries
SOURCE = "bfs"
DEDUP = ("series_key", "obs_date")
MAX_CELLS = 100_000
RATE = 0.3
MAX_ATTEMPTS = 4
TIMEOUT = 90
# HTTP 429 / 503: wait what the server's Retry-After asks (both RFC 9110 forms), up to this
# cap. A longer ask gives the request up at once as transient AND stops the pass (the rest is
# deferred), instead of retrying inside the server's window or asking hundreds more tables in
# it (the hagstofa #178 / ssb #177 pattern: the shared helper alone would clamp "3600" to 121 s
# and retry early). With no usable header the old back-off applies unchanged.
# Before 2026-11-11 the back-off ignored the header (1, 2, 4 s), so a 429 was retried inside
# the window the server had just asked us to wait.
RETRY_AFTER_CAP_S = 60
_RETRY_AFTER_STATUSES = (429, 503)

# PER-PASS bound on Retry-After sleeps (review AR-471 #2). The per-request cap alone allows
# 3 x 61 s = 183 s per throttled request; over ~654 tables that is ~33 h, and in the cloud
# the orchestrator's unit timeout (AQUEDUCT_UNIT_TIMEOUT_MIN, default 45) kills the pass
# first. bfs merges ONCE, at the end of the pass, so a killed pass merges nothing. The
# budget is a third of the unit timeout (900 s at 45 min): a normal pass takes ~18-20 min
# (1,087-1,221 s in the runbook's recent runs), which leaves ~10 min of margin for the
# merge. When a Retry-After wait would pass the budget, the request is given up, the rest
# of the tables are DEFERRED (not attempted, R303) and the pass merges what it has.
# The old exponential back-off (no usable header) is NOT counted here: it is unchanged.
RETRY_AFTER_PASS_FRACTION = 1 / 3
ROTATION_FILE = "_rotation.json"

# WALL-CLOCK FETCH BUDGET (2026-11-21). The Retry-After budget above bounds only the sleeps a
# throttling server asks for; nothing bounded the pass itself. BFS got slower without throttling
# anyone: pass durations in the daily runs were 1,027-1,442 s from 10-28 to 11-10, then 1,705 s
# (11-11), 1,789 s (11-12), and on 11-19, 11-20 and 11-21 the orchestrator's 45-minute unit
# timeout killed the pass (2,700 s). Because bfs merges ONCE, after the loop, each kill
# discarded the whole pass (the R249 kill=discard class) and nothing had stored since 11-12.
# Measured 2026-11-21 09:3xZ: 10 metadata GETs spread over the 628-table catalogue took
# 0.84-2.48 s each, all HTTP 200 - latency, not 429s; the [mem] trace of the three killed runs
# stays flat for the whole 45 min (review R1989), so the kill lands in the fetch loop, not in
# the store read or the merge. So the pass stops STARTING tables once this budget is spent,
# defers the rest (deferred_unit: not attempted, not a failure, R303), merges what it fetched
# and saves the rotation bookmark so the next pass starts where this one stopped (R190).
#
# THE BUDGET IS THE UNIT'S OWN WINDOW MINUS A MARGIN, not a fixed number (review R1989 #3): the
# orchestrator clamps a late unit's window to what is left of the run (_unit_window_min), and
# _melodi_state.unit_window_s() reads that (the armed alarm when one is live). The margin covers
# what can still happen after the last check: the deadline is checked before the metadata GET
# AND again before the data POST, so the worst request in flight is one POST started just before
# the deadline (MAX_ATTEMPTS x (TIMEOUT + 30 s) + back-off, ~8.1 min) plus any Retry-After sleeps
# inside it (~3.1 min), then the merge of the one ~5.4M-row store file (under 2 min on 11-12):
# ~13.2 min (review R1989 re-verify). 15 min of margin; 30 min of fetch at the usual 45-min
# window. BFS_BUDGET_MIN may LOWER it, never raise it.
BUDGET_MARGIN_MIN = 15.0
BUDGET_FLOOR_MIN = 5.0


def _budget_min() -> float:
    try:
        from ._melodi_state import unit_window_s                     # noqa: PLC0415
        window_min = unit_window_s()[0] / 60.0
    except Exception:                                                # noqa: BLE001
        window_min = 45.0
    auto = max(BUDGET_FLOOR_MIN, window_min - BUDGET_MARGIN_MIN)
    try:
        env = float(os.environ.get("BFS_BUDGET_MIN", "") or 0)
    except ValueError:
        env = 0.0
    return min(env, auto) if env > 0 else auto


def _retry_after_pass_budget_s() -> float:
    try:
        unit_min = float(os.environ.get("AQUEDUCT_UNIT_TIMEOUT_MIN", "") or 45)
    except ValueError:
        unit_min = 45.0
    return max(0.0, unit_min * 60 * RETRY_AFTER_PASS_FRACTION)


class RetryAfterStop(TransientError):
    """The server's Retry-After says stop: update() books the table transient and DEFERS the
    rest of the pass; what was fetched still merges. Raised for a Retry-After over the cap
    (the server asked for longer than we will wait, so asking 600 more tables in the same
    window is the escalation hagstofa/ssb #177 stop for) and by RetryAfterBudgetSpent."""


class RetryAfterBudgetSpent(RetryAfterStop):
    """A Retry-After wait would pass this pass's Retry-After budget."""


# --------------------------------------------------------------------------- #
# Reuse the ingester's structure/parse helpers verbatim (import by file path so
# we never re-discover or re-implement them). jobs/ingest_bfs.py runs main() only
# under __main__, so importing it is side-effect free.
# --------------------------------------------------------------------------- #
def _load_ingester():
    path = os.path.join(config.JOBS_DIR, "ingest_bfs.py")
    if not os.path.exists(path):
        raise DefinitiveError(f"bfs ingester missing: {path}")
    spec = importlib.util.spec_from_file_location("_ingest_bfs", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_ING = _load_ingester()
is_time_dim = _ING.is_time_dim
parse_date = _ING.parse_date
parse_jsonstat2_bfs = _ING.parse_jsonstat2_bfs


# --------------------------------------------------------------------------- #
# HTTP with transient/definitive discipline
# --------------------------------------------------------------------------- #
# The Retry-After READER is _common.parse_retry_after_s (#256): the one strict parser, which never
# raises (a ValueError from `isdigit(); int()` once ended a whole bfs pass - AR-471 #1, R1870), and
# which SATURATES more than 6 significant digits to RETRY_AFTER_SATURATED_S - always over this
# module's cap, so a huge value gives the request up at once and stops the pass.


def _retry_wait(sess, r, attempt, cap_backoff, what):
    """Seconds to sleep before retrying a retryable HTTP status.

    429/503 with a usable Retry-After: max(that, 1) + 1 seconds (resume just after the
    window; a past HTTP-date waits 2 s, never a negative sleep). Over RETRY_AFTER_CAP_S:
    RetryAfterStop now, no sleep - the request is given up and update() stops the pass. A wait that would
    pass the session's per-pass Retry-After budget (`sess._bfs_ra_left`, set by update()):
    RetryAfterBudgetSpent, no sleep. Otherwise (no header, a garbage header, or another
    status): the old back-off, min(2 ** attempt, cap_backoff), outside the budget."""
    if r.status_code in _RETRY_AFTER_STATUSES:
        raw = parse_retry_after_s(r)
        if raw is not None:
            if raw > RETRY_AFTER_CAP_S:
                raise RetryAfterStop(f"bfs {what}: HTTP {r.status_code} with Retry-After {raw} s "
                                     f"(over the {RETRY_AFTER_CAP_S} s cap; not retried this run)")
            wait = max(raw, 1) + 1
            left = getattr(sess, "_bfs_ra_left", None)
            if left is not None:
                if wait > left:
                    raise RetryAfterBudgetSpent(
                        f"bfs {what}: HTTP {r.status_code} Retry-After {raw} s would pass this "
                        f"pass's Retry-After budget ({max(left, 0):.0f} s left)")
                sess._bfs_ra_left = left - wait
            return wait
    return min(2 ** attempt, cap_backoff)


def _get_json(sess, url):
    """GET JSON. 200 -> obj; 400/404 -> None (table absent on this endpoint);
    timeout/5xx/429/drop/bad-json after the retry budget -> TransientError."""
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.get(url, headers=UA, timeout=TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"bfs GET {url[-60:]}: {last}")
            time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError as e:
                last = f"bad json: {e}"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"bfs GET {url[-60:]}: {last}")
                time.sleep(min(2 ** a, 20)); continue
        if r.status_code in (400, 404):
            return None
        if r.status_code in (429, 500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"bfs GET {url[-60:]}: {last}")
            time.sleep(_retry_wait(sess, r, a, 30, f"GET {url[-60:]}")); continue
        raise DefinitiveError(f"bfs GET {url[-60:]}: HTTP {r.status_code}")
    raise TransientError(f"bfs GET {url[-60:]}: {last}")


_TOO_LARGE = object()  # 403 from PxWeb = query exceeded the server cell cap


def _post_json(sess, url, body):
    """POST JSON-stat2 query. 200 -> obj; 403 -> _TOO_LARGE (query too big — the
    ingester's aggregate branch should prevent this; treat as legitimately skippable);
    400/404 -> None; timeout/5xx/429/drop/bad-json after the budget -> TransientError."""
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.post(url, json=body, headers=UA, timeout=TIMEOUT + 30)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"bfs POST {url[-60:]}: {last}")
            time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError as e:
                last = f"bad json: {e}"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"bfs POST {url[-60:]}: {last}")
                time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 403:
            return _TOO_LARGE
        if r.status_code in (400, 404):
            return None
        if r.status_code in (429, 500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"bfs POST {url[-60:]}: {last}")
            time.sleep(_retry_wait(sess, r, a, 30, f"POST {url[-60:]}")); continue
        raise DefinitiveError(f"bfs POST {url[-60:]}: HTTP {r.status_code}")
    raise TransientError(f"bfs POST {url[-60:]}: {last}")


# --------------------------------------------------------------------------- #
# Query construction — identical selection branch to the ingester, but with the
# TIME variable restricted to periods >= the stored max for this dbid.
# --------------------------------------------------------------------------- #
def _is_time_var(var) -> bool:
    """The INGESTER's per-variable time-ish test (PxWeb time flag, or a known time
    code name, or first valueText that looks like a bare year). No longer used to
    pick the axis the date-tail restricts — that is _time_var_index's job — but
    still needed for ingester keep-full PARITY: over MAX_CELLS, jobs/ingest_bfs.py
    keeps every variable this test flags at its FULL value list (that is what the
    stored series_keys cover), so the date-tail must select it identically."""
    code = var.get("code", "")
    vt = var.get("valueTexts", var.get("values", []))
    return bool(var.get("time")) or is_time_dim(code) or bool(
        vt and re.match(r"^\d{4}$", str(vt[0]).strip()))


def _time_var_index(variables):
    """Index of THE time variable, resolved exactly as parse_jsonstat2_bfs keys
    obs_date: the shared value-first resolver (core/pxweb.py) fed the same
    authoritative `time: true` code and parse_date grammar the parser is given.
    bfs is INDEX-CODED — the category CODES are positional indices ('0','1',...)
    that parse to NO date; the real period strings live in the LABELS — so we
    score each variable's valueTexts (falling back per-position to the code,
    mirroring the parser's cat_label.get(code, code)), NOT its values. The OLD
    per-variable test (_is_time_var) could flag BOTH a month axis and a year
    axis as time: the month's ">= since" filter emptied its selection (labels
    like 'Januar' parse to no date), producing a degenerate/rejected query — or
    an n_time=0 quiet verdict from whichever time-ish variable happened to be
    LAST — and the table froze silently while the parser keyed the year axis.
    Returns None when no axis carries dates at all."""
    meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
    dim_ids = [v.get("code", "") for v in variables]
    dim_texts = []
    for v in variables:
        vals = v.get("values") or []
        texts = v.get("valueTexts") or []
        dim_texts.append([str(texts[i]) if i < len(texts) else str(vals[i])
                          for i in range(len(vals))])
    return _pxweb.resolve_time_dim(dim_ids, dim_texts,
                                   meta_time_code=meta_time_code, parse_fn=parse_date)


def _build_query(variables, since_max: dt.date | None):
    """Reproduce the ingester's per-variable selection on the FULL cell count, then
    restrict THE time variable — the axis parse_jsonstat2_bfs keys obs_date on
    (_time_var_index) — to codes whose parsed date is >= since_max (boundary
    re-fetched for revisions). Returns (query_vars, n_new_time_codes).

    Variables the ingester's own time-ish test flags (_is_time_var) keep their FULL
    value list in the over-MAX_CELLS branch exactly as jobs/ingest_bfs.py does —
    including a demoted second time-ish axis (e.g. the month axis of a month+year
    cube), whose stored series_keys cover every value.

    n_new_time_codes is the count of selected time codes after restriction; 0 means
    upstream has no period >= our stored max -> legitimately quiet (skip the POST)."""
    time_idx = _time_var_index(variables)

    total_cells = 1
    for v in variables:
        total_cells *= max(len(v.get("values", [])), 1)

    query_vars = []
    n_time = None
    legacy_timeish_present = False
    for vi, var in enumerate(variables):
        vals = var.get("values", [])
        if not vals:
            continue
        code = var.get("code", "")
        legacy_timeish = _is_time_var(var)
        if legacy_timeish:
            legacy_timeish_present = True
        is_time = (vi == time_idx)

        if total_cells <= MAX_CELLS:
            selected = list(vals)
        else:
            if legacy_timeish or is_time:
                selected = list(vals)
            else:
                agg = [x for x in vals if str(x).lower() in ("tot", "total", "0", "all", "t")]
                selected = agg[:1] if agg else vals[:1]

        if is_time:
            if since_max is not None:
                kept = []
                for code_val in selected:
                    d = parse_date(str(code_val))
                    # Fall back to valueText if the code itself doesn't parse.
                    if d is None:
                        vt = var.get("valueTexts", [])
                        # align valueText by position with this variable's full values
                        try:
                            idx = vals.index(code_val)
                            if idx < len(vt):
                                d = parse_date(str(vt[idx]))
                        except ValueError:
                            d = None
                    if d is not None and d >= since_max:
                        kept.append(code_val)
                selected = kept
            n_time = len(selected)

        query_vars.append({"code": code, "selection": {"filter": "item", "values": selected}})

    # No resolvable time axis (or the resolved axis carried no values): the parser
    # will key obs_date on nothing, so there is no date tail to restrict.
    if n_time is None:
        if time_idx is None and since_max is not None and legacy_timeish_present:
            # A stored table whose only time-ish signal is the OLD heuristic's (the
            # parser resolves NO axis and would parse 0 rows): the OLD code's since-
            # filter emptied that pseudo-time selection and PxWeb rejected the empty
            # selection -> empty_unit. Return n_time=0 so the caller records the same
            # legitimately-quiet verdict without the doomed POST.
            return query_vars, 0
        # Never-stored table or no time-ish signal at all: full (re)fetch semantics
        # (n_time -> 1 sentinel when there is anything to ask, as before).
        n_time = 1 if query_vars else 0
    return query_vars, n_time


_WIDTH = Width(SOURCE)                      # what each table held in its last full period (_table_width)


def _code_date(var):
    """time code -> date: from the code, else from the label at the same place (as _build_query reads it)."""
    text = dict(zip(var.get("values") or [], var.get("valueTexts") or []))
    return lambda c: parse_date(str(c)) or parse_date(str(text.get(c, "")))


def _dbid_max(path: str) -> dict[str, dt.date]:
    """Per-dbid max obs_date, parsed from series_key prefix 'BFS:{dbid}:...'."""
    out: dict[str, dt.date] = {}
    if not blob.exists(path):
        return out
    t = blob.read_table(path)
    if t.num_rows == 0 or "series_key" not in t.column_names:
        return out
    ks = t.column("series_key").to_pylist()
    ds = t.column("obs_date").to_pylist()
    last: dict[str, dt.date] = {}
    for k, d in zip(ks, ds):
        if d is None or ":" not in k:
            continue
        if isinstance(d, dt.datetime):
            d = d.date()
        db = k.split(":")[1]
        prev = out.get(db)
        if prev is None or d > prev:
            out[db] = d
        if (k not in last or d > last[k]) and sane_since(d) is not None:
            last[k] = d
    _WIDTH.read(last, lambda k: k.split(":")[1], out)
    return out


def _say_budget_stop(budget_min, dl, n_attempted, last_attempted) -> None:
    print(f"[{SOURCE}] fetch budget of {budget_min:.1f} min spent after "
          f"{dl.elapsed_min():.1f} min - {n_attempted} table(s) attempted, stopped "
          f"after {last_attempted or '(none)'}; the rest are deferred to a later pass",
          flush=True)


# --------------------------------------------------------------------------- #
# contract entry point
# --------------------------------------------------------------------------- #
def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "bfs.parquet")
    before = blob.row_count(path)

    budget_min = _budget_min()
    dl = Deadline(minutes=budget_min)                   # wall clock for the whole pass
    _WIDTH.deadline = dl
    sess = requests.Session()
    sess._bfs_ra_left = _retry_after_pass_budget_s()   # per-pass Retry-After sleep budget

    # Catalog of all tables (sub-units). A transient catalog failure aborts the run
    # transiently (we cannot enumerate sub-units) rather than laundering to no_change.
    try:
        catalog = _get_json(sess, f"{BASE_EN}/")
    except TransientError as e:
        return Result(status="partial", obs=before, last_obs_date=None,
                      new_vintage="date-tail",
                      error=f"bfs catalog transient-failed: {e}; will retry")
    if not isinstance(catalog, list) or not catalog:
        raise DefinitiveError(
            f"bfs catalog GET {BASE_EN}/ returned no table list (structural break)")

    dbid_max = _dbid_max(path)

    tally = Tally()
    cursors: dict[str, str] = {db: d.isoformat() for db, d in dbid_max.items()}

    keys: list[str] = []
    dates: list[dt.date] = []
    vals: list[float] = []

    # ROTATION, used only after a pass STOPS EARLY - on the Retry-After budget or on the
    # wall-clock budget (R190): a stop over the publisher's fixed catalog order would otherwise
    # re-walk the same prefix on every stopped pass and never reach the tail. The bookmark is
    # the last table ATTEMPTED; it is saved only when a pass stops early, and only after its
    # merge, so a pass that never stops starts where the last stopped one left off and keeps
    # that start.
    catalog = rotate_after(list(catalog), load_rotation(out_dir, ROTATION_FILE),
                           key=lambda it: it.get("dbid", "") if isinstance(it, dict) else "")
    ra_stop = None          # the transient label of the table the Retry-After budget stopped on
    budget_stop = False     # the wall-clock budget was spent before this table
    n_deferred = 0
    n_attempted = 0
    last_attempted = ""

    for item in catalog:
        dbid = item.get("dbid", "")
        if not dbid:
            continue
        if ra_stop is None and not budget_stop and dl.spent():
            budget_stop = True
            _say_budget_stop(budget_min, dl, n_attempted, last_attempted)
        if ra_stop is not None:
            tally.deferred_unit(f"{dbid}: not attempted, Retry-After budget spent")
            n_deferred += 1
            continue
        if budget_stop:
            tally.deferred_unit(f"{dbid}: not attempted, fetch budget spent")
            n_deferred += 1
            continue
        n_attempted += 1
        prev_attempted, last_attempted = last_attempted, dbid
        url = f"{BASE_DE}/{dbid}/{dbid}.px/"
        since_max = dbid_max.get(dbid)  # None => table not yet on disk -> full fetch

        # 1) metadata
        try:
            meta = _get_json(sess, url)
        except RetryAfterStop as e:
            ra_stop = f"{dbid}: metadata GET stopped — {str(e)[:160]}"
            tally.transient_unit(ra_stop)
            continue
        except TransientError as e:
            # -> partial; keep going so one flaky table can't strand the rest
            tally.transient_unit(f"{dbid}: metadata GET failed — {str(e)[:120]}")
            time.sleep(RATE)
            continue
        if not isinstance(meta, dict) or not meta.get("variables"):
            # 400/404 on the data endpoint, or empty metadata. A table we already have
            # data for that has vanished from the data endpoint is a per-table structural
            # break; a never-seen catalog id with no metadata is legitimately empty.
            if since_max is not None and before > 0:
                tally.structural_unit(
                    f"{dbid}: vanished from the data endpoint over {before:,} stored rows")
            else:
                tally.empty_unit(f"{dbid}: no metadata, never seen")
            time.sleep(RATE)
            continue
        variables = meta["variables"]

        # 2) build the date-tail query (time restricted to >= stored max)
        query_vars, n_time = _build_query(variables, since_max)
        if not query_vars:
            tally.empty_unit()
            time.sleep(RATE)
            continue
        if since_max is not None and n_time == 0:
            # upstream has no period >= our stored max -> legitimately quiet, no request
            tally.empty_unit()
            time.sleep(RATE)
            continue

        # 3) data POST - only while the budget lasts. A slow metadata GET can carry the pass past
        # the deadline; the POST (the longer request) is then not sent and THIS table is deferred
        # like the rest: not attempted, so the bookmark stays on the table before it and the next
        # pass starts here (review R1989 #3).
        if dl.spent():
            budget_stop = True
            n_attempted -= 1
            last_attempted = prev_attempted
            _say_budget_stop(budget_min, dl, n_attempted, last_attempted)
            tally.deferred_unit(f"{dbid}: not attempted, fetch budget spent")
            n_deferred += 1
            continue
        meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
        t_idx = _time_var_index(variables)
        t_var = variables[t_idx] if t_idx is not None else {}

        def _part(q, _url=url, _dbid=dbid, _mtc=meta_time_code):
            got = _post_json(sess, _url, {"query": q, "response": {"format": "json-stat2"}})
            time.sleep(RATE)
            return None if got is _TOO_LARGE or got is None else parse_jsonstat2_bfs(got, f"BFS:{_dbid}", _mtc)

        try:
            query_vars, *parts = _WIDTH.plan(dbid, query_vars, variables, t_var.get("code"), _code_date(t_var), MAX_CELLS)
            resp = _post_json(sess, url, {"query": query_vars, "response": {"format": "json-stat2"}})
            part_rows = [] if resp is _TOO_LARGE or resp is None else _WIDTH.more(dbid, parts, _part)
        except Narrow as e:
            e.book(tally)
            time.sleep(RATE)
            continue
        except RetryAfterStop as e:
            ra_stop = f"{dbid}: data POST stopped — {str(e)[:160]}"
            tally.transient_unit(ra_stop)
            continue
        except TransientError as e:
            tally.transient_unit(f"{dbid}: data POST failed — {str(e)[:120]}")
            time.sleep(RATE)
            continue
        if resp is _TOO_LARGE or resp is None:
            if no := _WIDTH.refused(dbid):
                no.book(tally)
                time.sleep(RATE)
                continue
            # 403 (query too big — should be rare since aggregate branch caps cells) or
            # 400/404 on the query. Not structural: the table still answers metadata. For a
            # table that we hold, its periods did not come: named, the pass is partial.
            tally.missing_unit(SOURCE, dbid, "query refused (HTTP 403, too many cells)" if resp is _TOO_LARGE
                               else "query refused (HTTP 400 or 404)", held=since_max is not None, refused=True)
            time.sleep(RATE)
            continue

        rows = parse_jsonstat2_bfs(resp, f"BFS:{dbid}", meta_time_code) + part_rows
        _WIDTH.book(tally, dbid)
        if why := _pxweb.time_in_key(rows, dbid, meta_time_code):
            tally.transient_unit(why)
            time.sleep(RATE)
            continue
        if not rows:
            # 200 with a JSON-stat2 envelope but 0 parsed rows. Structural ONLY if we are
            # losing data we ALREADY serve (sane on-disk boundary + a value-bearing envelope
            # with >=1 non-null). A never-landed table (since_max None) or a genuinely
            # date-LESS BFS census cross-section (buildings by municipality x category, no
            # time dim) is benign, not a break. Uses the shared PxWeb-family rule (R25: ONE
            # helper) that hagstofa/statfin/stat_estonia already use -- bfs was missing the
            # sane_since guard + the any-non-null check, causing ~90 false structurals.
            if structural_on_zero_rows(sane_since(since_max), resp):
                tally.structural_unit(f"{dbid}: 0 rows inside the sane horizon")
            else:
                tally.empty_unit(f"{dbid}: nothing newer")
            time.sleep(RATE)
            continue

        try:
            rows += _WIDTH.older(dbid, rows, _part)
        except Narrow as e:
            e.book(tally)
            time.sleep(RATE)
            continue
        except RetryAfterStop as e:
            ra_stop = f"{dbid}: data POST stopped — {str(e)[:160]}"
            tally.transient_unit(ra_stop)
            continue

        n_added_for_dbid = 0
        dbmax = since_max
        for k, d, v in rows:
            keys.append(k); dates.append(d); vals.append(v)
            n_added_for_dbid += 1
            if dbmax is None or d > dbmax:
                dbmax = d
        if dbmax is not None:
            cursors[dbid] = dbmax.isoformat()
        # A 200 that returned parseable rows is a SUCCESSFUL sub-unit even if the merge
        # nets zero new rows (every row at/below the boundary, idempotent re-run); mark
        # added so a healthy steady-state re-run doesn't feed the all-empty floor.
        tally.added_unit(n_added_for_dbid)
        time.sleep(RATE)

    floor = len(catalog) + 1  # like treasury: steady-state can have ALL tables quiet

    if ra_stop is not None:
        # Name the stop FIRST, with the deferred count, so _named()'s 20-label cap never hides
        # it behind ordinary transient tables. The count of transient units is unchanged.
        tally.transient_ids.remove(ra_stop)
        tally.transient_ids.insert(0, f"{ra_stop}; {n_deferred} later table(s) deferred")

    if not vals:
        # Nothing new fetched. finalize() decides honest status from the Tally.
        # Cursor keys are reported STORE-prefixed ('BFS:{dbid}', 2026-08-05): the
        # catalog id is 'bfs:BFS:{dbid}', so a bare dbid could never map under
        # §5.7's exact rule — all 582 changed keys unmapped, every run demoted to
        # partial ("582 rows for it but none matched"), CSVs never re-derived.
        last_obs = max(cursors.values()) if cursors else (since or None)
        if (ra_stop is not None or budget_stop) and last_attempted:
            save_rotation(out_dir, last_attempted, ROTATION_FILE)
        return finalize(tally, before, last_obs, source=SOURCE,
                        series_cursors={f"BFS:{db}": d for db, d in cursors.items()},
                        empty_window_floor=floor)

    new_tbl = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date":   pa.array(dates, pa.date32()),
        "value":      pa.array(vals, pa.float64()),
    })
    n, maxd = merge.merge_and_write(path, new_tbl, mode="merge", dedup_keys=DEDUP)
    if (ra_stop is not None or budget_stop) and last_attempted:
        save_rotation(out_dir, last_attempted, ROTATION_FILE)   # after the merge, never before
    last_obs = maxd or (max(cursors.values()) if cursors else None)
    # Same store-prefixed reporting as the quiet path above (catalog id 'bfs:BFS:{dbid}').
    return finalize(tally, n, last_obs, source=SOURCE,
                    series_cursors={f"BFS:{db}": d for db, d in cursors.items()},
                    empty_window_floor=floor)
