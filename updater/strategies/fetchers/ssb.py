"""S3 fetcher — Statistics Norway (SSB), PxWeb statistical database. No key.

License: NLOD + CC BY 4.0.  Source: https://www.ssb.no/en/statbank/
API: https://data.ssb.no/api/v0/en/table  (PxWeb; GET metadata, POST JSON-stat2 data)

LAYOUT (set by jobs/ingest_ssb.py): ONE parquet per SUBJECT GROUP under
clean_full/ssb/grp_<subj>.parquet, where <subj> = table_id[:2]. Each file holds
EVERY table whose id starts with those two chars. Schema is always:
  series_key : "SSB:<table_id>:<dim>=<code>:<dim>=<code>:..."  (time dim EXCLUDED)
  obs_date   : date32  (parsed from the PxWeb time code: YYYY / YYYYMnn / YYYYKn ...)
  value      : float64
(series_key, obs_date) is a UNIQUE key on disk (verified), so it is the dedup key.
There are MANY tables per group file and MANY (series_key, obs_date) rows per table.

DATE-TAIL (the S3 contract, PxWeb flavour). PxWeb has no SDMX startPeriod and no
updatedAfter, so "request ONLY newer observations" is done by restricting the table's
TIME dimension in the POST body to only the time codes whose parsed date is AFTER the
table's stored max(obs_date):
  1. read the group parquet once -> per-table max(obs_date) (the EXACT key columns are
     series_key/obs_date/value, identical for every table);
  2. GET the table metadata (lists every time code + the time variable, flagged
     `time: true`);
  3. keep only time codes with parse_date(code) > stored_max  (the "codes AFTER the
     stored max" the contract asks for);
  4. POST the data query with the time dimension restricted to EXACTLY those codes
     (other dims selected exactly as the ingester did, honouring MAX_CELLS);
  5. parse JSON-stat2 with the ingester's logic, accumulate all tables of the group,
     and merge ONCE per group file via merge.merge_and_write(mode="merge",
     dedup_keys=("series_key","obs_date")).
A table with ZERO newer time codes is an empty (legitimately-quiet) sub-unit and is
SKIPPED without a POST (an empty time selection 400s on PxWeb).

TIME CODES THAT ARE NOT A PLAIN PERIOD (2026-12-24; core/pxweb.time_points):
  "1986-1987"        a span of years -> 31 December of the year in which it begins.
  "2011T3"           a two-month term -> its first day.
  "2003 Forel\u00f8pig"  a period with a word of the publisher (Forel\u00f8pig = provisional, Ny = new, Gml = old). The
                     same period can stand there without the word. The row gets the date of the period and a series of
                     its own: `:period_mark=<word>` at the end of the series_key. Two spans with one first year
                     ("1987-1988", "1987-1989") get their own code as the mark.
A provisional period does not close its date: when the final one comes, it is asked too (_newer_codes, _per_table_max).

ROBUSTNESS to a corrupted on-disk max: a few legacy rows carry an absurd parsed year
(e.g. 5636-12-31 from an old parse artifact). If the stored max is implausibly far in
the future it would filter out every real new period and freeze the table, so the
comparison max is CAPPED at today + MAX_FUTURE_DAYS; beyond that we treat the boundary
as "recent" and still request a trailing window. merge dedups the overlap and the
never-shrink invariant guarantees existing data is preserved.

HONEST STATUS (Tally + finalize): each TABLE is a sub-unit.
  added_unit(n)     rows merged for the table (n>0 new / n==0 nothing newer)
  empty_unit()      table had no newer time codes, or a 200 JSON-stat2 with no usable
                    points in the requested tail (legitimately quiet)
  transient_unit()  timeout / 5xx / 429 / network / non-JSON 200 -> the WHOLE run is
                    'partial' (orchestrator does NOT stamp success; unit re-runs)
  structural_unit() a 200 whose JSON-stat2 envelope is present but the expected
                    structure is gone (no dimensions / no time dim) -> DefinitiveError
empty_window_floor is set to (#group files - 1) so a healthy steady-state run where
every table is "nothing newer" is honest no_change, not a false structural break; a real
wholesale outage (every table empty across many groups) still trips the floor.

series_cursors: keyed by table id -> 'YYYY-MM-DD' (the table's frontier this run), so a
frozen table cannot hide behind the unit-level max.
"""
from __future__ import annotations
import datetime as dt
import json
import os
import re
import time
from collections import Counter, defaultdict

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._table_width import Narrow, Width
from ._common import (SWEEP_DAYS, Deadline, RotationCycle, Tally, finalize, load_rotation, parse_retry_after_s,
                      retry_after_seconds, rotate_after, save_rotation)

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

SOURCE = "ssb"
# A PER-SOURCE WALL-CLOCK BUDGET. Without one, this fetcher ran for 2h31m in daily run
# 30667078530 - from 00:04:25 until the job hit GitHub's 300-minute ceiling at 02:35:33 -
# and produced nothing, because the run was killed mid-update. Memory was flat at ~2 GB
# throughout, so this is unbounded WORK (a 5,000-table PxWeb crawl), not the OOM class.
#
# The whole-run budget (AQUEDUCT_RUN_BUDGET_MIN, default 240) cannot catch this: orchestrate
# checks it BETWEEN units, so a source that never returns takes the ceiling with it and the
# graceful stop - finish what we started, push state, name what we skipped - never happens.
# A per-source deadline is what makes the whole-run budget enforceable at all.
BUDGET_MIN = float(os.environ.get("AQUEDUCT_SSB_BUDGET_MIN", "40"))
BASE = "https://data.ssb.no/api/v0/en/table"
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DEDUP = ("series_key", "obs_date")
RATE = 0.12              # extra pause between TABLES; the request rate is set by MIN_INTERVAL_S
MAX_CELLS = 80_000       # matches jobs/ingest_ssb.py (SSB's own limit is 800,000 cells per query)

# REQUEST PACING (2026-10-19). Every weekly cloud run from 2026-09-25 to 2026-10-16 had 198-260
# tables fail on HTTP 429 (260 of 338 on 10-16). RATE above is slept once per TABLE, while a table
# makes a metadata GET and often a data POST back to back, and the 429 retries slept 1, 2 and 4 s -
# inside SSB's 60-second window - so a throttled sweep kept itself throttled until its budget ran out.
#
# SSB's limit, as published: "The API limit is 30 queries within 60 seconds" (StatBank PxWebApi user
# guide, updated November 2022, for data.ssb.no/api/v0) and "antall spørringer er for tiden 30 per
# minutt ... Grensen er per ip-adresse" (ssb.no/api/pxwebapiv2). A metadata GET on 2026-10-19 carried
# "X-Ratelimit-Policy: 40;w=60s" and "X-Ratelimit-Remaining: 39", so GETs count too.
#
# So EVERY request - GET, POST, and every retry - starts at least MIN_INTERVAL_S after the previous
# one: 2.5 s is at most 24 per minute, 80% of the documented 30. The limit is per IP and a GitHub
# runner's IP may be shared, so pacing cannot promise zero 429s; the 429 path below honours
# Retry-After, backs off on the window's scale, never sleeps past the budget, and stops the sweep on
# a streak or on a Retry-After longer than one window.
#
# NOT PROVEN to cure the 429s. The old loop's estimated average on 10-16 was 27-29 requests per
# minute, under both 30 and the edge's 40, and still 260 of 338 tables failed - so something else
# (a penalty period, a second window, another client on the IP) may hold the block. Each 429 is
# therefore logged with its raw Retry-After and X-Ratelimit-* headers, and each pass prints its
# request count, 429 count and the lowest X-Ratelimit-Remaining seen: the first CI pass decides.
MIN_INTERVAL_DEFAULT_S = 2.5
MIN_INTERVAL_FLOOR_S = 2.0   # exactly 30 per minute: an override may never go faster than this
MIN_INTERVAL_CEIL_S = 60.0   # one window; an "inf" override must not park the run in the pacer


def _min_interval(raw) -> float:
    """AQUEDUCT_SSB_MIN_INTERVAL_S, clamped to the floor; unset or unreadable -> the default
    (a bad value must not un-pace the run)."""
    try:
        v = float(raw) if raw not in (None, "") else MIN_INTERVAL_DEFAULT_S
    except (TypeError, ValueError):
        return MIN_INTERVAL_DEFAULT_S
    if v != v:                   # NaN would compare False everywhere and disable the pacer
        return MIN_INTERVAL_DEFAULT_S
    return min(max(v, MIN_INTERVAL_FLOOR_S), MIN_INTERVAL_CEIL_S)


MIN_INTERVAL_S = _min_interval(os.environ.get("AQUEDUCT_SSB_MIN_INTERVAL_S"))
THROTTLE_BASE_S = 60         # 429 without Retry-After: wait one full window (61 s with the helper's +1),
THROTTLE_CAP_S = 120         # then 121 s; never longer
THROTTLE_MAX_RETRIES = 2     # a 429 is retried at most twice per request (61 s, 121 s), then Throttled
RETRY_AFTER_STOP_S = 60      # SSB asking for more than one window: stop the sweep, do not wait it out
THROTTLE_STREAK_STOP = 2     # this many tables in a row throttled out -> stop the sweep
REQUEST_TIMEOUT_FLOOR_S = 5  # a request timeout is cut to the budget left, but never below this
TIMEOUT_META = 60
TIMEOUT_DATA = 120
MAX_ATTEMPTS = 4
MAX_FUTURE_DAYS = 400    # ceiling for a sane stored max; beyond this the on-disk max is
                         # treated as corrupt and a trailing window is requested instead
TRAIL_YEARS = 3          # how far back to request when the stored max is corrupt/unknown


# --------------------------------------------------------------------------- #
# date parsing — copied verbatim from jobs/ingest_ssb.py so codes map identically
# --------------------------------------------------------------------------- #
def parse_date(s: str):
    """Parse SSB time values (2023, 2023M01, 2023K1, 2023Q1, 2023W01, 2023H1)."""
    s = (s or "").strip()
    try:
        if re.match(r"^\d{4}$", s):
            return dt.date(int(s), 12, 31)
        m = re.match(r"^(\d{4})M(\d{2})$", s, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), int(m.group(2)), 1)
        m = re.match(r"^(\d{4})[QK](\d)$", s, re.IGNORECASE)
        if m:
            q = int(m.group(2))
            return dt.date(int(m.group(1)), (q - 1) * 3 + 1, 1)
        m = re.match(r"^(\d{4})H(\d)$", s, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), 1 if m.group(2) == "1" else 7, 1)
        m = re.match(r"^(\d{4})W(\d{2})$", s, re.IGNORECASE)
        if m:
            yr, wk = int(m.group(1)), int(m.group(2))
            return dt.date.fromisocalendar(yr, wk, 1)
        # "2011T3": a "termin", one of the six two-month periods of a year -> its first day, as for quarters.
        m = re.match(r"^(\d{4})T([1-6])$", s)
        if m:
            return dt.date(int(m.group(1)), 2 * int(m.group(2)) - 1, 1)
        if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
            return dt.date.fromisoformat(s)
    except (ValueError, TypeError):
        pass
    return None


# Words that Statistics Norway puts after a period when the period stands twice: provisional, new, old.
MARKS = ("Forel\u00f8pig", "Ny", "Gml")


def time_points(codes):
    """{code: (date, mark)} of the codes of the time axis: parse_date, a span of years, or a period with one of MARKS.
    24 tables have only spans ("1986-1987"). Without a date for them Region was read as the date, and Tid stood in the key."""
    return _pxweb.time_points(codes, parse_date, MARKS)


def is_time_dim(code: str, values) -> bool:
    """The LEGACY per-variable time test (jobs/ingest_ssb.py lineage). No longer used
    to PICK the tailed/parsed axis — that is _pxweb.resolve_time_dim's job in
    _time_var and parse_jsonstat2 — but still needed for:
      * ingester keep-full PARITY in _build_query: over MAX_CELLS the ingester keeps
        every variable this test flags at its FULL value list, so the stored
        series_keys cover it and the date-tail must select it identically;
      * the legacy-quiet fringe in _time_var (mirrors scb): a table whose only
        "time-ish" axis is unparseable is reported quietly current, not structural."""
    code_l = code.lower()
    if code_l in ("tid", "time", "year", "aar", "kvartal", "maaned", "period"):
        return True
    if values:
        sample = values[:5]
        yr_count = sum(1 for v in sample if re.match(r"^\d{4}[MQKHW]?\d*$", str(v).strip()))
        return yr_count >= len(sample) * 0.6
    return False


def parse_jsonstat2(data: dict, table_id: str, meta_time_code: str | None = None, time_codes=None):
    """Parse JSON-stat2 -> list[(series_key, date, value)].

    Based on jobs/ingest_ssb.py; `meta_time_code` is the AUTHORITATIVE time variable
    code from the PxWeb metadata (flagged `time: true`), when the table declares one. `time_codes`: ALL codes of the
    time axis from the metadata; the answer to a tail query has only some of them, and the mark of a span depends on all.
    """
    results = []
    dim_ids = data.get("id", [])
    dim_sizes = data.get("size", [])
    dims = data.get("dimension", {})
    values = data.get("value", [])
    if not dim_ids or not values:
        return results

    dim_codes = []
    for i, did in enumerate(dim_ids):
        cat = dims.get(did, {}).get("category", {})
        cat_idx = cat.get("index", {})
        if isinstance(cat_idx, dict):
            size = dim_sizes[i] if i < len(dim_sizes) else max(cat_idx.values(), default=-1) + 1
            pos_to_code = [""] * size
            for code, pos in cat_idx.items():
                if pos < len(pos_to_code):
                    pos_to_code[pos] = code
        elif isinstance(cat_idx, list):
            pos_to_code = list(cat_idx)
        else:
            pos_to_code = []
        dim_codes.append(pos_to_code)

    # Pick the time dimension via the shared value-first resolver (core/pxweb.py):
    # authoritative `time: true` / role.time, else highest date-parse-rate, else name.
    # Value-first stops a NAME-matched axis whose codes parse to no date — the month
    # axis ('01'..'12', named "maaned") of a month+year cube — from outranking the
    # real year axis (the first-match defect that froze hagstofa/statfin, MISTAKES
    # R19/R22), and a year-LOOKING category axis (Region municipality codes 4601/5001,
    # origin of the absurd 5001-12-31 / 9610-12-31 rows already on disk) can no longer
    # beat an authoritative or better-parsing axis. parse_date keeps ssb's exact
    # grammar so working tables stay byte-identical.
    time_dim_idx = _pxweb.resolve_time_dim(dim_ids, dim_codes, meta_time_code=meta_time_code, role_time=_pxweb.role_time_of(data), parse_fn=parse_date)

    if time_dim_idx is None:
        return results

    points = time_points([*(time_codes or []), *dim_codes[time_dim_idx]])
    strides = [1] * len(dim_sizes)
    for i in range(len(dim_sizes) - 2, -1, -1):
        strides[i] = strides[i + 1] * dim_sizes[i + 1]

    for flat_idx, raw_v in enumerate(values):
        if raw_v is None:
            continue
        try:
            v = float(raw_v)
            if v != v:
                continue
        except (ValueError, TypeError):
            continue

        remainder = flat_idx
        dim_indices = []
        for stride in strides:
            dim_indices.append(remainder // stride)
            remainder %= stride

        t_pos = dim_indices[time_dim_idx]
        t_codes = dim_codes[time_dim_idx]
        if t_pos >= len(t_codes):
            continue
        obs_date, mark = points[t_codes[t_pos]]
        if obs_date is None:
            continue

        key_parts = [f"SSB:{table_id}"]
        for i, (did, pos) in enumerate(zip(dim_ids, dim_indices)):
            if i == time_dim_idx:
                continue
            codes_for_dim = dim_codes[i]
            code_val = codes_for_dim[pos] if pos < len(codes_for_dim) else str(pos)
            key_parts.append(f"{did}={code_val}")

        results.append((_pxweb.marked_key(":".join(key_parts), mark), obs_date, v))
    return results


# --------------------------------------------------------------------------- #
# HTTP — transient vs definitive vs empty, mirroring the reference fetchers
# --------------------------------------------------------------------------- #
class Throttled(TransientError):
    """SSB answered HTTP 429 and we stopped retrying this request.

    Still a TransientError (retrying later can help), so every existing `except TransientError`
    books it as a named transient failure. `over_budget` = the wait SSB asked for (or our back-off)
    is longer than the budget left: nothing broke, the budget ran out, so update() books the table
    DEFERRED and stops the sweep as a budget stop (R303)."""

    def __init__(self, msg: str, over_budget: bool = False, stop_now: bool = False):
        super().__init__(msg)
        self.over_budget = over_budget
        # SSB asked for more than one window (Retry-After > RETRY_AFTER_STOP_S): stop the sweep at
        # once. Waiting out a long Retry-After clamped to 121 s and retrying inside it (review: 8
        # requests and 726 s of sleep on "Retry-After: 3600") only spends the budget being refused.
        self.stop_now = stop_now


class BudgetCut(TransientError):
    """The budget ran out before or during a request: the request was not started, or its timeout
    had been cut to the budget left and it timed out. Nothing broke - update() books the table
    DEFERRED and stops the sweep as a budget stop (R303), never a failure of the table's group."""


class _PacedSession:
    """A requests Session whose every get/post STARTS at least `interval` seconds after the
    previous one started - retries included. The first request is not delayed. `deadline` (the
    fetcher's Deadline, optional) lets the 429 path refuse a wait the budget cannot cover."""

    def __init__(self, interval: float, deadline=None, session=None, clock=None, sleep=None):
        self.interval = float(interval)
        self.deadline = deadline
        self._s = session if session is not None else requests.Session()
        self._clock = clock or time.monotonic
        self._sleep = sleep or time.sleep
        self._last = None
        self.requests = 0            # requests sent, for the pass's own log line
        self.throttled = 0           # responses that were HTTP 429
        self.min_remaining = None    # lowest X-Ratelimit-Remaining seen this pass
        self.forbidden = []          # data POSTs answered 403 (SSB: query too large)

    def _pace(self):
        if self._last is not None:
            gap = self.interval - (self._clock() - self._last)
            if gap > 0:
                self._sleep(gap)
        left = self.budget_left_s()
        if left is not None and left <= 0:
            # Never START a request after the budget is spent (review: three POSTs started at
            # t=61, 68 and 77 s on a 60 s budget, because the budget was only checked per table).
            raise BudgetCut("budget spent before the request could start")
        self._last = self._clock()
        self.requests += 1

    def _bounded(self, kw):
        """Cap the request timeout by the budget left (never below REQUEST_TIMEOUT_FLOOR_S), so a hung
        request near the end of the budget cannot run into the orchestrator's 45-minute kill: the
        old 60/120 s x 4 attempts could take most of the 5 minutes of headroom on one table.
        Returns (kw, cut): cut = the timeout was shortened by the budget."""
        left = self.budget_left_s()
        t = kw.get("timeout")
        cut = False
        if left is not None and isinstance(t, (int, float)) and left < t:
            kw["timeout"] = max(REQUEST_TIMEOUT_FLOOR_S, left)
            cut = True
        return kw, cut

    def _send(self, fn, a, kw):
        self._pace()
        kw, cut = self._bounded(kw)
        try:
            r = fn(*a, **kw)
        except requests.Timeout as e:
            if cut:
                # A timeout the BUDGET shortened is the budget running out, not the table failing
                # (review: a healthy 20 s POST was booked "Read timed out (read timeout=5)" and its
                # group counted failed).
                raise BudgetCut(f"timed out after {kw.get('timeout'):.0f} s, cut to the budget left") from e
            raise
        self._observe(r)
        return r

    def _observe(self, r):
        """Record what the rate limiter says, so the first real pass shows whether pacing cures it."""
        h = getattr(r, "headers", None) or {}
        rem = h.get("X-Ratelimit-Remaining")
        try:
            rem = int(rem) if rem is not None else None
        except (TypeError, ValueError):
            rem = None
        if rem is not None and (self.min_remaining is None or rem < self.min_remaining):
            self.min_remaining = rem
        if getattr(r, "status_code", None) == 429:
            self.throttled += 1
            rl = {k: v for k, v in h.items() if str(k).lower().startswith("x-ratelimit")}
            print(f"[ssb] HTTP 429 (#{self.throttled}, request {self.requests}): Retry-After="
                  f"{h.get('Retry-After')!r} {rl}", flush=True)

    def summary(self) -> str:
        return (f"{self.requests} request(s) at one per {self.interval:g} s, {self.throttled} answered "
                f"HTTP 429, lowest X-Ratelimit-Remaining {self.min_remaining}")

    def get(self, *a, **kw):
        return self._send(self._s.get, a, kw)

    def post(self, *a, **kw):
        return self._send(self._s.post, a, kw)

    def budget_left_s(self):
        """Seconds of budget left, or None when the deadline does not say (a test fake)."""
        dl = self.deadline
        budget, t0 = getattr(dl, "budget", None), getattr(dl, "t0", None)
        if not isinstance(budget, (int, float)) or not isinstance(t0, (int, float)):
            return None
        return budget - (time.monotonic() - t0)

    def wait(self, seconds: float):
        self._sleep(seconds)


def _throttle_wait(resp, attempt: int) -> int:
    """Seconds to wait after a 429: the server's Retry-After when it sends one (both RFC 9110 forms,
    clamped to [1, 120] + 1 by the shared helper), else THROTTLE_BASE_S * 2**attempt capped at
    THROTTLE_CAP_S: 61 then 121 s - at least one full window, never the 1-4 s that retried inside it."""
    return retry_after_seconds(resp, default=min(THROTTLE_BASE_S * 2 ** attempt, THROTTLE_CAP_S))


def _raw_retry_after_s(resp):
    """The server's Retry-After in seconds, UNCLAMPED (both forms), or None if absent/unreadable.
    The shared helper clamps to 120 s, which hides a server asking for an hour.

    The shared strict parser (AR-471, R1870; AR-473): ASCII digits (over 6 significant digits saturate
    to 999,999) or an HTTP-date, else None, and it
    never raises. The inline copy this replaces used isdigit() + int(), which raised ValueError on
    "²" or on 5,000 digits."""
    return parse_retry_after_s(resp)


def _on_429(sess, what: str, resp, attempt: int) -> None:
    """Sleep before retrying a 429, or raise Throttled when the retries are spent, when SSB asks for
    more than one window (stop_now), or when the wait is longer than the budget left (never sleep
    past the budget)."""
    raw = _raw_retry_after_s(resp)
    if raw is not None and raw > RETRY_AFTER_STOP_S:
        raise Throttled(f"{what}: HTTP 429, Retry-After {raw} s", stop_now=True)
    if attempt >= min(THROTTLE_MAX_RETRIES, MAX_ATTEMPTS - 1):
        raise Throttled(f"{what}: HTTP 429 after {attempt + 1} tries")
    wait = _throttle_wait(resp, attempt)
    left = sess.budget_left_s() if hasattr(sess, "budget_left_s") else None
    if left is not None and wait >= left:
        raise Throttled(f"{what}: HTTP 429, wait {wait:.0f} s is longer than the {max(left, 0):.0f} s "
                        f"budget left", over_budget=True)
    (sess.wait if hasattr(sess, "wait") else time.sleep)(wait)


def _get_meta(sess: requests.Session, table_id: str):
    """GET table metadata. Returns dict | None(404/400: missing) | raises Transient."""
    url = f"{BASE}/{table_id}"
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.get(url, headers=UA, timeout=TIMEOUT_META)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"ssb meta {table_id}: {last}")
            time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError:
                last = "bad json"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"ssb meta {table_id}: {last}")
                time.sleep(min(2 ** a, 20)); continue
        if r.status_code in (400, 404):
            return None  # table not available: update() decides by what we hold of it
        if r.status_code == 429:
            last = "HTTP 429"
            _on_429(sess, f"ssb meta {table_id}", r, a); continue
        if r.status_code in (500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"ssb meta {table_id}: {last}")
            time.sleep(min(2 ** a, 30)); continue
        raise DefinitiveError(f"ssb meta {table_id}: HTTP {r.status_code}")
    raise TransientError(f"ssb meta {table_id}: {last}")


def _post_data(sess: requests.Session, table_id: str, body: dict):
    """POST a JSON-stat2 query. Returns dict | None(empty: 400/404, and 403 - printed) | raises."""
    url = f"{BASE}/{table_id}"
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.post(url, json=body, headers=UA, timeout=TIMEOUT_DATA)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"ssb data {table_id}: {last}")
            time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError:
                last = "bad json"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"ssb data {table_id}: {last}")
                time.sleep(min(2 ** a, 20)); continue
        if r.status_code == 403:
            # Never silent. SSB documents it: "403 - blocking when
            # querying for large data sets. The API limit is 800,000 cells." (PxWebApi user guide,
            # 2022), so a 403 may be a table we never fetch rather than a quiet one. It is printed and
            # counted in the pass summary. For a table that we HOLD, update() books it as refused: its newer
            # periods did not come, and a table that stands still without a word is the worse fault. A
            # table with no rows is booked empty (454 of 6,022 local catalogue tables had none).
            print(f"[ssb] HTTP 403 on the data POST for {table_id}: SSB blocks queries over "
                  f"800,000 cells - booked empty, not fetched", flush=True)
            if hasattr(sess, "forbidden"):
                sess.forbidden.append(table_id)
            return None
        if r.status_code in (400, 404):
            return None  # no rows for this selection — legitimately empty
        if r.status_code == 429:
            last = "HTTP 429"
            _on_429(sess, f"ssb data {table_id}", r, a); continue
        if r.status_code in (500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"ssb data {table_id}: {last}")
            time.sleep(min(2 ** a, 30)); continue
        raise DefinitiveError(f"ssb data {table_id}: HTTP {r.status_code}")
    raise TransientError(f"ssb data {table_id}: {last}")


# --------------------------------------------------------------------------- #
# query construction — newer time codes only, ingester's dim selection otherwise
# --------------------------------------------------------------------------- #
def _time_var(variables):
    """Return (code, values) of THE time variable, or (None, None) when the cube has
    no time signal at all.

    THE axis is picked with the shared value-first resolver (core/pxweb.py) fed the
    SAME inputs parse_jsonstat2 resolves with — the authoritative `time: true` code,
    else highest date-parse-rate, else literal name, using ssb's own parse_date
    grammar — so the axis whose codes are restricted to "newer than the stored max"
    is EXACTLY the axis the parser keys obs_date on. The OLD selection was
    name-first (`time: true` flag, else the FIRST is_time_dim match): on a
    month+year cube with no flag the month axis name-matches ("maaned") and, listed
    first, was picked — its codes ('01'..'12') parse to no date, so _newer_codes()
    matched nothing and the table was reported permanently current: a silent freeze,
    on the same wrong axis the parse then keyed (0 rows).

    Legacy-quiet fringe (mirrors scb._build_query): when the resolver finds NO axis
    whose codes parse as dates but the legacy is_time_dim heuristic still sees a
    time-ish candidate — the documented unparseable-table class (a year-like
    category axis; on disk with garbage dates or never landed) — return
    (that code, []) so the caller records the same quiet "nothing newer" empty_unit
    as today's steady state (minus the doomed POST), never a false structural
    break. Only a cube with NO time-ish signal at all returns (None, None) and
    keeps the structural signal."""
    meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
    t_idx = _pxweb.resolve_time_dim(
        [v.get("code", "") for v in variables],
        [[str(c) for c in (v.get("values") or [])] for v in variables],
        meta_time_code=meta_time_code, parse_fn=parse_date)
    if t_idx is not None:
        return variables[t_idx].get("code"), variables[t_idx].get("values", [])
    legacy = [v for v in variables
              if is_time_dim(v.get("code", ""), v.get("values", []))]
    if legacy:
        return legacy[0].get("code"), []
    return None, None


def _newer_codes(time_values, floor_date):
    """Time codes whose parsed date is STRICTLY after floor_date (None -> all), and the codes OF that date when one of
    them has a mark or when there are two: "2011 Ny" can come after "2011"."""
    out, points = [], time_points(time_values)
    n = Counter(d for d, _ in points.values())
    for code in time_values:
        d, mark = points[code]
        if d is None:
            continue
        if floor_date is None or d > floor_date or (d == floor_date and (mark or n[d] > 1)):
            out.append(code)
    return out


def _build_query(variables, time_code, newer_time_codes):
    """Build the PxWeb query body: THE resolved time axis (`time_code`, from
    _time_var's resolve_time_dim pick) restricted to newer_time_codes; other dims as
    the ingester chose (all if total cells <= MAX_CELLS, else a single representative
    aggregate value per non-time dim — except variables the ingester's own is_time
    test keeps FULL, see the parity branch below). Returns the query list, or None if
    not buildable."""
    # total cells if we took ALL values of every non-time dim, with only the newer times
    total_cells = max(len(newer_time_codes), 1)
    for var in variables:
        if var.get("code") == time_code:
            continue
        total_cells *= max(len(var.get("values", [])), 1)

    query = []
    if total_cells <= MAX_CELLS:
        for var in variables:
            code = var.get("code")
            if code == time_code:
                query.append({"code": code,
                              "selection": {"filter": "item", "values": newer_time_codes}})
            else:
                vals = var.get("values", [])
                if vals:
                    query.append({"code": code,
                                  "selection": {"filter": "item", "values": vals}})
    else:
        meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
        for var in variables:
            code = var.get("code")
            vals = var.get("values", [])
            if not vals:
                continue
            if code == time_code:
                query.append({"code": code,
                              "selection": {"filter": "item", "values": newer_time_codes}})
            elif ((code == meta_time_code) if meta_time_code is not None
                  else is_time_dim(code, vals)):
                # Ingester keep-full PARITY (jobs/ingest_ssb.py query_table): over
                # MAX_CELLS the ingester keeps every variable its own is_time test
                # flags at the FULL value list — e.g. the demoted month axis of a
                # month+year cube — so the stored series_keys cover all its values.
                # Collapsing it to the aggregate here would tail only a sliver of
                # those stored series.
                query.append({"code": code,
                              "selection": {"filter": "item", "values": vals}})
            else:
                agg = [x for x in vals if str(x).upper() in
                       ("0", "00", "000", "TOTAL", "TOT", "T", "ALL", "9999")]
                selected = agg[:1] if agg else vals[:1]
                query.append({"code": code,
                              "selection": {"filter": "item", "values": selected}})
    return query or None


# --------------------------------------------------------------------------- #
# on-disk frontier (per table, from one parquet read of a group file)
# --------------------------------------------------------------------------- #
_WIDTH = Width(SOURCE)                      # what each table held in its last full period (_table_width)


def _per_table_max(path: str) -> dict:
    """Read a group parquet ONCE -> {table_id: max(obs_date) as dt.date}. A row with a mark does not count: the final
    "2024" must be asked after "2024 Forel\u00f8pig" is stored. A table with marked rows only: the day before their maximum."""
    out: dict[str, dt.date] = {}
    marked: dict[str, dt.date] = {}
    if not blob.exists(path):
        return out
    t = blob.read_table(path)
    if t.num_rows == 0 or "series_key" not in t.column_names:
        return out
    keys = t.column("series_key").to_pylist()
    ods = t.column("obs_date").to_pylist()
    last: dict[str, dt.date] = {}
    sane = dt.date.today() + dt.timedelta(days=MAX_FUTURE_DAYS)
    for sk, d in zip(keys, ods):
        if d is None:
            continue
        if isinstance(d, dt.datetime):
            d = d.date()
        parts = sk.split(":")
        if len(parts) < 2 or parts[0] != "SSB":
            continue
        tid = parts[1]
        into = marked if ":period_mark=" in sk else out
        prev = into.get(tid)
        if prev is None or d > prev:
            into[tid] = d
        if d <= sane and (sk not in last or d > last[sk]):
            last[sk] = d
    # the width of a table is that of its plain series: a marked period beside the plain one would count each series twice
    last = {k: d for k, d in last.items() if ":period_mark=" not in k or k.split(":")[1] not in out}
    for tid, d in marked.items():
        out.setdefault(tid, d - dt.timedelta(days=1))
    _WIDTH.read(last, lambda k: k.split(":")[1], out)
    return out


def _floor_for(stored_max, today):
    """Effective comparison floor: cap an absurd future max so a corrupt on-disk date
    cannot freeze a table. Returns a date (or None to request a trailing window)."""
    if stored_max is None:
        return None
    if stored_max > today + dt.timedelta(days=MAX_FUTURE_DAYS):
        # corrupt/implausible max: ignore it and request a trailing window instead
        return None
    return stored_max


def _trailing_floor(today):
    """When the boundary is unknown/corrupt, request roughly the last TRAIL_YEARS."""
    return dt.date(today.year - TRAIL_YEARS, 1, 1)


# --------------------------------------------------------------------------- #
# catalog — group tables exactly as jobs/ingest_ssb.py does
# --------------------------------------------------------------------------- #
def _load_catalog(out_dir):
    # blob-routed: under AQUEDUCT_BACKEND=r2 the catalog is an R2 object
    # (clean_full/ssb/_catalog.json) -- a raw local open() sees nothing on a CI runner and
    # aborts every run (ledger R36, same two-part bug scb/treasury had).
    cat_file = os.path.join(out_dir, "_catalog.json")
    raw = blob.read_bytes(cat_file)
    if raw is None:
        raise DefinitiveError(f"ssb catalog missing: {cat_file}")
    try:
        cat = json.loads(raw.decode("utf-8"))
    except ValueError as e:
        raise DefinitiveError(f"ssb catalog unreadable: {e}")
    if not isinstance(cat, list) or not cat:
        raise DefinitiveError(f"ssb catalog empty/malformed: {cat_file}")
    return cat


def _group_of(table_id: str) -> str:
    return table_id[:2] if len(table_id) >= 2 else table_id


# --------------------------------------------------------------------------- #
# contract entry point
# --------------------------------------------------------------------------- #
def _deferral_label(what: str, deferred: str, why: str) -> str:
    """The deferral label for a sweep that stopped early, naming WHY (R299: one label per cause).
    `deferred` is the label's tail as the caller writes it: "group deferred" or "table deferred"."""
    if why == "throttled":
        return f"{what}: SSB throttled (HTTP 429), {deferred}"
    if why == "budget_wait":
        return f"{what}: an HTTP 429 wait was longer than the budget left, {deferred}"
    if deferred.startswith("group"):
        return f"{what}: budget {BUDGET_MIN:.0f} min spent, {deferred}"
    return f"{what}: budget spent, {deferred}"


def _book_request_failure(tally, e, tid: str, where: str, streak: int):
    """Book one table whose request raised TransientError. Returns (streak, stop), stop being None,
    "budget_wait" or "throttled".

    - Throttled with over_budget: nothing broke, SSB asked for a wait the budget cannot cover.
      DEFERRED, not failed (R303), and the sweep stops like a budget stop.
    - Throttled: a named transient failure; THROTTLE_STREAK_STOP of them in a row stop the sweep.
      SSB is refusing us, every further table would fail the same way and keep its window full.
    - any other TransientError: a named transient failure, and the streak is broken.
    """
    if isinstance(e, BudgetCut):
        tally.deferred_unit(f"{tid}: {where} — {str(e)[-70:]}, table deferred")
        return streak, "budget"
    if isinstance(e, Throttled) and e.over_budget:
        tally.deferred_unit(f"{tid}: {where} — {str(e)[-70:]}, table deferred")
        return streak, "budget_wait"
    if isinstance(e, Throttled) and e.stop_now:
        # SSB asked for more than one window. Not waited out (the helper would clamp it to 121 s
        # and retry inside it): the table is a named transient failure and the sweep stops now.
        tally.transient_unit(f"{tid}: {where} — {str(e)[-55:]}")
        return streak + 1, "throttled"
    # NAME THE TABLE. ssb sweeps ~1,515 tables, so an unlabelled count is a number
    # with 1,515 candidates behind it and five different causes below.
    tally.transient_unit(f"{tid}: {where} — {str(e)[-55:]}")   # existing data untouched
    if not isinstance(e, Throttled):
        return 0, None
    streak += 1
    return streak, ("throttled" if streak >= THROTTLE_STREAK_STOP else None)


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    # No isdir guard: catalog + parquet reads/enumeration are blob-routed, so the local dir
    # legitimately does not exist on a CI runner under AQUEDUCT_BACKEND=r2 (ledger R36).

    cat = _load_catalog(out_dir)

    # Group catalog table ids exactly as the ingester (by 2-char prefix), deduping
    # repeated ids within a group (the catalog holds some ids under >1 path).
    group_tables: dict[str, list[str]] = defaultdict(list)
    seen_in_group: dict[str, set] = defaultdict(set)
    for e in cat:
        tid = str(e.get("id", ""))
        if not tid:
            continue
        g = _group_of(tid)
        if tid not in seen_in_group[g]:
            seen_in_group[g].add(tid)
            group_tables[g].append(tid)

    # Only process groups that already have an on-disk parquet (those are the units the
    # source HAS). A group prefix in the catalog with no file produced no usable data on
    # the full ingest; there is nothing to date-tail-extend.
    # blob-routed enumeration: the group-file set must be visible under AQUEDUCT_BACKEND=r2.
    pfiles = [f for f in blob.list_parquets(out_dir) if f.startswith("grp_")]
    if not pfiles:
        raise DefinitiveError(f"no ssb group parquet files under {out_dir}")

    # RESUME PAST THE LAST GROUP WORKED ON. blob.list_parquets returns sorted names, so the
    # 40-minute budget re-walked the same alphabetical prefix every run and deferred the rest
    # forever, while the note said "the next tick takes them first" — nothing implemented it.
    #
    # MEASURED 2026-08-07: 186 grp_* files on R2; a real run (2,401 s = exactly the 40-minute
    # budget) deferred 135 sub-units beginning at Fbu03 — a table inside grp_Fb, sorted index
    # 53 — then grp_Fe (54), grp_Fi (55), grp_Fj (56) and "+129 more". So roughly 53 of 186
    # groups were ever reached and the other ~71% had never been fetched. The ecb and
    # insee_melodi defect, third instance (R190 class).
    pfiles = rotate_after(pfiles, load_rotation(out_dir))

    today = dt.date.today()
    tally = Tally()
    dl = Deadline(minutes=BUDGET_MIN)
    _WIDTH.deadline = dl
    sess = _PacedSession(MIN_INTERVAL_S, deadline=dl)   # every request paced, retries included
    # WHY THE SWEEP STOPS EARLY, if it does: None, "budget" (Deadline spent), "budget_wait" (a 429
    # wait longer than the budget left) or "throttled" (THROTTLE_STREAK_STOP tables in a row ran out
    # of 429 retries). Before 2026-10-19 a throttled sweep went on through ~260 more tables, each
    # one failing again and each retry keeping SSB's window full.
    stop = None
    throttle_streak = 0

    def _why_stop():
        if stop:
            return stop
        return "budget" if dl.spent() else None

    total = 0
    cursors: dict[str, str] = {}   # table_id -> frontier 'YYYY-MM-DD'
    # THE MERGE-MEASURED CHANGED SET, at TABLE grain ('SSB:<tid>' -> newest changed obs_date).
    # WHY (2026-09-23): the orchestrator derives CSVs for `series_cursors`' keys when a fetcher
    # reports no changed_keys, and ssb's cursors are SEEDED for every table of every group it
    # visits - groups with no new rows included. In CI the derive reads the runner's own copy of
    # the store, which holds only the groups written THIS run, so each seeded-but-unwritten table
    # failed "zero rows matched in 13 files": 246 of 947 on 2026-09-18, 2,088 ids queued, and ssb
    # read `partial` on every run for a failure that was never about its data.
    changed: dict[str, str] = {}
    # `ok` = EVERY group fully worked since the last ok (RotationCycle, 2026-09-23). Before it,
    # every pass the budget stopped booked the rest deferred, so ssb read `partial` on EVERY run
    # and had never succeeded - in the daily gate's failure list permanently ("979 sub-unit(s)
    # attempted, none failed; 168 deferred", 2026-09-19). Now only groups not yet worked THIS
    # CYCLE are owed, and the pass that completes the cycle reads ok.
    cycle = RotationCycle(out_dir, pfiles, sweep_days=SWEEP_DAYS)
    cut_group = None               # a group the budget stopped part-way: owed, and booked per table

    def _on_request_failure(e, tid, where, fn):
        """Book one table whose request raised TransientError (module-level _book_request_failure),
        and stop the sweep when it says so. The CUT group is released after its loop, not failed."""
        nonlocal stop, throttle_streak, cut_group
        throttle_streak, why_now = _book_request_failure(tally, e, tid, where, throttle_streak)
        if why_now and stop is None:
            stop, cut_group = why_now, fn
            print(f"[ssb] stopping the sweep at {tid} ({why_now}): {e}; {sess.requests} request(s) "
                  f"sent this pass at one per {sess.interval:g} s", flush=True)

    for fn in pfiles:
        if cycle.done(fn):
            # Visited this cycle: no work owed. Re-walking it spent the budget on done work, and a
            # stop INSIDE such a group booked table deferrals on the pass that completed the cycle,
            # so ssb almost never read ok (~15 tables per group; review R1105 P1). Its rows still
            # count toward the reported total (served as obs_count - AR-123).
            total += blob.row_count(os.path.join(out_dir, fn))
            continue
        why = _why_stop()
        if why:
            # Announced, never silent — and recorded as DEFERRED, not transient (R303).
            # Nothing failed and nothing was attempted, so these must not enter the failure
            # count; ssb read "135/1515 transient-failed" on a run with 0 real failures.
            # The vintage is still NOT advanced; the rotation bookmark takes the next group.
            # A throttle stop is booked the same way, with its own label.
            for g in cycle.unvisited():
                if g != cut_group:
                    tally.deferred_unit(_deferral_label(g, "group deferred", why))
            # Every group this pass did not reach still holds its rows: count them, as abs does,
            # or obs (served as obs_count) drops on every budget-stopped pass (AR-124 P7).
            for rest in pfiles[pfiles.index(fn):]:
                total += blob.row_count(os.path.join(out_dir, rest))
            break
        # AFTER the deferral check, never before: the bookmark names the last group this run
        # actually WORKED ON. Stamped above the check it would record a deferred group and
        # the next run would skip exactly what the deferral promised to return to. Saved per
        # group rather than at the end, because the orchestrator's per-source cap KILLS a
        # source instead of breaking its loop and an end-of-function save is lost (R273).
        save_rotation(out_dir, fn)
        cycle.begin(fn)                     # a raise or kill inside it counts (AR-127 P5)
        fails_before = cycle.failures(tally)
        path = os.path.join(out_dir, fn)
        subj = fn[len("grp_"):-len(".parquet")]
        before = blob.row_count(path)
        per_max = _per_table_max(path)             # one parquet read per group
        # Seed cursors from the on-disk frontier so an untouched table still reports it —
        # but SKIP absurd legacy dates (e.g. 9999-12-31 from a malformed time code) so the
        # cursor map reports an honest frontier. Such rows stay on disk (never-shrink); the
        # corrupt-max guard re-fetches a trailing window for them and the real fetched max
        # below replaces the seed.
        for tid, d in per_max.items():
            if d <= today + dt.timedelta(days=MAX_FUTURE_DAYS):
                cursors[tid] = d.isoformat()

        # Tables to attempt for this group: those known on disk (so we extend real data),
        # unioned with any catalog ids that map here (kept for completeness; a brand-new
        # table is asked for every period).
        cat_ids = group_tables.get(subj, [])
        attempt_ids = list(dict.fromkeys(list(per_max.keys()) + cat_ids))

        g_keys: list[str] = []
        g_dates: list[dt.date] = []
        g_vals: list[float] = []
        fetched_tables: list[str] = []   # tables that returned real rows this group

        for tid in attempt_ids:
            why = _why_stop()
            if why:
                tally.deferred_unit(_deferral_label(tid, "table deferred", why))
                cut_group = fn     # not visited: its remaining tables return with the cycle
                continue
            stored_max = per_max.get(tid)
            floor = _floor_for(stored_max, today)
            if floor is None and stored_max is not None:
                # corrupt future max -> request a trailing window so real periods flow
                floor = _trailing_floor(today)
            elif floor is None and stored_max is None:
                # a table of which nothing is stored: every period. A window of TRAIL_YEARS would be its history
                # for ever, because the older periods are never asked again.
                floor = dt.date.min

            try:
                meta = _get_meta(sess, tid)
            except TransientError as e:
                _on_request_failure(e, tid, "metadata", fn)
                time.sleep(RATE)
                continue
            throttle_streak = 0          # SSB answered: the streak is broken
            if not meta or not isinstance(meta, dict):
                tally.missing_unit(SOURCE, tid, "HTTP 400 or 404 for its metadata", held=tid in per_max)
                time.sleep(RATE)
                continue
            variables = meta.get("variables", [])
            if not variables:
                # 200 metadata with NO variables -> the expected PxWeb structure is gone.
                if before > 0 and tid in per_max:
                    # previously-populated table, structure lost
                    tally.structural_unit(f"{tid}: 200 metadata carried NO variables")
                else:
                    tally.empty_unit()
                time.sleep(RATE)
                continue

            time_code, time_vals = _time_var(variables)
            if not time_code:
                # No time signal at all (resolver AND legacy heuristic both blank) ->
                # can't date-tail; structural for a known table. NB the legacy-quiet
                # fringe (resolver None but a legacy time-ish candidate) arrives here
                # as (code, []) and falls through to the "nothing newer" empty_unit
                # below instead — quietly current, never a false structural break.
                if before > 0 and tid in per_max:
                    tally.structural_unit(f"{tid}: no time variable in metadata")
                else:
                    tally.empty_unit()
                time.sleep(RATE)
                continue

            newer = _newer_codes(time_vals, floor)
            if not newer:
                tally.empty_unit()       # nothing newer than the boundary — quiet table
                time.sleep(RATE)
                continue

            query = _build_query(variables, time_code, newer)
            if not query:
                tally.empty_unit()
                time.sleep(RATE)
                continue

            meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)

            def _part(q, _tid=tid, _mtc=meta_time_code, _codes=time_vals):
                got = _post_data(sess, _tid, {"query": q, "response": {"format": "json-stat2"}})
                time.sleep(RATE)
                return parse_jsonstat2(got, _tid, _mtc, _codes) if got else None

            try:
                _at = time_points(time_vals)
                query, *parts = _WIDTH.plan(tid, query, variables, time_code, lambda c: _at[c][0], MAX_CELLS)
                resp = _post_data(sess, tid, {"query": query, "response": {"format": "json-stat2"}})
                part_rows = _WIDTH.more(tid, parts, _part) if resp else []
            except Narrow as e:
                e.book(tally)
                time.sleep(RATE)
                continue
            except TransientError as e:
                _on_request_failure(e, tid, "data POST", fn)
                time.sleep(RATE)
                continue
            throttle_streak = 0
            if not resp:
                if no := _WIDTH.refused(tid):
                    no.book(tally)
                    time.sleep(RATE)
                    continue
                # 400/404 for periods that SSB's own metadata lists, or 403: too many cells for SSB.
                blocked = tid in getattr(sess, "forbidden", ())
                tally.missing_unit(SOURCE, tid, "HTTP 403 (too many cells) for its newer periods" if blocked
                                   else "HTTP 400 or 404 for its newer periods", refused=True, held=tid in per_max)
                time.sleep(RATE)
                continue

            # Parse with the SAME resolver inputs the delta query was built from: the
            # authoritative `time: true` code (or None), ssb's parse_date grammar, plus
            # the response's own role.time — so the parsed obs_date axis is exactly the
            # tailed axis (statfin/scb call-site pattern).
            rows = parse_jsonstat2(resp, tid, meta_time_code, time_vals) + part_rows
            _WIDTH.book(tally, tid)
            if why := _pxweb.time_in_key(rows, tid, meta_time_code):
                tally.transient_unit(why)
                time.sleep(RATE)
                continue
            if not rows:
                # 200 JSON-stat2 but no usable points in the requested tail. If the
                # envelope itself is broken (no dims), that's structural; otherwise it's
                # a legitimately-quiet/all-null tail.
                if resp.get("value") and resp.get("id") and before > 0 and tid in per_max \
                        and not isinstance(resp.get("id"), list):
                    tally.structural_unit(f"{tid}: data response shape unrecognised")
                else:
                    tally.empty_unit()
                time.sleep(RATE)
                continue
            try:
                rows += _WIDTH.older(tid, rows, _part)
            except Narrow as e:
                e.book(tally)
                continue
            except TransientError as e:
                _on_request_failure(e, tid, "data POST", fn)
                time.sleep(RATE)
                continue

            # Seed the table frontier from the SANE stored max only (a corrupt future
            # stored_max would otherwise dominate every real fetched date and freeze the
            # cursor at e.g. 9999-12-31). `floor` is the sane comparison boundary used for
            # this fetch, so it is a safe lower bound for the cursor.
            sane_stored = stored_max if (stored_max is not None and
                                         stored_max <= today + dt.timedelta(days=MAX_FUTURE_DAYS)) else None
            t_max = sane_stored
            for sk, d, v in rows:
                g_keys.append(sk)
                g_dates.append(d)
                g_vals.append(v)
                if t_max is None or d > t_max:
                    t_max = d
            # A table that returned a 200 with real rows is a SUCCESSFUL sub-unit even if
            # every row is at/below the boundary and merge nets zero. Record it for an
            # HONEST per-table tally AFTER the group merge (net-based, like treasury): we
            # can't attribute per-table net from a single per-group merge, so we tally the
            # group's NET growth across its fetched tables — yielding 'no_change' on a
            # fully-idempotent re-run rather than a misleading 'ok'.
            fetched_tables.append(tid)
            if t_max is not None:
                prev = cursors.get(tid)
                ti = t_max.isoformat()
                if prev is None or ti > prev:
                    cursors[tid] = ti
            time.sleep(RATE)

        # Merge this group's accumulated new rows ONCE (never write parquet directly).
        if g_vals:
            new_tbl = pa.table({
                "series_key": pa.array(g_keys, pa.string()),
                "obs_date":   pa.array(g_dates, pa.date32()),
                "value":      pa.array(g_vals, pa.float64()),
            })
            n, _md, ch = merge.merge_and_write(path, new_tbl, mode="merge", dedup_keys=DEDUP,
                                               report_changed_keys=True,
                                               changed_keys_cap=max(new_tbl.num_rows, 1))
            for key, d in ch.items():
                # store key 'SSB:<tid>:<dims...>' -> the served (catalogued) table id 'SSB:<tid>'
                tkey = ":".join(str(key).split(":")[:2])
                ds = str(d) if d is not None else None
                if tkey not in changed or (ds is not None and ds > (changed[tkey] or "")):
                    changed[tkey] = ds
            total += n
            net = max(0, n - before)   # NET new rows the group actually gained
        else:
            total += before
            net = 0

        # HONEST per-table tally (net-based, treasury-style): distribute the group's NET
        # growth across the tables that successfully fetched rows. On a fully-idempotent
        # re-run net==0 -> every fetched table counts empty -> 'no_change' (not a
        # misleading 'ok'); when the group genuinely gained rows the first fetched table
        # carries the count so finalize() reports 'ok'. (Per-table net is unavailable from
        # one per-group merge, so the group is the finest honest granularity here.)
        for j, tid in enumerate(fetched_tables):
            tally.added_unit(net if j == 0 else 0)
        if cut_group != fn:
            # VISITED only once every table was attempted AND none failed: a group the budget cut
            # part-way, or whose tables failed, stays owed (AR-119 (c); stat_latvia review R1103 P2).
            cycle.visit(fn, failed=cycle.failures(tally) > fails_before)
        else:
            # cut by the budget part-way: no verdict - not visited, and NOT a failed attempt
            cycle.release(fn)

    cycle.close_if_complete(tally)
    # last_obs: derive ONLY from sane cursor values. The merge-returned max and the
    # on-disk frontier are unreliable here because legacy ingest left a handful of rows
    # with absurd parsed years (e.g. 9999-12-31, 5001-12-31 from malformed time codes);
    # those rows are PRESERVED on disk (never-shrink) but must NOT be reported as the
    # source's frontier. Cursors are sane-capped at today + MAX_FUTURE_DAYS, so max(sane
    # cursors) is the honest last observation.
    sane_ceiling = (today + dt.timedelta(days=MAX_FUTURE_DAYS)).isoformat()
    last_obs = None
    if cursors:
        sane = [c for c in cursors.values() if c <= sane_ceiling]
        if sane:
            last_obs = max(sane)

    # Sub-units are TABLES (each recorded on the tally). MOST SSB tables are closed or
    # already-current snapshots: in any healthy run the overwhelming majority legitimately
    # return "nothing newer than the boundary" (an empty sub-unit), so the blunt
    # all-empty-window heuristic in finalize() would FALSE-POSITIVE on a perfectly healthy
    # date-tail. We therefore disable that heuristic (floor above the attempted count, the
    # same choice treasury.py makes) and rely on the PRECISE per-table structural signal:
    # a table whose 200 metadata lost its variables / time dimension, or whose JSON-stat2
    # envelope is broken, is flagged via tally.structural_unit() -> DefinitiveError. That
    # catches real breaks exactly while letting an all-quiet run be honest no_change.
    floor = tally.attempted + 1
    # CSV-coherence grain alignment (§5.7): the cursor dict is keyed internally by the bare
    # table id (tid, e.g. "A1Skog"), but the catalog series_id is 'ssb:SSB:A1Skog'. The
    # coherence gate maps a cursor key k -> '{source}:{k}', so it must receive 'SSB:<tid>' to
    # hit 'ssb:SSB:<tid>' exactly (ssb has 5,568 series > the 5,000 derive-all cap, so an
    # unmapped key can't be rescued and would demote every run to partial). Transform ONLY at
    # this emission boundary; all internal logic stays tid-keyed. (verified: csv_coherence diag)
    series_cursors = {f"SSB:{k}": v for k, v in cursors.items()}
    res = finalize(tally, total, last_obs, source=SOURCE, series_cursors=series_cursors,
                   empty_window_floor=floor)
    if stop == "throttled":
        # finalize() reports the transient failures and drops the deferral count when both occur,
        # so the note would read "2/2 transient-failed" with no word that the sweep STOPPED, and
        # the deferred groups would appear nowhere but the CI log (review AR-351, finding 7). Say it.
        ids = list(getattr(tally, "deferred_ids", []) or [])
        named = ", ".join(str(i).split(":")[0] for i in ids[:8]) + (f", +{len(ids) - 8} more" if len(ids) > 8 else "")
        res.error = ((res.error or "") + f"; sweep stopped: SSB throttled (HTTP 429), "
                     f"{tally.deferred} sub-unit(s) deferred to a later pass [{named}]; "
                     f"{sess.summary()}")
    # THE MEASUREMENT this change still owes (pacing is not proven to cure the 429s): every pass
    # says how many requests it sent, how many were refused and how close the limiter came.
    print(f"[ssb] pass summary: {sess.summary()}; {len(sess.forbidden)} data POST(s) answered 403"
          + (f" {sess.forbidden[:10]}" if sess.forbidden else ""), flush=True)
    # {} is a real statement ("no served value changed") and is honoured by the orchestrator.
    res.changed_keys = changed
    return res
