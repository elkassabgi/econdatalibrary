#!/usr/bin/env python3
"""Complete ISTAT dataflows the normal pull left INCOMPLETE.

The normal ISTAT sweep (the retired SDMX ingester (its parsers now live in jobs/_sdmx_common.py), providers "istat" +
"istat_esploradati") writes one Parquet per dataflow into
data/clean_full/istat/.  A subset of flows never land because a single SDMX
data response is too large for the endpoint: the host returns HTTP 500 / times
out, the body exceeds what we can parse, or (via the relay aggregator historically) the
flow blows past the 100K-series cap.

This job sweeps the ISTAT catalog, finds every flow that has NO parquet yet
(or is marked errored), and retrieves it WITHOUT overloading the endpoint:

  1. Plain full pull           GET /data/IT1,{flow}/        (sdmx-csv)
  2. Time slicing              startPeriod/endPeriod in decade windows
     (pre-1960, 1960-69, ... 2030-39), accumulating + de-duping obs.
  3. Per-year slicing          for any decade that still 500s / is too big.
  4. Dimension slicing         split the key-path on the most granular
     dimension (territory/category/...), one request per code, when the
     time axis alone can't shrink the response. Requires the DSD, fetched
     from whichever ISTAT host answers.

Anything that survives all of the above on BOTH hosts is recorded in
_sliced_unrecoverable.json with the exact reason -- never fabricated, never
silently dropped.  Completed flow ids are checkpointed in _sliced_done.json
so the run is fully resumable (a watcher relaunches this after ISTAT, whose
esploradati host is chronically flaky, recovers).

Output: data/clean_full/istat/{flow_id}.parquet  -- SAME dir + filename
convention as the retired SDMX ingester (its parsers now live in jobs/_sdmx_common.py), so skip-existing dedupes across both jobs.
Schema: {series_key: string, obs_date: date32, value: float64}, zstd.

Run:
  python jobs/ingest_istat_sliced.py                 # full incomplete sweep
  python jobs/ingest_istat_sliced.py --only A,B      # just these flow ids
  python jobs/ingest_istat_sliced.py --list          # list incomplete, no DL
  python jobs/ingest_istat_sliced.py --max-size-mb 500

RATE LIMIT. ISTAT, "SDMX web services" (https://www.istat.it/en/classifications-and-tools/sdmx-web-services/,
read 2026-11-24): "a limit of 5 queries per minute has been set for each IP", and a block of 1 to 2 days when it
is exceeded (secondary: ondata.github.io/guida-api-istat). EVERY run mode sends requests - `--list` and `--only`
too, because each runs _preflight() first (one TCP connect and one small GET; sdmx.istat.it only once a week while it
serves nothing) and then downloads the whole catalogue (get_dataflows: up to 3 URLs x 5 attempts per host) - and
every request and connect takes a token of the ONE machine-wide budget in jobs/_istat_pacer.py, shared with the updater's istat fetcher,
any second crawler and the tools. While the updater's istat turn runs, this crawler starts no new flow or
preflight (it yields) and takes at most one token per 61 s.
"""
from __future__ import annotations
import csv, datetime as dt, io, json, os, re, socket, statistics, sys, time
import xml.etree.ElementTree as ET
from urllib.parse import urlsplit
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
sys.path.insert(0, ROOT)

# ── Reuse the house helpers from the main SDMX ingester verbatim where we can.
#    parse_sdmx_period / parse_sdmx_csv / parse_sdmx_xml are byte-for-byte the
#    same parsing logic the normal pull used, so output is identical.
from jobs._sdmx_common import (  # noqa: E402
    UA, NS,
    parse_sdmx_period, parse_sdmx_csv, parse_sdmx_xml,
)
from core import crawl_out  # noqa: E402 - the store's local folder, or the waiting folder
from core.atomic import atomic_replace  # noqa: E402
# THE SHARED ISTAT PACER (DESIGN 7): every request this crawler sends takes a token of the ONE budget the
# fetcher, the tools and any second crawler share (jobs/_istat_pacer.py). Imported after the path insert above.
from jobs import _istat_pacer as _pacer  # noqa: E402
from jobs import _istat_state as _state  # noqa: E402 - what a restart must not forget: closed until when

# ── ISTAT provider config (mirrors PROVIDERS["istat"] / "istat_esploradati").
#    Both hosts speak the same SDMX 2.1 REST dialect and the SAME agency (IT1)
#    and flow ids, so a flow can be fetched from whichever one is up.
AGENCY  = "IT1"
HOSTS   = [
    # (label, base) -- order = preference.
    # REORDERED 2026-07-25: sdmx.istat.it no longer serves SDMX. It answers every
    # request with `HTTP 302 -> http://avvisi.istat.it` (ISTAT's notices host), and
    # avvisi.istat.it fails the TLS handshake outright
    # (SSLV3_ALERT_HANDSHAKE_FAILURE), so the redirect surfaces as an SSLError on a
    # host whose own certificate is in fact valid (*.istat.it, verified by a raw
    # handshake). Preferring it meant every request burned 5 retries with 8/16/24/32 s
    # backoff before falling through, and the job produced NOTHING for hours while the
    # guard kept it alive. esploradati answers 200 with 13.6 MB in ~51 s — slow, but
    # it is the host that works, and it is the only one carrying the granular DF_*
    # flows anyway. Put sdmx back first if/when it stops redirecting.
    ("esplora", "https://esploradati.istat.it/SDMXWS/rest/"),
    ("sdmx",    "https://sdmx.istat.it/SDMXWS/rest/"),
]
# "Polite" was a guess, and it was 40 requests/minute against a publisher who documents a
# ceiling of FIVE and blocks for 1-2 days above it. These sleeps sit between slices in the
# callers; the real ceiling is enforced centrally: every request takes a token of the SHARED
# machine-wide ISTAT budget (jobs/_istat_pacer.py, see _take_token / _paced_get). Kept as a small
# extra courtesy gap, not as the limiter.
RATE        = 1.5      # seconds between slices; the HARD limit is the shared pacer (16 s between tokens)
TIMEOUT     = 300      # generous: esploradati can take minutes
RETRIES     = 5        # generous retries with backoff for the flaky host
MAX_SIZE    = 500 * 1024 * 1024   # ~500 MB single-response ceiling (overridable)

CSV_ACCEPT  = "application/vnd.sdmx.data+csv;version=1.0.0"
XML_ACCEPT  = "application/vnd.sdmx.genericdata+xml;version=2.1"
STR_ACCEPT  = "application/vnd.sdmx.structure+xml;version=2.1"

OUT_DIR     = os.path.join(ROOT, "data", "clean_full", "istat")
DONE_PATH   = os.path.join(OUT_DIR, "_sliced_done.json")
UNREC_PATH  = os.path.join(OUT_DIR, "_sliced_unrecoverable.json")
OTHER_DIR   = None                   # use_folder(): the folder that is only read
ROWS_FILE   = "_sliced_rows.json"    # in OUT_DIR: {flow id: rows this crawler wrote}
TMP_SUFFIX  = ".crawl.tmp"           # only this crawler writes names that end so; the updater's end otherwise
GAPS_FILE   = "_sliced_gaps.json"    # in OUT_DIR: {flow id: the windows that gave no answer when its file was made}
GAP_WAIT_D  = 7                      # such a flow is asked again after this many days x its tries (at most 28 days)
EMPTY_FILE  = "_sliced_empty.json"   # in OUT_DIR: {flow id: ...}: its file is lost or broken, and ISTAT answered 0 rows
TRIES_FILE  = "_sliced_tries.json"   # in OUT_DIR: {flow id: {n, last}} of the flows that were tried and gave no file
TMP_OLD_S   = 3600                  # a temporary file untouched for this long is of a run that was cut

# Decade windows for time slicing. SDMX startPeriod/endPeriod are inclusive and
# accept bare years; ISTAT clamps to the flow's real range, so over-wide bounds
# are harmless. Pre-1960 swept as one open-ended chunk.
DECADES = [(None, "1959")] + [
    (str(y), str(y + 9)) for y in range(1960, 2040, 10)
]


def log(m): print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)


# ──────────────────────────────── HTTP ──────────────────────────────────────

class HttpResult:
    """Outcome of one GET: ok | http_error(code) | timeout | conn_error."""
    __slots__ = ("content", "status", "kind", "elapsed")

    def __init__(self, content=None, status=None, kind="ok", elapsed=0.0):
        self.content = content
        self.status  = status
        self.kind    = kind          # ok | http | timeout | conn
        self.elapsed = elapsed

    @property
    def ok(self):   return self.kind == "ok"
    @property
    def is_500(self): return self.kind == "http" and (self.status or 0) >= 500


# Hosts whose TLS handshake has already failed this run. "Abandoning host" was only
# ever true for the ONE request that hit it: the caller then fell back to per-year
# slicing and cheerfully retried the same dead host for every single year. Observed
# 2026-07-27 — nearly 3 hours burned walking 1990, 1991, 1992 ... through
# sdmx.istat.it (which 302s to avvisi.istat.it and fails the handshake), logging
# "abandoning host" each time and writing no data at all. A handshake failure is a
# property of the HOST, not of the slice, so record it once and skip it thereafter.
_DEAD_HOSTS: set[str] = set()

# Per-flow wall-clock budget. Without one, a single pathological flow starves every
# other flow in the queue: RICPOPRES2011 subdivides to decades, then to years, and
# each slice costs up to a 300 s timeout x retries, so one flow can hold the crawler
# for hours while 3,882 others wait behind it. The budget is enforced inside
# http_get -- the one chokepoint every subdivision path funnels through -- because
# enforcing it in the recursion would mean finding and patching each descent.
# Exceeding it is DEFERRAL, never a verdict about the data: the flow is left for the
# next run, not recorded as unrecoverable.
FLOW_BUDGET_S = 15 * 60
_FLOW_DEADLINE: float | None = None
_BUDGET_HIT = False
# The windows of the current flow that nobody answered. pull_flow starts it empty.
_GAPS: list = []


def _gap(window: str, status: str) -> None:
    """A window of time (or one code of it) gave no answer: what ISTAT has there is NOT in the store. An answer
    "no records" is an answer, so it is no gap."""
    if status != "norecords":
        _GAPS.append(f"{window}: {status}")


def _over_budget() -> bool:
    """True once the current flow's wall-clock budget is spent (and latch it)."""
    global _BUDGET_HIT
    if _FLOW_DEADLINE is not None and time.time() > _FLOW_DEADLINE:
        _BUDGET_HIT = True
        return True
    return False


# ─────────────────────── ISTAT's published rate limit ──────────────────────
# THE PUBLISHER DOCUMENTS 5 QUERIES PER MINUTE PER IP, AND BLOCKS FOR 1-2 DAYS WHEN YOU
# EXCEED IT. Primary: ISTAT, "SDMX web services",
# https://www.istat.it/en/classifications-and-tools/sdmx-web-services/ (read 2026-11-24): "a limit
# of 5 queries per minute has been set for each IP", and a block of 1 to 2 days when it is exceeded.
# Secondary: ondata.github.io/guida-api-istat (read 2026-08-30: "5 query al minuto per ogni IP", block
# "compresa tra 1 e 2 giorni"). We had no limiter at all.
#
# SINCE 2026-11-25 THE LIMITER IS SHARED, NOT PER PROCESS (DESIGN F:/work/econ_finish/istat_pacing/
# DESIGN.md section 7). The old _throttle() spaced requests within ONE process, and its clock started at
# 0 in every new process: every guard relaunch (a 5.3-min median) sent its first request unpaced, a manual
# `--only` run was a second bucket, and the fetcher (istat.py) had no limiter at all. Every request here
# now takes a token of jobs/_istat_pacer.py's ONE machine-wide budget (16 s between token starts, any
# process, any ISTAT host), as a LOW-PRIORITY participant: it never reserves the future, and while the
# updater's turn marker is live it takes at most one token per 61 s and starts no new flow
# (yield_to_turn). ISTAT_QPM stays, and may only LOWER this crawler's own rate: its own gap is
# max(16 s, 60 / ISTAT_QPM); a value above 4 is ignored with one log line (the pacer's own_gap_s).
#
# MEASURED 2026-08-30, and it is our own fault, not Istat being slow:
#   * our log bursts to 11-12 requests/minute, against a documented ceiling of 5;
#   * DNS resolves esploradati.istat.it -> 193.204.90.13 fine, but a TCP connect to :443
#     is SILENTLY DROPPED after 21.0 s -- blackholed, not refused, which is what a firewall
#     block looks like and never what a busy server looks like;
#   * a control request to an unrelated host answered HTTP 200 in 0.4 s, so our network is
#     healthy;
#   * the crawler had done 275 of 2,483 flows in three days, with 743 timeouts and ZERO
#     completions in the last 2,000 log lines.
#
# THE CLOSED TIMES (measured 2026-12-24, jobs/_istat_state.py). Until then this text said that each retry RENEWS the
# block. That is not known, and our own log speaks against it: 267 to 306 connects in each of 19 closed times, and each
# lasted 31.2 to 31.4 h. What starts one is not known either. So: pace below the ceiling, and when the host takes no
# connection, stop, write that down for the next process too, and look again when it is due.
# 4 < the documented 5, for margin. READ BY THE PACER (own_gap_s("crawler")): it can only lower the rate.
ISTAT_QPM = os.environ.get("ISTAT_QPM", "4")

# A streak of connect-level failures with no reply at all = the host is closed. HTTP errors do NOT count: a 500 means
# the server is talking to us. 4 (was 12): in the log of 2026-11-25 to 2026-12-24 no streak inside an open time was
# longer than 2.
BLOCK_STREAK = int(os.environ.get("ISTAT_BLOCK_STREAK", "4"))
_conn_streak = 0

# FIRST TRY SHORT, LATER TRIES LONG (2026-12-24). The updater's 216 answers with data came in at most 67.6 s (half of them
# in 3.6 s), while the crawler spent 15 minutes on each of the same large flows in every open time. By tries before this
# one: (seconds for one request, seconds for the flow).
TRY_LIMITS = ((90, 120), (TIMEOUT, FLOW_BUDGET_S), (TIMEOUT, 3 * FLOW_BUDGET_S))
_REQ_TIMEOUT = TIMEOUT                 # the current flow's request timeout
NOT_SERVING_WAIT_S = 600               # the host takes a connection but answers no request: look again after this
DRY_FLOWS = 4                          # so many flows in a row without one HTTP answer: ask a small request again
_ANSWERS = 0                           # HTTP answers of this process, of any status
PROBE_TIMEOUT = 120                    # one small request before any list
# The small request: the stub of one flow that we hold. Any HTTP answer to it says that the host serves.
SMALL_PATH = f"dataflow/{AGENCY}/163_1226_DF_DCCN_QNA1_2?detail=allstubs"


# Exceptions raised AFTER the server answered. None of them is evidence of a block, and
# routing them into the no-reply counter is what made the first version of this detector fire
# on healthy runs. Verified against the requests hierarchy: ReadTimeout is a Timeout subclass
# and must be caught BEFORE it (see http_get), the rest land in the generic handler.
_REPLIED_ERRORS = (
    requests.exceptions.TooManyRedirects,      # 302 loop -- the server is talking to us
    requests.exceptions.ChunkedEncodingError,  # body started, then broke
    requests.exceptions.ContentDecodingError,  # body arrived, gzip was wrong
)


class _AllHostsRetired(Exception):
    """Every host of this run is retired (a 3xx that is not followed, or a TLS failure). V5(c): the crawler then
    STOPS the run (exit 3, as preflight does) and writes NO verdict, so a host that answers a redirect for an
    hour cannot turn the rest of the list into UNRECOVERABLE entries in a process that lives for days."""


class _NoToken(Exception):
    """The pacer sends nothing from this platform (NoSendPlatform: WSL shares the workstation's IP)."""


def _all_hosts_retired() -> bool:
    return bool(HOSTS) and all(urlsplit(b).netloc in _DEAD_HOSTS for _l, b in HOSTS)


def _path_class(url: str) -> str:
    """The request log's class for a URL (DESIGN 6.7)."""
    path = urlsplit(url).path
    if "/data/" in path:
        return "data"
    if "/codelist/" in path:
        return "codelist"
    if "/dataflow/" in path:
        return "datastructure" if "references=datastructure" in url else "dataflow"
    return "other"


def _take_token(where: str, kind: str, path_class: str):
    """ONE token of the shared ISTAT budget for ONE request or connect, taken right before it (DESIGN 7). The
    crawler is a LOW-PRIORITY participant: it never reserves the future, and while the updater's turn marker is
    live it takes at most one token per 61 s. Each token's wait EXTENDS the current flow's budget (_FLOW_DEADLINE),
    so a pacer wait can never turn into "BUDGET exhausted ... deferred" (DESIGN Q4, M21)."""
    global _FLOW_DEADLINE
    try:
        tok = _pacer.acquire("crawler", where, kind, path_class, clock=time)
    except _pacer.WindowEnd as e:                 # NoSendPlatform (WSL); the crawler passes no deadline
        raise _NoToken(str(e)) from e
    waited = float(getattr(tok, "waited", 0.0) or 0.0)
    if _FLOW_DEADLINE is not None and waited > 0:
        _FLOW_DEADLINE += waited
    return tok


def _outcome_of(e: BaseException) -> str:
    if isinstance(e, requests.exceptions.Timeout):
        return "timeout"
    if isinstance(e, requests.exceptions.ConnectionError):
        return "conn"
    return type(e).__name__


def _paced_get(url: str, headers: dict, timeout: float, path_class: str):
    """ONE paced GET with allow_redirects=False, plus AT MOST ONE followed redirect, each with its own token.

    V5(a): a same-host 3xx to a DIFFERENT path is followed once (the defillama precedent, max_redirects = 1, R794);
    a self-redirect, a cross-host redirect, a 3xx without a Location or a second redirect is NOT followed: the
    caller gets that 3xx reply and `dead_reason`. Returns (response, elapsed_s, dead_reason or None). Raises what
    requests.get raises (each outcome is logged first), or _NoToken."""
    followed = 0
    while True:
        tok = _take_token(url, "http", path_class)
        t = time.time()
        _pacer.started(tok, clock=time)           # the ACTUAL start; no file I/O between it and the send
        try:
            r = requests.get(url, headers=headers, timeout=timeout, allow_redirects=False)
        except BaseException as e:
            _pacer.outcome(tok, _outcome_of(e), time.time() - t)
            raise
        el = time.time() - t
        code = r.status_code
        if isinstance(code, int) and 300 <= code <= 399:
            loc = (getattr(r, "headers", None) or {}).get("Location")
            action, detail = _pacer.redirect_decision(url, code, loc, followed)
            _pacer.outcome(tok, f"{code}->{loc or '-'}:{action}", el)
            if action == "follow":
                log(f"  {code} -> {loc}: a same-host redirect to another path, followed once with its own token")
                followed, url = 1, detail
                continue
            return r, el, detail
        _pacer.outcome(tok, str(code), el)
        return r, el, None


class _HostClosed(Exception):
    """esploradati takes no connection. The run stops asking, gives no verdict on the flow in work, and waits."""


class _NotServing(Exception):
    """Connections are taken, but DRY_FLOWS flows in a row and a small request after them got no HTTP answer. Without
    the question each flow would be counted as tried, one after the other, for nothing."""


def _is_main_host(host: str) -> bool:
    return _pacer.host_of(host) == "esploradati.istat.it"


_own_line_is_down = _state.own_line_is_down


def _note_reply(host: str = "esploradati.istat.it") -> None:
    """ANY reply -- including a 4xx, a 5xx, a redirect loop or a truncated body -- proves that the host is not
    closed. For esploradati it is also written down for the next process."""
    global _conn_streak
    _conn_streak = 0
    if _is_main_host(host):
        _state.contact(clock=time)


def _note_no_reply() -> bool:
    """Count a connect-level failure. True once the streak says that the host is closed. The caller acts on it (R62)."""
    global _conn_streak
    _conn_streak += 1
    return _conn_streak >= BLOCK_STREAK


def _stop_asking() -> None:
    """The host is closed: write it down (for every process) and leave the run's work at once."""
    global _conn_streak
    n, _conn_streak = _conn_streak, 0
    until = _state.closed("crawler", clock=time)
    raise _HostClosed(f"{n} connects without an answer; next look at {_state.iso(until)}")


def _wait_while_closed() -> None:
    """Sleep until the time for the next look, with one line at the start and every 30 min: the guard
    takes a program with a silent log of 3 h for a dead one."""
    while True:
        until = _state.closed_until(clock=time)
        if until is None:
            return
        log(f"  {_state.wait_line(until)}: esploradati.istat.it takes no connection; nothing is sent before that. If "
            f"more requests make a closed time longer is not known")
        time.sleep(min(until - time.time(), 1800.0) + 0.5)


def http_get(url: str, accept: str, timeout: int = TIMEOUT,
             retries: int = RETRIES) -> HttpResult:
    """GET with backoff. Distinguishes 200 / 4xx / 5xx / timeout / conn-error
    so the slicer can decide whether to subdivide (5xx/timeout/size) or give up
    (persistent 4xx is a real 'no data').

    PACED (2026-11-25, DESIGN 7): every ATTEMPT takes a token of the shared budget (_paced_get), the 429 included;
    allow_redirects=False, so a redirect hop is never sent unpaced; a 3xx that is not followed RETIRES the host for
    the run after ONE request (it used to be retried 5 times with backoff as "replied but failed"); a 429 shares
    its Retry-After with every participant (_pacer.penalize) instead of a local 60-s sleep; and once every host is
    retired the run stops (_AllHostsRetired, V5(c))."""
    global _BUDGET_HIT
    if _over_budget():
        # Budget spent: stop issuing requests so the subdivision unwinds promptly.
        return HttpResult(None, None, "timeout", 0.0)
    timeout = min(timeout, _REQ_TIMEOUT)           # a first try of a flow is short (TRY_LIMITS)
    host = urlsplit(url).netloc
    if host in _DEAD_HOSTS:
        if _all_hosts_retired():
            raise _AllHostsRetired(f"every ISTAT host of this run is retired ({', '.join(sorted(_DEAD_HOSTS))})")
        # Already known dead: fail instantly so the caller moves to the next HOST
        # rather than re-paying the handshake timeout on every slice.
        return HttpResult(None, None, "conn", 0.0)
    hdrs = {**UA, "Accept": accept}
    pclass = _path_class(url)
    last = HttpResult(kind="conn")
    for attempt in range(retries):
        # Re-check EVERY attempt, not just on entry. Checking only at the top bounds
        # a flow at budget + retries*timeout (15 + 5*300 s = 40 min here), because a
        # call that starts one second inside the deadline still runs its full retry
        # ladder — the deadline exists precisely for requests that hang, so those are
        # the ones it must be able to interrupt. Same shape as a p.wait(timeout=)
        # placed after the pipe is already drained: present, plausible, unreachable.
        if attempt and _over_budget():
            return last
        t = time.time()
        try:
            try:
                r, el, dead = _paced_get(url, hdrs, timeout, pclass)   # never exceed ISTAT's 5 req/min per IP
            except _NoToken as e:
                log(f"  NO SEND ({e}): ...{url[-72:]}")
                return HttpResult(None, None, "conn", 0.0)
            _note_reply(host)    # the server spoke to us: whatever else is wrong, it is not closed
            globals()["_ANSWERS"] += 1
            if dead is not None:
                # V5: a 3xx that is not followed. ONE request, then the host is retired for the run (the token
                # stays spent); the next HOST is tried, and with none left the run stops.
                loc = (getattr(r, "headers", None) or {}).get("Location")
                _DEAD_HOSTS.add(host)
                log(f"  HOST {host} answers {r.status_code} -> {loc or '(no Location)'}; RETIRED for this run "
                    f"({dead}): ...{url[-72:]}")
                if _all_hosts_retired():
                    raise _AllHostsRetired(f"every ISTAT host of this run is retired, the last by a "
                                           f"{r.status_code} ({dead})")
                return HttpResult(None, r.status_code, "conn", el)
            if r.status_code == 200:
                return HttpResult(r.content, 200, "ok", el)
            if r.status_code in (400, 404, 413):
                # Genuine "no such slice / not found / too large" -> definitive.
                return HttpResult(r.content, r.status_code, "http", el)
            if r.status_code == 429:
                # SHARED, not local: every participant waits (the fetcher too), and this loop's next attempt takes
                # its token after the penalty, so there is no separate sleep here.
                ra = (getattr(r, "headers", None) or {}).get("Retry-After")
                until = _pacer.penalize(_pacer.retry_after_seconds(ra, log=log), "crawler", clock=time)
                log(f"  429 rate limit (Retry-After {ra!r}): every ISTAT participant waits until "
                    f"{dt.datetime.fromtimestamp(until, dt.timezone.utc):%H:%M:%S}Z")
                last = HttpResult(None, 429, "http", el)
                continue
            # 5xx and anything else: retry with backoff, remember as http error
            log(f"  HTTP {r.status_code} attempt {attempt+1} ({el:.0f}s): ...{url[-72:]}")
            last = HttpResult(None, r.status_code, "http", el)
        except _AllHostsRetired:
            raise
        except requests.exceptions.ReadTimeout:
            # THE SERVER REPLIED and then stalled mid-body. Counting this as "no reply" is
            # what made the detector fire on healthy runs: replayed over a real 80%-success
            # log (321 flows, 256 written, 18.2 h) the first version would have slept 85
            # HOURS. A read timeout is a slow response, not a closed door.
            el = time.time() - t
            log(f"  READ TIMEOUT attempt {attempt+1} ({el:.0f}s): ...{url[-72:]}")
            _note_reply(host)
            last = HttpResult(None, None, "timeout", el)
            if pclass == "data":
                return last        # the same heavy request again would hang again: the caller asks for smaller pieces
        except requests.exceptions.Timeout:
            # ConnectTimeout and friends: no reply at all.
            el = time.time() - t
            log(f"  TIMEOUT attempt {attempt+1} ({el:.0f}s): ...{url[-72:]}")
            last = HttpResult(None, None, "timeout", el)
            if _is_main_host(host) and _note_no_reply():
                _stop_asking()
        except requests.exceptions.SSLError as e:
            # A TLS handshake failure will not heal in 8 seconds — it means this host
            # (or whatever it redirects to) is misconfigured or decommissioned. Give up
            # on it IMMEDIATELY so the caller falls through to the next host, instead of
            # spending 8+16+24+32 s per URL discovering the same thing five times.
            # Observed: sdmx.istat.it 302s to avvisi.istat.it, which fails the handshake.
            el = time.time() - t
            _DEAD_HOSTS.add(host)       # sticky: never pay this handshake again this run
            log(f"  SSL FAIL, host {host} RETIRED for this run "
                f"({type(e).__name__}): ...{url[-72:]}")
            if _all_hosts_retired():
                raise _AllHostsRetired(f"every ISTAT host of this run is retired, the last by a TLS failure")
            return HttpResult(None, None, "conn", el)
        except _REPLIED_ERRORS as e:
            # EVERY ONE OF THESE HAPPENS AFTER THE SERVER ANSWERED, so none of them is
            # evidence of a block. TooManyRedirects is the one that mattered: sdmx.istat.it
            # self-redirects 302, which is a host TALKING to us, and the 0827 log carries
            # 2,443 of them. The first version routed all of these into the no-reply counter
            # and would have declared a rate-limit ban on a redirect loop. (With
            # allow_redirects=False since 2026-11-25 a redirect is a 3xx reply, handled above.)
            el = time.time() - t
            log(f"  REPLIED-BUT-FAILED attempt {attempt+1} ({type(e).__name__}): ...{url[-72:]}")
            _note_reply(host)
            last = HttpResult(None, None, "conn", el)
        except Exception as e:
            el = time.time() - t
            log(f"  ERR attempt {attempt+1} ({type(e).__name__}): ...{url[-72:]}")
            last = HttpResult(None, None, "conn", el)
            if _is_main_host(host) and not _own_line_is_down(e) and _note_no_reply():
                _stop_asking()
        time.sleep(8 * (attempt + 1))
    return last


# ──────────────────────────────── Dataflow catalog ─────────────────────────

def _parse_flow_ids(raw: bytes) -> list[dict]:
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        log(f"  catalog XML parse error: {e}")
        return []
    out = []
    for f in root.findall(".//str:Dataflow", NS):
        fid = f.get("id", "")
        if not fid:
            continue
        nm = f.find("com:Name", NS)
        out.append({
            "id":      fid,
            "agency":  f.get("agencyID", AGENCY),
            "version": f.get("version", "1.0"),
            "name":    nm.text if nm is not None else fid,
        })
    return out


def get_dataflows() -> list[dict]:
    """Union the catalogs from BOTH hosts, dedupe by flow id.

    esploradati exposes ~4,874 granular DF_* flows; sdmx.istat.it ~509 classical
    flows. We need the union so no incomplete flow is missed just because one
    host is down. detail=allstubs keeps the catalog light enough to survive the
    flaky host.
    """
    seen: dict[str, dict] = {}
    for label, base in HOSTS:
        got = None
        for url in (f"{base}dataflow/{AGENCY}?detail=allstubs",
                    f"{base}dataflow/{AGENCY}",
                    f"{base}dataflow/all?detail=allstubs"):
            res = http_get(url, STR_ACCEPT)
            if res.ok and res.content:
                got = _parse_flow_ids(res.content)
                if got:
                    break
        if got:
            new = 0
            for f in got:
                if f["id"] not in seen:
                    seen[f["id"]] = f
                    new += 1
            log(f"  catalog[{label}]: {len(got)} flows ({new} new) | total {len(seen)}")
        else:
            log(f"  catalog[{label}]: UNAVAILABLE (host down/erroring)")
    return list(seen.values())


# ──────────────────────────────── DSD / dimensions ─────────────────────────

# Per-run memo so we never re-fetch a structure we already resolved (or already
# failed to resolve). Negative caching matters: when a flow's DSD 500s, the
# per-year dimension-slice fallback would otherwise re-hammer the same dead URL
# for every single year.
_DIMS_CACHE: dict[str, list | None] = {}
_CL_CACHE:   dict[tuple, list]      = {}


def get_dimensions(flow: dict) -> list[dict] | None:
    """Return ordered dimensions [{id, position, codelist, agency}] for a flow,
    excluding TIME_PERIOD, by reading its DSD from whichever host answers.
    Used only when we need to slice by a dimension (key-path). None if no host
    can serve the structure. Memoized (incl. negative results) for the run."""
    fid = flow["id"]
    if fid in _DIMS_CACHE:
        return _DIMS_CACHE[fid]
    for label, base in HOSTS:
        url = (f"{base}dataflow/{AGENCY}/{fid}"
               f"?references=datastructure&detail=full")
        res = http_get(url, STR_ACCEPT)
        if not (res.ok and res.content):
            continue
        try:
            root = ET.fromstring(res.content)
        except ET.ParseError:
            continue
        dims = []
        for d in root.findall(".//str:DimensionList/str:Dimension", NS):
            did = d.get("id")
            pos = d.get("position")
            if not did or did == "TIME_PERIOD":
                continue
            enr = d.find(".//str:Enumeration/str:Ref", NS)
            dims.append({
                "id":       did,
                "position": int(pos) if pos and pos.isdigit() else len(dims) + 1,
                "codelist": enr.get("id") if enr is not None else None,
                "cl_agency": enr.get("agencyID") if enr is not None else AGENCY,
            })
        if dims:
            dims.sort(key=lambda x: x["position"])
            log(f"    DSD[{label}] {fid}: {len(dims)} dims "
                f"({', '.join(d['id'] for d in dims)})")
            _DIMS_CACHE[fid] = dims
            return dims
    _DIMS_CACHE[fid] = None
    return None


def get_codelist(cl_id: str, cl_agency: str) -> list[str]:
    """Return the code ids of a codelist (for dimension slicing). [] if no host
    serves it. Memoized for the run."""
    if not cl_id:
        return []
    ck = (cl_agency, cl_id)
    if ck in _CL_CACHE:
        return _CL_CACHE[ck]
    for label, base in HOSTS:
        res = http_get(f"{base}codelist/{cl_agency}/{cl_id}", STR_ACCEPT)
        if not (res.ok and res.content):
            continue
        try:
            root = ET.fromstring(res.content)
        except ET.ParseError:
            continue
        codes = [c.get("id") for c in root.findall(".//str:Code", NS)
                 if c.get("id")]
        if codes:
            _CL_CACHE[ck] = codes
            return codes
    _CL_CACHE[ck] = []
    return []


# ──────────────────────────────── data fetch + parse ───────────────────────

def _parse_data(content: bytes) -> tuple[list, list, list]:
    """Dispatch to the house CSV/XML parsers based on the response body."""
    if not content:
        return [], [], []
    head = content[:100].lstrip()
    if head.startswith(b"<"):
        return parse_sdmx_xml(content)
    return parse_sdmx_csv(content)


def build_data_url(base: str, flow_id: str, key_path: str,
                   start: str | None, end: str | None) -> str:
    # SDMX 2.1 REST: data/{agency},{flow}/{key}?startPeriod=..&endPeriod=..
    key = key_path or ""
    url = f"{base}data/{AGENCY},{flow_id}/{key}"
    params = []
    if start:
        params.append(f"startPeriod={start}")
    if end:
        params.append(f"endPeriod={end}")
    if params:
        url += "?" + "&".join(params)
    return url


def fetch_slice(flow_id: str, key_path: str = "",
                start: str | None = None, end: str | None = None,
                max_size: int = MAX_SIZE
                ) -> tuple[list, list, list, str, str]:
    """Try every host for one slice. Returns
    (keys, dates, values, status, host_label).

    status: ok | empty | toobig | http500 | timeout | conn | norecords | http<code>
    norecords: a 404 that says there is nothing in this window (the updater's fetcher reads it the same way);
    a 404 "could not find" (no such flow) stays http404.
    A 500/timeout/conn/toobig is a signal to the caller to subdivide further;
    'empty' means the slice genuinely has no observations.
    """
    worst = "conn"
    worst_host = ""
    for label, base in HOSTS:
        url = build_data_url(base, flow_id, key_path, start, end)
        res = http_get(url, CSV_ACCEPT, max(TIMEOUT, 60))
        if res.ok and res.content is not None:
            if len(res.content) > max_size:
                log(f"    {flow_id} [{label}] {key_path or 'ALL'} "
                    f"{start or ''}-{end or ''}: {len(res.content)/1e6:.0f} MB "
                    f"> {max_size/1e6:.0f} MB ceiling -> subdivide")
                worst, worst_host = "toobig", label
                continue
            k, d, v = _parse_data(res.content)
            if not v:
                # CSV had no rows -> try XML in case host served an odd body
                res2 = http_get(url, XML_ACCEPT, max(TIMEOUT, 60))
                if res2.ok and res2.content:
                    k, d, v = _parse_data(res2.content)
            if v:
                return k, d, v, "ok", label
            # genuine empty slice from a 200 response
            return [], [], [], "empty", label
        # not ok: classify for the caller
        if res.is_500:
            worst, worst_host = "http500", label
        elif res.kind == "timeout" and worst not in ("http500",):
            worst, worst_host = "timeout", label
        elif res.kind == "http" and worst not in ("http500", "timeout"):
            body = (res.content or b"").lower()
            none_there = res.status == 404 and b"norecords" in body.replace(b" ", b"")
            worst, worst_host = "norecords" if none_there else f"http{res.status}", label
        elif worst == "conn":
            worst_host = label
    return [], [], [], worst, worst_host


# ──────────────────────────────── slicing strategy ─────────────────────────

def _accumulate(store: dict, keys, dates, vals):
    """De-dupe obs by (series_key, obs_date) into store. Last write wins
    (revisions); identical chunks are idempotent -> safe to overlap slices."""
    for k, d, v in zip(keys, dates, vals):
        store[(k, d)] = v


def _retryable(status: str) -> bool:
    """True if the status means 'response too heavy' (subdivide), vs a hard
    'no data' (4xx empty)."""
    return status in ("toobig", "http500", "timeout", "conn") or (
        status.startswith("http") and status[4:].isdigit() and int(status[4:]) >= 500
    )


def pull_flow(flow: dict, max_size: int = MAX_SIZE
              ) -> tuple[dict, str, str]:
    """Retrieve a complete flow, escalating full -> decade -> year -> dimension.

    Returns (obs_store, method, detail) where obs_store maps (key,date)->value
    (possibly empty) and method is full|decade|year|dim|none. detail carries the
    failure reason when method == 'none'.
    """
    fid = flow["id"]
    _GAPS.clear()

    # 1) Plain full pull -------------------------------------------------------
    k, d, v, status, host = fetch_slice(fid, max_size=max_size)
    if status == "ok":
        store: dict = {}
        _accumulate(store, k, d, v)
        return store, "full", host
    if status == "empty":
        return {}, "full", host           # legitimately empty flow
    if not _retryable(status):
        return {}, "none", f"full pull {status} on all hosts"
    log(f"    {fid}: full pull -> {status}; time-slicing by decade")

    # 2) Decade slicing --------------------------------------------------------
    store = {}
    failed_decades: list[tuple] = []
    any_ok = False
    any_toobig = False        # did any window fail purely on SIZE (narrowing helps)?
    decade_hard_fail = None
    last_decade_status = status
    for s, e in DECADES:
        kk, dd, vv, st, hh = fetch_slice(fid, start=s, end=e, max_size=max_size)
        label = f"{s or 'pre'}-{e}"
        if st == "ok":
            _accumulate(store, kk, dd, vv)
            any_ok = True
            log(f"      decade {label}: +{len(vv):,} obs (store {len(store):,})")
        elif st == "empty":
            pass
        elif _retryable(st):
            last_decade_status = st
            if st == "toobig":
                any_toobig = True
            log(f"      decade {label}: {st} -> per-year fallback")
            failed_decades.append((s, e, st))
        else:
            log(f"      decade {label}: {st} (skip)")
            _gap(label, st)
        time.sleep(RATE)

    # Short-circuit: every decade failed with a HARD server error (never a size
    # error, never a success) AND the DSD can't be fetched on any host. Narrowing
    # the period or splitting by dimension both require the server to serve SOME
    # request for this flow; it won't. Don't grind 60+ futile per-year calls.
    if (failed_decades and not any_ok and not any_toobig
            and get_dimensions(flow) is None):
        return store, "none", (
            f"every time window {last_decade_status} on all hosts and DSD "
            f"unavailable -> host cannot serve this flow (no slice possible)")

    # 3) Per-year fallback for decades that still choked. Narrow ranges
    #    sometimes succeed where a whole decade 500s, so this is worth trying
    #    even for non-size errors -- but we stop a decade early once it's clear
    #    every year returns the same hard error and no dimension split is possible.
    for s, e, why in failed_decades:
        if s is None:
            # open-ended pre-1960 chunk that 500s -> can't year-slice unboundedly
            decade_hard_fail = "pre-1960 chunk unretrievable"
            _gap(f"pre-{e}", why)
            continue
        y0, y1 = int(s), int(e)
        decade_year_ok = False
        decade_year_fail = 0
        for y in range(y0, y1 + 1):
            ys = str(y)
            kk, dd, vv, st, hh = fetch_slice(fid, start=ys, end=ys,
                                             max_size=max_size)
            if st == "ok":
                _accumulate(store, kk, dd, vv)
                any_ok = True
                decade_year_ok = True
                log(f"        year {ys}: +{len(vv):,} obs (store {len(store):,})")
            elif st == "empty":
                decade_year_ok = True
            elif st == "toobig":
                # 4) Dimension slicing for this genuinely-too-big year --------
                if _dimension_slice(flow, store, start=ys, end=ys,
                                    max_size=max_size):
                    any_ok = True
                    decade_year_ok = True
                else:
                    decade_hard_fail = f"year {ys} toobig, dimension slice failed"
                    _gap(ys, "too big, and no part of it came")
            elif _retryable(st):
                decade_year_fail += 1
                decade_hard_fail = f"year {ys} {st}"
                _gap(ys, st)
                # If the first few years of this decade all hard-fail the same
                # way and no DSD exists, the rest will too -- bail this decade.
                if (decade_year_fail >= 3 and not decade_year_ok
                        and get_dimensions(flow) is None):
                    log(f"        decade {s}-{e}: first {decade_year_fail} years "
                        f"all {st}, DSD unavailable -> abandoning decade")
                    if y < y1:
                        _gap(f"{y + 1}-{y1}", "not asked")
                    break
            else:
                _gap(ys, st)
            time.sleep(RATE)

    if any_ok and store:
        method = "year" if failed_decades else "decade"
        return store, method, ""

    # If decade slicing produced nothing AND nothing was retryable-but-empty,
    # try a whole-flow dimension slice before giving up (covers flows that 500
    # on every time window but succeed when split by territory/category).
    log(f"    {fid}: time slicing yielded nothing; trying dimension slice")
    store = {}
    _GAPS.clear()                 # the split by dimension asks for all periods
    if _dimension_slice(flow, store, max_size=max_size) and store:
        return store, "dim", ""

    reason = decade_hard_fail or f"all slices failed (last full status {status})"
    return store, "none", reason


def _dimension_slice(flow: dict, store: dict,
                     start: str | None = None, end: str | None = None,
                     max_size: int = MAX_SIZE) -> bool:
    """Split the key-path on the BEST dimension (most codes among the small
    enumerated ones) and pull one request per code, optionally within a time
    window. Recurses one extra level if a single code is still too big.
    Returns True if any observations were added."""
    dims = get_dimensions(flow)
    if not dims:
        log(f"      dimension slice: no DSD available on any host -> cannot slice")
        return False

    # Resolve codelists; pick the dimension whose codelist is enumerable and
    # has the most codes (best split granularity) but isn't absurdly large.
    candidates = []
    for dim in dims:
        codes = get_codelist(dim["codelist"], dim.get("cl_agency", AGENCY))
        if 1 < len(codes) <= 4000:
            candidates.append((dim, codes))
    if not candidates:
        log(f"      dimension slice: no usable enumerated dimension")
        return False
    candidates.sort(key=lambda x: len(x[1]), reverse=True)
    split_dim, split_codes = candidates[0]
    pos = dims.index(split_dim)        # 0-based position among non-time dims
    ndim = len(dims)
    log(f"      dimension slice on {split_dim['id']} "
        f"({len(split_codes)} codes, pos {pos+1}/{ndim})")

    added = False
    fid = flow["id"]
    for ci, code in enumerate(split_codes, 1):
        # Build a full-width key: empty everywhere except the split position.
        parts = [""] * ndim
        parts[pos] = code
        key_path = ".".join(parts)
        kk, dd, vv, st, hh = fetch_slice(fid, key_path=key_path,
                                         start=start, end=end, max_size=max_size)
        if st == "ok":
            _accumulate(store, kk, dd, vv)
            added = True
            if ci % 25 == 0 or len(vv):
                log(f"        {split_dim['id']}={code} [{ci}/{len(split_codes)}]"
                    f": +{len(vv):,} (store {len(store):,})")
        elif st == "empty":
            pass
        elif _retryable(st) and ndim > 1:
            # One code still too big: split again on the next-best dimension,
            # keeping this code fixed. (Handled by a focused 2nd-dim sweep.)
            if _dimension_slice_second(flow, store, dims, pos, code,
                                       start=start, end=end, max_size=max_size):
                added = True
            else:
                _gap(f"{start or 'all periods'} {split_dim['id']}={code}", st)
        else:
            _gap(f"{start or 'all periods'} {split_dim['id']}={code}", st)
        time.sleep(RATE)
    return added


def _dimension_slice_second(flow: dict, store: dict, dims: list,
                            fixed_pos: int, fixed_code: str,
                            start: str | None, end: str | None,
                            max_size: int) -> bool:
    """Second-level split: fix one dimension, split on the next-best one."""
    fid = flow["id"]
    ndim = len(dims)
    # choose the largest OTHER enumerated dimension
    best = None
    for i, dim in enumerate(dims):
        if i == fixed_pos:
            continue
        codes = get_codelist(dim["codelist"], dim.get("cl_agency", AGENCY))
        if 1 < len(codes) <= 4000 and (best is None or len(codes) > len(best[2])):
            best = (i, dim, codes)
    if best is None:
        return False
    i2, dim2, codes2 = best
    added = False
    for code2 in codes2:
        parts = [""] * ndim
        parts[fixed_pos] = fixed_code
        parts[i2] = code2
        kk, dd, vv, st, hh = fetch_slice(fid, key_path=".".join(parts),
                                         start=start, end=end, max_size=max_size)
        if st == "ok":
            _accumulate(store, kk, dd, vv)
            added = True
        elif st != "empty":
            _gap(f"{start or 'all periods'} {fixed_code} {dim2['id']}={code2}", st)
        time.sleep(RATE)
    return added


# ──────────────────────────────── parquet write ────────────────────────────

def write_flow(flow_id: str, store: dict) -> int:
    """Write the de-duped obs store to one zstd parquet. Returns row count.

    To a temporary file beside it, read back, then os.replace: a run that is cut here leaves no file under the final
    name. The next start would take one for a finished flow and mark it done."""
    if not store:
        return 0
    crawl_out.still("istat")                       # before the record too: it is a mark and belongs to the right folder
    # Deterministic order: by (series_key, obs_date)
    items = sorted(store.items(), key=lambda kv: (kv[0][0], kv[0][1]))
    keys  = [k for (k, _), _ in items]
    dates = [d for (_, d), _ in items]
    vals  = [v for _, v in items]
    out_path = os.path.join(OUT_DIR, f"{flow_id}.parquet")
    tbl = pa.table({
        "series_key": pa.array(keys,  pa.string()),
        "obs_date":   pa.array(dates, pa.date32()),
        "value":      pa.array(vals,  pa.float64()),
    })
    tmp = f"{out_path}.{os.getpid()}{TMP_SUFFIX}"
    try:
        pq.write_table(tbl, tmp, compression="zstd")
        n = pq.read_metadata(tmp).num_rows
        if n != tbl.num_rows:
            raise RuntimeError(f"{flow_id}: {n:,} rows read back of {tbl.num_rows:,} written")
        # The record goes first. A run cut between the two lines leaves a record without a file: the flow is taken
        # again. For a file that is replaced (--only), the smaller number holds until the new file is there. An old
        # file without a record gets none here: the new number would make the good old file look broken.
        rows_path = os.path.join(OUT_DIR, ROWS_FILE)
        rows = _load_json(rows_path, {})
        had = rows.get(flow_id)
        if had is not None or not os.path.exists(out_path):
            _save_json(rows_path, {**rows, flow_id: n if had is None else min(n, had)})
        crawl_out.still("istat")
        atomic_replace(tmp, out_path)              # retried while a reader has the old file open (Windows)
        _save_json(rows_path, {**rows, flow_id: n})
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    return n


def use_folder(out: str) -> None:
    """Set where this process writes and keeps its marks, and the other folder, that it only reads."""
    global OUT_DIR, DONE_PATH, UNREC_PATH, OTHER_DIR
    OUT_DIR, DONE_PATH, UNREC_PATH = out, os.path.join(out, "_sliced_done.json"), os.path.join(out, "_sliced_unrecoverable.json")
    both = [crawl_out.store_dir("istat"), crawl_out.waiting_dir("istat")]
    OTHER_DIR = next(d for d in both if d != out)


def file_state(flow_id: str, rows: dict) -> str:
    """The best state of the flow's file in the two folders. A whole file in OUT_DIR is the answer, whatever the store has:
    the updater keeps the store's file current with rows of its own. Without one there, the store's file must hold at least
    the rows of the record. Fewer means that an older file has taken the name, and the record of the newer one must not
    keep the crawler away from the flow."""
    got = [_one_state(OUT_DIR, flow_id, rows)]
    if OTHER_DIR and got[0] != "whole":
        got.append(_one_state(OTHER_DIR, flow_id, rows))
    return next(s for s in ("whole", "broken", "missing") if s in got)


def _one_state(folder: str, flow_id: str, rows: dict) -> str:
    """'missing', 'whole' or 'broken' for the flow's parquet in one folder.

    broken: the footer cannot be read, or the file holds fewer rows than this crawler wrote (more is normal: the updater
    adds the new periods). A file from before the record exists is judged by its footer alone. An error of the system (in use,
    no permission, no memory) is no proof of a broken file, so it reads as whole and the file stays."""
    path = os.path.join(folder, f"{flow_id}.parquet")
    try:
        n = pq.read_metadata(path).num_rows
    except FileNotFoundError:
        return "missing"
    except (pa.ArrowException, OSError) as e:
        if isinstance(e, MemoryError) or (isinstance(e, OSError) and e.errno is not None):
            log(f"  WARN {flow_id}: its file could not be opened ({type(e).__name__}); it is left alone")
            return "whole"
        log(f"  BROKEN FILE {flow_id}: its footer cannot be read ({type(e).__name__}); the flow is taken again")
        return "broken"
    if n < rows.get(flow_id, 0):
        log(f"  BROKEN FILE {flow_id}: {n:,} rows, but {rows[flow_id]:,} were written; the flow is taken again")
        return "broken"
    return "whole"


def sweep_temporary_files() -> int:
    """Remove what a cut run of this crawler left. A young file can belong to a second run (--only) and stays."""
    n = 0
    for name in os.listdir(OUT_DIR):
        path = os.path.join(OUT_DIR, name)
        try:
            if name.endswith(TMP_SUFFIX) and time.time() - os.path.getmtime(path) > TMP_OLD_S:
                os.remove(path)
                n += 1
                log(f"  removed {name}, left by a run that was cut")
        except OSError as e:
            log(f"  WARN could not remove {name}: {type(e).__name__}")
    return n


# ──────────────────────────────── checkpoint I/O ───────────────────────────

def _load_json(path: str, default):
    """The checkpoint file, or `default` when there is none. A file that is there and cannot be read, or holds another
    type than `default`, STOPS the run (exit 1) and stays as it is: _save_json would replace it, and the marks with it."""
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as fh:
            got = json.load(fh)
        if not isinstance(got, type(default)):
            raise ValueError(f"a {type(got).__name__}, not a {type(default).__name__}")
        return got
    except Exception as e:                       # noqa: BLE001
        log(f"FATAL: {path} cannot be read ({type(e).__name__}) - no request is sent and the file stays as it is "
            f"until a person repairs it (without the file its marks are lost)")
        raise SystemExit(1) from e


def _save_json(path: str, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, default=str)
    os.replace(tmp, path)


def is_incomplete(flow_id: str, done: set, rows: dict, gaps: dict, empty: "dict | None" = None) -> bool:
    """A flow is incomplete if it has no parquet and no done mark, or if its parquet is broken: a done mark does not
    count then, because an earlier start could give it to a broken file. (A flow with a done mark and no file is one that
    ISTAT answered with no observations.) A whole file with gaps is asked again when its wait is over."""
    state = file_state(flow_id, rows)
    if state == "whole":
        return flow_id in gaps and gap_due(gaps[flow_id])
    if flow_id in done and flow_id in (empty or {}):
        return False                             # it was asked again after the loss, and ISTAT has nothing now
    # A record of rows says that there WAS a file: with it, "no file" is a loss and not an empty flow.
    return state == "broken" or flow_id not in done or flow_id in rows


def gap_due(entry: dict) -> bool:
    try:
        wait = dt.timedelta(days=min(GAP_WAIT_D * int(entry["tries"]), 28))
        return dt.datetime.fromisoformat(entry["last"]) + wait <= dt.datetime.fromtimestamp(time.time())
    except (KeyError, TypeError, ValueError):
        return True


def note_gaps(flow_id: str, gaps: dict, windows: "list | None") -> None:
    """Keep the gaps of a flow. windows None: this try gave no store at all, only the try is counted."""
    old = gaps.get(flow_id) or {}
    if windows is None and not old:
        return
    crawl_out.still("istat")
    now = dt.datetime.fromtimestamp(time.time()).isoformat(timespec="seconds")
    gaps[flow_id] = {"windows": old.get("windows", []) if windows is None else windows, "first": old.get("first", now),
                     "last": now, "tries": int(old.get("tries", 0)) + 1}
    _save_json(os.path.join(OUT_DIR, GAPS_FILE), gaps)


def add_stored_rows(flow_id: str, store: dict, rows: dict) -> int:
    """A pull with gaps must not take rows away: add those that only an older file has. Returns how many. With a file in
    both folders the younger one goes first: its value stays where both have one."""
    whole = [os.path.join(d, f"{flow_id}.parquet") for d, r in ((OUT_DIR, rows), (OTHER_DIR, {}))
             if d and _one_state(d, flow_id, r) == "whole"]
    before = len(store)
    for path in sorted(whole, key=lambda p: -os.path.getmtime(p)):
        with pq.ParquetFile(path) as batches:
            for b in batches.iter_batches(columns=["series_key", "obs_date", "value"]):
                for k, d, v in zip(*(c.to_pylist() for c in b.columns)):
                    store.setdefault((k, d), v)
    return len(store) - before


# ──────────────────────────────── main ─────────────────────────────────────

_RESIDENT = False                      # a full run waits out a closed time; --only and --list say it and stop


def _look(host: str, port: int = 443, timeout: float = 6.0) -> str:
    """ONE TCP connect: 'open', 'closed', 'own line' (our side has the fault) or 'no send'.

    PACED (DESIGN Q2): ISTAT does not say a bare connect is free, so the connect takes a token of the shared
    budget first, like every request."""
    try:
        tok = _take_token(host, "tcp", "tcp")
    except _NoToken as e:
        log(f"  NO SEND ({e}): no TCP probe of {host}")
        return "no send"
    t = time.time()
    _pacer.started(tok, clock=time)
    try:
        socket.create_connection((host, port), timeout=timeout).close()
    except OSError as e:
        _pacer.outcome(tok, f"tcp-{type(e).__name__}", time.time() - t)
        return "own line" if _own_line_is_down(e) else "closed"
    _pacer.outcome(tok, "tcp-open", time.time() - t)
    return "open"


def _wait_a_little(why: str) -> None:
    log(f"  {_state.wait_line(time.time() + NOT_SERVING_WAIT_S)}: {why}")
    time.sleep(NOT_SERVING_WAIT_S)


def _probe(label: str, base: str, host: str, path: str, timeout: float) -> str:
    """ONE small request: 'serves', 'useless' (a 3xx that is not followed), 'silent' or 'no send'. A 3xx follows the one
    rule of every ISTAT request (V5): a same-host redirect to another path is followed once with its own token."""
    try:
        r, _el, dead = _paced_get(base + path, {**UA, "Accept": STR_ACCEPT}, timeout, "preflight")
    except _NoToken as e:
        print(f"  preflight: {label} ({host}) NO SEND ({e}) - skipping", flush=True)
        return "no send"
    except requests.RequestException as e:
        print(f"  preflight: {label} ({host}) probe failed ({type(e).__name__})", flush=True)
        return "silent"
    if dead is not None:
        loc = ((getattr(r, "headers", None) or {}).get("Location") or "").rstrip("/")
        print(f"  preflight: {label} ({host}) answers {r.status_code} -> {loc or '(no Location)'} ({dead}) - not "
              f"serving SDMX, skipping", flush=True)
        return "useless"
    return "serves"


def _main_host_serves(label: str, base: str, host: str) -> bool:
    """esploradati: look (one connect), then ONE small request, then the lists. In 11 of the 20 open times of
    2026-11-25 to 2026-12-24 it took connections 0.4 to 2.6 h before it answered a request, so a silent host is asked
    again after NOT_SERVING_WAIT_S. A full run stays here until the host serves; --only and --list return."""
    while True:
        if _state.closed_until(clock=time) is not None:
            if not _RESIDENT:
                print(f"  preflight: {label} ({host}) is closed; next look at "
                      f"{_state.iso(_state.closed_until(clock=time))}. Nothing sent", flush=True)
                return False
            _wait_while_closed()
            _pacer.yield_to_turn(log, clock=time)      # the wait can have taken hours
        seen = _look(host)
        if seen == "no send":
            return False
        if seen == "closed":
            until = _state.closed("crawler", clock=time)
            print(f"  preflight: {label} ({host}) UNREACHABLE at TCP:443; next look at {_state.iso(until)}", flush=True)
            if not _RESIDENT:
                return False
            continue
        if seen == "open":
            _state.contact(clock=time)
            got = _probe(label, base, host, SMALL_PATH, PROBE_TIMEOUT)
            if got != "silent":
                return got == "serves"
            why = f"{host} takes a connection but does not answer a small request"
        else:
            why = f"{host} cannot be asked: the fault is on our side of the line (name or network)"
        if not _RESIDENT:
            return False
        _wait_a_little(why)


def _second_host_serves(label: str, base: str, host: str) -> bool:
    """sdmx.istat.it has answered only 302 to its own root since 2026-08-07. It is asked once a week until it serves."""
    if not _state.sdmx_due(clock=time):
        print(f"  preflight: {label} ({host}) gave nothing when it was asked last; not asked again within "
              f"{_state.SDMX_EVERY_S / 86400:.0f} days", flush=True)
        return False
    seen = _look(host)
    if seen in ("no send", "own line"):
        return False
    ok = seen == "open" and _probe(label, base, host, f"dataflow/{AGENCY}", 15) == "serves"
    if seen == "closed":
        print(f"  preflight: {label} ({host}) UNREACHABLE at TCP:443 - skipping", flush=True)
    _state.sdmx_seen(ok, clock=time)
    return ok


def _preflight() -> bool:
    """Which hosts serve now? True = at least one, and HOSTS holds only those (R62: a line that says "skipping" must
    have state behind it; without it one log had 2,443 requests to a host that was known to be useless).

    It first YIELDS to a live istat updater turn (the updater has priority), and each connect and request takes a
    token of the shared budget."""
    global HOSTS
    _pacer.yield_to_turn(log, clock=time)
    alive = []
    for label, base in HOSTS:
        host = urlsplit(base).hostname
        serves = _main_host_serves if _is_main_host(host) else _second_host_serves
        if serves(label, base, host):
            alive.append(label)
    if not alive:
        print("  preflight: NO ISTAT HOST SERVES - exiting (nothing to crawl, nothing lost)", flush=True)
        return False
    dropped = [lbl for lbl, _b in HOSTS if lbl not in alive]
    HOSTS = [(lbl, b) for lbl, b in HOSTS if lbl in alive]
    print(f"  preflight: serving host(s): {', '.join(alive)}"
          + (f"; DROPPED for this run: {', '.join(dropped)}" if dropped else ""), flush=True)
    return True


# ──────────────────────────────── the order ────────────────────────────────
# WHY (2026-12-24). Each run went down the catalogue from the top, and 18 of 20 open times ended at the 9th to 18th flow
# of 2,598: the same few large flows every time, and one file written since 2026-12-01. So the number of tries is on disk,
# a flow that was tried goes behind all that were tried less, and among equals the small ones go first.

def family(flow_id: str) -> str:
    """164_279_DF_DCIS_X_2 -> 164_279: the parts of one ISTAT dataset. They are alike in size and in faults."""
    m = re.match(r"\d+_\d+", flow_id)
    return m.group(0) if m else flow_id


def held_sizes() -> dict:
    """{family: the median size of its files that we hold}, and "" for all files."""
    got: dict = {}
    for d in (OUT_DIR, OTHER_DIR):
        for e in os.scandir(d) if d and os.path.isdir(d) else ():
            if e.name.endswith(".parquet"):
                for k in (family(e.name[:-8]), ""):
                    got.setdefault(k, []).append(e.stat().st_size)
    return {k: statistics.median(v) for k, v in got.items()}


def tries_of(flow_id: str, tries: dict, gaps: dict) -> int:
    e = tries.get(flow_id)
    n = e.get("n") if isinstance(e, dict) else 0
    return max(n if isinstance(n, int) else 0, 1 if flow_id in gaps else 0)


def pick_next(flows: list, tries: dict, gaps: dict, sizes: dict) -> int:
    """The index of the flow to ask now: fewest tries, then the family with the fewest flows that failed, then the
    family with the smallest files (not known = the middle), then the catalogue's order."""
    bad: dict = {}
    for f in tries:
        bad[family(f)] = bad.get(family(f), 0) + 1
    middle = sizes.get("", 0)

    def key(i):
        fid = flows[i]["id"]
        fam = family(fid)
        return tries_of(fid, tries, gaps), bad.get(fam, 0), sizes.get(fam, middle), i
    return min(range(len(flows)), key=key)


def main():
    """The run, with V5(c)'s stop: when every host of the run is retired mid-run (a 3xx that is not followed, a
    TLS failure), the crawler exits 3 - the code preflight uses for "upstream down, not a crawler fault" - and
    writes NO verdict for the flow in progress. The guard relaunches it, and the next preflight re-probes."""
    try:
        _main()
    except _AllHostsRetired as e:
        log(f"  EVERY ISTAT HOST RETIRED ({e}) - stopping this run, exit 3 as preflight does; no verdict written "
            f"for the flow in progress (re-probe on the next guard tick; nothing lost)")
        raise SystemExit(3)


def _parse_args(args):
    """-> (only_ids, list_only, max_size), or None for --help. Raises SystemExit(2) on an argument it does not know
    or a bad value. ALL BEFORE ANY REQUEST (review B phase 1, C4): the preflight used to run before the arguments
    were parsed, so every call but a leading --help - a mistyped flag included - sent the preflight's connects
    and GETs."""
    only_ids: set = set()
    list_only = False
    max_size = MAX_SIZE
    i = 0
    while i < len(args):
        a = args[i]
        if a in ("-h", "--help"):
            return None
        if a == "--list":
            list_only = True
        elif a == "--only" or a.startswith("--only="):
            val = a.split("=", 1)[1] if "=" in a else (args[i + 1] if i + 1 < len(args) else "")
            if "=" not in a:
                i += 1
            only_ids = set(filter(None, (x.strip() for x in val.split(","))))
            if not only_ids:
                print("ingest_istat_sliced: --only needs a comma-separated list of flow ids; nothing sent",
                      flush=True)
                raise SystemExit(2)
        elif a == "--max-size-mb" or a.startswith("--max-size-mb="):
            val = a.split("=", 1)[1] if "=" in a else (args[i + 1] if i + 1 < len(args) else "")
            if "=" not in a:
                i += 1
            try:
                max_size = int(float(val) * 1024 * 1024)
            except ValueError:
                print(f"ingest_istat_sliced: --max-size-mb {val!r} is not a number; nothing sent", flush=True)
                raise SystemExit(2)
        else:
            print(f"ingest_istat_sliced: unknown argument {a!r} (see --help); nothing sent", flush=True)
            raise SystemExit(2)
        i += 1
    return only_ids, list_only, max_size


def _main():
    global HOSTS, _RESIDENT
    args = sys.argv[1:]
    parsed = _parse_args(args)                 # BEFORE any request: a bad argument or --help sends nothing
    if parsed is None:
        print(__doc__); return
    only_ids, list_only, max_size = parsed
    # V9 receipt (review B condition 1): every launch that can send prints the pacer's state line once, before any
    # request, as the fetcher's update() does. A guard_istat_sliced_*.log that carries it was written by new code.
    print(_pacer.describe(), flush=True)

    for path, empty in ((DONE_PATH, []), (UNREC_PATH, {})):
        _load_json(path, empty)      # a damaged checkpoint stops here, before the first request; the lists are read below

    _RESIDENT = not (only_ids or list_only)
    every = list(HOSTS)
    while True:
        if not _preflight():
            raise SystemExit(3)          # distinct code: upstream down, not a crawler fault
        try:
            if _work(only_ids, list_only, max_size):
                return
            _wait_a_little("ISTAT gave no list of its dataflows")
        except _HostClosed as e:
            log(f"  THE HOST IS CLOSED ({e}). No verdict for the flow in work. What was settled is saved")
            if not _RESIDENT:
                raise SystemExit(3)
        except _NotServing:
            _wait_a_little("the server answers nothing now")
        # A new open time: every host may be asked again, and "no structure" is not remembered from the last one.
        HOSTS = list(every)
        _DEAD_HOSTS.clear()


def _work(only_ids: set, list_only: bool, max_size: int) -> bool:
    """One open time. False = no list came and it is worth waiting; _HostClosed when the host closes."""
    global _FLOW_DEADLINE, _BUDGET_HIT, _REQ_TIMEOUT
    os.makedirs(OUT_DIR, exist_ok=True)
    tries_path = os.path.join(OUT_DIR, TRIES_FILE)
    done  = set(_load_json(DONE_PATH, []))
    unrec = _load_json(UNREC_PATH, {})
    rows  = _load_json(os.path.join(OUT_DIR, ROWS_FILE), {})
    gaps  = _load_json(os.path.join(OUT_DIR, GAPS_FILE), {})
    empty = _load_json(os.path.join(OUT_DIR, EMPTY_FILE), {})
    tries = _load_json(tries_path, {})
    if not isinstance(tries, dict):
        tries = {}

    log("ISTAT sliced completion pass")
    log(f"Output: {OUT_DIR}")
    log(f"Size ceiling per response: {max_size/1e6:.0f} MB | rate {RATE}s "
        f"| timeout {TIMEOUT}s | retries {RETRIES}")

    # ── Determine the working set ────────────────────────────────────────────
    if only_ids:
        # Explicit flows: fetch their catalog metadata if possible, else
        # synthesize a minimal record. In --only mode we INTENTIONALLY ignore
        # the done-checkpoint and existing-parquet skip so the slicing logic can
        # be exercised/verified on demand.
        catalog = {f["id"]: f for f in get_dataflows()}
        flows = []
        for fid in sorted(only_ids):
            flows.append(catalog.get(fid, {"id": fid, "agency": AGENCY,
                                           "version": "1.0", "name": fid}))
        log(f"--only mode: {len(flows)} flow(s) "
            f"(ignoring skip-existing + done checkpoint for testing)")
    else:
        log("Fetching dataflow catalog (union of both hosts)...")
        catalog_flows = get_dataflows()
        log(f"Catalog union: {len(catalog_flows)} flows")
        if not catalog_flows:
            log("FATAL: no catalog available from either ISTAT host "
                "(both down/erroring).")
            return not _RESIDENT
        flows = [f for f in catalog_flows
                 if is_incomplete(f["id"], done, rows, gaps, empty)]
        log(f"Incomplete (no whole parquet yet, not done; or gaps to ask again): {len(flows)} flows; "
            f"{len(gaps)} flow(s) have gaps; {sum(f['id'] in tries for f in flows)} were tried before")

    if list_only:
        for f in flows:
            print(f"  {f['id']:48s}  {f.get('name','')}")
        return True
    sweep_temporary_files()

    if not flows:
        log("Nothing incomplete. Done.")
        return True

    total_obs   = 0
    n_written   = 0
    n_completed = 0
    n_unrec     = 0
    n_deferred  = 0
    n_gaps      = 0
    sizes = held_sizes()
    n_flows = len(flows)
    waiting = list(flows)
    dry = 0
    for idx in range(1, n_flows + 1):
        flow = waiting.pop(0 if only_ids else pick_next(waiting, tries, gaps, sizes))
        fid = flow["id"]
        before = tries_of(fid, tries, gaps)
        log(f"[{idx}/{n_flows}] {fid}  [{flow.get('name','')[:54]}]" + (f"  (tried {before}x)" if before else ""))

        # Resumability for the full run: skip if already present (unless --only).
        if not only_ids and not is_incomplete(fid, done, rows, gaps, empty):
            log(f"  already present, skipping")
            if fid not in gaps:
                done.add(fid)
            continue

        # The updater's turn has priority (DESIGN Q4, C10): no new flow starts while its marker is live. The wait
        # comes BEFORE the flow's budget starts, so it is never "BUDGET exhausted".
        _pacer.yield_to_turn(log, clock=time)
        if dry >= DRY_FLOWS and _RESIDENT:
            log(f"  {dry} flows in a row without one HTTP answer: is it these flows or the server? One small request")
            if not any(_probe(label, base, urlsplit(base).hostname, SMALL_PATH, PROBE_TIMEOUT) == "serves"
                       for label, base in HOSTS):
                raise _NotServing()
            dry = 0
        if not only_ids:
            # Counted BEFORE the first request, so a run that is killed or that meets a closed host has moved this
            # flow back too. If it is this flow that the host does not like, it must not be the first one again.
            tries[fid] = {"n": before + 1, "last": dt.datetime.fromtimestamp(time.time()).isoformat(timespec="seconds")}
            _save_json(tries_path, tries)
        step = 1 if only_ids else min(before, len(TRY_LIMITS) - 1)
        _REQ_TIMEOUT, budget = TRY_LIMITS[step]
        _DIMS_CACHE.pop(fid, None)          # an earlier "no structure" can be of a try that was cut
        for k in [k for k, v in _CL_CACHE.items() if not v]:
            del _CL_CACHE[k]
        _FLOW_DEADLINE = time.time() + budget
        _BUDGET_HIT = False
        answers = _ANSWERS
        try:
            store, method, detail = pull_flow(flow, max_size=max_size)
        except (_AllHostsRetired, _HostClosed):
            # V5(c): no verdict for this flow (its last host died under it); keep what this run settled.
            _save_json(DONE_PATH, sorted(done))
            raise
        except Exception as e:
            log(f"  EXCEPTION pulling {fid}: {type(e).__name__}: {e}")
            unrec[fid] = {"reason": f"exception {type(e).__name__}: {e}",
                          "ts": dt.datetime.now().isoformat(timespec="seconds")}
            _save_json(UNREC_PATH, unrec)
            note_gaps(fid, gaps, None)
            n_unrec += 1
            continue
        finally:
            _FLOW_DEADLINE, _REQ_TIMEOUT = None, TIMEOUT
            dry = 0 if _ANSWERS != answers else dry + 1

        hung = [g for g in _GAPS if g.endswith(": timeout")]      # a refused window is an answer about it; this is none
        if (_BUDGET_HIT and (method == "none" or not store)) or (step == 0 and (_BUDGET_HIT or hung)):
            # Ran out of budget, not out of options. Recording this as UNRECOVERABLE
            # would be a false verdict that permanently retires a flow whose only sin
            # is being slow, so leave it untouched: no done, no unrec. It comes again after
            # those with fewer tries, with more time. What a SHORT first try got of it is not
            # written: a file with gaps would then wait a week for its next turn. The windows that hung count
            # too: when the last one ends just before the time is over, no later request sees the end.
            # Clear any stale UNRECOVERABLE verdict. Before the budget existed, a slow
            # flow that exhausted its retries was recorded as unrecoverable — a false
            # verdict this branch now knows to be wrong. Leaving the old entry would
            # make the log line ("NOT marked unrecoverable") true of this run and false
            # of the file anyone actually reads.
            if unrec.pop(fid, None) is not None:
                _save_json(UNREC_PATH, unrec)
                log(f"  cleared stale UNRECOVERABLE verdict on {fid} (it is slow, not broken)")
            log(f"  BUDGET ({budget // 60} min) exhausted on {fid} — deferred " if _BUDGET_HIT else
                f"  {fid}: {len(hung)} window(s) timed out in the short first try — deferred "
                f"to the next run, NOT marked unrecoverable")
            note_gaps(fid, gaps, None)
            n_deferred += 1
            continue

        if method == "none":
            log(f"  UNRECOVERABLE: {detail}")
            note_gaps(fid, gaps, None)
            unrec[fid] = {"reason": detail,
                          "ts": dt.datetime.now().isoformat(timespec="seconds")}
            _save_json(UNREC_PATH, unrec)
            n_unrec += 1
            continue

        held = "whole" if store else file_state(fid, rows)
        lost = held == "broken" or (held == "missing" and fid in rows)
        if lost and _GAPS:
            log(f"  {fid}: 0 obs, but {len(_GAPS)} window(s) gave no answer and there was a file: NOT done, asked again later")
            n_deferred += 1
            continue
        if tries.pop(fid, None) is not None:
            _save_json(tries_path, tries)       # it answered; a file with gaps has its own count (note_gaps)
        if not store:
            # method != none but no obs: the flow is genuinely empty. Record so
            # the watcher doesn't keep retrying, but don't write an empty file.
            log(f"  {fid}: 0 obs (method {method}) -- flow empty, marking done")
            crawl_out.still("istat")
            if lost:
                # Its own mark. The record of rows stays: it keeps a file that is too short out of the store.
                log(f"  {fid}: there WAS a file ({rows.get(fid, 'unknown')} rows by the record; now {held}). ISTAT gives nothing "
                    f"for it now. This is no proof that the data is gone: what is in the store stays, and it is not asked again")
                empty[fid] = {"rows": rows.get(fid), "file": held, "utc": dt.datetime.fromtimestamp(
                    time.time(), dt.timezone.utc).isoformat(timespec="seconds")}
                _save_json(os.path.join(OUT_DIR, EMPTY_FILE), empty)
            note_gaps(fid, gaps, None)               # a file with gaps waits for its next turn, it is not the next one again
            if lost or fid not in gaps:
                done.add(fid)
            unrec.pop(fid, None)
            _save_json(DONE_PATH, sorted(done))
            n_completed += 1
            continue

        missing = list(_GAPS)
        if missing:
            # NOT DONE. The record goes before the file: a run that is cut between the two leaves no file that looks
            # complete. The file is still written, it holds every period that ISTAT gave.
            kept = add_stored_rows(fid, store, rows)
            note_gaps(fid, gaps, missing)
            log(f"  GAPS in {fid}: {len(missing)} window(s) without an answer: {'; '.join(missing[:40])}"
                + (f"; and {len(missing) - 40} more" if len(missing) > 40 else "")
                + (f" ({kept:,} rows kept from the older file)" if kept else "") + "; NOT done, asked again later")
        n = write_flow(fid, store)
        if empty.pop(fid, None) is not None:
            _save_json(os.path.join(OUT_DIR, EMPTY_FILE), empty)
        if not missing and gaps.pop(fid, None) is not None:
            _save_json(os.path.join(OUT_DIR, GAPS_FILE), gaps)
            log(f"  {fid}: the gaps are closed")
        total_obs += n
        n_written += 1
        if missing:
            n_gaps += 1
            done.discard(fid)
        else:
            n_completed += 1
            done.add(fid)
        unrec.pop(fid, None)          # clear any stale unrecoverable mark
        _save_json(DONE_PATH, sorted(done))
        if fid in unrec:
            _save_json(UNREC_PATH, unrec)
        log(f"  -> WROTE {fid}: {n:,} obs (method: {method}) | "
            f"running total {total_obs:,}")
        time.sleep(RATE)

    # Persist final state
    _save_json(DONE_PATH, sorted(done))
    _save_json(UNREC_PATH, unrec)

    log("=" * 60)
    log(f"DONE. flows completed this run: {n_completed} | "
        f"newly written parquet: {n_written} | "
        f"unrecoverable: {n_unrec} | deferred (budget): {n_deferred} | written with gaps: {n_gaps} | "
        f"new observations: {total_obs:,}")
    if unrec:
        log(f"Unrecoverable list ({len(unrec)} total) -> {UNREC_PATH}")
    return True


if __name__ == "__main__":
    if not {"-h", "--help"} & set(sys.argv[1:]):
        use_folder(crawl_out.begin("istat"))
    main()
