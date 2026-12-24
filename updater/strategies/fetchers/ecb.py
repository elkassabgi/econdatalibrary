"""S3 (sdmx_delta) fetcher — European Central Bank Data Portal (SDMX 2.1). No key.

Endpoint: https://data-api.ecb.europa.eu/service  (license_id = ecb-attrib-nomodify;
values are stored verbatim, never modified).

Layout (set by jobs/ingest_ecb.py): grouped Parquet under clean_full/ecb/ where the
FILENAME encodes the exact SDMX selection that produced it:
    <AGENCY>__<FLOW>.parquet                      whole-flow pull
    <AGENCY>__<FLOW>__<FREQ>.parquet              one frequency chunk
    <AGENCY>__<FLOW>__<FREQ>__<SPLIT>.parquet     freq x split-dim value
    <AGENCY>__<FLOW>__<FREQ>__<SPLIT>__<YEAR>.parquet   + calendar year
  columns (uniform across all 540 files): series_key (str), obs_date (date32),
  value (float64), freq (str). The CSV `KEY` (e.g. "EXR.D.USD.EUR.SP00.A") is the
  pre-joined series key = FLOW + the DSD dimension values dot-joined.

OLD YEARS ARE REVISED TOO (2026-12-24). The request of point 3 below names the newest period only, so a revision of an
older period never came: in one table (MNA, three countries) 2,232 of 4,741 values were not the ECB's, 2,114 of them before
2025. Now each file is asked in one of three ways:
  changes   &updatedAfter=<the day of the last complete answer, less OVERLAP_DAYS>: every value that the ECB changed since
            then, of any period. HTTP 404 = no change. The day is kept for each file in _asked_after.json, with the
            path key of the request: a day is used only for the same key, because a wrong key gives 404 too. Proved on
            the publisher 2026-12-24 (MNA, three countries, changes since 2026-05-01): it named all 2,937 values that
            our copy had wrong or not at all, each with the value of the whole answer, and left 2,487 equal ones out.
  whole     a file without such a day: no startPeriod. Only in the first WHOLE_BUDGET_MIN of a pass and up to
            WHOLE_MAX_ROWS stored rows. After it the file has its day.
  newest    as in point 3: for the other files without a day, and when one of the two requests above does not come. It
            gives the file no day, so the whole answer stays due. The pass prints how many files, and names some.
The day moves only after the merge, and never when the answer had no table header or held a row that did not parse. A 404 to
`changes` counts only when the control request of the pass (one euro rate) gave rows. After OLD_FAILS failures in a row of the first two
ways the rest of the pass asks for the newest period only.

DELTA STRATEGY (date-tail; the WHOLE source's enumeration is the set of on-disk
files — each file IS a sub-unit with its own selection + max(obs_date)):
  For every parquet file under clean_full/ecb/:
    1. read its EXACT key columns (always series_key/obs_date/value/freq) and its
       max(obs_date) and the FREQ it holds,
    2. reconstruct the SDMX 2.1 positional path-key the ingester used. The ECB API
       REJECTS an under-sized key with HTTP 400, so the key MUST be padded to exactly
       (ndim) positions for that flow's DSD: FREQ at position 0, the split-dim value
       (from the filename) at its DSD position, dots elsewhere. ndim + the split-dim
       position are obtained by REUSING jobs/ingest_ecb.py's fetch_dim_order() (DSD
       dimension order, cached), exactly as the ingester did — not re-discovered here,
    3. request ONLY newer observations:  GET /data/<agency>,<flow>,<ver>/<key>
       ?format=csvdata&detail=dataonly&startPeriod=<max_obs advanced one period>
       (year-bounded files also pin &endPeriod=<year>-12-31 so a per-year part never
       absorbs another year's rows). startPeriod re-includes the boundary period so an
       in-place revision of the latest value is captured; merge dedups the overlap.
    4. parse with the SAME period/float parser as the ingester and MERGE only via
       merge.merge_and_write(path, tbl, mode='merge', dedup_keys=('series_key',
       'obs_date')) — never writing parquet directly, so the never-shrink invariant
       holds and existing data is always preserved.

HONEST STATUS (Tally + finalize): each file is a sub-unit.
  added_unit(n)     rows merged (n>0 new / n==0 already-current)
  empty_unit()      200 with no rows newer than the cursor (a quiet tail)
  transient_unit()  timeout / 5xx / 429 / network drop  -> WHOLE run becomes 'partial'
  structural_unit() 200 whose body parsed 0 rows from a real, non-empty response
                    (schema/structural break) -> finalize raises DefinitiveError
Per-file cursors are reported as series_cursors[<filename-stem>] = 'YYYY-MM-DD'.
empty_window_floor = (#files - 1): a perfectly healthy steady-state run can have many
files return "nothing newer" (most ECB cubes update monthly/quarterly), so only a
TRULY wholesale all-empty window (every file empty/404) is treated as a break.
"""
from __future__ import annotations

import datetime as dt
import gzip
import json
import os
import re
import http.client          # for HTTPException — see the retry handler in _get
import time
import urllib.error
import urllib.request
import zlib                 # deflate branch + zlib.error in that same handler
import xml.etree.ElementTree as ET

import pyarrow as pa
import pyarrow.compute as pc

from ... import blob, config, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import (Deadline, Tally, finalize, load_rotation, rotate_after,
                      save_rotation)

# --------------------------------------------------------------------------- #
# Endpoint / constants — reused verbatim from jobs/ingest_ecb.py
# --------------------------------------------------------------------------- #
SOURCE = "ecb"
# PER-SOURCE WALL-CLOCK BUDGET. Measured 72.7 minutes in daily run 30667078530 - the second
# largest consumer after ssb, and 24% of the whole-run budget for one source. Unbounded work
# (a per-file dataflow walk), not a memory problem. Without a deadline the whole-run budget
# cannot bound it, because orchestrate only checks that BETWEEN units.
#
# 30, NOT 35 (2026-12-02). The budget is checked BETWEEN files, so the real ceiling is the
# budget PLUS the file in flight when it runs out (R286: cap - budget must exceed the longest
# single unit). One file can cost CONNECT_RETRIES x DATA_TIMEOUT (4 x 300 s) of HTTP alone.
# At 35 the margin to the orchestrator's 45-minute kill was 10 minutes, and it was used up:
# daily slot 46587190830 (12-01) took 2,667 s, and slot 46821513409 (12-02) was KILLED at
# 2,700 s ("exceeded its 45-minute hard limit", transient_fail, gate RED-SLA). A kill skips
# finalize(), so the run reports no series_cursors and the files it merged get no CSV derive.
# 30 leaves 15 minutes when the unit gets the full 45-minute window (a late turn can get less:
# the orchestrator arms min(45, remaining run / 2)). After the budget no new retry starts, in
# the data GET or the DSD structure GET (see _http_get's `stop`). What is STILL unbounded for
# the file in flight: one attempt of each GET (the 300 s / 120 s timeouts are per socket
# operation, so a slow trickle read has no total limit), the full-object R2 read in
# _file_max_and_keys (local copies up to ~58 MB), and the merge. Not measured per phase yet;
# the slow-file and late-start lines below exist to measure it.
BUDGET_MIN = float(os.environ.get("AQUEDUCT_ECB_BUDGET_MIN", "30"))
# A sub-unit slower than this prints one line naming it, when it ends.
SLOW_FILE_S = 120.0
# A sub-unit that starts this close to the end of the budget prints its name when it STARTS, so
# a unit killed by the orchestrator still names its file in flight (the 12-02 log has only
# [mem] lines for the 45 minutes).
LATE_START_MIN = 5.0
UA = "Econ-Fin Data Library admin@hfdatalibrary.com"
BASE = "https://data-api.ecb.europa.eu/service"
STRUCT_MIME = "application/vnd.sdmx.structure+xml;version=2.1"
DEDUP = ("series_key", "obs_date")
FREQ_LETTERS = set("D B M Q A W H S N E".split())
CONNECT_RETRIES = 4
DATA_TIMEOUT = 300
STRUCT_TIMEOUT = 120
ASKED_AFTER = "_asked_after.json"     # {file stem: UTC time of the request of its last complete answer that was merged}
OVERLAP_DAYS = 3                       # `changes` asks from this many days before that time
WHOLE_BUDGET_MIN = 15                  # no new `whole` request after this many minutes of the pass
WHOLE_MAX_ROWS = 5_000_000             # stored rows; the body and the parsed rows are held in memory (16 GB runner)
CHANGES_TIMEOUT = 90                   # seconds; an answer to `changes` is small
OLD_FAILS = 3                          # after so many failed `changes` or `whole` requests in a row: newest only, to the end of the pass
CONTROL_URL = f"{BASE}/data/ECB,EXR,1.0/D.USD.EUR.SP00.A?format=csvdata&detail=dataonly&lastNObservations=1"
YEAR_RE = re.compile(r"^(19|20)\d\d$")
# Min unparseable body rows from a 200 to call a sub-unit a structural break (a real
# schema break dumps the whole cube's worth of rows; a few suppressed boundary cells
# do not). finalize() raises DefinitiveError on the first structural unit, so keep this
# high enough that a tiny quiet/suppressed delta window can't trip it.
STRUCT_MIN_BODY = 50

NS = {
    "mes": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message",
    "str": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure",
    "com": "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common",
}

# Per-flow split dimension the ingester sub-split MEGA flows on (jobs/ingest_ecb.py
# MEGA). Used to resolve which DSD position a filename's <SPLIT> token sits at. Keyed
# by FLOW id (agency-independent — QSA ships under ESTAT here, ECB elsewhere).
SPLIT_DIM_BY_FLOW = {
    "YC": "INSTRUMENT_FM",
    "QSA": "REF_AREA",
    "CSEC": "REF_AREA",
}

# Caches (per process run).
_dsd_cache: dict[str, list[str]] = {}
# The running update()'s Deadline, so the DSD structure GET in _dim_order (reached through
# _build_path_key / _split_position) also starts no retry after the budget. None outside update().
_RUN_STOP = None
# Ends the TransientError text when a retry was skipped for the budget. update() keys on it.
BUDGET_CUT = "not retried after budget"


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
def _http_get(url: str, accept: str | None = None, timeout: int = DATA_TIMEOUT,
              stop=None, tries: int = CONNECT_RETRIES) -> bytes:
    """GET into memory, decompressing transport gzip/deflate.

    Raises urllib.error.HTTPError for 400/404 (so callers can treat as 'no data').
    Raises TransientError after exhausting retries on timeout/5xx/429/network drops.

    `stop` (optional, anything with .spent()): once it is spent, no NEW retry attempt starts -
    the failure is raised as TransientError at once. The first attempt always runs. Without
    this, a file that starts just before the source budget runs out can keep retrying for
    CONNECT_RETRIES x DATA_TIMEOUT past it, into the orchestrator's 45-minute kill.
    """
    headers = {"User-Agent": UA, "Accept-Encoding": "gzip, deflate"}
    if accept:
        headers["Accept"] = accept
    last = None
    for attempt in range(tries):
        if attempt > 0 and stop is not None and stop.spent():
            raise TransientError(f"ecb GET {url}: {last}; {BUDGET_CUT}")
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
                enc = (r.headers.get("Content-Encoding") or "").lower()
                if enc == "gzip":
                    data = gzip.decompress(data)
                elif enc == "deflate":
                    data = zlib.decompress(data)
                return data
        except urllib.error.HTTPError as e:
            if e.code in (400, 404):
                raise  # structural 'no data' for this selection/window
            last = f"HTTP {e.code}"
            if e.code not in (429, 500, 502, 503, 504):
                # other hard 4xx -> still transient-ish for retry, but record
                pass
        # http.client.HTTPException AND zlib.error ARE NOT OSError SUBCLASSES, so neither was
        # caught here and both escaped the retry loop entirely — killing the unit on exactly
        # the failure this loop exists to absorb. Measured on this interpreter:
        #
        #   IncompleteRead  < HTTPException < Exception      NOT an OSError
        #   LineTooLong     < HTTPException < Exception      NOT an OSError
        #   zlib.error      < Exception                      NOT an OSError
        #   RemoteDisconnected < ConnectionResetError < OSError      (was already caught)
        #   BadGzipFile / SSLError / SSLEOFError      < OSError      (were already caught)
        #
        # `IncompleteRead` is the truncated-transfer case — the most transient failure there
        # is, and the one ECB's large SDMX bodies actually produce — and `zlib.error` is its
        # deflate-branch twin: the body arrives short, decompression fails, and the exception
        # sails past a handler that looks like it covers transport. Note that the gzip branch
        # WAS covered (BadGzipFile is an OSError) while the deflate branch was not, so which
        # encoding the server chose decided whether a truncation retried or crashed.
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                http.client.HTTPException, zlib.error, EOFError) as e:      # EOFError: a gzip body cut short
            last = f"{type(e).__name__}: {e}"
        time.sleep(2 * (attempt + 1))
    raise TransientError(f"ecb GET {url}: {last}")


# --------------------------------------------------------------------------- #
# DSD dimension order (reuses the ingester's structure call + caching)
# --------------------------------------------------------------------------- #
def _dim_order(flow: dict) -> list[str] | None:
    """DSD dimension ids in key/position order (TIME excluded), cached per DSD.
    Mirrors jobs/ingest_ecb.py fetch_dim_order()."""
    dsd = flow.get("dsd")
    if not dsd:
        return None
    if dsd in _dsd_cache:
        return _dsd_cache[dsd]
    agency = flow.get("dsd_agency") or "ECB"
    ver = flow.get("dsd_version") or "1.0"
    root = None
    for u in (f"{BASE}/datastructure/{agency}/{dsd}/{ver}?references=none",
              f"{BASE}/datastructure/{agency}/{dsd}?references=none"):
        try:
            root = ET.fromstring(_http_get(u, STRUCT_MIME, STRUCT_TIMEOUT, stop=_RUN_STOP))
            break
        except urllib.error.HTTPError:
            continue
        except TransientError:
            raise
    if root is None:
        return None
    dl = root.find(".//str:DimensionList", NS)
    if dl is None:
        return None
    dims = []
    for dim in dl.findall("str:Dimension", NS):
        pos = dim.get("position")
        dims.append((int(pos) if pos else 999, dim.get("id")))
    dims.sort()
    ids = [d for _, d in dims]
    _dsd_cache[dsd] = ids
    return ids


# --------------------------------------------------------------------------- #
# TIME_PERIOD parsing + period arithmetic (mirrors the ingester's parser)
# --------------------------------------------------------------------------- #
_Q = re.compile(r"^(\d{4})-Q([1-4])$")
_M = re.compile(r"^(\d{4})-(\d{2})$")
_D = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_S = re.compile(r"^(\d{4})-S([12])$")
_H = re.compile(r"^(\d{4})-H([12])$")
_W = re.compile(r"^(\d{4})-W(\d{2})$")
_Y = re.compile(r"^(\d{4})$")


def _parse_period(p: str):
    p = (p or "").strip()
    if not p:
        return None
    m = _D.match(p)
    if m:
        try:
            return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None
    m = _M.match(p)
    if m:
        try:
            return dt.date(int(m.group(1)), int(m.group(2)), 1)
        except ValueError:
            return None
    m = _Q.match(p)
    if m:
        return dt.date(int(m.group(1)), (int(m.group(2)) - 1) * 3 + 1, 1)
    m = _Y.match(p)
    if m:
        return dt.date(int(m.group(1)), 12, 31)
    m = _S.match(p)
    if m:
        return dt.date(int(m.group(1)), 1 if m.group(2) == "1" else 7, 1)
    m = _H.match(p)
    if m:
        return dt.date(int(m.group(1)), 1 if m.group(2) == "1" else 7, 1)
    m = _W.match(p)
    if m:
        try:
            return dt.date.fromisocalendar(int(m.group(1)), int(m.group(2)), 1)
        except ValueError:
            return None
    return None


def _to_float(s):
    if s is None or s == "":
        return None
    try:
        return float(s)
    except (ValueError, TypeError):
        return None


def _start_period(max_obs: dt.date, freq: str) -> str:
    """ISO startPeriod string for the boundary obs (INCLUSIVE — re-fetch the boundary
    so an in-place revision of the latest value is captured; merge dedups overlap).

    We send the boundary period in the freq's own granularity so the API doesn't
    silently drop sub-period rows. Daily uses the exact date; monthly YYYY-MM,
    quarterly YYYY-Qn, annual YYYY, half/semester YYYY-Hn / YYYY-Sn, weekly the date.
    """
    y = max_obs.year
    if freq in ("D", "B", "W"):
        return max_obs.isoformat()
    if freq == "M":
        return f"{y:04d}-{max_obs.month:02d}"
    if freq == "Q":
        q = (max_obs.month - 1) // 3 + 1
        return f"{y:04d}-Q{q}"
    if freq in ("H",):
        h = 1 if max_obs.month <= 6 else 2
        return f"{y:04d}-H{h}"
    if freq in ("S",):
        s = 1 if max_obs.month <= 6 else 2
        return f"{y:04d}-S{s}"
    if freq in ("A", "N", "E"):
        return f"{y:04d}"
    # unknown freq -> fall back to the date; ECB accepts an ISO date for any freq
    return max_obs.isoformat()


# --------------------------------------------------------------------------- #
# Filename -> SDMX selection
# --------------------------------------------------------------------------- #
def _decode_filename(stem: str) -> dict | None:
    """Parse '<AGENCY>__<FLOW>[__FREQ[__SPLIT[__YEAR]]]' into its parts.

    Returns {agency, flow, freq|None, split|None, year|None}. AGENCY may itself
    contain a dot (e.g. 'ECB.DISS'); FLOW may contain underscores ('EXR_PUB',
    'MOBILE_KEY_1', 'JDF_BSI_MFI_BALANCE_SHEET') but never '__' (the token sep)."""
    parts = stem.split("__")
    if len(parts) < 2:
        return None
    agency, flow = parts[0], parts[1]
    suf = parts[2:]
    freq = split = year = None
    if len(suf) == 1:
        freq = suf[0] if suf[0] in FREQ_LETTERS else None
        if freq is None:
            return None  # unexpected single non-freq token
    elif len(suf) == 2:
        if suf[0] not in FREQ_LETTERS:
            return None
        freq, split = suf
    elif len(suf) == 3:
        if suf[0] not in FREQ_LETTERS or not YEAR_RE.match(suf[2]):
            return None
        freq, split, year = suf[0], suf[1], int(suf[2])
    elif len(suf) > 3:
        return None
    return {"agency": agency, "flow": flow, "freq": freq, "split": split, "year": year}


def _split_position(flow: dict, decoded: dict, sample_keys: list[str]) -> int | None:
    """DSD position (0-indexed, FREQ=0) where the filename's <SPLIT> value sits.

    Primary: the ingester's MEGA split dim for this flow id, looked up in the DSD
    dimension order. Fallback: the position at which the split value is CONSTANT
    across all on-disk series keys (data is the ground truth)."""
    sv = decoded["split"]
    if sv is None:
        return None
    dims = None
    try:
        dims = _dim_order(flow)
    except TransientError:
        raise
    if dims:
        want = SPLIT_DIM_BY_FLOW.get(decoded["flow"])
        if want and want in dims:
            return dims.index(want)
    # fallback: find the constant position holding exactly sv in the existing keys
    parts = [k.split(".") for k in sample_keys if k]
    if not parts:
        return None
    ndim = max(len(x) for x in parts) - 1
    for i in range(ndim):
        if i == 0:
            continue  # FREQ position
        if all(len(x) > i + 1 and x[i + 1] == sv for x in parts):
            return i
    return None


def _build_path_key(flow: dict, decoded: dict, sample_keys: list[str]) -> str | None:
    """Build the FULLY dot-padded positional key (ndim positions) the ECB API
    requires. None for a whole-flow file (no path-key -> use the whole-flow URL)."""
    if decoded["freq"] is None:
        return None  # whole-flow file: no positional key
    dims = _dim_order(flow)
    if dims:
        ndim = len(dims)
    else:
        # derive ndim from the data if the DSD lookup failed
        parts = [k.split(".") for k in sample_keys if k]
        ndim = (max(len(x) for x in parts) - 1) if parts else 1
    pos = ["" for _ in range(ndim)]
    pos[0] = decoded["freq"]
    if decoded["split"] is not None:
        sp = _split_position(flow, decoded, sample_keys)
        if sp is None or sp >= ndim:
            # cannot place the split value safely; fall back to data-constant search
            return None
        pos[sp] = decoded["split"]
    return ".".join(pos)


def _data_url(flow: dict, path_key: str | None, start: str | None, end: str | None,
              after: str | None = None) -> str:
    sel = f"{flow['agency']},{flow['id']},{flow.get('version', '1.0')}"
    u = f"{BASE}/data/{sel}"
    if path_key:
        u += f"/{path_key}"
    u += "?format=csvdata&detail=dataonly"
    if start:
        u += f"&startPeriod={start}"
    if end:
        u += f"&endPeriod={end}"
    if after:
        u += f"&updatedAfter={after}"
    return u


# --------------------------------------------------------------------------- #
# CSV parse
# --------------------------------------------------------------------------- #
def _parse_csv(raw: bytes):
    """Parse SDMX-CSV (csvdata) -> (keys, dates, values, freqs, n_body_rows,
    n_null_vals). n_body_rows counts non-header lines seen; n_null_vals counts
    body rows whose OBS_VALUE cell is EMPTY — ECB pre-lists the next period with
    blank values before publishing (RESV 2026-Q1: 108 rows, every value empty,
    measured 2026-08-27), and an all-null body is a legitimately quiet tail at
    ANY size, not a schema break (the stat_slovenia 2221405S class)."""
    import csv
    import io
    text = raw.decode("utf-8-sig", "replace")
    rd = csv.reader(io.StringIO(text))
    hdr = next(rd, None)
    if not hdr:
        return [], [], [], [], 0, 0
    if "TIME_PERIOD" not in hdr or "OBS_VALUE" not in hdr:
        return [], [], [], [], 0, 0
    ki = hdr.index("KEY") if "KEY" in hdr else 0
    tpi = hdr.index("TIME_PERIOD")
    ovi = hdr.index("OBS_VALUE")
    fri = hdr.index("FREQ") if "FREQ" in hdr else (
        hdr.index("FREQUENCY") if "FREQUENCY" in hdr else -1)
    act = hdr.index("ACTION") if "ACTION" in hdr else -1        # only in an answer to updatedAfter
    keys, dates, vals, freqs = [], [], [], []
    n_body = 0
    n_null_vals = 0
    for row in rd:
        n_body += 1
        if len(row) <= tpi or len(row) <= ovi:
            continue
        if 0 <= act < len(row) and row[act] == "Delete":
            n_null_vals += 1                    # taken back by the ECB: no new value; the stored row is kept, as ever
            continue
        if not row[ovi].strip():
            n_null_vals += 1
            continue
        v = _to_float(row[ovi])
        if v is None:
            continue
        od = _parse_period(row[tpi])
        if od is None:
            continue
        keys.append(row[ki] if ki < len(row) else "")
        dates.append(od)
        vals.append(v)
        freqs.append(row[fri] if (0 <= fri < len(row)) else "")
    return keys, dates, vals, freqs, n_body, n_null_vals


def _is_table(raw: bytes) -> bool:
    """The answer starts with a csvdata header. An empty body and an error page with HTTP 200 do not."""
    head = raw[:4000].decode("utf-8-sig", "replace").split("\n", 1)[0]
    return "TIME_PERIOD" in head and "OBS_VALUE" in head


# --------------------------------------------------------------------------- #
# Per-file state
# --------------------------------------------------------------------------- #
def _file_max_and_keys(path: str):
    """(max_obs_date|None, freq|None, sample_distinct_series_keys[list])."""
    try:
        t = blob.read_table(path, columns=["series_key", "obs_date", "freq"])
    except Exception:
        return None, None, []
    if t.num_rows == 0:
        return None, None, []
    mx = pc.max(t.column("obs_date")).as_py()
    if isinstance(mx, dt.datetime):
        mx = mx.date()
    # dominant freq in the file
    fr = None
    fcol = t.column("freq").to_pylist()
    for x in fcol:
        if x:
            fr = x
            break
    keys = list({k for k in t.column("series_key").to_pylist() if k})
    return mx, fr, keys


# --------------------------------------------------------------------------- #
# Catalog (reuse the ingester's enumeration output if present; else fetch live)
# --------------------------------------------------------------------------- #
def _load_catalog(out_dir: str) -> dict:
    """{(agency, flow): {agency,id,version,dsd,dsd_agency,dsd_version}}.

    Prefer the on-disk _catalog.json the ingester already wrote (the SAME enumeration
    — do not re-discover). Fall back to a live /dataflow enumeration only if absent."""
    cat_path = os.path.join(out_dir, "_catalog.json")
    flows = None
    if os.path.exists(cat_path):
        try:
            flows = json.load(open(cat_path, encoding="utf-8")).get("flows")
        except (ValueError, OSError):
            flows = None
    if not flows:
        raw = _http_get(f"{BASE}/dataflow", STRUCT_MIME, STRUCT_TIMEOUT)
        root = ET.fromstring(raw)
        flows = []
        for f in root.findall(".//str:Dataflow", NS):
            ref = f.find("str:Structure/Ref", NS)
            flows.append({
                "agency": f.get("agencyID"), "id": f.get("id"),
                "version": f.get("version") or "1.0",
                "dsd": ref.get("id") if ref is not None else None,
                "dsd_agency": ref.get("agencyID") if ref is not None else None,
                "dsd_version": ref.get("version") if ref is not None else None,
            })
    out = {}
    for f in flows:
        out[(f["agency"], f["id"])] = f
    return out


def _load_asked(out_dir: str) -> dict | None:
    """{file stem: {"at": UTC time, "key": path key}}. None when the store could not be read: the pass then neither uses nor
    replaces the list. A list that is no JSON is lost, and files are asked in whole again."""
    try:
        raw = blob.read_bytes(os.path.join(out_dir, ASKED_AFTER))
    except Exception as e:                                          # noqa: BLE001
        print(f"[ecb] {ASKED_AFTER} not read ({type(e).__name__}): newest periods only in this pass", flush=True)
        return None
    try:
        got = json.loads(raw.decode("utf-8")) if raw else {}
        return {k: v for k, v in got.items() if isinstance(v, dict) and _after(v.get("at"))}
    except (ValueError, AttributeError) as e:
        print(f"[ecb] {ASKED_AFTER} is damaged ({type(e).__name__}): files are asked in whole again", flush=True)
        return {}


def _after(asked: str) -> str | None:
    """The updatedAfter text for a kept time; None when it is no time or lies in the future."""
    try:
        t = dt.datetime.strptime(asked, "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError):
        return None
    if t > dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) + dt.timedelta(hours=1):
        return None
    return (t - dt.timedelta(days=OVERLAP_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- #
# Contract entry point
# --------------------------------------------------------------------------- #
def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)

    # blob-routed enumeration: the file set must be visible under AQUEDUCT_BACKEND=r2
    # (the local store dir is absent on a CI runner).
    pfiles = [f for f in blob.list_parquets(out_dir) if not f.startswith("_")]
    if not pfiles:
        raise DefinitiveError(f"no ecb parquet files under {out_dir}")

    # RESUME PAST THE LAST FILE WORKED ON. blob.list_parquets returns sorted names, so
    # without this the budget re-walks the same alphabetical PREFIX every run and
    # the rest is deferred forever while the note reassuringly said "taken next tick" (the
    # finalize wording then; it now says "not reached in this pass", which promises nothing).
    #
    # MEASURED 2026-08-07 across four consecutive runs — the deferred set was always a
    # SUFFIX (280, 349, 338, 307 of 540) and the best prefix ever reached was 260 of 540, so
    # sorted indices 260-539 had NEVER been fetched: 280 files across 107 agency__flow
    # groups, among them ECB__EXR (euro reference rates), ECB__ICP (HICP), ECB__YC (yield
    # curves), ECB__FM, ECB__STS and 64 ESTAT__QSA files. ECB__EXR__D sat at newest obs
    # 2026-07-31 while the run reported `partial` with nothing failing. The same defect as
    # insee_melodi, at ~7x the file count (R190 class).
    pfiles = rotate_after(pfiles, load_rotation(out_dir))

    catalog = _load_catalog(out_dir)
    asked = _load_asked(out_dir)
    ways = {"changes": 0, "whole": 0, "newest": 0}
    not_whole: list[str] = []       # files whose old periods did not come in this pass
    too_large: list[str] = []       # of these, over WHOLE_MAX_ROWS: no pass reads them in whole
    only_ours: dict[str, int] = {}  # rows that we hold and a whole answer does not; kept
    count = {"reached": 0, "unchanged": 0, "deleted": 0, "failed": 0, "in_a_row": 0}
    control: list[bool] = []

    def _service_gives_rows() -> bool:
        """One request a pass, at the first 404 to `changes` or `whole`: a service that answers 404 to everything proves nothing."""
        if not control:
            try:
                raw = _http_get(CONTROL_URL, timeout=CHANGES_TIMEOUT, stop=dl, tries=2)
                control.append(_is_table(raw) and bool(_parse_csv(raw)[1]))
            except (TransientError, urllib.error.HTTPError):
                control.append(False)
            if not control[0]:
                print("[ecb] the control request gave no rows: a 404 does not count as \"nothing changed\" in this pass", flush=True)
        return control[0]

    def _complete(stem, began, key):
        """After the merge, or a proved "nothing changed": a kill before this line only asks once more."""
        asked[stem] = {"at": began, "key": key}
        try:
            blob.write_bytes_atomic(os.path.join(out_dir, ASKED_AFTER),
                                    json.dumps(asked, sort_keys=True).encode("utf-8"))
        except Exception as e:                                      # noqa: BLE001
            print(f"[ecb] {ASKED_AFTER} not stored after {stem}: {type(e).__name__}", flush=True)

    tally = Tally()
    dl = Deadline(minutes=BUDGET_MIN)
    global _RUN_STOP
    _RUN_STOP = dl      # the DSD structure GET in _dim_order also stops retrying after it
    total = 0
    maxd = None
    cursors: dict[str, str] = {}

    # Slow-file report: the file in flight and when it started. Closed at the top of the next
    # iteration and after the loop, so every `continue` path below is covered without a
    # re-indent. A file still in flight when the orchestrator kills the unit prints nothing
    # here; the late-start line below names it. `http` counts the data GET only (not the DSD
    # structure GET, the R2 reads or the merge).
    cur = {"fn": None, "t0": 0.0, "get_s": 0.0}

    def _close_file():
        if cur["fn"] is not None:
            took = time.monotonic() - cur["t0"]
            if took > SLOW_FILE_S:
                print(f"[ecb] slow sub-unit {cur['fn']}: {took:.0f}s "
                      f"(http {cur['get_s']:.0f}s)", flush=True)
            cur["fn"] = None

    def _rewind_if_cut(err, i):
        _rewind_bookmark(out_dir, pfiles, i, err)

    for i, fn in enumerate(pfiles):
        _close_file()
        if dl.spent():
            # Announced, not silent — and recorded as DEFERRED, not transient (R303).
            # Nothing failed here and nothing was attempted; counting these as failures made
            # ecb read "290/540 transient-failed" on a run where 0 units actually failed.
            # The vintage is still not advanced and the next tick takes them first.
            tally.deferred_unit(f"{fn}: budget {BUDGET_MIN:.0f} min spent, deferred")
            continue
        # AFTER the deferral check, never before: the bookmark means "the last file this run
        # actually WORKED ON". Stamped above the check it would name a file that was
        # deferred, and the next run — starting just past it — would skip exactly the file
        # the deferral promised to return to. Written per file rather than once at the end,
        # because the orchestrator's per-source cap KILLS a source rather than breaking its
        # loop and an end-of-function save would be lost on that kill (R273).
        save_rotation(out_dir, fn)
        cur.update(fn=fn, t0=time.monotonic(), get_s=0.0)
        # A file that STARTS in the last LATE_START_MIN of the budget prints its name first, so
        # if the orchestrator's 45-minute alarm kills the unit, the CI log names the file in flight.
        if dl.elapsed_min() >= BUDGET_MIN - LATE_START_MIN:
            print(f"[ecb] late sub-unit start {fn} at {dl.elapsed_min():.1f} min", flush=True)
        path = os.path.join(out_dir, fn)
        stem = fn[:-len(".parquet")]
        before = blob.row_count(path)

        decoded = _decode_filename(stem)
        max_obs, file_freq, sample_keys = _file_max_and_keys(path)

        # Seed the per-file cursor from the on-disk frontier so an untouched/empty
        # file still reports its real freshness (a frozen file can't hide).
        if max_obs is not None:
            cursors[stem] = max_obs.isoformat()

        if decoded is None or max_obs is None:
            # Unparseable filename or empty file: leave it untouched, count its rows.
            total += before
            tally.empty_unit()
            continue

        flow = catalog.get((decoded["agency"], decoded["flow"]))
        if flow is None:
            # Not in the enumeration (should not happen) -> leave untouched.
            total += before
            tally.empty_unit()
            continue

        freq = decoded["freq"] or file_freq or "D"

        # Build the request window. startPeriod = boundary (inclusive). Year-bounded
        # files pin endPeriod to the year so a per-year part never absorbs another
        # year. A year file already fully in the past (year < this year) and current
        # through its Dec is effectively closed, but we still re-request its boundary
        # so a late revision lands; that costs one small bounded request.
        start = _start_period(max_obs, freq)
        end = None
        if decoded["year"] is not None:
            end = f"{decoded['year']:04d}-12-31"
            # don't request a window that starts after the year ends
            ys = f"{decoded['year']:04d}-01-01"
            if start > end:
                start = ys
            elif start < ys:
                start = ys
        count["reached"] += 1
        began = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        try:
            path_key = _build_path_key(flow, decoded, sample_keys)
        except TransientError as e:
            # NAME THE FLOW. ecb sweeps 540 sub-units, so an unlabelled count says
            # "N/540 sub-unit(s) transient-failed" and leaves the reader to bisect 540 flows
            # to find the broken one. Each of the three failures below is a DIFFERENT thing
            # (key build / HTTP status / fetch transient) and unlabelled they are one string.
            tally.transient_unit(f"{flow}: path-key build failed — {str(e)[-60:]}")
            total += before
            _rewind_if_cut(e, i)
            continue

        day = (asked or {}).get(stem) or {}
        after = _after(day["at"]) if day and day.get("key") == path_key else None
        if before > WHOLE_MAX_ROWS and not after:
            too_large.append(f"{stem} ({before:,})")
        way = ("newest" if asked is None or count["in_a_row"] >= OLD_FAILS else
               "changes" if after else
               "whole" if before <= WHOLE_MAX_ROWS and dl.elapsed_min() < WHOLE_BUDGET_MIN else "newest")
        url = _data_url(flow, path_key, start, end)          # the newest period only
        old_too = _data_url(flow, path_key, None if end is None else end[:4] + "-01-01", end, after)

        # Fetch the delta window. `stop=dl`: once the budget is spent, a failed attempt is not
        # retried. The file is booked transient, and _rewind_if_cut moves the bookmark back one
        # file so its next pass (whenever ecb is due again) starts with this one.
        t_get = time.monotonic()
        try:
            if way != "newest":
                try:
                    raw = _http_get(old_too, timeout=CHANGES_TIMEOUT if way == "changes" else DATA_TIMEOUT, stop=dl, tries=1)
                    if not _is_table(raw):
                        raise TransientError(f"HTTP 200 without a table, {len(raw)} bytes")
                    count["in_a_row"] = 0
                except (TransientError, urllib.error.HTTPError) as e:
                    answered = getattr(e, "code", None) == 404 and _service_gives_rows()      # this file has none; the service works
                    count["in_a_row"] = 0 if answered else count["in_a_row"] + 1
                    if answered and way == "changes":
                        raise
                    count["failed"] += 1
                    print(f"[ecb] {stem}: {way} did not come ({str(e)[-80:]}); newest period only", flush=True)
                    if dl.spent():
                        raise TransientError(f"{way}: {str(e)[-60:]}; {BUDGET_CUT}") from e
                    way = "newest"
            if way == "newest":
                not_whole.append(stem)
                raw = _http_get(url, timeout=DATA_TIMEOUT, stop=dl)
        except urllib.error.HTTPError as e:
            if e.code == 404 and way == "changes":
                ways[way] += 1
                count["unchanged"] += 1
                _complete(stem, began, path_key)    # the ECB says that no value changed since then
                tally.empty_unit()
                total += before
                continue
            if e.code in (400, 404):
                # No data in this newer window — a quiet tail. (An ECB 400/404 on a
                # startPeriod query past the last obs is the normal 'nothing new'.)
                tally.empty_unit()
                total += before
                continue
            tally.transient_unit(f"{flow}: HTTP {e.code}")
            total += before
            continue
        except TransientError as e:
            tally.transient_unit(f"{flow}: {str(e)[-60:]}")
            total += before
            _rewind_if_cut(e, i)
            continue
        finally:
            cur["get_s"] = time.monotonic() - t_get

        keys, dates, vals, freqs, n_body, n_null_vals = _parse_csv(raw)
        unread = n_body - n_null_vals - len(dates)      # rows with a value or a period that did not parse
        if way == "changes":
            count["deleted"] += raw.count(b",Delete")
        if unread and way != "newest":
            print(f"[ecb] {stem}: {unread:,} of {n_body:,} rows of the answer did not parse; its day does not move", flush=True)
            not_whole.append(stem)

        if not dates:
            # 200 but nothing parseable. finalize() raises DefinitiveError on the FIRST
            # structural sub-unit, so be conservative: only call it structural when a
            # SUBSTANTIAL body (>=STRUCT_MIN_BODY rows) parsed to zero AND some of those
            # rows actually CARRIED values — that is a real schema/structure break. Two
            # legitimately quiet shapes must NOT nuke the whole source: a tiny boundary
            # window (< STRUCT_MIN_BODY), and an ALL-NULL body of any size — ECB
            # pre-lists the next period with blank OBS_VALUEs before publishing
            # (RESV 2026-Q1: 108 placeholder rows, reproduced 2026-08-27; the
            # stat_slovenia 2221405S class). Rows that carry values which fail to
            # parse keep the structural verdict — that pair is pinned in
            # tests/test_ecb_placeholder_tail.py.
            if n_body >= STRUCT_MIN_BODY and n_null_vals < n_body:
                # Carry the body size: it is the number the STRUCT_MIN_BODY decision turned on,
                # so a reader can see why this was called structural rather than a quiet tail.
                tally.structural_unit(
                    f"{flow}: {n_body} body rows parsed to 0 dates "
                    f"({n_null_vals} null-valued)")
            else:
                tally.empty_unit()
                if way == "changes" and n_body and not unread:
                    ways[way] += 1
                    count["unchanged"] += 1
                    _complete(stem, began, path_key)          # only periods without a value
                elif way != "newest" and not unread:
                    not_whole.append(stem)
            total += before
            continue

        # `newest`: restrict to rows at/after the file's stored max (defensive: the API can
        # round startPeriod down to a coarser granularity for some freqs). The other two ways keep every period.
        new_tbl = pa.table({
            "series_key": pa.array(keys, pa.string()),
            "obs_date":   pa.array(dates, pa.date32()),
            "value":      pa.array(vals, pa.float64()),
            "freq":       pa.array(freqs, pa.string()),
        })
        if way == "newest":
            new_tbl = new_tbl.filter(pc.greater_equal(new_tbl.column("obs_date"),
                                                      pa.scalar(max_obs, pa.date32())))
        if new_tbl.num_rows == 0:
            tally.empty_unit()
            total += before
            continue

        try:
            n, md = merge.merge_and_write(path, new_tbl, mode="merge",
                                          dedup_keys=DEDUP)
        except (PermissionError, OSError) as e:
            # Transient OS-level publish contention (e.g. Windows os.replace WinError 5
            # when an AV scanner / another reader briefly holds the destination). The
            # existing file is left intact; record transient -> the WHOLE run reports
            # 'partial' and this file is retried next tick. NEVER let it crash the run.
            tally.transient_unit(f"{flow}: publish contention — {type(e).__name__}")
            total += before
            del e
            continue
        except DefinitiveError as e:
            # merge refused to publish (would shrink/empty/drop a column or break dedup)
            # for THIS file — a structural problem for this sub-unit. Keep the existing
            # data, record it, and keep going so one bad file can't strand the other 539.
            # WHICH guard refused matters as much as which flow: shrink, empty and
            # column-drop have different causes and different fixes.
            tally.structural_unit(f"{flow}: merge refused — {str(e)[-60:]}")
            total += before
            continue
        total += n
        ways[way] += 1
        if way == "whole" and n > new_tbl.num_rows:
            only_ours[stem] = n - new_tbl.num_rows
        if way != "newest" and not unread:
            _complete(stem, began, path_key)
        # NET-DELTA -> ADDED: this file returned and parsed REAL rows this run
        # (new_tbl is non-empty here), so it is a data-bearing (added) sub-unit even
        # when the boundary re-fetch nets 0 new rows after dedup (merge returns the
        # new TOTAL, not a delta — a quiet steady-state cube re-returns its inclusive
        # boundary obs that dedups away). Counting that as empty_unit() would let a
        # fully-quiet healthy run trip the all-empty structural floor (false
        # DefinitiveError). Only a flow returning NO rows is empty. Mirrors bcb.py.
        tally.added_unit(new_tbl.num_rows)
        if md:
            cursors[stem] = md
            if maxd is None or md > maxd:
                maxd = md

    _close_file()
    _RUN_STOP = None
    print(f"[ecb] merged or unchanged: {ways['changes']} files by the changes since their last answer, {ways['whole']} in whole, "
          f"{ways['newest']} by the newest period only; {len(asked or {})} of {len(pfiles)} files have a complete answer. Old periods "
          f"not read in this pass: {len(not_whole)} {not_whole[:20]}", flush=True)
    print(f"[ecb] files reached: {count['reached']} of {len(pfiles)} in {dl.elapsed_min():.1f} min; requests for old periods that failed: "
          f"{count['failed']}; rows taken back by the ECB and kept here: {count['deleted']:,}; rows that only we hold: "
          f"{sum(only_ours.values()):,} in {len(only_ours)} files {sorted(only_ours.items(), key=lambda x: -x[1])[:10]}; too large to be "
          f"asked in whole: {len(too_large)} {too_large[:20]}", flush=True)
    # A perfectly healthy run can have nearly every file return "nothing newer", so
    # only a TRULY wholesale all-empty/404 window should trip the structural floor.
    return finalize(tally, total, maxd, source=SOURCE, series_cursors=cursors,
                    empty_window_floor=len(pfiles) - 1 + count["unchanged"])      # a proved "nothing changed" is no empty window


def _rewind_bookmark(out_dir: str, pfiles: list, i: int, err) -> None:
    """After a budget cut (err ends with BUDGET_CUT), point the rotation bookmark at the file
    BEFORE pfiles[i]. update() stamped pfiles[i] before its work, and its next pass starts AFTER
    the bookmark, so without this the cut file would come back only a full cycle later.
    Every later file of the pass is deferred (the budget is spent), so no later save overwrites
    this one.

    NEVER when i == 0 (review 2 of PR #365, F1). A file cut while LEADING its pass started at
    minute 0 and still ran out the budget (each attempt about 10 min or more: a slow body that
    then truncates). Rewinding it would make it lead every later pass the same way, attempt
    only itself and defer everything else, for ever (the R313/R784 pin). Without the rewind the
    bookmark stays on it and the rotation moves on."""
    if BUDGET_CUT in str(err) and i > 0 and len(pfiles) > 1:
        save_rotation(out_dir, pfiles[i - 1])
