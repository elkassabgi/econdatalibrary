"""S3 (sdmx_delta) fetcher — Statistics Finland (StatFin), PxWeb API. No key.

Family: PxWeb (JSON-stat2). Statistics Finland's StatFin database is exposed as a
PxWeb tree of ~1,500 tables under
    https://pxdata.stat.fi/PxWeb/api/v1/en/StatFin/<subject>/<table>.px
Each table is a multi-dimensional cube with exactly ONE time variable
(metadata flags it as {"time": true}); its value codes are period strings
(annual "YYYY", monthly "YYYYMmm", quarterly "YYYYQq"/"YYYYKk", ...).

STORAGE (set by jobs/ingest_statfin.py, REUSED verbatim here): ONE parquet per
SUBJECT AREA (the first PxWeb path component) at clean_full/statfin/<subject>.parquet
with the 3-column schema (series_key, obs_date, value):
  series_key : "<subject>:<table_id>:<dim_code>=<value>:...:contentscode=<m>"
               (== table_path.replace('/', ':') + sorted-by-source dim assignments;
                produced by parse_jsonstat2 below, copied from the ingester so the
                key is byte-identical and merge dedups against the existing rows)
  obs_date   : date32 parsed from the table's time period code (parse_date below)
  value      : float64 observation
A subject parquet aggregates EVERY table under that subject; the catalog
(crawled on every pass) maps table -> subject.

DATE-TAIL DELTA (the S3 contract): for each table we
  1. read the table's max(obs_date) ALREADY on disk (derived per-table from the
     existing series_key prefix "<subject>:<table_id>" of the subject parquet),
  2. GET the table metadata, and on the time variable select ONLY period codes whose
     parse_date(code) >= that stored max (re-fetching the boundary period so an
     in-place revision of the latest value is captured; merge dedups the overlap).
     For non-time dimensions we replicate the ingester's MAX_CELLS selection EXACTLY
     (full item lists when small; the SSS/000/TOTAL aggregate + first value when the
     cross-product is huge) so the reconstructed series_key matches what is on disk.
  3. POST the json-stat2 query, parse with the ingester's parser, and merge the new
     rows into the subject parquet via merge.merge_and_write (never write parquet
     ourselves, never shrink). PxWeb REJECTS an empty time selection (HTTP 400), so a
     table that is already current (no period >= stored max would be... impossible,
     since the boundary period itself is always selected) always has >=1 selected
     value; a table that is genuinely up to date simply re-returns its boundary period
     and nets zero new rows after dedup.

HONEST STATUS (Tally + finalize): each TABLE is a sub-unit.
  added_unit(n)     a 200 json-stat2 body that parsed real rows (data flowed) — even
                    if every row is <= the boundary and merge nets 0 new (a healthy
                    idempotent re-run), so a quiet steady state never trips the floor.
  empty_unit()      a table legitimately current/empty (e.g. a tiny non-time cube, or
                    a 400/404 on a table that we do not hold).
  missing_unit()    a 400/404 or a refused query on a table that we hold -> named, partial
  transient_unit()  timeout / 5xx / 429 / network drop  -> whole run becomes 'partial'.
  structural_unit() a 200 with the EXPECTED PxWeb structure gone (no variables / no
                    time variable / 0 rows parsed from a non-trivial 200 body on a
                    previously-populated table) -> DefinitiveError via finalize.
A table that Statistics Finland moved to its archive database StatFin_Passiivi is read there once, under our old id,
and written only when it agrees with our rows (_statfin_archive.MOVED, _compare_moved).
Existing data is always preserved by merge (never shrink). A transient sub-failure
makes the WHOLE run 'partial' (never silent no_change); a structural break raises
DefinitiveError.
"""
from __future__ import annotations
import datetime as dt
import json
import math
import os
import re
import time
from collections import defaultdict, deque

import pyarrow as pa
import pyarrow.compute as pc
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._table_width import Narrow, Width
from ._common import (SWEEP_DAYS, YOUNG_REST_DAYS, Deadline, Tally, finalize, load_rotation, owed_by_list, publisher_list,
                      rest_left, rest_text, retry_after_seconds, rotate_after, sane_since, save_rotation)
from ._statfin_archive import ACCEPTED, MOVED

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

SOURCE = "statfin"
BASE = "https://pxdata.stat.fi/PxWeb/api/v1/en/StatFin"
ARCHIVE_BASE = "https://pxdata.stat.fi/PxWeb/api/v1/en/StatFin_Passiivi"   # ended tables, final values
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DEDUP = ("series_key", "obs_date")

def _backoff(resp, attempt: int) -> float:
    """Seconds to wait after a throttled/5xx response.

    On 429 the SERVER states how long to wait; obeying it is what turns a throttle into a
    recovery instead of an escalating block. Every other status keeps the plain
    exponential backoff. statfin's crawl failed with "statfin crawl ymtu: HTTP 429" after
    exhausting retries that each slept on a guess rather than the stated window
    (CI run 30150817644).
    """
    if getattr(resp, "status_code", None) == 429:
        return retry_after_seconds(resp, default=min(2 ** attempt, 30))
    return min(2 ** attempt, 30)

RATE = 0.3                 # polite delay between table requests
MAX_CELLS = 100_000        # MUST match jobs/ingest_statfin.py so dim selection is identical
TIMEOUT = 90
MAX_ATTEMPTS = 5
# Aggregate codes the ingester collapses huge non-time dimensions to (verbatim).
AGG_CODES = ("SSS", "000", "TOTAL", "TOT", "T", "0", "ALL", "1KP")

# A PxWeb path/id segment is alphanumerics plus _-. and "px" suffixes; nothing that
# could escape the source dir (no separators, no "." / ".." traversal, no drive char).
_SAFE_SEG = re.compile(r"[A-Za-z0-9_.-]+")


def _safe_segment(seg: str) -> bool:
    """True only if `seg` is a single, non-traversing PxWeb path component. The Parquet
    output filename is built from an upstream catalog field; this rejects any value that
    could write outside the source dir ('/', '\\', '..', drive letters, empty)."""
    seg = (seg or "").strip()
    if not seg or seg in (".", ".."):
        return False
    return bool(_SAFE_SEG.fullmatch(seg))


def _contained(path: str, base: str) -> bool:
    """Defense-in-depth: confirm `path` resolves inside `base` before any write. The shared
    publish path (merge.merge_and_write -> blob.write_table_atomic) does NOT enforce this,
    so we assert containment here rather than weaken a shared guard."""
    try:
        real = os.path.realpath(path)
        broot = os.path.realpath(base)
        return os.path.commonpath([real, broot]) == broot
    except (ValueError, OSError):
        return False


# Mis-parsed numeric *category* codes (and PxWeb time-dim heuristic misfires) can land an
# obs_date centuries in the future (year 9999/6000/2584 sentinels). On-disk rows are kept
# verbatim (never our place to rewrite history), but a far-future value must never (a) be
# used as a `>= since_date` delta boundary (that selects NOTHING and freezes the table
# forever) nor (b) be reported as the source's freshness watermark / written into a cursor
# (that would mask a frozen series from health.py's max(cursors)).
_FRESH_HORIZON = dt.date(dt.date.today().year + 80, 12, 31)


def _sane(d: dt.date | None) -> bool:
    """True if `d` is fit to report as a freshness watermark / cursor (not a far-future
    sentinel). Filters only the SIGNAL returned to the orchestrator; data on disk is kept."""
    return d is not None and d <= _FRESH_HORIZON


# --------------------------------------------------------------------------- #
# date / time helpers (copied verbatim from jobs/ingest_statfin.py)
# --------------------------------------------------------------------------- #
def parse_date(s: str) -> dt.date | None:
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
        if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
            return dt.date.fromisoformat(s)
    except (ValueError, TypeError):
        pass
    return None


# Fallback time-dimension names (copied verbatim from jobs/ingest_statfin.py — the
# authoritative signal is the metadata `time: true` flag; these back it up).
TIME_CODES = (
    "vuosi", "tid", "time", "year", "kuukausi", "kk", "period", "quarter",
    "neljännes", "neljannes", "kvartal", "kausi", "viikko", "week", "month",
    "maaned", "datum", "aika", "timeperiod_y", "timeperiod_m", "timeperiod_q",
)


def is_time_dim(code: str, values: list[str]) -> bool:
    """The INGESTER's per-variable time test (copied verbatim from
    jobs/ingest_statfin.py). No longer used to pick the tailed axis — that is
    resolve_time_dim's job in _build_query — but still needed there for
    ingester keep-full PARITY: over MAX_CELLS the ingester keeps every variable
    this test flags at its FULL value list, so the stored series_keys cover it
    and the date-tail must select it identically."""
    if str(code).strip().lower() in TIME_CODES:
        return True
    if values:
        sample = [str(v).strip() for v in values[:8]]
        cur = dt.date.today().year
        sane = sum(1 for v in sample
                   if (d := parse_date(v)) is not None and 1900 <= d.year <= cur + 2)
        if sample and sane >= max(1, int(len(sample) * 0.6)):
            return True
    return False


def parse_jsonstat2(data: dict, table_path: str, meta_time_code: str | None = None) -> list[tuple[str, dt.date, float]]:
    """Parse JSON-stat2 -> (series_key, date, value). Copied from the ingester so the
    series_key is byte-identical to what is already stored (merge dedup relies on it)."""
    results: list[tuple[str, dt.date, float]] = []
    try:
        dim_ids = data.get("id", [])
        dim_sizes = data.get("size", [])
        dims = data.get("dimension", {})
        values = data.get("value", [])
        if not dim_ids or not values:
            return results

        dim_codes: list[list[str]] = []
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
        # Value-first stops a month axis (codes '0'..'11') from outranking a year axis —
        # the name-first defect that froze hagstofa/statfin (MISTAKES R19/R22). parse_date
        # keeps statfin's exact grammar so working tables stay byte-identical.
        time_dim_idx = _pxweb.resolve_time_dim(dim_ids, dim_codes, meta_time_code=meta_time_code, role_time=_pxweb.role_time_of(data), parse_fn=parse_date)

        if time_dim_idx is None:
            return results

        strides = [1] * len(dim_sizes)
        for i in range(len(dim_sizes) - 2, -1, -1):
            strides[i] = strides[i + 1] * dim_sizes[i + 1]

        prefix = table_path.replace("/", ":")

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
            obs_date = parse_date(t_codes[t_pos])
            if obs_date is None:
                continue

            key_parts = [prefix]
            for i, (did, pos) in enumerate(zip(dim_ids, dim_indices)):
                if i == time_dim_idx:
                    continue
                codes_for_dim = dim_codes[i]
                code_val = codes_for_dim[pos] if pos < len(codes_for_dim) else str(pos)
                key_parts.append(f"{did}={code_val}")

            results.append((":".join(key_parts), obs_date, v))
    except Exception:
        # A genuinely malformed body is signalled to the caller as "no rows"; the caller
        # decides structural-vs-empty from the envelope (variables/time present).
        return []
    return results


# --------------------------------------------------------------------------- #
# HTTP with the Transient/Definitive contract
# --------------------------------------------------------------------------- #
def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update(UA)
    return s


def _get_meta(sess, path, base=None):
    """GET a table's metadata. Returns the dict, or None for a 400/404 (table gone —
    legitimately empty for that ONE table). Transient (timeout/5xx/429/drop/bad-json)
    -> TransientError after the retry budget."""
    url = f"{base or BASE}/{path}/"
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.get(url, timeout=TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"statfin GET meta {path}: {last}")
            time.sleep(min(2 ** a, 30)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError as e:
                last = f"bad json: {e}"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"statfin GET meta {path}: {last}")
                time.sleep(min(2 ** a, 30)); continue
        if r.status_code in (400, 404):
            return None  # table/path no longer available — empty for this one table
        if r.status_code in (429, 500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"statfin GET meta {path}: {last}")
            time.sleep(_backoff(r, a)); continue
        raise DefinitiveError(f"statfin GET meta {path}: HTTP {r.status_code}")
    raise TransientError(f"statfin GET meta {path}: {last}")


# Sentinel: the data POST returned 400 because the (restricted) query selected an
# empty/invalid cross-section — treated as "no data for this tail", not transient.
_NO_DATA = object()


def _post_data(sess, path, body, base=None):
    """POST a json-stat2 query. Returns the dict, or _NO_DATA for a 400/403 (the
    restricted selection matched nothing / forbidden), or None for a 404. Transient
    -> TransientError after the retry budget."""
    url = f"{base or BASE}/{path}/"
    last = None
    for a in range(MAX_ATTEMPTS):
        try:
            r = sess.post(url, json=body, timeout=120)
        except (requests.Timeout, requests.ConnectionError) as e:
            last = str(e)[:120]
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"statfin POST {path}: {last}")
            time.sleep(min(2 ** a, 30)); continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError as e:
                last = f"bad json: {e}"
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"statfin POST {path}: {last}")
                time.sleep(min(2 ** a, 30)); continue
        if r.status_code in (400, 403):
            return _NO_DATA
        if r.status_code == 404:
            return None
        if r.status_code in (429, 500, 502, 503, 504):
            last = f"HTTP {r.status_code}"
            if a == MAX_ATTEMPTS - 1:
                raise TransientError(f"statfin POST {path}: {last}")
            time.sleep(_backoff(r, a)); continue
        raise DefinitiveError(f"statfin POST {path}: HTTP {r.status_code}")
    raise TransientError(f"statfin POST {path}: {last}")


# --------------------------------------------------------------------------- #
# catalog + on-disk per-table frontier
# --------------------------------------------------------------------------- #
def _crawl_catalog(sess) -> list[dict]:
    """BFS crawl of the StatFin PxWeb tree -> [{path,id,text}]. Mirrors the ingester's
    crawl so NEW tables are discovered, on every pass (publisher_list)."""
    tables: list[dict] = []
    queue: deque[str] = deque([""])
    while queue:
        path = queue.popleft()
        url = f"{BASE}/{path}" if path else BASE
        last = None
        data = None
        for a in range(MAX_ATTEMPTS):
            try:
                r = sess.get(url, timeout=TIMEOUT)
            except (requests.Timeout, requests.ConnectionError) as e:
                last = str(e)[:120]
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"statfin crawl {path}: {last}")
                time.sleep(min(2 ** a, 30)); continue
            if r.status_code == 200:
                try:
                    data = r.json()
                except ValueError:
                    data = None
                break
            if r.status_code in (400, 404):
                data = None; break
            if r.status_code in (429, 500, 502, 503, 504):
                if a == MAX_ATTEMPTS - 1:
                    raise TransientError(f"statfin crawl {path}: HTTP {r.status_code}")
                time.sleep(_backoff(r, a)); continue
            raise DefinitiveError(f"statfin crawl {path}: HTTP {r.status_code}")
        time.sleep(RATE)
        if not isinstance(data, list):
            continue
        for item in data:
            item_id = item.get("id", "")
            item_type = item.get("type", "l")
            # The id becomes a filesystem path component (subject -> '<subject>.parquet').
            # Reject anything that isn't a single safe segment so a malformed / poisoned
            # catalog can never steer a write outside the source dir.
            if not _safe_segment(item_id):
                continue
            child = f"{path}/{item_id}".lstrip("/")
            if item_type == "t":
                tables.append({"path": child, "id": item_id, "text": item.get("text", "")})
            elif item_type == "l":
                queue.append(child)
    return tables


_WIDTH = Width(SOURCE)                      # what each table held in its last full period (_table_width)


def _table_frontier(out_dir: str, subject: str) -> dict[str, dt.date]:
    """Per-table max(obs_date) for one subject parquet, keyed by table prefix
    '<subject>:<table_id>'. Parsed from the existing series_key, which the ingester
    wrote as '<subject>:<table_id>:<dim>=...'. Empty dict if no parquet yet."""
    path = os.path.join(out_dir, f"{subject}.parquet")
    out: dict[str, dt.date] = {}
    if not blob.exists(path):
        return out
    t = blob.read_table(path)
    if t.num_rows == 0 or "series_key" not in t.column_names:
        return out
    keys = t.column("series_key").to_pylist()
    dates = t.column("obs_date").to_pylist()
    last: dict[str, dt.date] = {}
    for k, d in zip(keys, dates):
        if d is None or not k:
            continue
        if isinstance(d, dt.datetime):
            d = d.date()
        parts = k.split(":")
        if len(parts) < 2:
            continue
        pref = f"{parts[0]}:{parts[1]}"
        cur = out.get(pref)
        if cur is None or d > cur:
            out[pref] = d
        if (k not in last or d > last[k]) and _sane(d):
            last[k] = d
    _WIDTH.read(last, lambda k: ":".join(k.split(":")[:2]), out)
    return out


# --------------------------------------------------------------------------- #
# per-table query (date-tail) — REUSES the ingester's selection logic
# --------------------------------------------------------------------------- #
def _build_query(variables: list[dict], since_date: dt.date | None):
    """Build the json-stat2 query body restricting THE time dimension to codes
    >= since_date (re-fetch the boundary). Non-time dims replicate the ingester's
    MAX_CELLS rule so the reconstructed series_key matches the stored data.

    THE time dimension is picked with the shared value-first resolver
    (core/pxweb.py) fed the SAME inputs parse_jsonstat2 resolves with — the
    authoritative `time: true` code, else highest date-parse-rate, else literal
    name, using this source's parse_date grammar — so the axis restricted to
    ">= since_date" is EXACTLY the axis the parser will key obs_date on. The OLD
    per-variable test (`var.time OR is_time_dim`) could mark BOTH a month axis
    (codes '00'..'12', named "kuukausi") AND the year axis as time: the month
    codes parse to no date, so its ">= since" filter matched nothing and fell
    back to a single arbitrary month code — permanently excluding every other
    month's series from the tail while the run reported a healthy quiet state (a
    silent freeze, and an axis mismatch with the parser).

    Returns (body, time_var_present). If a time var exists but NO code is >= since_date
    the body is None (nothing to ask — PxWeb 400s on an empty selection)."""
    total_cells = 1
    for var in variables:
        total_cells *= max(len(var.get("values", [])), 1)
    small = total_cells <= MAX_CELLS

    # THE time axis, exactly as parse_jsonstat2 will pick it on the response
    # (same authoritative flag, same parse_date grammar, same precedence).
    meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
    time_idx = _pxweb.resolve_time_dim(
        [v.get("code", "") for v in variables],
        [[str(c) for c in (v.get("values") or [])] for v in variables],
        meta_time_code=meta_time_code, parse_fn=parse_date)

    query_vars = []
    time_present = False
    for i, var in enumerate(variables):
        code = var.get("code", "")
        vals = var.get("values", [])
        if not vals:
            continue
        if i == time_idx:
            time_present = True
            if since_date is not None:
                sel = [c for c in vals if (parse_date(c) or dt.date.min) >= since_date]
                if not sel:
                    # boundary already includes max; empty only if max no longer offered
                    # upstream -> fall back to the single newest code so we still probe.
                    sel = vals[-1:]
            else:
                sel = vals  # first-time backfill: full history
            query_vars.append({"code": code, "selection": {"filter": "item", "values": sel}})
        elif small:
            query_vars.append({"code": code, "selection": {"filter": "item", "values": vals}})
        elif ((code == meta_time_code) if meta_time_code is not None
              else is_time_dim(code, vals)):
            # Ingester keep-full PARITY (jobs/ingest_statfin.py query_table): over
            # MAX_CELLS the ingester keeps every variable its own is_time test flags
            # at the FULL value list — e.g. the demoted month axis of a month+year
            # cube — so the stored keys cover all its values. Collapsing it to the
            # aggregate here would tail only a sliver of those stored series.
            query_vars.append({"code": code, "selection": {"filter": "item", "values": vals}})
        else:
            agg = [v for v in vals if str(v).upper() in AGG_CODES]
            selected = agg[:1] if agg else vals[:1]
            query_vars.append({"code": code, "selection": {"filter": "item", "values": selected}})

    if not time_present or not query_vars:
        return None, time_present
    return {"query": query_vars, "response": {"format": "json-stat2"}}, time_present


def _query_table(sess, path, since_date):
    """Date-tail query for one table.

    Returns (rows, outcome) where outcome is one of:
      'data'        rows parsed (>=0) from a real 200 json-stat2 body
      'empty'       table legitimately empty/current (no time var, or a tiny non-time cube)
      'missing'     no metadata: 400/404, or a body without variables
      'refused'     400/403/404 for the query, though the metadata lists the periods
                    (the caller decides on both by what we hold of the table)
      'structural'  a 200 with a real json-stat2 envelope but 0 parseable rows on a
                    table that previously HAD data (since_date is not None)
    Raises TransientError on timeout/5xx/429/network (caller -> partial)."""
    meta = _get_meta(sess, path)
    time.sleep(RATE)
    variables = meta.get("variables", []) if isinstance(meta, dict) else []
    if not variables:
        return [], "missing"

    body, time_present = _build_query(variables, since_date)
    if not time_present:
        # No time dimension -> this table never contributed dated rows; nothing to tail.
        return [], "empty"
    if body is None:
        return [], "empty"

    meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
    t_idx = _pxweb.resolve_time_dim([v.get("code", "") for v in variables],
                                    [[str(c) for c in (v.get("values") or [])] for v in variables],
                                    meta_time_code=meta_time_code, parse_fn=parse_date)
    table = path.replace("/", ":")
    body["query"], *parts = _WIDTH.plan(table, body["query"], variables, variables[t_idx].get("code"), parse_date,
                                        MAX_CELLS)
    resp = _post_data(sess, path, body)
    time.sleep(RATE)
    if resp is None or resp is _NO_DATA:
        if no := _WIDTH.refused(table):
            raise no
        return [], "refused"

    def _part(q):
        got = _post_data(sess, path, {"query": q, "response": {"format": "json-stat2"}})
        time.sleep(RATE)
        return None if got is None or got is _NO_DATA else parse_jsonstat2(got, path, meta_time_code)

    rows = parse_jsonstat2(resp, path, meta_time_code) + _WIDTH.more(table, parts, _part)
    if why := _pxweb.time_in_key(rows, table, meta_time_code):
        raise Narrow(why)
    if rows:
        return rows + _WIDTH.older(table, rows, _part), "data"

    # 0 rows from a 200 json-stat2 body. Distinguish structural break from quiet tail:
    # a real envelope is one that declared dimensions + a value array. For an INCREMENTAL
    # tail (since_date set) on a previously-populated table, a real envelope yielding 0
    # parseable rows is a structural break (the cube's shape/time coding changed). For a
    # first-time full fetch (since_date is None) with an empty value array it is simply a
    # currently-empty table.
    has_envelope = bool(resp.get("id")) and ("value" in resp)
    nonempty_values = bool(resp.get("value"))
    if since_date is not None and has_envelope and nonempty_values:
        return [], "structural"
    return [], "empty"


# --------------------------------------------------------------------------- #
# tables that moved to the archive StatFin_Passiivi (_statfin_archive.MOVED)
# --------------------------------------------------------------------------- #
MOVED_FILE = "_moved_read.json"      # {our table address: what the one reading found}, blob-routed


def _load_moved(out_dir) -> dict:
    """The archive files that were read and agreed. Unreadable or absent -> each is read again, which writes nothing
    twice: the merge dedups."""
    try:
        raw = blob.read_bytes(os.path.join(out_dir, MOVED_FILE))
        d = json.loads(raw.decode("utf-8")) if raw is not None else {}
        return d if isinstance(d, dict) else {}
    except Exception:                                                # noqa: BLE001
        return {}


def _stored_rows(path: str, pref: str) -> dict:
    """{(series_key, obs_date): value} of one table '<subj>:<table_id>' in the subject parquet."""
    out = {}
    if blob.exists(path):
        for b in blob.iter_batches(path, columns=["series_key", "obs_date", "value"]):
            t = pa.Table.from_batches([b]) if isinstance(b, pa.RecordBatch) else b
            t = t.filter(pc.starts_with(t.column("series_key"), pattern=pref + ":"))
            out.update(zip(zip(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist()),
                           t.column("value").to_pylist()))
    return out


def _compare_moved(tpath: str, rows: list, stored: dict) -> tuple[list, dict, str | None]:
    """Compare the archive's rows with ours. Returns (rows to write, counts, reason to write nothing or None).

    The archive can give the dimensions in another order than the live table did. A key with the same parts is
    written under OUR key. Nothing is written when no point is common, when the archive has a series that we do not
    know (its names changed, and a write would double the table), or when a common value differs - until a person
    accepts the archive's values in ACCEPTED."""
    pref = tpath.replace("/", ":")
    ours = {frozenset(k[len(pref) + 1:].split(":")): k for k, _d in stored}
    common = differ = 0
    unknown, write, example = set(), [], ""
    for k, d, v in rows:
        key = ours.get(frozenset(k[len(pref) + 1:].split(":")))
        if key is None:
            unknown.add(k)
            continue
        have = stored.get((key, d))
        if have is not None:
            common += 1
            if math.isclose(have, v, rel_tol=1e-9, abs_tol=1e-12):
                continue
            differ += 1
            example = example or f"{key} {d}: ours {have}, archive {v}"
        write.append((key, d, v))
    counts = {"archive": len(rows), "stored": len(stored), "common": common, "differ": differ,
              "new": len(write) - differ, "unknown_series": len(unknown)}
    why = None
    if not common:
        why = "no point in common with our rows"
    elif unknown:
        why = f"{len(unknown)} series of the archive are not ours, e.g. {min(unknown)}"
    elif differ and tpath not in ACCEPTED:
        why = f"{differ} of {common} common values differ, e.g. {example}"
    return ([] if why else write), counts, why


def _read_moved(sess, tpath: str, path: str) -> tuple[list, dict, str | None]:
    """Read one archive file completely and compare it (see _compare_moved). Raises TransientError like _query_table."""
    where = MOVED[tpath]
    meta = _get_meta(sess, where, ARCHIVE_BASE)
    time.sleep(RATE)
    variables = meta.get("variables", []) if isinstance(meta, dict) else []
    if not variables:
        return [], {}, f"no metadata at {ARCHIVE_BASE}/{where}"
    body, _time_present = _build_query(variables, None)
    if body is None:
        return [], {}, "the archive file has no time dimension"
    resp = _post_data(sess, where, body, ARCHIVE_BASE)
    time.sleep(RATE)
    if resp is None or resp is _NO_DATA:
        return [], {}, "the archive refused the query"
    rows = parse_jsonstat2(resp, tpath, next((v.get("code") for v in variables if v.get("time") is True), None))
    return _compare_moved(tpath, rows, _stored_rows(path, tpath.replace("/", ":")))


# --------------------------------------------------------------------------- #
# contract entry point
# --------------------------------------------------------------------------- #
CYCLE_FILE = "_cycle.json"


def _load_cycle(out_dir) -> dict:
    """{visited: [subjects visited since the last complete cycle]}. Unreadable or absent -> a new
    cycle: every subject is owed again, which costs extra passes and never skips one."""
    try:
        raw = blob.read_bytes(os.path.join(out_dir, CYCLE_FILE))
        d = json.loads(raw.decode("utf-8")) if raw is not None else {}
        return d if isinstance(d, dict) else {}
    except Exception:                                                # noqa: BLE001
        return {}


# A subject that failed on this many CONSECUTIVE attempts is quarantined: still attempted and tallied
# on every pass (the source stays partial and names it), but it no longer holds the cycle open.
# Without it, one subject that breaks for good was never visited, the cycle never closed, and every
# other subject was skipped for ever (review R1111; the shared RotationCycle has the same rule).
# After such a close the other subjects REST for SWEEP_DAYS: a partial source is due on every run, and a
# table that is gone for good must not cost a full sweep each time (RotationCycle, "THE REST").
QUARANTINE_AFTER = 2


def _save_cycle(out_dir, visited, prev: dict, failing: dict | None = None, from_old=()) -> None:
    """Written per subject, like the rotation bookmark (R273: a save only at the end is exactly
    what the orchestrator's kill destroys). Swallows failures: losing it re-owes the cycle."""
    d = {k: v for k, v in prev.items() if k not in ("visited", "failing", "from_old_list")}
    d["visited"] = sorted(visited)
    if from_old:
        d["from_old_list"] = sorted(from_old)
    d["failing"] = dict(sorted((failing or {}).items()))
    try:
        blob.write_bytes_atomic(os.path.join(out_dir, CYCLE_FILE),
                                json.dumps(d, indent=1).encode("utf-8"))
    except Exception:                                                # noqa: BLE001
        pass


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    sess = _session()

    tally = Tally()
    tables = publisher_list(out_dir, lambda: _crawl_catalog(sess), tally, SOURCE)
    if not tables:
        raise DefinitiveError(f"statfin: catalog crawl returned 0 tables (PxWeb tree gone?)")

    # Group tables by subject area (first path component) == subject parquet file.
    # `subj` is the output filename stem; a kept list can be used after a failed crawl, so
    # re-validate here (not just at crawl time) — a poisoned/stale cache must not be able to
    # write '<subj>.parquet' outside the source dir.
    by_subject: dict[str, list[dict]] = defaultdict(list)
    for t in tables:
        subj = (t.get("path", "").split("/") or ["root"])[0] or "root"
        if not _safe_segment(subj):
            continue
        by_subject[subj].append(t)
    # WHAT WE HOLD IS ASKED TOO, not only what StatFin lists (2026-12-23). The list
    # is StatFin's own of today: a table that left it was never asked and stood still in silence. Here a subject that
    # left the list with all its tables; in the loop, the single tables.
    for name in blob.list_parquets(out_dir):
        if _safe_segment(name[:-len(".parquet")]):
            by_subject.setdefault(name[:-len(".parquet")], [])
    moved_done = _load_moved(out_dir)

    total_rows = 0
    global_max: dt.date | None = None
    cursors: dict[str, str] = {}   # table prefix '<subj>:<table_id>' -> max obs_date written

    # BOUND ITSELF BELOW THE ORCHESTRATOR'S CAP, AND ROTATE.
    # Measured in the 2026-08-02 cloud run: statfin was killed by the 45-minute hard
    # timeout, as were stat_estonia and worldbank_wdi — three sources burning ~135 of the
    # run's ~262 minutes and then being interrupted. Only 20 sources were attempted all
    # day, so a "daily" source is really touched about every fifth day (dst had gone 8).
    #
    # Being killed and yielding are different events: the kill runs no cleanup and, worse,
    # the subject list is `sorted(...)` — a FIXED order. A bound over a fixed order is a
    # truncation, not a budget (R190): every run re-walked the same prefix and the tail
    # subjects were never reached at all, no matter how many runs went by.
    #
    # So: stop at 30 minutes, under the 45-minute cap, and resume after the subject the
    # last run finished. Per-subject merges already land inside the loop, so a stop keeps
    # everything done so far; rotation is what makes the remainder actually arrive.
    budget_min = float(os.environ.get("STATFIN_BUDGET_MIN", "30"))
    dl = Deadline(minutes=budget_min)
    _WIDTH.deadline = dl
    subjects = rotate_after(sorted(by_subject.keys()), load_rotation(out_dir))
    stopped_early = False
    last_subj = ""
    # THE ROTATION CYCLE (R303, 2026-09-23). `ok` now means "every subject was visited since the
    # last `ok`", not "this pass stopped somewhere". Measured: the 2026-09-05 run (33988619740)
    # reached 28 of 134 subjects (pthi..ton) in its 30-minute budget and reported `ok`, so the
    # next run waited the monthly cadence (0.9 x 28 = 25.2 days) and took the next 28. A full
    # rotation took ~5 such runs, ~125 days, against an 84-day data clock. StatFin updated all 8
    # kbar tables to 2026M08 on 2026-08-25; kbar (sorted index 35) was among the 106 skipped, and
    # R2 still ends it at 2026-07-01.
    # A pass that stops before the cycle is complete books every subject not yet visited IN THIS
    # CYCLE as deferred, so it reads `partial`. SCHEDULING, as base.is_due actually does it: a
    # `partial` never advances last_success, so once statfin is due it stays due on EVERY run
    # (twice daily, ~35 min and ~8 GB peak each, measured on 33988619740) until a pass completes
    # the cycle - about 5 runs, ~2.5 days. That pass is `ok`, last_success moves, and the next
    # cycle starts 25.2 days later. Worst subject age: ~28 days, not ~125.
    cycle = _load_cycle(out_dir)
    resting = rest_left(cycle.get("resting_since"), SWEEP_DAYS)
    if cycle.get("resting_since") and not resting:
        print(f"[{SOURCE}] the rest is over, every subject is owed again", flush=True)
        cycle = {k: v for k, v in cycle.items() if k not in ("resting_since", "visited")}
    visited = set(cycle.get("visited") or []) & set(subjects)
    fl = cycle.get("failing")
    failing = ({s: n for s, n in fl.items() if s in set(subjects) and isinstance(n, int)}
               if isinstance(fl, dict) else {})
    # what was visited from a kept list is owed again when the list comes (the rule of RotationCycle too)
    visited, from_old = owed_by_list(subjects, visited, cycle.get("from_old_list") or [],
                                     {s for s, n in failing.items() if n >= QUARANTINE_AFTER}, tally.old_list, resting)
    resumed = bool(visited)                      # this pass leaves these subjects out
    rested = set(visited) if resting else set()  # not asked since the rest began
    failed_now: set = set()

    for subj in subjects:
        if subj in visited:
            # Visited this cycle: no work owed. Re-walking done subjects spent the budget on them
            # (the ssb/abs review, R1105 P1, found the same shape in the shared helper). Its rows
            # still count toward the reported total, which is served as obs_count (AR-123).
            total_rows += blob.row_count(os.path.join(out_dir, f"{subj}.parquet"))
            continue
        if dl.spent():
            stopped_early = True
            owed = [s for s in subjects if s not in visited]
            print(f"[{SOURCE}] budget of {budget_min:.0f} min spent after "
                  f"{dl.elapsed_min():.1f} min — stopped after subject {last_subj!r}; "
                  f"{len(owed)} of {len(subjects)} subject(s) not yet visited this cycle",
                  flush=True)
            for rest in owed:
                tally.deferred_unit(f"{rest} ({len(by_subject[rest])} tables)")
            break
        last_subj = subj
        fails_before = tally.transient + tally.structural
        # Written per sub-unit, not once at the end. The orchestrator's 45-minute cap
        # KILLS a source rather than breaking its loop, so an end-of-function save is
        # exactly what a kill destroys — which is why stat_estonia had never written a
        # _rotation.json at all while worldbank_wdi and hagstofa each wrote their first
        # one the moment they stopped being killed (R273). Relying on not being killed
        # to persist the state whose purpose is surviving a kill is circular.
        save_rotation(out_dir, subj)
        subj_tables = by_subject[subj]
        path = os.path.join(out_dir, f"{subj}.parquet")
        before = blob.row_count(path)
        frontier = _table_frontier(out_dir, subj)
        listed = {":".join(t.get("path", "").split("/")[:2]) for t in subj_tables}
        # what moved to the archive is read there, below: its old address answers no more
        unlisted = [p for p in (q.replace(":", "/", 1) for q in sorted(set(frontier) - listed)) if p not in MOVED]
        if unlisted:
            print(f"[{SOURCE}] {subj}: {len(unlisted)} table(s) held and not in StatFin's list, asked too: "
                  f"{', '.join(unlisted)}", flush=True)
            subj_tables = subj_tables + [{"path": p} for p in unlisted]

        # Seed cursors from the on-disk frontier so an untouched table still reports its
        # real freshness (a frozen table can't hide behind the unit-level max). A corrupt
        # far-future on-disk max (mis-parsed category code -> year 9999/6000 sentinel) is
        # NOT written into the cursor — otherwise it would mask a frozen series from
        # health.py's max(cursors). On-disk rows themselves are kept untouched.
        for pref, d in frontier.items():
            if not _sane(d):
                continue
            cursors[pref] = d.isoformat()
            if global_max is None or d > global_max:
                global_max = d

        # Accumulate all NEW rows for this subject, then ONE merge into the subject file.
        s_keys: list[str] = []
        s_dates: list[dt.date] = []
        s_vals: list[float] = []
        gone = {m for m in MOVED if m.split("/")[0] == subj} - {t.get("path", "") for t in subj_tables}

        for t in subj_tables:
            tpath = t.get("path", "")
            if not tpath:
                continue
            pref = tpath.replace("/", ":")          # '<subj>:<table_id>'
            # None => never-seen table: full backfill. A corrupt far-future stored max
            # (year 9999/6000 sentinel) would make the `>= since_date` time filter select
            # NOTHING and freeze the table forever; sane_since() returns None for such a
            # value, falling back to a full re-pull instead of a frozen delta.
            since_date = sane_since(frontier.get(pref))
            try:
                rows, outcome = _query_table(sess, tpath, since_date)
                _WIDTH.book(tally, pref)
            except Narrow as e:
                e.book(tally)
                continue
            except TransientError:
                # One flaky table can't strand the subject; record & keep going -> partial.
                tally.transient_unit(tpath)          # named: an unnamed failure cannot be acted on
                continue

            if outcome == "structural":
                tally.structural_unit(tpath)         # finalize() -> DefinitiveError
                continue
            if outcome == "empty":
                tally.empty_unit()
                continue
            if outcome == "missing" and tpath in MOVED:
                gone.add(tpath)                      # a cached list still has it: read the archive below
                continue
            if outcome in ("missing", "refused"):
                tally.missing_unit(SOURCE, tpath, "HTTP 400 or 404, or metadata without variables"
                                   if outcome == "missing" else "query refused (HTTP 400, 403 or 404)",
                                   held=pref in frontier, refused=outcome == "refused")
                continue

            # outcome == 'data': rows parsed from a real 200 body (data flowed). All parsed
            # rows are kept on disk; only a SANE date may advance the reported watermark /
            # cursor (a category code mis-parsed as a far-future year must not pose as fresh).
            tmax = None
            for key, d, v in rows:
                s_keys.append(key); s_dates.append(d); s_vals.append(v)
                if _sane(d) and (tmax is None or d > tmax):
                    tmax = d
            if tmax is not None:
                prev = cursors.get(pref)
                if prev is None or tmax.isoformat() > prev:
                    cursors[pref] = tmax.isoformat()
                if global_max is None or tmax > global_max:
                    global_max = tmax
            # Count as a successful sub-unit even if it nets 0 after dedup (healthy
            # idempotent re-run) so a quiet steady state never trips the all-empty floor.
            tally.added_unit(len(rows))

        moved_now = {}
        for tpath in sorted(gone):
            pref = tpath.replace("/", ":")
            if tpath in moved_done or pref not in frontier:
                continue                             # read before (the archive is final), or never ours
            try:
                rows, counts, why = _read_moved(sess, tpath, path)
            except TransientError:
                tally.transient_unit(f"{tpath}: archive file {MOVED[tpath]} did not come")
                continue
            print(f"[{SOURCE}] {tpath} from StatFin_Passiivi/{MOVED[tpath]}: {counts}"
                  f"{' - NOT WRITTEN: ' + why if why else ''}", flush=True)
            if why:
                tally.transient_unit(f"{tpath}: archive not written, {why}")
                continue
            for key, d, v in rows:
                s_keys.append(key); s_dates.append(d); s_vals.append(v)
                if _sane(d) and d.isoformat() > cursors.get(pref, ""):
                    cursors[pref] = d.isoformat()
                if _sane(d) and (global_max is None or d > global_max):
                    global_max = d
            tally.added_unit(len(rows))
            moved_now[tpath] = {"read": dt.date.today().isoformat(), "from": MOVED[tpath], **counts}

        # Merge this subject's new rows (one atomic publish per subject file).
        if s_vals:
            # Defense-in-depth: the shared publish path does not assert containment, so
            # confirm the write target resolves inside the source dir before merging. `subj`
            # is already allowlisted above; this catches any residual path-escape.
            if not _contained(path, out_dir):
                raise DefinitiveError(f"statfin: refusing write outside source dir: {path}")
            new_tbl = pa.table({
                "series_key": pa.array(s_keys, pa.string()),
                "obs_date":   pa.array(s_dates, pa.date32()),
                "value":      pa.array(s_vals, pa.float64()),
            })
            # merge_and_write creates the file when absent and dedups against existing rows.
            n, _ = merge.merge_and_write(path, new_tbl, mode="merge", dedup_keys=DEDUP)
            total_rows += n
        else:
            total_rows += before
        if moved_now:                                # only after the merge: a kill before it reads the file again
            moved_done.update(moved_now)
            blob.write_bytes_atomic(os.path.join(out_dir, MOVED_FILE),
                                    json.dumps(moved_done, indent=1, sort_keys=True).encode("utf-8"))
        # VISITED only once the subject's tables all finished without a failure (the stat_latvia
        # review, R1103 P2, found the same flaw there): marked at the start, a subject whose tables
        # failed counted as done, and the next pass could close the cycle as `ok` without it.
        if tally.transient + tally.structural == fails_before:
            visited.add(subj)
            if tally.old_list:
                from_old.add(subj)
            failing.pop(subj, None)
        else:
            visited.discard(subj)
            if subj not in failed_now:
                failed_now.add(subj)
                failing[subj] = failing.get(subj, 0) + 1
        _save_cycle(out_dir, visited, cycle, failing, from_old & visited)

    # Save the bookmark even after a COMPLETE pass: it is then the last subject in order
    # and the next run wraps to the top through this same path, so there is no branch that
    # could quietly stop rotating.
    if last_subj:
        save_rotation(out_dir, last_subj)
    quarantined = {s for s, n in failing.items() if n >= QUARANTINE_AFTER}
    # Every failure but one is booked inside a subject, so a failed non-quarantined subject is unvisited and holds the
    # cycle open by itself. The one is the list: a pass with a kept list closes nothing (owed_by_list).
    if tally.old_list:
        if resting and visited:
            tally.rest = rest_text(len(visited), cycle["resting_since"], SWEEP_DAYS)
    elif (rested and not (set(subjects) - visited)
          and not rest_left(cycle["resting_since"], YOUNG_REST_DAYS)):
        # The last lost subject came back, and this pass asked it only. An `ok` would make every other subject wait
        # the whole cadence more: this pass is partial, the rest is over, every subject is owed (RotationCycle.wake).
        for s in subjects:
            if s in rested:
                tally.deferred_unit(f"{s} ({len(by_subject[s])} tables)")
        print(f"[{SOURCE}] nothing is lost any more, but {len(rested)} subject(s) were not asked since "
              f"{cycle['resting_since']}: this pass is partial and every subject is owed", flush=True)
        _save_cycle(out_dir, set(), {k: v for k, v in cycle.items()
                                     if k not in ("resting_since", "closed_over_quarantined")}, failing)
    elif not (set(subjects) - visited - quarantined):
        # every subject visited since the last complete cycle: this pass may say `ok`. NOT on a
        # pass with a failed table: that pass is `partial`/red anyway, and resetting here would
        # start a fresh ~5-run cycle when one clean pass would have closed this one (review AR-119)
        # - EXCEPT a quarantined subject, which would otherwise freeze the rest for good (R1111).
        # A non-quarantined subject that failed now is unvisited, so it holds the cycle open.
        done = {"completed_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        after = set()
        if quarantined:
            after = set(subjects) - quarantined
            # a rest that already runs keeps its first dates, or it would never end
            done = ({k: cycle[k] for k in ("completed_utc", "resting_since") if k in cycle} if resting
                    else {**done, "resting_since": done["completed_utc"]})
            done["closed_over_quarantined"] = sorted(quarantined)
            print(f"[{SOURCE}] cycle closed over {len(quarantined)} subject(s) that failed "
                  f"{QUARANTINE_AFTER}+ passes in a row: {sorted(quarantined)[:5]} - still attempted "
                  f"every pass and keeping the source partial; every other subject is refreshed after "
                  f"{SWEEP_DAYS:g} days from {done.get('resting_since')}",
                  flush=True)
            if after:
                tally.rest = rest_text(len(after), done["resting_since"], SWEEP_DAYS)
        _save_cycle(out_dir, after, done, failing)
    elif resting and visited:
        tally.rest = rest_text(len(visited), cycle["resting_since"], SWEEP_DAYS)

    last_obs = global_max.isoformat() if global_max else (since or None)
    # Sub-units == tables; contract floor is (#subunits - 1). Active-but-quiet tables are
    # counted added_unit (data flowed), so the floor only trips on a true wholesale outage
    # where EVERY table returned empty AND none added.
    #
    n_subunits = sum(len(v) for v in by_subject.values())
    # A pass that asks only what an earlier pass left cannot see such an outage at all: its few tables can all be
    # missing on a day when StatFin is well (as in stat_slovenia). A pass that BEGINS a cycle and that the budget
    # stopped can: more than 10 tables, all empty, is an outage, and it must stop the pass (finalize's own number).
    floor = tally.attempted + 1 if resumed else 10 if stopped_early else max(n_subunits - 1, 1)
    return finalize(tally, total_rows, last_obs, source=SOURCE,
                    series_cursors=cursors, empty_window_floor=floor)
