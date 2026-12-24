"""S4 fetcher — Eurostat (one of the four named giants, ~7,600 datasets, ~6.1B obs).

Change-feed: the dissemination catalogue TOC
  https://ec.europa.eu/eurostat/api/dissemination/catalogue/toc/txt
is a tab-separated, quoted table whose columns are
  title | code | type | last update of data | last table structure change | data start | data end | values
Rows of type `dataset`/`table` are real datasets; `folder` rows are not. The
"last update of data" cell (DD.MM.YYYY) is the per-dataset vintage: re-fetch only
codes whose lastUpdate moved (plus new codes, plus any flow whose last run was
partial/failed/empty/absent).

Per changed flow: incremental SDMX-CSV pull
  .../sdmx/2.1/data/<code>/?format=SDMX-CSV&startPeriod=<last_obs+tail>
merged into clean_full/eurostat/<CODE>.parquet (series_key, obs_date, value).

OLD YEARS ARE REVISED TOO (2026-12-24). That tail names the newest year only, so a revision of an older year never came:
in namq_10_gdp 3,990,484 of 8,303,320 stored values were not Eurostat's, in une_rt_m 70,526 of 764,972. So a flow that is
due is asked in WHOLE when Eurostat's list gives it at most WHOLE_MAX_VALUES values and the pass has not yet asked for
WHOLE_VALUES_PER_PASS, nor run for WHOLE_MINUTES (in the 14 days to 2026-12-24: 1,357 of the 1,522 flows that moved, 217 M values). The larger ones get
the tail as before, are named in the log, and are read in whole by the desktop lane. _whole.json says which release of each
flow this fetcher read in whole; _lane_whole.json is the lane's own record of the same form: one writer for each file.

STABLE series_key — the load-bearing fix:
  The SDMX-CSV columns are DATAFLOW, `LAST UPDATE`, <dims...>, TIME_PERIOD,
  OBS_VALUE, OBS_FLAG, CONF_STATUS. The legacy ingest joined ALL non-time/value
  columns as `k=v`, so `LAST UPDATE` (a SPACE, which slipped past the LAST_UPDATE
  underscore skip-set) AND OBS_FLAG/CONF_STATUS leaked into the key:
      LAST UPDATE=13/05/26 11:00:00:freq=A:...:OBS_FLAG=e
  Because `LAST UPDATE` changes EVERY release, every series got a brand-new key on
  every publish -> the whole file duplicated. Here the key is built from the
  DIMENSION columns only (everything strictly between `LAST UPDATE` and
  TIME_PERIOD), so it is STABLE across releases. lastUpdate is carried in the
  change-feed sidecar, not the key. See the RE-KEY data-op note in
  giant_changed_units.py for the existing-data migration (designed, NOT executed).
"""
from __future__ import annotations

import csv
import datetime as _dt
import gzip
import io
import json
import os
import re
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc

from ..base import Result
from ... import blob, config
from ...errors import DefinitiveError, TransientError
from . import _giant
from ._giant import http_get

TOC_URL = "https://ec.europa.eu/eurostat/api/dissemination/catalogue/toc/txt"
DATA_URL = ("https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/"
            "{code}/?format=SDMX-CSV")
GZIP_MAGIC = bytes([0x1F, 0x8B])   # a .csv.gz body served with a CSV Content-Type

# A FLOW THIS BIG CANNOT BE PARSED ON A 16 GB RUNNER, AND FINDING OUT BY TRYING KILLS THE RUN.
# Un-breaking the gzip bodies (below) made the giants parse for the first time, and the very
# first forced run OOM-died on one: [mem] avail fell 1221MB -> 26MB and GitHub cancelled the
# job at flow ~125 of 400, discarding 12.3M rows of real progress because an OOM kill skips
# save_state. migr_asyrescra alone is 213,650,346 observations.
#
# tools/audit_cloud_capacity.py calibrates this from OBSERVED CI deaths, not theory: bis
# destroyed a runner at a 36,379,671-row file and bls at 66,161,839, while abs and adb
# survived at ~3M. The ceiling here sits well under the smallest observed kill and above
# ef_oga_main (9,009,130 observations), which parses fine.
#
# The count is taken by STREAMING the decompressed bytes and counting newlines - bounded
# memory, no arrays - so the decision costs time on a giant flow and nothing on a normal one.
# It has to PREVENT the parse: _giant's per-flow handler catches exceptions, and a process
# that is killed raises nothing. Ledger R473.
NEWLINE_BYTE = bytes([0x0A])
CR_BYTE = bytes([0x0D])
CRLF_BYTES = bytes([0x0D, 0x0A])
# The variable is for a desktop campaign only. Not measured: the peak memory of a body over 20,000,000 lines.
# A flow booked too_big under the lower ceiling is tried again as soon as the ceiling covers its size.
MAX_FLOW_ROWS = int(os.environ.get("AQUEDUCT_EUROSTAT_MAX_ROWS") or 20_000_000)
WHOLE_MAX_VALUES = 2_000_000          # a due flow up to this size is asked in whole
WHOLE_VALUES_PER_PASS = 30_000_000    # 56 M on the largest day of 2026-12-11..24, 15 M on an average one; the rest gets the tail
WHOLE_SHARE = 0.80                    # an answer with less of the values in the list, or of our rows, is not booked as whole
WHOLE_FILE, LANE_FILE = "_whole.json", "_lane_whole.json"     # {code: {"vintage", "utc"}} next to the data
WHOLE_MINUTES = 15                    # no new request for a whole dataset after this time of the pass; the unit has a hard limit of 45 minutes
WHOLE_TIMEOUT = 180                   # seconds, one try; then the newest year
_WHOLE: dict = {"left": 0, "until": 0.0, "read": {}, "tail_only": []}       # this pass; reset by _run
QUEUED_WHOLE = 2                      # so many tickets for a whole dataset, then the newest year is asked
_TICKETS: dict = {}                                                         # this pass: flow -> tickets for its whole dataset; reset by _run
CSV_ACCEPT = "text/html,*/*"   # Eurostat ignores Accept; format is in the query
RATE = 1.0
TIMEOUT = 600

# Columns that are NEVER part of the (stable) series_key. `LAST UPDATE` (space) is
# the critical one — it changes every release. OBS_FLAG/CONF_STATUS/OBS_STATUS are
# per-observation attributes, not series identity. DATAFLOW/TIME_PERIOD/OBS_VALUE
# are structural. Matched case-insensitively and also with '_'<->' ' normalized.
# The STRUCTURAL PREFIX of an SDMX-CSV row — the columns that precede the dimensions. Only
# these may be removed positionally; everything else before TIME_PERIOD is a dimension, even
# when its name collides with an observation/attribute name.
_STRUCTURAL = {"DATAFLOW", "STRUCTURE", "STRUCTURE_ID", "STRUCTURE_NAME", "ACTION",
               "LAST UPDATE", "LAST_UPDATE"}

_NON_KEY = {
    "DATAFLOW", "STRUCTURE", "STRUCTURE_ID", "STRUCTURE_NAME", "ACTION",
    "LAST UPDATE", "LAST_UPDATE", "TIME_PERIOD", "TIME", "PERIOD", "DATE",
    "OBS_VALUE", "VALUE", "OBS_FLAG", "OBS_STATUS", "CONF_STATUS", "FLAG",
}


def _norm(col: str) -> str:
    return col.strip().upper().replace(" ", "_")


def _parse_toc(text: str) -> dict:
    """Return {code: {"vintage": <DD.MM.YYYY str>, "filename": <CODE.parquet>, "end": <last period>,
    "values": <number of observations, or None>}}."""
    out = {}
    reader = csv.reader(io.StringIO(text), delimiter="\t", quotechar='"')
    header = next(reader, None)
    if not header:
        raise DefinitiveError("eurostat TOC: empty header")
    cols = [c.strip().strip('"').lower() for c in header]
    try:
        i_code = cols.index("code")
        i_type = cols.index("type")
        i_upd = cols.index("last update of data")
    except ValueError as e:
        raise DefinitiveError(f"eurostat TOC: missing expected column ({e}); columns={cols}")
    i_end = cols.index("data end") if "data end" in cols else None
    i_val = cols.index("values") if "values" in cols else None

    def _at(row, i):
        return row[i].strip().strip('"').strip() if i is not None and len(row) > i else ""
    for row in reader:
        if len(row) <= max(i_code, i_type, i_upd):
            continue
        code = row[i_code].strip().strip('"')
        typ = row[i_type].strip().strip('"').lower()
        upd = row[i_upd].strip().strip('"')
        if typ not in ("dataset", "table") or not code:
            continue
        n = _at(row, i_val)
        out[code] = {"vintage": upd or "", "filename": code.upper() + ".parquet", "end": _at(row, i_end),
                     "values": int(n) if n.isdigit() else None}
    return out


def fetch_catalog() -> dict:
    raw = http_get(TOC_URL, CSV_ACCEPT, 120, rate=RATE)
    if raw is None:
        # 4xx on the TOC is unusual; treat the catalogue as undeterminable -> empty
        # so run_giant raises a transient (never a false 'no flows changed').
        return {}
    return _parse_toc(raw.decode("utf-8", errors="replace"))


def _build_key(row: dict, dim_cols: list[str]) -> str:
    return ":".join(f"{c}={row[c]}" for c in dim_cols if row.get(c))


class TooBigForRunner(Exception):
    """This flow's decompressed body is past what a 16 GB runner can hold (R473). `rows` is the
    row count the body holds, so the flow can be booked with its size (run_giant's `too_big`)."""

    def __init__(self, message: str, rows: "int | None" = None):
        super().__init__(message)
        self.rows = rows


# THE PARSER VERSION a `too_big` booking is made under. A flow booked too big is not fetched again
# until the row ceiling covers its size or this number changes (_giant._too_big_rearmed): raise it
# when the parser stops holding the whole body in memory, so the booked flows are tried again.
PARSE_VERSION = 1


def _gz_line_count(content: bytes) -> int:
    """Rows in a gzip body, counted by STREAMING - constant memory, no arrays built.

    Counting costs a second decompression on flows we go on to parse, which is cheap
    relative to parsing them, and nothing at all on the giants we defer.
    """
    n = 0
    with gzip.GzipFile(fileobj=io.BytesIO(content)) as fh:
        while True:
            chunk = fh.read(8 << 20)
            if not chunk:
                break
            n += chunk.count(NEWLINE_BYTE)
    return max(0, n - 1)          # minus the header line


def _parse_csv(content: bytes):
    """Parse Eurostat SDMX-CSV -> (keys, dates, values) with a STABLE series_key.
    Returns (None, "structural") if a non-trivial body parsed 0 usable rows."""
    # EUROSTAT SOMETIMES SERVES A .csv.gz AND DOES NOT SAY SO. For large extractions the
    # API hands back the pre-generated bulk file: HTTP 200, Content-Type
    # application/vnd.sdmx.data+csv, Content-Disposition naming estat_<code>_en.csv.gz,
    # and NO Content-Encoding header - so requests does not decompress and the body
    # arrives as raw DEFLATE. Decoding that as utf-8 yields binary, and a lone CR inside
    # it is exactly the "new-line character seen in unquoted field" that killed the
    # 2026-08-24 run at flow ~51 of 400, abandoning the other ~350.
    #
    # The quieter half of the same bug matters more: whether it RAISES depends on whether
    # the first LF or the first lone CR comes first in the compressed stream, because
    # DictReader.fieldnames reads only to the first LF. migr_asyrescra (CR at 46, LF at
    # 366) raises; ef_oga_main (LF at 334, CR at 559) does not - it yields junk
    # fieldnames, finds no TIME_PERIOD column, returns (None, None, None) and the caller
    # marks the flow `structural` PERMANENTLY, with no error line anywhere. Measured:
    # ef_oga_main is 67,622,364 gzip bytes -> 1,324,771,242 bytes of clean CSV ->
    # 9,009,130 observations, the exact count Eurostat's own TOC advertises.
    #
    # Confirmed end-to-end against the live publisher 2026-08-24: migr_asyrescra returns
    # 661,045,036 bytes, Content-Encoding None, body gzip, filename estat_migr_asyrescra_en
    # .csv.gz. The pre-fix path raises on it; this path parses 213,650,346 observations.
    # That is one flow - the one that aborted a 400-flow sweep after 50.
    #
    # Decompress on the MAGIC BYTES, and leave csv's newline handling alone. Normalising
    # or stripping CRs, or pre-splitting the lines, was measured against the real failing
    # bytes: each recovers 0 of those 9,009,130 rows and converts the loud crash into the
    # silent `structural` mislabel above. Stream it rather than gzip.decompress() - these
    # bodies expand ~20x and materialising both a 1.3 GB bytes and a 1.3 GB str is
    # gratuitous. newline="" is correctness, not decoration: TextIOWrapper's default would
    # translate CR to LF inside quoted fields and alter values.
    if content[:2] == GZIP_MAGIC:
        rows = _gz_line_count(content)
        if rows > MAX_FLOW_ROWS:
            raise TooBigForRunner(
                f"gzip body holds ~{rows:,} rows, over the {MAX_FLOW_ROWS:,} ceiling for a "
                f"16 GB runner; deferred rather than parsed (R473)", rows=rows)
        reader = csv.DictReader(io.TextIOWrapper(
            gzip.GzipFile(fileobj=io.BytesIO(content)),
            encoding="utf-8-sig", errors="replace", newline=""))
    else:
        # THE SAME CEILING FOR A PLAIN BODY (2026-09-14). The guard above only ever looked at
        # gzip bodies, but Eurostat also answers large extractions as PLAIN CSV: demo_r_mweek3
        # with startPeriod=2026 came back as 128,392,331 bytes of uncompressed CSV. A plain body
        # of any size was therefore decoded to one str and parsed into Python lists with no
        # ceiling at all. Counting newlines in bytes already held allocates nothing.
        # A LONE CR IS REFUSED, NOT PARSED. With the old StringIO path a carriage return that is
        # not part of CRLF raised csv.Error ("new-line character seen in unquoted field"); the
        # streamed newline="" path would instead read it as a line end and drop that
        # observation in silence, and a CR-only body would carry no LF for the row ceiling to
        # count (2026-09-14 review). None of the cached real bodies holds one; raising keeps the
        # old outcome - one named, retried flow.
        if content.count(CR_BYTE) != content.count(CRLF_BYTES):
            raise csv.Error("plain CSV body contains a carriage return that is not part of CRLF; "
                            "refused rather than parsed (a lone CR would silently drop rows)")
        rows = max(0, content.count(NEWLINE_BYTE) - 1)
        if rows > MAX_FLOW_ROWS:
            raise TooBigForRunner(
                f"plain CSV body holds ~{rows:,} rows, over the {MAX_FLOW_ROWS:,} ceiling for a "
                f"16 GB runner; deferred rather than parsed (R473)", rows=rows)
        # DECODE AS A STREAM, like the gzip branch. This was io.StringIO(content.decode(...)):
        # a second, decoded copy of the whole body held for the entire parse. Measured by the
        # 2026-09-14 review on synthetic eurostat-shaped bodies, that copy is most of the plain
        # parse's cost - 602 B/row against 347 B/row for the same rows gzip-streamed - enough
        # for a body under the row ceiling to exhaust a 16 GB runner. Same decoding (utf-8-sig,
        # errors="replace"); newline="" hands csv the raw line endings, as the gzip branch does.
        reader = csv.DictReader(io.TextIOWrapper(io.BytesIO(content), encoding="utf-8-sig",
                                                 errors="replace", newline=""))
    if not reader.fieldnames:
        return None, None, None
    fields = reader.fieldnames
    time_col = next((c for c in fields if _norm(c) in ("TIME_PERIOD", "TIME", "PERIOD", "DATE")), None)
    # EXACT OBS_VALUE FIRST, then the bare VALUE alias. A flow can carry a real DIMENSION named
    # `value`, and in DSD order it sits BEFORE OBS_VALUE — measured 2026-09-01 on sbs_pen_7b1,
    # whose SDMX-CSV header is
    #   DATAFLOW, LAST UPDATE, freq, value, nace_r1, geo, TIME_PERIOD, OBS_VALUE, OBS_FLAG, ...
    # A single next() over both names picked `value`, so every row's "observation" was a
    # dimension CODE, float() rejected it, and the flow parsed to ZERO rows in silence —
    # measured by running the shipped parser over sbs_pen_7b1's real bytes: 0 rows before,
    # 1,363 after.
    #
    # THIS BUG HAD NEVER FIRED, and I first wrote here that it was "the likely reason all
    # seven sit in the never-ingested set". That was wrong and the review refuted it. Checked
    # against the state store: eurostat has ONE unit_state row (_all, partial, last_success
    # NULL) and 8 runs ever, every one stopped by _require_rekeyed with "the one-time re-key
    # migration has not completed over this store" — the fetcher has never parsed a single
    # eurostat flow in production. The store was built by the BULK TSV ingester, which has no
    # OBS_VALUE column and so cannot have this defect. And 433 of the 440 missing flows carry
    # no `value` dimension at all, yet were equally absent, so the gap has a different,
    # shared cause. The fix is still right; the story I attached to it was not.
    obs_col = (next((c for c in fields if _norm(c) == "OBS_VALUE"), None)
               or next((c for c in fields if _norm(c) == "VALUE"), None))
    if not time_col or not obs_col:
        return None, None, None
    # DIMENSIONS ARE POSITIONAL in SDMX-CSV: DATAFLOW, [LAST UPDATE], <dimensions>, TIME_PERIOD,
    # OBS_VALUE, <attributes>. Cutting at time_col and removing only the structural PREFIX keeps
    # a dimension whose name collides with _NON_KEY, which a name blacklist cannot do. Proven a
    # no-op elsewhere: over the real dimension lists of all 7,638 flows the two rules agree on
    # every flow except the seven that carry a `value` dimension (tests/test_eurostat_value_dim).
    _i_time = fields.index(time_col)
    dim_cols = [c for c in fields[:_i_time] if _norm(c) not in _STRUCTURAL]
    # LAYOUT ASSERTION (review SHOULD-FIX 4). The positional cut takes EVERY column before the
    # time column, so an attribute appearing there would enter the key — and an attribute like
    # OBS_FLAG changes between releases, which is the `LAST UPDATE` duplication class this
    # module exists to prevent. Not seen in any of 5 live headers, so this refuses rather than
    # guesses: an unknown attribute-shaped name before TIME_PERIOD stops the flow instead of
    # silently minting an unstable key.
    _attrish = [c for c in dim_cols if _norm(c) in _NON_KEY and _norm(c) != "VALUE"]
    if _attrish:
        print(f"[eurostat] REFUSING a flow whose columns before {time_col} include "
              f"{_attrish} — those are attribute/structural names, and keying on them mints "
              f"an unstable series_key. Layout assumption broken; not parsed.", flush=True)
        # _parse_csv's contract is a THREE-tuple; fetch_flow unpacks three and maps
        # keys-is-None onto its own (None, "structural"). Returning the 2-tuple here would
        # ValueError at the call site — caught only because the test drives the guard.
        return None, None, None
    keys, dates, vals = [], [], []
    for row in reader:
        raw_v = (row.get(obs_col) or "").strip()
        if not raw_v or raw_v in ("NaN", "nan", "NA", "N/A", ".", "...", ":"):
            continue
        try:
            v = float(raw_v.split()[0])
        except (ValueError, IndexError):
            continue
        d = _parse_period(row.get(time_col, ""))
        if d is None:
            continue
        keys.append(_build_key(row, dim_cols))
        dates.append(d)
        vals.append(v)
    # THE PROPERTY GUARD, moved here from the seeder (review SHOULD-FIX 5). `rows ==
    # distinct(series_key, obs_date)` is what actually caught R544 — it needs no oracle and
    # fires exactly when identity is being lost. The seeder had it and the fetcher did not,
    # which is why a collapsing key could only be caught on the backfill path. A eurostat
    # (series, period) pair is unique by construction, so a duplicate here means the key is
    # dropping a dimension, not that the publisher shipped two observations.
    if keys:
        _pairs = len(set(zip(keys, dates)))
        if _pairs != len(keys):
            print(f"[eurostat] REFUSING: {len(keys):,} rows collapse to {_pairs:,} distinct "
                  f"(series_key, obs_date) — the key is losing a dimension. Dimensions used: "
                  f"{dim_cols}. Not parsed; existing data kept.", flush=True)
            return None, None, None
    return keys, dates, vals


def _parse_period(s: str):
    """SDMX TIME_PERIOD -> date. Annual YYYY -> Dec 31 (matches existing eurostat
    parquet), monthly -> 1st, quarterly/semester -> first month, daily ISO."""
    s = (s or "").strip()
    try:
        if len(s) == 4 and s.isdigit():
            return _dt.date(int(s), 12, 31)
        if len(s) == 7 and s[4] == "-":
            if s[5] == "Q":
                return _dt.date(int(s[:4]), (int(s[6]) - 1) * 3 + 1, 1)
            if s[5] == "S":
                return _dt.date(int(s[:4]), 1 if s[6] == "1" else 7, 1)
            if s[5:].isdigit():
                return _dt.date(int(s[:4]), int(s[5:]), 1)
        # ISO week "2024-W05": W sits at index 5. The original test read s[6] == "W" —
        # an off-by-one that made this branch DEAD (s[6] is the first week digit), so
        # every weekly period parsed to None while the ingester parsed it fine. Found by
        # the fetcher-vs-ingester parity battery, same class as the insee_bdm S/B drift.
        if len(s) == 8 and s[4] == "-" and s[5] == "W":
            return _dt.date.fromisocalendar(int(s[:4]), int(s[6:]), 1)
        if len(s) == 10 and s[4] == "-" and s[7] == "-":
            return _dt.date.fromisoformat(s)
    except Exception:
        return None
    return None


def _since_param(since: str | None) -> str:
    """Translate a stored max obs_date into a Eurostat &startPeriod=. We re-request
    FROM the stored max (not max+1) so the latest period's revisions are captured;
    dedup-on-(series_key,obs_date) makes the overlap a no-op."""
    if not since:
        return ""
    try:
        d = since if isinstance(since, _dt.date) else _dt.date.fromisoformat(str(since)[:10])
    except Exception:
        return ""
    return f"&startPeriod={d.year:04d}"  # year granularity is safe across all freqs


def _is_queued(content) -> bool:
    """Is this answer a ticket instead of the data? HTTP 200 with a SOAP envelope of about 270 bytes:
    <queued><id>...</id><status>SUBMITTED</status></queued>."""
    return bool(content) and content[:64].lstrip().startswith(b"<") and b"<queued>" in content[:2000]


def _ask(flow_id, params, session, timeout=None, **kw):
    """(body or None, the HTTP status of the answer).

    A TICKET IS NOT A BROKEN TABLE. Eurostat can answer that it has queued the request. The same request a little later gives
    the data (2026-12-24: sts_intv_m, sts_inppnd_q and ei_isin_m, a ticket first, the CSV about 20 s later). The ticket was
    booked as structural, and the flow then waited up to 16 days. _giant.Queued: run_giant goes on with the other flows
    and asks this one again at the end of the pass."""
    seen: dict = {}
    content = http_get(DATA_URL.format(code=flow_id) + params, CSV_ACCEPT, timeout or TIMEOUT, rate=RATE, session=session,
                       seen=seen, **kw)
    if _is_queued(content):
        raise _giant.Queued(f"{flow_id}: Eurostat queued the request, no data yet")
    return content, seen.get("status")


def _why(content, code) -> str:
    """One line for the state row: what Eurostat answered instead of a table."""
    if content is None:
        return f"HTTP {code}" if code else "no answer body"
    text = content[:3000].decode("utf-8", "replace")
    fault = re.search(r"<faultstring>(.*?)</faultstring>", text, re.S)
    return f"HTTP {code or 200}, no table: " + " ".join((fault.group(1) if fault else text).split())[:140]


def _release_of(content) -> "_dt.date | None":
    """The LAST UPDATE of the first data row (10/12/26 23:00:00). None when it cannot be read."""
    try:
        if content[:2] == GZIP_MAGIC:
            with gzip.GzipFile(fileobj=io.BytesIO(content)) as fh:
                head = fh.read(20_000)
        else:
            head = content[:20_000]
        rows = csv.reader(io.StringIO(head.decode("utf-8-sig", "replace")))
        at = next(rows).index("LAST UPDATE")
        return _dt.datetime.strptime(next(rows)[at][:8], "%d/%m/%y").date()
    except (StopIteration, ValueError, IndexError, OSError, EOFError):
        return None


def _book_whole(flow_id, meta, table, content) -> None:
    """The flow counts as read in whole only when the answer has the size and the release that Eurostat's list gives. Otherwise it is
    merged all the same, named, and left to the desktop lane."""
    values = meta.get("values") or 0
    ours = blob.row_count(os.path.join(config.source_dir("eurostat"), meta["filename"])) if meta.get("filename") else 0
    day, why = _release_of(content), ""
    try:
        listed = _dt.datetime.strptime(str(meta.get("vintage"))[:10], "%d.%m.%Y").date()
    except ValueError:
        listed = None
    if table.num_rows < WHOLE_SHARE * max(values, ours):
        why = f"it has {table.num_rows:,} rows, the list says {values:,} values and our file has {ours:,} rows"
    elif day and listed and day < listed:
        why = f"it is the release of {day}, the list says {listed}"
    if why:
        print(f"[eurostat] {flow_id}: the whole answer is not booked as whole: {why}", flush=True)
        _WHOLE["tail_only"].append(flow_id)
    else:
        _WHOLE["read"][flow_id] = meta.get("vintage")


def fetch_flow(flow_id, meta, since, session):
    """Fetch one changed Eurostat dataset incrementally. Returns (table, status), or
    ({"rows": n}, "too_big") for a body over MAX_FLOW_ROWS (run_giant books it and does not fetch
    it again until the ceiling, PARSE_VERSION or the publisher's release changes), or
    ({"why": text}, "structural") for a refusal that can be explained."""
    tail = _since_param(since)
    values = meta.get("values") or 0
    asked = _TICKETS.get(flow_id, 0)        # its whole dataset is queued since an earlier ask of this pass: the budget has it already
    now, until = time.monotonic(), _WHOLE["until"]
    first = not asked and now < until and 0 < values <= min(WHOLE_MAX_VALUES, _WHOLE["left"])
    if tail and (first or 0 < asked < QUEUED_WHOLE and now < until + 60 * WHOLE_MINUTES):      # a second ask until minute 30
        if not asked:
            _WHOLE["left"] -= values
        content = None
        try:
            content = _ask(flow_id, "&compressed=true", session, timeout=WHOLE_TIMEOUT, retries=1)[0]
            table, status = _table(flow_id, content)
        except _giant.Queued:
            _TICKETS[flow_id] = asked + 1
            if asked + 1 < QUEUED_WHOLE:
                raise
            table, status = None, "queued"
        except TransientError as e:
            table, status = None, str(e)[-60:]
        if status == "ok":
            newest = pc.max(table["obs_date"]).as_py()
            if newest.year < int(tail.rsplit("=", 1)[1]):
                # the same refusal as for HTTP 400 below: Eurostat took the newest periods back
                return {"why": f"Eurostat's whole dataset ends {newest}, our store holds data to {since}"}, "structural"
            _book_whole(flow_id, meta, table, content)
            return table, status
        print(f"[eurostat] {flow_id}: the whole dataset did not come ({status}); asking from the newest year", flush=True)
    if tail and flow_id not in _WHOLE["tail_only"]:
        _WHOLE["tail_only"].append(flow_id)
    content, code = _ask(flow_id, tail, session)
    if content is None and code == 400 and tail:
        # NEVER ANSWERED WITH THE WHOLE DATASET. 400 is what Eurostat says when the dataset has no period from
        # the one we ask for: its data now end before ours (road_go_cta7gtt ends 2007). A whole-dataset merge
        # would make the flow `ok` and keep serving the periods that the publisher took back (review E1).
        return {"why": f"Eurostat refuses the period filter (HTTP 400): its catalogue says the data end "
                       f"{meta.get('end') or 'unknown'}, our store holds data to {since}"}, "structural"
    if content is not None or code != 413 or not tail:
        return _table(flow_id, content, code)
    # 413: THE FILTER IS WHAT EUROSTAT REFUSES, NOT THE DATASET. Its 5,000,000-row limit is judged on the full
    # cube of a FILTERED extraction, and startPeriod does not make that cube smaller. Measured 2026-12-23
    # on ef_mp_soil, ef_lsk_main and ef_mp_mne: with &startPeriod=2020 HTTP 413 "EXTRACTION_TOO_BIG ...
    # max authorised is 5000000"; without it HTTP 200. The flow then ended `structural` in every pass and
    # never took a new release (16 ef_* flows since 2026-12-02). So ask for the whole dataset, as the
    # prepared .csv.gz (_parse_csv reads it by its magic bytes); the merge drops the overlap.
    # NO NARROWER FILTER (review N1 of PR 387). Countries report at different times: migr_asyumpctm on 2026-12-23
    # ends 2026-11 for 2, 2026-10 for 22, 2026-09 for 6, 2026-07 for Iceland and 2026-06 for France. A request from the newest
    # stored month would never get the late values, and the flow would read `ok`. A flow that is too big whole
    # stays `too_big`, where the retry note names it, until a computer with a higher ceiling takes it.
    if values > MAX_FLOW_ROWS:              # the catalogue says it cannot fit: no download only to count lines
        print(f"[eurostat] {flow_id}: the period filter was refused (HTTP 413) and the whole dataset holds "
              f"{values:,} values, over the {MAX_FLOW_ROWS:,} ceiling", flush=True)
        return {"rows": values}, "too_big"
    print(f"[eurostat] {flow_id}: the request from {tail.rsplit('=', 1)[1]} was refused (HTTP 413); asking "
          f"for the whole dataset", flush=True)
    content, code = _ask(flow_id, "&compressed=true", session)
    table, status = _table(flow_id, content, code)
    if status == "ok":
        _WHOLE["tail_only"].remove(flow_id)
        _book_whole(flow_id, meta, table, content)
    return table, status


def _table(flow_id, content, code=None):
    """One answer's body as (table, status), or ({"why": text}, "structural")."""
    if content is None:
        # hard 4xx/404 on the data endpoint for a code the TOC lists = structural
        return {"why": _why(content, code)}, "structural"
    head = content[:64].lstrip()
    if head.startswith(b"<"):
        # Eurostat returned an XML error doc instead of CSV -> structural for this flow.
        return {"why": _why(content, code)}, "structural"
    try:
        keys, dates, vals = _parse_csv(content)
    except TooBigForRunner as e:
        # NAMED, because the error text does not carry the flow (2026-10-13 ended on a 20,141,824-row
        # body and the log could not say which flow it was).
        print(f"[eurostat] {flow_id}: too big for the runner - {e}", flush=True)
        return {"rows": e.rows}, "too_big"
    if keys is None:
        # CSV header missing required columns from a non-trivial body
        return ({"why": "the CSV header has no column that we need"}, "structural") if len(content) > 200 else (None, "empty")
    if not keys:
        # 200 with a body but no usable rows in the requested tail = quiet flow.
        return None, "empty"
    table = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date": pa.array(dates, pa.date32()),
        "value": pa.array(vals, pa.float64()),
    })
    return table, "ok"


REKEY_MARKER = "_rekeyed.json"          # written by tools/rekey_eurostat.py --apply


def _require_rekeyed() -> None:
    """Refuse incremental eurostat until the one-time re-key migration has stripped
    the unstable 'LAST UPDATE=' prefix from existing series_key. Running before that
    splits keys (stable new tail vs unstable history) and GROWS the file with the
    same (series,obs_date) under two key schemes — which never-shrink cannot catch.

    TWO CHECKS, because the content check alone had a hole big enough to drive the
    migration through.

    THE HOLE: this used to be `blob.list_parquets(out_dir)[:5]` — the first five of a
    SORTED list (blob.py returns sorted in both the R2 and local branches), and
    tools/rekey_eurostat.py walks that identical sorted list. So a partial --apply
    converts exactly those five FIRST and the guard releases at 0.06% of 7,754 files.
    Not hypothetical: that tool's own comment records a pass dying at file 4,403 of
    7,754 after ~4 hours on a transient R2 read. A daily tick resuming after such a
    death would merge stable-key fetches into ~3,300 still-unstable files — precisely
    the mixed-scheme duplication this guard exists to prevent.

      1. COMPLETION MARKER. The migration writes _rekeyed.json only after a FULL pass
         with zero unreadable files, recording how many it saw. A run that dies leaves
         no marker, so the guard still bites. The count must still match the store, so
         a marker from an older, smaller store does not vouch for files added since.

      2. CONTENT SPOT-CHECK, sampled at EVENLY SPACED indices rather than the head.
         Deterministic (a fetcher should not flap run to run) but uncorrelated with the
         migration's walk order, so a pass that stopped at 57% is caught by the 3/4 and
         last samples. Belt and braces: the marker proves the migration ran to the end,
         this proves the data actually changed.

    Enumerates and reads through blob so the guard still bites under AQUEDUCT_BACKEND=r2 —
    a raw local glob returns [] on a CI runner and would silently DISABLE the guard exactly
    where un-re-keyed data would do the most damage."""
    out_dir = config.source_dir("eurostat")
    files = blob.list_parquets(out_dir)
    if not files:
        return set()                             # nothing stored yet; nothing to protect

    marker = None
    try:
        raw = blob.read_bytes(os.path.join(out_dir, REKEY_MARKER))
        marker = json.loads(raw.decode("utf-8")) if raw else None
    except Exception:                            # noqa: BLE001
        marker = None
    seen = marker.get("files_seen") if isinstance(marker, dict) else None
    if seen != len(files):
        raise DefinitiveError(
            f"eurostat: the one-time re-key migration has not completed over this store "
            f"({REKEY_MARKER} says {seen!r}, store holds {len(files)} parquet file(s)). "
            f"Run tools/rekey_eurostat.py --apply to completion before incremental updates; "
            f"a PARTIAL re-key is the dangerous case, because new stable-key fetches would "
            f"merge into still-unstable files under two key schemes. Existing data untouched.")

    n = len(files)
    idx = sorted({0, n // 4, n // 2, (3 * n) // 4, n - 1})
    for i in idx:
        try:
            t = blob.read_table(os.path.join(out_dir, files[i]), columns=["series_key"])
        except Exception:                        # noqa: BLE001
            continue
        if t.num_rows and any("LAST UPDATE" in (k or "")
                              for k in t.column("series_key")[:50].to_pylist()):
            raise DefinitiveError(
                f"eurostat: {files[i]} still uses the UNSTABLE 'LAST UPDATE=' series_key even "
                f"though {REKEY_MARKER} claims a completed re-key — the marker does not match "
                f"the data. Re-run tools/rekey_eurostat.py --apply. Existing data untouched.")
    return set(files)


def _stable_file(out_dir, name) -> bool:
    """True when EVERY series_key of one store file is in the stable form (no 'LAST UPDATE=').

    STREAMED, in ARROW (reviews R1145, R1147): turning every key into a Python string cost 182.0 s and
    +25.8 GB on HLTH_CD_YRO (136.1M rows), and reading the whole column into arrow still cost +12.0 GB -
    either can kill a 16 GB runner inside the `finally` that calls this. Batch by batch, the distinct
    keys of each batch are matched (R1147 measured +542 MB, 25.3 s on that file). Each batch is cast to
    plain string first: match_substring has no dictionary kernel. A null key is not an unstable one.
    The pattern is the exact, case-sensitive text the migration strips, anywhere in the key."""
    import pyarrow as pa                                              # noqa: PLC0415
    import pyarrow.compute as pc                                      # noqa: PLC0415
    for batch in blob.iter_batches(os.path.join(out_dir, name), columns=["series_key"]):
        uniq = pc.unique(batch.column(0).cast(pa.string()))   # the cast also decodes a dictionary column
        if pc.any(pc.match_substring(uniq, "LAST UPDATE")).as_py():
            return False
    return True


def _grow_marker(before) -> None:
    """Record in the re-key marker every parquet THIS run created (review of 2026-09-23, R1141).

    THE GUARD LOCKED ITSELF. `_require_rekeyed` demands marker files_seen == the store's parquet count,
    so a marker from a smaller store cannot vouch for files added since. But the only thing that adds
    files after the migration is this fetcher, landing a NEW flow - and it writes stable keys by
    construction. The 2026-09-22 evening run created NAIO_10_FGDFEF and NAIO_10_FGDFI (23:48-23:52Z),
    the store went to 7,656 against a marker of 7,654, and every later run was refused: eurostat
    stopped updating in production, by its own guard.

    So after a run the guard admitted, each file that was not there at the guard is checked - ALL its
    keys, not a sample - and only when every one is stable is the marker's count raised, with the
    names recorded under `grown`. One unstable new file -> no raise, and the guard refuses the source's next pass,
    loudly, as it should. A marker that moved during the run (the migration tool re-ran) is left alone.
    Never raises: a failure here is printed and costs one refused run, never the run's own result."""
    if not before:
        return
    out_dir = config.source_dir("eurostat")
    path = os.path.join(out_dir, REKEY_MARKER)
    new: list = []
    try:
        after = set(blob.list_parquets(out_dir))
        new = sorted(after - set(before))
        if not new:
            return
        if not set(before) <= after:
            print(f"[eurostat] re-key marker NOT grown: {len(set(before) - after)} file(s) vanished "
                  f"during the run", flush=True)
            return
        bad = [n for n in new if not _stable_file(out_dir, n)]
        if bad:
            print(f"[eurostat] re-key marker NOT grown: new file(s) with UNSTABLE keys {bad[:5]} - the "
                  f"guard will refuse the source's next pass", flush=True)
            return
        m = json.loads(blob.read_bytes(path).decode("utf-8"))
        if m.get("files_seen") != len(before):
            print(f"[eurostat] re-key marker NOT grown: it changed during the run "
                  f"({m.get('files_seen')!r} vs {len(before)} at the guard)", flush=True)
            return
        m["files_seen"] = len(after)
        m.setdefault("grown", []).append({"utc": _dt.datetime.now(_dt.timezone.utc).isoformat(
            timespec="seconds"), "files": new})
        blob.write_bytes_atomic(path, json.dumps(m, sort_keys=True).encode("utf-8"))
        print(f"[eurostat] re-key marker grown to {len(after):,} for {len(new)} new flow file(s) "
              f"{new[:5]} (all keys stable)", flush=True)
    except Exception as e:                       # noqa: BLE001 - a bookkeeping failure, loud
        # KNOWN LIMIT, stated (R1145): the marker holds a count, not names, so a growth that does not
        # finish - the unit alarm (UnitTimeout) firing here, or a hard kill that skips this `finally` -
        # leaves the next run refused. The alarm case says so distinctly, with the one-line remedy.
        # The alarm by its class, or by the orchestrator's flag (a native library can swallow the
        # alarm and raise its own error - R1147). The names are printed: nothing else records them.
        _orch = sys.modules.get("updater.orchestrate")
        if type(e).__name__ == "UnitTimeout" or bool(getattr(_orch, "UNIT_TIMEOUT_FIRED", False)):
            print(f"[eurostat] re-key marker growth INTERRUPTED by the unit alarm - the guard will refuse "
                  f"the source's next pass; run tools/grow_eurostat_rekey_marker.py --files {','.join(new) or '?'} "
                  f"--apply", flush=True)
            return
        print(f"[eurostat] re-key marker NOT grown ({type(e).__name__}: {str(e)[:120]}) - the guard may "
              f"refuse the source's next pass", flush=True)


def update(unit, since) -> Result:
    """Entry point used by the giant_changed_units strategy / the fetcher contract."""
    before = _require_rekeyed()   # gate: never run incrementally over un-re-keyed (unstable-key) data
    try:
        return _run(unit)
    finally:
        _grow_marker(before)


def _load_whole(name) -> dict:
    """{code: {"vintage", "utc"}} of _whole.json or _lane_whole.json; {} when the file is not there. A damaged file raises."""
    raw = blob.read_bytes(os.path.join(config.source_dir("eurostat"), name))
    got = json.loads(raw.decode("utf-8")) if raw else {}
    return {k: v for k, v in got.items() if isinstance(v, dict) and v.get("vintage")}


def _lane() -> dict:
    """The lane's record. Not readable: {} - its flows are then read once more, nothing worse."""
    try:
        return _load_whole(LANE_FILE)
    except Exception as e:                       # noqa: BLE001
        print(f"[eurostat] {LANE_FILE} not read ({type(e).__name__})", flush=True)
        return {}


def _take_lane(catalog: dict) -> dict:
    """A flow whose present release the lane has read in whole is done: its row in _giant_state.json says so before the
    pass selects. Never touches a flow whose release at Eurostat is another one than the lane's."""
    lane = _lane()
    out_dir = config.source_dir("eurostat")
    state = _giant.load_state(out_dir) if lane else {}
    done = [f for f, w in lane.items() if f in catalog and catalog[f]["vintage"] == w["vintage"]
            and ((state.get(f) or {}).get("status") != "ok" or state[f].get("vintage") != w["vintage"])]
    for f in done:
        old = {k: v for k, v in (state.get(f) or {}).items() if k in ("last_obs_date", "obs_count")}
        state[f] = {**old, "status": "ok", "vintage": lane[f]["vintage"],
                    **{k: lane[f][k] for k in ("last_obs_date", "obs_count") if lane[f].get(k)}}
    if done:
        _giant.save_state(out_dir, state)
        print(f"[eurostat] read in whole by the desktop lane, not asked again: {len(done)} {sorted(done)[:10]}", flush=True)
    return catalog


def _catalog_for_the_pass() -> dict:
    """What the lane has read is done; then, once, the failures without a reason (521 on 2026-12-24, the queued ones among
    them) are asked again."""
    catalog = _take_lane(fetch_catalog())
    if catalog:
        _giant.forget_unexplained(config.source_dir("eurostat"), "eurostat")
    return catalog


def _run(unit) -> Result:
    _WHOLE.update(left=WHOLE_VALUES_PER_PASS, until=time.monotonic() + WHOLE_MINUTES * 60, read={}, tail_only=[])
    _TICKETS.clear()
    try:
        return _run_flows(unit)
    finally:
        _save_whole()


def _save_whole() -> None:
    """After the pass: a flow counts as read in whole only when its state row says that this release was merged. A pass that is
    killed before this line keeps no record: the lane then reads the flow once more. Never raises; a damaged file is not replaced."""
    try:
        out_dir = config.source_dir("eurostat")
        state, have = _giant.load_state(out_dir), _load_whole(WHOLE_FILE)
        utc = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        new = {f: {"vintage": v, "utc": utc} for f, v in _WHOLE["read"].items()
               if (state.get(f) or {}).get("status") == "ok" and state[f].get("vintage") == v}
        if new:
            blob.write_bytes_atomic(os.path.join(out_dir, WHOLE_FILE), json.dumps({**have, **new}, sort_keys=True).encode("utf-8"))
        t = _WHOLE["tail_only"]
        print(f"[eurostat] read in whole: {len(new)} of {len(_WHOLE['read'])} asked; newest year only, old years wait for the "
              f"desktop lane: {len(t)} {sorted(t)[:40]}", flush=True)
    except Exception as e:                       # noqa: BLE001 - a bookkeeping failure, loud
        print(f"[eurostat] {WHOLE_FILE} not stored ({type(e).__name__}: {str(e)[:120]})", flush=True)


def _run_flows(unit) -> Result:
    # report_changed_flows: eurostat is catalogued per FLOW (`eurostat:<code>`, `grouped`),
    # and its flow ids are the lower-case dataset codes the catalogue spells — so the
    # merge-measured changed-flow set maps 1:1 onto derive ids by primary key. Without it
    # every merging tick booked `full_rederive_owed` for the whole source (R882).
    return _giant.run_giant(
        unit, source="eurostat",
        fetch_catalog=_catalog_for_the_pass, fetch_flow=fetch_flow,
        csv_accept=CSV_ACCEPT, rate=RATE, timeout=TIMEOUT,
        report_changed_flows=True,
        # bounded_merge: a flow's merge must not materialise the flow's whole stored parquet.
        # demo_r_mweek3 (83,287,439 stored rows) needed 21,057 MB to merge a 1,656,986-row tail
        # in memory and killed updater-daily 34780466566 / 34841580535 at flow ~41 of 400.
        # checkpoint_every: persist per-flow progress during the sweep, so a run that is killed
        # anyway does not re-select the same flows in the same order next tick.
        bounded_merge=True, checkpoint_every=10,
        # guard_key_dims: Eurostat changes the dimensions of a table now and then (the ef_* tables, 2026-11-17
        # to 12-17). Their new keys never meet the old ones, so a merge would serve each value twice.
        guard_key_dims=True,
        # retry_slice: failed flows only through a bounded, backed-off slice at the head of each pass,
        # and a body over MAX_FLOW_ROWS booked `too_big` with the ceiling and parser of this code.
        retry_slice={"ceiling": MAX_FLOW_ROWS, "parser": PARSE_VERSION})


# S4 strategy also calls current_vintage() (cheap catalogue probe) for detect_change.
def current_vintage(unit) -> str | None:
    cat = fetch_catalog()
    return _giant._catalog_token(cat) if cat else None
