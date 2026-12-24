"""S2 fetcher — World Bank World Development Indicators (WDI), annual, 1960-present.

CC BY 4.0, no key. Single grouped parquet clean_full/worldbank_wdi/worldbank_wdi.parquet,
schema (series_key, obs_date, value) where series_key = 'WDI:{IndicatorCode}:{CountryCode}'
(e.g. WDI:NY.GDP.MKTP.CD:USA) and obs_date is the Dec-31 annual stamp. This MUST match the
existing on-disk format so merges EXTEND each series rather than duplicating it.

TWO WAYS (2026-12-24). First the whole database from the one bulk file, when its date moved (see BULK_URL): only this brings
the corrections of old years. If the file does not come, the newest years by the API, as described here; the pass is partial.

The API way: the World Bank v2 JSON API exposes a native
server-side `date=YYYY:YYYY` filter on the per-indicator endpoint
(`/v2/country/all/indicator/{code}?date=2024:2026`). So instead of re-downloading the
whole WDI_CSV.zip and rebuilding ~8.9M rows, we read max(obs_date) from the existing
parquet, request ONLY a small trailing window (stored_max_year - LOOKBACK .. this_year+1),
and merge the new/revised cells in (dedup series_key+obs_date, new wins on revision,
never-shrink). The LOOKBACK absorbs annual back-revisions and late-arriving years.

Country-code matching (the subtle part): the bulk CSV's "Country Code" uses 3-char codes
for BOTH real countries (USA) and aggregates/income-groups (WLD, AFE, HIC, LMC). The v2
`country/all` payload returns `countryiso3code` for real countries but leaves it BLANK for
income-group/region aggregates, exposing only a 2-char `country.id` (XD, 1W, ...). We
resolve those via the WDI `/v2/country` reference list ({iso2Code: id_3char}), so every
emitted key is byte-identical to the on-disk 3-char code. Verified: 0 unresolved rows.

Honest-status contract (Tally + finalize):
  - The indicator list is a wholesale gate; if it can't be fetched, nothing else can be
    attempted -> transient_unit (status partial, retried by a later pass), existing data kept.
  - Each indicator is one sub-unit. A network/non-200 after retries -> transient_unit.
    A 200 with a real envelope but an empty data window (no obs in the trailing years)
    -> empty_unit (a quiet sub-unit, not a failure). Parsed rows -> added_unit.
  - finalize() raises DefinitiveError if EVERY sub-unit was empty over a large window
    (likely a structural break, not a quiet period) or if any structural break is flagged.
  - merge_and_write only publishes good data and never shrinks, so any failure path keeps
    the existing parquet untouched; this module only ever fixes STATUS, never loses data.
"""
from __future__ import annotations
import csv
import datetime as dt
import io
import os
import tempfile
import time
import zipfile
from email.utils import parsedate_to_datetime

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from ... import config, blob, merge
from ..base import NO_STAMP, Result
from ._common import (SWEEP_DAYS, Deadline, HeldKeys, RotationCycle, Tally, finalize, load_rotation,
                      rotate_after, save_rotation, sane_since)
from ._vintage import UA
from ._whole import WholeRecord

SOURCE = "worldbank_wdi"
BASE = "https://api.worldbank.org/v2"
WDI_SOURCE_ID = "2"          # source=2 is the WDI database in the v2 API
DEDUP = ("series_key", "obs_date")
PER_PAGE = 20000             # one indicator x small date window fits well within one page
RATE = 0.15                  # polite pause between indicator GETs
# ONE REQUEST FOR MANY INDICATORS (2026-12-24). One by one, a full round is 1,498 requests: the pass of 2026-10-26 did
# 167 in 36 minutes, so a new edition needed nine passes. The API takes up to 60 codes in one request, joined by ";"
# (61 answer "Invalid value"). Measured 2026-12-24: 50 codes and three years are 39,900 rows on two pages in 16 and 21 s,
# and six indicators asked alone gave the same rows and values (4,788 cells, 0 different).
BATCH = int(os.environ.get("WDI_BATCH", "50"))
BATCH_MAX_PAGES = 4          # normal is 2; an answer with more pages is not read: the batch is cut in two
# Deliberately UNDER the orchestrator's 45-minute per-source cap. A hard kill at 45 min
# destroys the run (the single end-of-run merge never executes), so the fetcher must yield
# first and merge what it has. Rotation carries the remainder to the next run.
BUDGET_MIN = float(os.environ.get("WDI_BUDGET_MIN", "35"))
LOOKBACK_YEARS = 2           # re-pull this many stored years to absorb back-revisions
# Floor the window so a fresh/empty parquet still pulls a sensible recent tail rather
# than the whole 1960- history (which would be the bulk path, not a date-tail).
DEFAULT_WINDOW_YEARS = 6
# THE WHOLE DATABASE IN ONE FILE, WHEN ITS DATE MOVES (2026-12-24). The window is the newest years only, so a correction of an
# older year never came: in 3 indicators 11,762 of 42,401 stored values were not the World Bank's, 3,081 by more than 1 %,
# back to 1960. The World Bank gives the whole database as one file (about 280 MB). Its Last-Modified is read first; if it is
# the date of the file that we merged last, nothing is read. If the file does not come, the window is asked as before.
BULK_URL = "https://databank.worldbank.org/data/download/WDI_CSV.zip"
BULK, BULK_MEMBER = "WDI_CSV.zip", "WDICSV.csv"
BULK_DAYS = 400                      # read it again after this time also without a new date
BULK_TRIES = 3
BULK_MIN_SHARE = 0.9                 # of the rows that we hold; a file with fewer is not merged
BULK_CHUNK = 500_000
SAME = 1e-9                          # the file has fewer digits than the API: a value this near keeps its stored form


class BulkFault(Exception):
    """The one file did not come, or it is not what we expect. Nothing was merged."""


def _get_bulk(seen: str | None, dest: str) -> str | None:
    """The file into `dest` -> its Last-Modified; None when that is `seen` (nothing is read then)."""
    for attempt in range(BULK_TRIES):
        try:
            with requests.get(BULK_URL, headers=UA, stream=True, timeout=(30, 300)) as r:
                if r.status_code >= 500 or r.status_code == 429:
                    raise requests.HTTPError(f"HTTP {r.status_code}")
                if r.status_code != 200:
                    raise BulkFault(f"HTTP {r.status_code}")
                mark = r.headers.get("Last-Modified")
                if not mark:
                    raise BulkFault("the answer has no Last-Modified")
                if mark == seen:
                    return None
                n = 0
                with open(dest, "wb") as f:
                    for part in r.iter_content(1 << 20):
                        n += f.write(part)
                size = int(r.headers.get("Content-Length") or n)
                if n != size:
                    raise requests.ConnectionError(f"{n:,} of {size:,} bytes came")
                return mark
        except requests.RequestException as e:
            if attempt == BULK_TRIES - 1:
                raise BulkFault(f"{type(e).__name__}: {str(e)[:120]}") from e
            time.sleep(10 * (attempt + 1))


def _bulk_to_parquet(zip_path: str, out_path: str) -> tuple[int, set]:
    """The file as rows of our store -> (number of rows, all indicator codes in it, also those without a value)."""
    schema = pa.schema([("series_key", pa.string()), ("obs_date", pa.date32()), ("value", pa.float64())])
    total, codes, cols = 0, set(), ([], [], [])
    try:
        with zipfile.ZipFile(zip_path) as z, z.open(BULK_MEMBER) as raw, pq.ParquetWriter(out_path, schema) as w:
            lines = csv.reader(io.TextIOWrapper(raw, "utf-8-sig", newline=""))
            head = next(lines)
            area, code = head.index("Country Code"), head.index("Indicator Code")
            years = [(i, dt.date(int(h), 12, 31)) for i, h in enumerate(head) if len(h) == 4 and h.isdigit()]
            if not years:
                raise BulkFault("no year columns")

            def flush():
                nonlocal total
                w.write_table(pa.table(list(cols), schema=schema))
                total += len(cols[0])
                for c in cols:
                    c.clear()
            for row in lines:
                if not row:
                    continue
                if len(row) < len(head):
                    raise BulkFault(f"a line with {len(row)} of {len(head)} columns")
                codes.add(row[code])
                key = f"WDI:{row[code]}:{row[area]}"
                for i, day in years:
                    if row[i]:
                        cols[0].append(key)
                        cols[1].append(day)
                        cols[2].append(float(row[i]))
                if len(cols[0]) >= BULK_CHUNK:
                    flush()
            flush()
    except (zipfile.BadZipFile, zipfile.LargeZipFile, KeyError, ValueError, StopIteration, EOFError, UnicodeDecodeError) as e:
        raise BulkFault(f"not readable: {type(e).__name__}: {str(e)[:120]}") from e
    return total, codes


def _keep_digits(rows: str, stored: str, out: str, tmp: str) -> None:
    """The rows of the file into `out`; a value that differs from ours only in the last digits stays as we have it."""
    import duckdb                                                    # noqa: PLC0415
    con = duckdb.connect(config={"memory_limit": "4GB", "temp_directory": tmp})
    try:
        con.execute(f"""COPY (SELECT series_key, obs_date,
            CASE WHEN abs(o.value - n.value) <= {SAME} * abs(n.value) THEN o.value ELSE n.value END AS value
            FROM read_parquet(?) n LEFT JOIN read_parquet(?) o USING (series_key, obs_date)) TO '{out.replace("'", "''")}'
            (FORMAT parquet, COMPRESSION zstd)""", [rows, stored])
    except duckdb.Error as e:
        raise BulkFault(f"compare with the store: {type(e).__name__}: {str(e)[:120]}") from e
    finally:
        con.interrupt()                                              # close() waits for the threads of its query
        con.close()


def _from_bulk(out_dir: str, path: str, tally: Tally) -> Result:
    """The whole pass from the one file. Raises BulkFault before anything is merged."""
    rec = WholeRecord(out_dir, BULK_DAYS)
    if rec.fault:
        raise BulkFault(rec.fault)
    before = blob.row_count(path)
    seen = None if rec.due(BULK) else rec.items[BULK].get("mark")
    with tempfile.TemporaryDirectory(prefix="wdi_bulk_", ignore_cleanup_errors=True) as tmp:
        mark = _get_bulk(seen, os.path.join(tmp, BULK))
        if mark is None:
            tally.not_listed(SOURCE, rec.items[BULK].get("gone") or [])
            tally.empty_unit(f"{BULK} is still the file of {seen}")
            last = _stored_max_year(path)
            return _stamp_only_if_new(finalize(tally, before, f"{last}-12-31" if last else None, source=SOURCE, merged_rows=0), seen)
        rows = os.path.join(tmp, "rows.parquet")
        n_new, codes = _bulk_to_parquet(os.path.join(tmp, BULK), rows)
        if n_new < BULK_MIN_SHARE * before or not n_new:
            raise BulkFault(f"{n_new:,} rows in the file, {before:,} in the store")
        print(f"[{SOURCE}] {BULK} of {mark}: {n_new:,} values, {len(codes):,} indicators", flush=True)
        held = HeldKeys(path, 2).all()
        stored, is_tmp = blob.local_copy(path) if before else (None, False)
        try:
            if stored:
                _keep_digits(rows, stored, os.path.join(tmp, "same.parquet"), tmp)
                rows = os.path.join(tmp, "same.parquet")
            n, last, changed = merge.merge_and_write_bounded(path, new_path=rows, dedup_keys=DEDUP, report_changed_keys=True,
                                                             changed_keys_cap=n_new, stored_copy=stored)
        finally:
            if stored and is_tmp:
                os.remove(stored)
    gone = sorted(p.split(":", 1)[1] for p in held if p.startswith("WDI:") and p.split(":", 1)[1] not in codes)
    rec.book([BULK], mark, gone=gone)
    tally.not_listed(SOURCE, gone)
    if n > before:
        tally.added_unit(n - before, BULK)
    elif changed:
        tally.revised_unit(BULK)                 # else the pass reads no_change and no CSV is made
    else:
        tally.empty_unit(BULK)
    res = finalize(tally, n, last, source=SOURCE)
    res.changed_keys = _by_indicator(changed.items())
    return _stamp_only_if_new(res, mark)


def _stamp_only_if_new(res: Result, mark: str) -> Result:
    """The API can name a new release while the one file is still the old one. Then the pass read nothing of the new
    release, and base._carry_probe would store its token: no check would ask again before the next regular date. So the
    release is stored only when the file is not older than it. Else NO_STAMP, and the next release check starts one more pass:
    one light request while the file has not moved. Also when one of the two dates is not known."""
    token = current_vintage(None)
    try:
        if parsedate_to_datetime(mark).date() >= dt.date.fromisoformat(token.split(":", 1)[1]):
            return res
    except (AttributeError, IndexError, TypeError, ValueError):
        pass
    print(f"[{SOURCE}] {BULK} of {mark} is not shown to have the release {token}: it is asked again", flush=True)
    res.new_vintage = NO_STAMP
    return res


def _get_json(url, params, retries=4):
    """200 -> json; 400/404 -> None (gone/empty); 429/5xx/network -> retry; give up -> 'transient'.

    Returns the parsed JSON, None (definitively empty/gone), or the sentinel string
    'transient' when retries are exhausted on a retryable fault so the caller can tally it
    as a transient sub-unit rather than silently treating it as empty.
    """
    for attempt in range(retries):
        try:
            r = requests.get(url, params=params, headers=UA, timeout=90)
        except (requests.Timeout, requests.ConnectionError):
            time.sleep(min(30, 5 * (attempt + 1)))
            continue
        if r.status_code == 200:
            try:
                return r.json()
            except ValueError:
                # 200 with an unparseable body = flaky/truncated body -> transient
                time.sleep(min(30, 5 * (attempt + 1)))
                continue
        if r.status_code in (400, 404):
            return None
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(min(60, 5 * (attempt + 1)))
            continue
        # other hard non-200 -> treat as gone for this sub-unit
        return None
    return "transient"


def _country_map() -> dict | None:
    """Build {iso2Code: id_3char} from the WDI /v2/country reference list, so blank-iso3
    aggregate rows in country/all data resolve to the 3-char code the on-disk keys use.
    Returns None on a transient failure (caller treats the whole run as transient)."""
    j = _get_json(f"{BASE}/country", {"format": "json", "per_page": 400})
    if j == "transient" or not isinstance(j, list) or len(j) < 2 or not j[1]:
        return None
    out = {}
    for c in j[1]:
        iso2 = c.get("iso2Code")
        code3 = c.get("id")
        if iso2 and code3:
            out[iso2] = code3
    return out or None


def _list_indicators() -> list | str | None:
    """All WDI (source=2) indicator codes via the paginated /v2/indicator endpoint.
    Returns a list of codes, None if the list is definitively empty, or 'transient'
    on a retryable failure (so the caller surfaces partial and keeps existing data)."""
    codes: list[str] = []
    page = 1
    while True:
        j = _get_json(f"{BASE}/indicator",
                      {"format": "json", "source": WDI_SOURCE_ID, "per_page": 1000, "page": page})
        if j == "transient":
            return "transient"
        if not isinstance(j, list) or len(j) < 2 or not j[1]:
            break
        for it in j[1]:
            cid = it.get("id")
            if cid:
                codes.append(cid)
        meta = j[0] or {}
        try:
            pages = int(meta.get("pages", 1))
        except (TypeError, ValueError):
            pages = 1
        if page >= pages:
            break
        page += 1
        time.sleep(RATE)
    return codes or None


def _stored_max_year(path: str) -> int | None:
    """Max year currently on disk (guarded against corrupt far-future obs_dates)."""
    if not blob.exists(path):
        return None
    tbl = blob.read_table(path)
    if tbl.num_rows == 0 or "obs_date" not in tbl.column_names:
        return None
    md = pc.max(tbl.column("obs_date")).as_py()
    if md is None:
        return None
    md = sane_since(md)            # None if md is corruptly far in the future
    if md is None:
        return None
    return md.year if isinstance(md, dt.date) else dt.date.fromisoformat(str(md)[:10]).year


def _window(path: str, since) -> tuple[int, int]:
    """Compute the [start_year, end_year] trailing window for the date= filter.

    start = (stored max year on disk) - LOOKBACK_YEARS, falling back to `since` then to a
    DEFAULT_WINDOW_YEARS tail. end = current calendar year + 1 (next year's early releases).
    The LOOKBACK re-pulls a couple of recent years so annual back-revisions land via merge.
    """
    this_year = dt.date.today().year
    end = this_year + 1

    smy = _stored_max_year(path)
    if smy is not None:
        start = smy - LOOKBACK_YEARS
    elif since:
        try:
            start = dt.date.fromisoformat(str(since)[:10]).year - LOOKBACK_YEARS
        except Exception:
            start = this_year - DEFAULT_WINDOW_YEARS
    else:
        start = this_year - DEFAULT_WINDOW_YEARS

    # Clamp: never below WDI's first year, never an inverted window.
    start = max(1960, min(start, end))
    return start, end


RELEASE_CHECK = True         # one request; a pass is many


def current_vintage(unit):
    """The date on which the World Bank last updated the database, from one request; None when it does not come."""
    j = _get_json(f"{BASE}/sources/{WDI_SOURCE_ID}", {"format": "json"})
    try:
        day = dt.date.fromisoformat(j[1][0]["lastupdated"])
    except (IndexError, KeyError, TypeError, ValueError):
        return None
    return f"WDI:{day.isoformat()}"


def _obs(x: dict, iso2to3: dict):
    """(country code, date, value) of one row of an answer, or None: no value, no usable year, or an unknown country."""
    val = x.get("value")
    if val is None:
        return None
    code3 = x.get("countryiso3code") or iso2to3.get((x.get("country") or {}).get("id"))
    if not code3:
        return None
    try:
        v = float(val)
        yr = int(str(x.get("date")).strip())
    except (TypeError, ValueError):
        return None
    if v != v:  # NaN guard
        return None
    return code3, dt.date(yr, 12, 31), v


def _fetch_batch(codes: list, date_param: str, iso2to3: dict, dl=None) -> dict | str | None:
    """{code: [(country code, date, value), ...]} of one request for many indicators, or None when the answer is not
    whole: a page did not come, the API refused the request (one bad code refuses all of them), the different rows are not
    as many as the answer says, a row belongs to a code that was not asked, or there are more pages than
    BATCH_MAX_PAGES. A code without any row is not in the result. It says nothing about a single code: the caller asks
    again. "stop": the time budget `dl` ended between two pages; nothing of the batch counts as asked. A kill at the
    unit's time limit would lose the whole pass, because the merge comes once, at the end."""
    want, out = set(codes), {}
    page, pages, total, seen = 1, 1, None, set()
    while page <= pages:
        j = _get_json(f"{BASE}/country/all/indicator/{';'.join(codes)}",
                      {"format": "json", "source": WDI_SOURCE_ID, "date": date_param, "per_page": PER_PAGE,
                       "page": page}, retries=2)
        if j == "transient" or not isinstance(j, list) or len(j) < 2 or not isinstance(j[0], dict) or not j[1]:
            return None
        try:
            pages, total = int(j[0]["pages"]), int(j[0]["total"])
        except (KeyError, TypeError, ValueError):
            return None
        if pages > BATCH_MAX_PAGES:
            return None
        for x in j[1]:
            code = (x.get("indicator") or {}).get("id")
            if code not in want:
                return None
            seen.add((code, (x.get("country") or {}).get("id"), x.get("date")))    # a row that comes twice counts once
            rows = out.setdefault(code, [])
            o = _obs(x, iso2to3)
            if o:
                rows.append(o)
        page += 1
        if page <= pages:
            if dl is not None and dl.spent():
                return "stop"
            time.sleep(RATE)
    return out if len(seen) == total else None


def _fetch_indicator(code: str, date_param: str, iso2to3: dict, tally: Tally,
                     keys: list, dates: list, vals: list, held=()) -> None:
    """Paginate one indicator over the date window; append parsed obs and tally the sub-unit.

    series_key = 'WDI:{code}:{code3}', code3 = countryiso3code if present else the 2->3 map.
    A row whose code can't be resolved AND whose value is null is skipped silently (those are
    null-valued aggregate placeholders the API pads windows with). A transient page failure
    flags the indicator transient; a fully parsed but data-empty window flags it empty. An
    answer without a data part (400, 404, or the API's own "indicator was not found") is
    missing when the store holds `WDI:{code}` (`held`).
    """
    page = pages = 1
    n_added = 0
    saw_any_row = False
    while True:
        j = _get_json(f"{BASE}/country/all/indicator/{code}",
                      {"format": "json", "date": date_param, "per_page": PER_PAGE, "page": page})
        if j == "transient":
            tally.transient_unit(f"{code}: page {page} did not come")
            return
        if not isinstance(j, list) or len(j) < 2:
            if page > 1:                                  # the first pages came: not "missing"
                tally.transient_unit(f"{code}: page {page} has no data part")
            else:
                tally.missing_unit(SOURCE, code, "HTTP 400 or 404, or an answer without a data part",
                                   held=f"WDI:{code}" in held)
            return
        if not j[1]:
            if page > 1:                                  # the page before said that this one exists
                tally.transient_unit(f"{code}: page {page} of {pages} came without rows")
                return
            break
        rows = j[1]
        for x in rows:
            saw_any_row = True
            o = _obs(x, iso2to3)
            if not o:
                continue
            keys.append(f"WDI:{code}:{o[0]}")
            dates.append(o[1])
            vals.append(o[2])
            n_added += 1
        meta = j[0] or {}
        try:
            pages = int(meta.get("pages", 1))
        except (TypeError, ValueError):
            pages = 1
        if page >= pages:
            break
        page += 1
        time.sleep(RATE)

    if n_added > 0:
        tally.added_unit(n_added)
    else:
        # A real 200 envelope (saw rows or a clean empty list) with no usable obs in the
        # trailing window is a genuinely quiet sub-unit, not a failure.
        tally.empty_unit()


def _series_maxes(tbl):
    """Cursor maxes folded to INDICATOR grain (2026-08-05): the store key is
    'WDI:<indicator>:<geo>' but the catalog serves one id per indicator
    ('worldbank_wdi:<indicator>' — the resolver's starts_with contract), so a
    store-key cursor could never map under §5.7: 10,255 changed keys unmapped
    every run and the 1,486 indicator CSVs never re-derived from CI. The middle
    segment IS the catalog id suffix; per-geo maxes fold into their indicator's."""
    out = {}
    if tbl.num_rows == 0:
        return out
    return _by_indicator((k, d and d.isoformat()) for k, d in
                         zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()))


def _by_indicator(pairs) -> dict:
    """{indicator: newest ISO date} of (store key, ISO date)."""
    out = {}
    for k, d in pairs:
        if d is None or k is None:
            continue
        parts = k.split(":")
        ind = parts[1] if len(parts) == 3 and parts[0] == "WDI" else k
        if ind not in out or d > out[ind]:
            out[ind] = d
    return out


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "worldbank_wdi.parquet")
    try:
        return _from_bulk(out_dir, path, Tally())
    except BulkFault as e:
        fault = f"{BULK} not merged ({e}): only the newest years were asked"
    print(f"[{SOURCE}] {fault}", flush=True)
    res = _from_api(out_dir, path, since)
    if res.status in ("ok", "no_change"):            # the old years are still owed
        res.status, res.error = "partial", fault
    else:
        res.error = f"{fault}; {res.error}"
    return res


def _from_api(out_dir, path, since) -> Result:
    """The newest years, indicator by indicator: the way when the one file does not come."""
    before = blob.row_count(path)
    tally = Tally()

    # Reference map for blank-iso3 aggregates — a wholesale gate. Without it, income-group
    # rows would either be dropped or keyed wrong; treat its loss as transient (retry).
    iso2to3 = _country_map()
    if iso2to3 is None:
        tally.transient_unit()
        return finalize(tally, before, None, source=SOURCE)

    # Indicator list — also a wholesale gate.
    indicators = _list_indicators()
    if indicators == "transient":
        tally.transient_unit()
        return finalize(tally, before, None, source=SOURCE)
    if not indicators:
        # 200 but an empty indicator list from a real body -> structural break.
        tally.structural_unit()
        return finalize(tally, before, None, source=SOURCE)

    start, end = _window(path, since)
    date_param = f"{start}:{end}"

    # INSTRUMENTED, because this source consumes its ENTIRE per-source cap and nothing said
    # where the time went or whether the pass finished. Measured 2026-08-02 (CI run
    # 30738981790): worldbank_wdi ran exactly 2,700s — the 45-minute orchestrator cap — and
    # reported `ok`. Separately, NY.GDP.MKTP.CD is missing 2025 entirely (233 entities
    # upstream, 0 stored) while 189 indicators ranked LATER than it do have 2025, so the gap
    # is not prefix starvation and not the date window. Without per-indicator progress there
    # is no way to tell a completed pass from one the cap truncated — and a truncated pass
    # that reports `ok` is the same false green this codebase keeps finding (#64).
    #
    # A hard kill leaves no summary line, so progress is printed AS IT GOES; the absence of
    # the final "pass COMPLETE" line is then itself the signal that the cap fired.
    # BUDGET + ROTATION. Without these this source did 45 minutes of work and stored NOTHING,
    # on every run, forever.
    #
    # Every observation is accumulated in memory and merged ONCE after the loop. The
    # orchestrator's 45-minute hard cap therefore did not truncate the pass — it destroyed it:
    # the merge never executed, so nothing reached the store. Measured in CI run 30738981790:
    #     TIMEOUT worldbank_wdi/_all — exceeded its 45-minute hard limit and was interrupted
    #     took 2,700s, peak_rss=3,463MB, status `timeout`
    # and worldbank_wdi has NO unit_state row at all — it has never once succeeded. The data in
    # the store is what the original bulk ingest left, which is why NY.GDP.MKTP.CD sits without
    # 2025 while the World Bank publishes it (#64).
    #
    # A full pass cannot fit the cap anyway: measured locally, 1,000 of 1,498 indicators took
    # 42.5 minutes and the rate DEGRADES (0.5/s -> 0.4/s) because a single bad indicator costs
    # up to ~7 minutes in retries (4 attempts x 90s timeout plus backoff) before it gives up.
    #
    # So: stop starting new indicators at BUDGET_MIN, which is deliberately UNDER the
    # orchestrator's cap so the fetcher yields on its own terms and the merge below actually
    # runs; then resume past the bookmark next time so the tail is reached rather than
    # re-walked. A bound over a fixed order without rotation is a truncation, not a budget
    # (R190) — and this one was not even a truncation, it was a discard.
    dl = Deadline(minutes=BUDGET_MIN)
    # A FULL SWEEP TAKES ABOUT THREE PASSES, SO THE PASSES SHARE ONE CYCLE (2026-12-23). A pass that the budget
    # stopped read `ok` and waited its cadence, though it had asked two thirds of the list at most. Now it books
    # the rest as deferred, and a later pass asks only that. An indicator that we hold and that the World Bank
    # removed keeps the source partial; for SWEEP_DAYS after a full cycle only such indicators are asked.
    cycle = RotationCycle(out_dir, indicators, sweep_days=SWEEP_DAYS)
    resumed = bool(cycle.visited)            # a part was read in an earlier pass, perhaps before the newest release
    order = [c for c in rotate_after(list(indicators), load_rotation(out_dir)) if not cycle.done(c)]
    keys, dates, vals = [], [], []
    held = HeldKeys(path, 2)
    offered = {f"WDI:{c}" for c in indicators}
    tally.not_listed(SOURCE, (p.split(":", 1)[1] for p in held.all() if p.startswith("WDI:") and p not in offered))
    t0 = time.monotonic()
    done = 0
    capped = False
    last_code = None
    size = max(1, BATCH)
    work = [order[i:i + size] for i in range(0, len(order), size)][::-1]     # a stack: the next batch is the last item
    n = asked = 0
    while work:
        if dl.spent():
            capped = True
            break
        codes = work.pop()
        got, asked = {}, asked + 1
        if len(codes) > 1:
            got = _fetch_batch(codes, date_param, iso2to3, dl)
            if got == "stop":
                capped = True
                break
            if got is None:
                # Not whole. Two halves: one bad code costs about 12 requests and not 50, and a slow answer gets smaller.
                half = len(codes) // 2
                print(f"[{SOURCE}] {len(codes)} indicators from {codes[0]} did not come in one answer - asked again in "
                      f"two halves", flush=True)
                work += [codes[half:], codes[:half]]
                time.sleep(RATE)
                continue
            # no row at all: only an answer for this code alone can say what that means
            work += [[c] for c in codes if c not in got][::-1]
            codes = [c for c in codes if c in got]
            if not codes:
                continue
        for code in codes:
            cycle.step(code, tally)
            if code in got:
                for code3, d, v in got[code]:
                    keys.append(f"WDI:{code}:{code3}")
                    dates.append(d)
                    vals.append(v)
                if got[code]:
                    tally.added_unit(len(got[code]))
                else:
                    tally.empty_unit()                       # rows came, none with a value: a quiet indicator
            else:
                _fetch_indicator(code, date_param, iso2to3, tally, keys, dates, vals, held)
        before_n, n = n, n + len(codes)
        last_code = codes[-1]
        # Written per sub-unit, not once at the end. The orchestrator's 45-minute cap
        # KILLS a source rather than breaking its loop, so an end-of-function save is
        # exactly what a kill destroys — which is why stat_estonia had never written a
        # _rotation.json at all while worldbank_wdi and hagstofa each wrote their first
        # one the moment they stopped being killed (R273). Relying on not being killed
        # to persist the state whose purpose is surviving a kill is circular.
        save_rotation(out_dir, last_code)
        done = n
        time.sleep(RATE)
        if n // 200 > before_n // 200:
            el = time.monotonic() - t0
            print(f"[{SOURCE}] {n:,}/{len(order):,} indicators in {el/60:.1f} min "
                  f"({n/max(el, 1):.1f}/s), {len(keys):,} obs so far", flush=True)
    cycle.step(None, tally)
    if capped:
        cycle.defer_unvisited(tally, skip_failed=True)
    if last_code:
        save_rotation(out_dir, last_code)                    # resume past here next run
    el = (time.monotonic() - t0) / 60
    if capped:
        print(f"[{SOURCE}] budget of {BUDGET_MIN} min spent after {el:.1f} min — "
              f"{done:,}/{len(order):,} indicators done, {len(order)-done:,} deferred to a "
              f"later pass (rotation bookmark saved); merging what was collected", flush=True)
    else:
        print(f"[{SOURCE}] pass COMPLETE: {len(order):,} indicators in {el:.1f} min, {asked:,} requests",
              flush=True)

    tbl = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date":   pa.array(dates, pa.date32()),
        "value":      pa.array(vals, pa.float64()),
    })

    if tbl.num_rows == 0:
        # No new obs anywhere in the trailing window. finalize() decides: a large all-empty
        # window raises DefinitiveError (structural), a small/quiet one returns no_change.
        # Either way existing data is untouched (we never call merge with 0 rows).
        res = finalize(tally, before, None, source=SOURCE, empty_window_floor=cycle.floor(tally))
        cycle.settle(tally)
        if resumed:
            res.new_vintage = NO_STAMP
        return res

    n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
    # Rebase the added count to ACTUAL new rows in the published file (merge dedups revisions
    # of already-stored cells away); keep transient/empty tallies for honest status.
    tally.added = max(0, n - before)
    res = finalize(tally, n, md, source=SOURCE, series_cursors=_series_maxes(tbl),
                   empty_window_floor=cycle.floor(tally))
    cycle.settle(tally)                      # after the merge: a visited indicator is a stored one
    if resumed:
        res.new_vintage = NO_STAMP           # so the next question starts one more pass, and that one reads everything
    return res
