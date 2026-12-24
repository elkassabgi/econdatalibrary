#!/usr/bin/env python3
"""CSO Ireland (Central Statistics Office) — PxStat full ingest.

License: Creative Commons Attribution 4.0 (CC BY 4.0)
Source: https://data.cso.ie / https://ws.cso.ie/public/api.restful/
No API key required.

Coverage: ~10,000+ tables across 9 themes:
  * Census (population by age, sex, nationality, housing, etc.)
  * Economy (national accounts, trade, finance, prices)
  * Labour Market and Earnings
  * People and Society (health, housing, crime, education)
  * Business Sectors (agriculture, industry, transport, tourism)
  * Environment (energy, climate, ecosystem)
  * Other Public Sector Bodies (Central Bank, Dept of Health, etc.)
  * High Value Datasets
  * Themed Publications

Run: python jobs/ingest_cso_ireland.py
"""
from __future__ import annotations
import datetime as dt, os, re, time
from collections import defaultdict
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
import sys as _sys
_sys.path.insert(0, ROOT)
from core import cso_search  # noqa: E402
from core.atomic import read_json, write_json  # noqa: E402
OUT  = os.path.join(ROOT, "data", "clean_full", "cso")
REST_BASE   = "https://ws.cso.ie/public/api.restful"
UA   = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com",
        "Content-Type": "application/json"}
RATE = 0.4
CATALOG_FILE = os.path.join(OUT, "_catalog.json")


def log(m):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    except UnicodeEncodeError:
        print(f"[{time.strftime('%H:%M:%S')}] {str(m).encode('ascii','replace').decode()}", flush=True)


def get_json(url: str, retries: int = 3) -> dict | None:
    for attempt in range(retries):
        try:
            r = requests.get(url, headers={"User-Agent": UA["User-Agent"]}, timeout=60)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 404):
                return None
            if r.status_code == 429:
                log("  429, sleeping 30s"); time.sleep(30); continue
            log(f"  GET HTTP {r.status_code}: {url[-60:]}")
        except Exception as e:
            log(f"  GET ERR: {e}")
        time.sleep(5 * (attempt + 1))
    return None


def build_catalog(refresh: bool = False) -> list[dict]:
    """Get all matrix (table) codes via Search, one request per subject (core/cso_search.py says why).

    refresh=True BYPASSES the on-disk short-circuit below. Without it there was no way to
    rebuild a stale catalog at all: the file exists, so this returned the same bytes forever,
    and the fetcher's refresh-on-miss would re-read and re-upload exactly the cache already
    known to be out of date.

    Measured 2026-08-03: 222 CSO matrices were unroutable for want of a subject mapping — 27 of
    the 36 sub-unit failures in CI run 30796923747 — and they consumed roughly 45% of every
    run's 60-table budget while never publishing anything, which is what kept cso from
    converging. The matrices themselves are fine (SIH13 and SIA208 both fetch today); they were
    simply missing from a cache nothing could refresh.
    """
    cat = None if refresh else read_json(CATALOG_FILE)
    if cat:
        log(f"Loaded catalog: {len(cat)} tables")
        return cat

    log("Fetching CSO Ireland full table catalog via Search, one request per subject...")
    got = cso_search.by_subject(UA)
    if not got.complete:
        # Nothing is kept: a saved list is read for ever (the short-circuit above), and main() skips a subject
        # whose parquet exists, so a list with a hole would leave tables out with no word about it.
        for why, names in got.reasons().items():
            log(f"  {len(names)} of {got.asked} subjects not read ({why}): {', '.join(names)}")
        log("Failed to get the full catalog - the saved one stays as it is")
        return []
    catalog = [cso_search.catalogue_row(m) for m in got.rows.values()]

    log(f"Catalog complete: {len(catalog)} tables ({sum(1 for c in catalog if not c['Archived'])} current)")
    os.makedirs(OUT, exist_ok=True)
    write_json(CATALOG_FILE, catalog)
    return catalog


def parse_date(s: str) -> dt.date | None:
    s = (s or "").strip()
    try:
        # Annual: "2022", "2022A1"
        if re.match(r"^\d{4}$", s):
            return dt.date(int(s), 12, 31)
        m = re.match(r"^(\d{4})A1$", s, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), 12, 31)
        # Monthly: "2022M01", and "2026M6" (HSPAE26: only its October to December were stored until 2026-12-24).
        # CSO wrote "2007MO4" once, with the letter O (HSM09).
        m = re.match(r"^(\d{4})MO?(\d{1,2})$", s, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), int(m.group(2)), 1)
        # Quarterly: "2022Q1", and "2021Q03" (PWLB01)
        m = re.match(r"^(\d{4})Q0?([1-4])$", s, re.IGNORECASE)
        if m:
            q = int(m.group(2))
            return dt.date(int(m.group(1)), (q - 1) * 3 + 1, 1)
        # Half-year: "2022H1", "2022S1"
        m = re.match(r"^(\d{4})[HS](\d)$", s, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), 1 if m.group(2) == "1" else 7, 1)
        # Weekly: "2022W01"
        m = re.match(r"^(\d{4})W(\d{2})$", s, re.IGNORECASE)
        if m:
            yr, wk = int(m.group(1)), int(m.group(2))
            return dt.date.fromisocalendar(yr, wk, 1)
        # TLIST style: "TLIST(A1)" is the dimension name, values are years
        if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
            return dt.date.fromisoformat(s)
        # DAILY, TLIST(D1): "2010M01D01". MEASURED 2026-08-03 — MTD05 ("Precipitation Amount")
        # and MTH05 each publish ~6,025 of these. Both return HTTP 200 with real bodies (MTD05
        # is 557,685 bytes) and BOTH PARSED TO ZERO ROWS, because this grammar stopped at
        # monthly. The fetcher then filed them as "fetch_table returned no rows (network failure
        # after retries...)" — so a pure parser gap was reported as upstream weather, for every
        # daily matrix CSO publishes.
        m = re.match(r"^(\d{4})M(\d{2})D(\d{2})$", s, re.IGNORECASE)
        if m:
            mo, dy = int(m.group(2)), int(m.group(3))
            if 1 <= mo <= 12 and 1 <= dy <= 31:
                return dt.date(int(m.group(1)), mo, dy)   # ValueError -> None for 02-30 etc.
            return None
        # SPLIT / ACADEMIC YEAR: "2003-2004" (EDA21, "Average Class Size in Mainstream National
        # Schools"; 22 codes, all dropped). Dated to the year the period BEGINS, matching bare
        # YYYY -> that year's 31 Dec above.
        #
        # Second year must be first + 1. parse_date also feeds is_time_dim's value-driven
        # fallback, so a loose ^\d{4}-\d{4}$ would let a range label ("1990-2000") read as a
        # date and could promote a classification axis to the time axis — the swapped-axis
        # defect that cost 290 matrices and 754,780 rows to repair (R288).
        # (2026-09-29, review AR-167: is_time_dim no longer calls parse_date - its value fallback
        # is its own regex - so the first+1 rule now guards the DATING convention, not axis choice.)
        m = re.match(r"^(\d{4})-(\d{4})$", s)
        if m:
            y1, y2 = int(m.group(1)), int(m.group(2))
            if y2 == y1 + 1:
                return dt.date(y1, 12, 31)
            return None
    except (ValueError, TypeError):
        pass
    return None


def is_time_dim(dim_id: str, values: list[str]) -> bool:
    did = dim_id.upper()
    # CSO uses TLIST(A1), TLIST(M1), TLIST(Q1), etc.
    if did.startswith("TLIST"):
        return True
    if did in ("TIME", "YEAR", "PERIOD", "TID"):
        return True
    if values:
        # THE 4-DIGIT PREFIX MUST BE A PLAUSIBLE YEAR, not merely four digits. CSO
        # classification dimensions use numeric sentinel codes — 3001/3002 for category splits,
        # 9998/9999 for "not stated"/"all" — and `^\d{4}...$` alone accepts every one of them,
        # so a classification axis could pass as time and have its codes parsed as years. That
        # produced 434,408 rows dated beyond 2100 in the live store (272,445 in Census 2016
        # alone, at 9998-12-31), and it is the same hole ingest_pxweb.py's is_time_dim already
        # closes: "its values parse ... to a SANE year".
        #
        # The bound is 1800..2100, not current_year+2 as pxweb uses: detection must not reject
        # a genuine projection axis, and legitimate long horizons exist in this fleet (un_wpp
        # reaches 2101, gapminder 2100). 1800..2100 excludes every sentinel observed
        # while leaving real data alone.
        sample = values[:5]
        yr_count = 0
        for v in sample:
            m = re.match(r"^(\d{4})[MQHSAW]?\d*$", str(v).strip())
            if m and 1800 <= int(m.group(1)) <= 2100:
                yr_count += 1
        return yr_count >= len(sample) * 0.6
    return False


def _on_axis(dim_id: str, code: str) -> str:
    """The code '20202' is the second QUARTER under TLIST(Q1) and the second HALF under TLIST(H1), so only the axis
    can tell them apart. Without it five half-year tables had 1 April for 1 July (HMAA01, HMAA03, HMAA04, HMAA05,
    RIH02; read in the store 2026-12-24)."""
    m = re.match(r"^(\d{4})([12])$", str(code).strip())
    return f"{m.group(1)}H{m.group(2)}" if m and dim_id.upper() == "TLIST(H1)" else code


# ---- spans of time: 'April-May 2022', '2016-2021', 'Q32021 - Q32022' ------------------------------------------------------
# Until 2026-12-24 no span was dated, because which day it stands for was the owner's call (50-queue.md). His yes of that day:
# the END of the span (31 December of the last year; the first day of the last month or quarter), and the span itself in the
# series key ('PERIOD=2016-2021'), so that a value for six years is not read as a value for one day. It is for the tables that
# he was shown, by name: jobs/cso_span_tables.tsv. '2021/2022' in the 42 joint census tables is the Irish census of 2022, not
# the school year 2021. The 5 tables of kind 'school year' keep the school-year rule of parse_date ('2016 - 2017' ->
# 2016-12-31, no span in the key).
SPAN_LIST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cso_span_tables.tsv")
_MONTHS = {m: i for i, m in enumerate(("january", "february", "march", "april", "may", "june", "july", "august", "september",
                                       "october", "november", "december"), 1)}


def _read_span_list(path: str) -> dict[str, str]:
    with open(path, encoding="utf-8") as f:
        rows = [ln.rstrip("\r\n").split("\t") for ln in f if ln.strip() and not ln.startswith("#")]
    return dict(rows[1:])


SPAN_TABLES = _read_span_list(SPAN_LIST)


def span_ends(text: str) -> "tuple[dt.date, dt.date] | None":
    """(date of the first part, date of the last part) of a span, each as this library writes such a period; None when it
    is no span, or its end is not after its start."""
    s = " ".join(str(text or "").split())
    a = b = None
    if m := re.match(r"^(\d{4}) ?[-/] ?(\d{4}|\d{2})$", s) or re.match(r"^(\d{4})(\d{4})$", s):
        y1, y2 = int(m.group(1)), int(m.group(2))
        if len(m.group(2)) == 2:
            y2 += y1 // 100 * 100 + (100 if y2 < y1 % 100 else 0)
        if 1800 <= y1 and y2 <= 2100:
            a, b = dt.date(y1, 12, 31), dt.date(y2, 12, 31)
    elif m := re.match(r"^([A-Za-z]+) ?- ?([A-Za-z]+) ?(\d{4})$", s):
        m1, m2 = _MONTHS.get(m.group(1).lower()), _MONTHS.get(m.group(2).lower())
        if m1 and m2:                                # 'December-January 2023' does not say which year is meant: not dated
            a, b = dt.date(int(m.group(3)), m1, 1), dt.date(int(m.group(3)), m2, 1)
    elif m := re.match(r"^Q([1-4]) ?(\d{4}) ?- ?Q([1-4]) ?(\d{4})$", s):
        q1, y1, q2, y2 = map(int, m.groups())
        a, b = dt.date(y1, 3 * q1 - 2, 1), dt.date(y2, 3 * q2 - 2, 1)
    return (a, b) if a and b and a < b else None


def span_period(mtr: str, code: str, label: str) -> "tuple[dt.date | None, str] | None":
    """(date, text for the key) of a span of a table in SPAN_TABLES. None: no such table or no span, so parse_date is asked.
    (None, ""): a span that nobody can date for sure, because its code and its label are two different spans, or because a
    school year has more than one year. It gets NO date: parse_date would read one of the two as a school year."""
    kind = SPAN_TABLES.get(mtr)
    if kind is None:
        return None
    by_label, by_code = span_ends(label), span_ends(code)
    if by_label and by_code and by_label != by_code:
        return None, ""
    got = by_label or by_code
    if got is None:
        return None
    if kind == "school year":
        return (got[0] if got[1].year == got[0].year + 1 else None), ""
    return got[1], " ".join(str(label if by_label else code).split())


def parse_jsonstat2(data: dict, prefix: str) -> list[tuple[str, dt.date, float]]:
    results = []
    try:
        dim_ids   = data.get("id", [])
        dim_sizes = data.get("size", [])
        dims      = data.get("dimension", {})
        values    = data.get("value", [])
        if not dim_ids or not values:
            return results

        time_dim_idx = None
        dim_codes = []
        dim_labels = []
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
            # Some tables index the time axis POSITIONALLY ("0","1","2"…) and carry the real
            # period only in the category label. A code-only date lookup then parses nothing,
            # every observation is skipped, and a good 200 yields zero rows — which the fetcher
            # reports as a structural break. Keep the labels as a date fallback; the KEY still
            # uses codes, so no existing series_key changes.
            lab = cat.get("label", {})
            dim_labels.append([lab.get(c, "") if isinstance(lab, dict) else ""
                               for c in pos_to_code])
        # TIME DIMENSION: AUTHORITATIVE FIRST, HEURISTIC ONLY AS A LAST RESORT.
        #
        # This used to be `if time_dim_idx is None and is_time_dim(...)` inside the loop above —
        # FIRST MATCH WINS. is_time_dim answers True for any dimension where >=60% of a
        # FIVE-VALUE sample matches ^\d{4}[MQHSAW]?\d*$, and CSO classification dimensions are
        # full of numeric sentinel codes (3001, 9998, 9999 for "not stated"/"all"). So a
        # classification axis that merely appeared BEFORE the real TLIST axis was taken as time,
        # and its codes were parsed as years.
        #
        # Measured on the live store 2026-08-03: 434,408 of cso's 48,960,271 rows (0.887%),
        # across 11 files, carry an obs_date beyond the year 2100 — 272,445 in
        # 10_Census_2016.parquet alone, dated 9998-12-31. The keys show the mechanism plainly:
        #   CSO:B0726:...C02750V03319A=3001:...        -> 3001-12-31
        #   CSO:VSA10:TLIST(A1)=2019:STATISTIC=...     -> 2452-12-31
        # In the second, TLIST(A1)=2019 is sitting in the KEY, which is where a dimension goes
        # when it was NOT chosen as the time axis: the real year was right there and lost to an
        # earlier numeric dimension.
        #
        # Two passes fix it without touching is_time_dim's meaning. An explicitly named time
        # axis (TLIST*, TIME/YEAR/PERIOD/TID, or JSON-stat's own role.time) is authoritative and
        # cannot be outvoted by a coincidence of digits; the sample heuristic still runs, but
        # only for tables that name nothing. This is the same value-first principle the other
        # eight PxWeb ingesters already use via core/pxweb.resolve_time_dim.
        role_time = set((data.get("role") or {}).get("time") or [])
        for i, did in enumerate(dim_ids):
            u = did.upper()
            if did in role_time or u.startswith("TLIST") or u in ("TIME", "YEAR", "PERIOD", "TID"):
                time_dim_idx = i
                break
        if time_dim_idx is None:
            for i, did in enumerate(dim_ids):
                if is_time_dim(did, dim_codes[i]):
                    time_dim_idx = i
                    break

        if time_dim_idx is None:
            return results
        mtr = prefix[4:] if prefix.startswith("CSO:") else ""
        spans = [span_period(mtr, c, lb) for c, lb in zip(dim_codes[time_dim_idx], dim_labels[time_dim_idx])]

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
            obs_date, span = spans[t_pos] or (None, "")
            if spans[t_pos] is None:
                obs_date = parse_date(_on_axis(dim_ids[time_dim_idx], t_codes[t_pos]))
            if obs_date is None and spans[t_pos] is None:
                # positional-index time codes: the period is in the label (see above)
                t_labels = dim_labels[time_dim_idx] if time_dim_idx < len(dim_labels) else []
                if t_pos < len(t_labels):
                    obs_date = parse_date(t_labels[t_pos])
            if obs_date is None:
                continue

            key_parts = [prefix]
            for i, (did, pos) in enumerate(zip(dim_ids, dim_indices)):
                if i == time_dim_idx:
                    continue
                codes_for_dim = dim_codes[i]
                code_val = codes_for_dim[pos] if pos < len(codes_for_dim) else str(pos)
                key_parts.append(f"{did}={code_val}")
            if span:
                key_parts.append(f"PERIOD={span}")

            results.append((":".join(key_parts), obs_date, v))
    except Exception as e:
        log(f"  JSON-stat2 parse error: {e}")
    return results


def fetch_table_detailed(mtr_code: str) -> "tuple[list[tuple[str, dt.date, float]], str]":
    """(rows, outcome) where outcome is 'ok' | 'no_body' | 'unparsed' | '<n> period(s) not read: ...' (with rows).

    WHY THE OUTCOME EXISTS. fetch_table() returns [] for two opposite conditions and the caller
    could not tell them apart, so cso's fetcher logged one sentence — "network failure after
    retries, or a 200 that parsed 0 obs" — and filed both as TRANSIENT. Transient is a promise
    that retrying helps. It does for a flaky hour; it never does for a body we cannot read.

    That ambiguity hid ~6M rows: all nine matrices cso reported as `60/60 sub-unit(s)
    transient-failed` were returning HTTP 200 with real bodies (MTD05 is 557,685 bytes) and
    parsing to zero, because the period grammar had no daily or academic-year case (R299).

        no_body   get_json exhausted its retries — the publisher's problem, self-heals
        unparsed  a real body that yielded no observations — OUR problem, never self-heals

    Callers keep classifying as they like; what they can no longer do is confuse the two.
    """
    url = f"{REST_BASE}/PxStat.Data.Cube_API.ReadDataset/{mtr_code}/JSON-stat/2.0/en"
    data = get_json(url)
    time.sleep(RATE)
    if not data:
        return [], "no_body"
    rows = parse_jsonstat2(data, f"CSO:{mtr_code}")
    if rows:
        lost = undated_codes(data, mtr_code)
        return rows, ("ok" if not lost else f"{len(lost)} period(s) not read: {', '.join(lost[:3])}")
    return [], _why_unparsed(data)


# '2019-2023' or its compact code '20192023' (EIIA15, 2026-09-29: the dash-only pattern missed the compact
# form, so a window table read `unparsed` - OUR bug - instead of span_time, and was retried every run)
_SPAN = re.compile(r"^(\d{4})-?(\d{4})$")


# More than one year or month in one code or label: '2021/2022', '2016 - 2017', 'April-May 2022', 'Q32021 - Q32022'.
_WINDOW = re.compile(r"\d{4}\s*[-/]\s*\d{2}|[A-Za-z]{3,}\s*-\s*[A-Za-z]{3,}|\d\s*-\s*Q\d")
# '2021-05' looks like the window '2021/22' and is a month. '2011/12' is a school year: 12 is the next year.
_MONTH = re.compile(r"^\s*(\d{4})\s*[-/]\s*(0[1-9]|1[0-2])\s*$")


def _is_window(code: str, label: str) -> bool:
    for s in (code, label):
        m = _MONTH.match(s)
        if m and int(m.group(2)) != (int(m.group(1)) + 1) % 100:
            return False
    return bool(_SPAN.match(code) or _WINDOW.search(f"{code} {label}"))


def undated_codes(data, mtr: str = "") -> list[str]:
    """The periods of a table that parse_date cannot read, for a table that has rows. Each value of such a period is
    dropped, and nothing said so: HSPAE26 had 24 of its 58 months. A window is left out on purpose until its date is
    decided, so it is not named here."""
    ids = data.get("id") or []
    role = (data.get("role") or {}).get("time") or []
    tdim = next((d for d in ids if d in role or str(d).upper().startswith("TLIST")), None)
    cat = ((data.get("dimension") or {}).get(tdim) or {}).get("category") or {}
    lab = cat.get("label") if isinstance(cat.get("label"), dict) else {}
    return [str(c) for c in (cat.get("index") or [])
            if ((span_period(mtr, str(c), str(lab.get(c, ""))) or (None,))[0] is None)
            and (span_period(mtr, str(c), str(lab.get(c, ""))) is not None
                 or (parse_date(_on_axis(tdim, str(c))) is None and parse_date(str(lab.get(c, ""))) is None))
            and (mtr in SPAN_TABLES or not _is_window(str(c), str(lab.get(c, ""))))]


def _why_unparsed(data) -> str:
    """Name a 200 that yielded no observations, so the caller can tell the publisher's empty
    table from our parser gap (both used to read 'unparsed', retried every run - measured
    2026-09-23 on 12 matrices):

        all_null   every value is null: CSO publishes the cube empty (HRD51: 108 of 108,
                   DOTA09: 450,846 of 450,846). Nothing to parse; not ours.
        span_time  the AUTHORITATIVE time axis holds only multi-year windows ('2019-2023':
                   ROA41..ROA52, rolling five-year road-injury tables). The grammar declines
                   them ON PURPOSE - only a one-year span is an academic year (R288) - so which
                   date a window stands for is a convention not yet decided, not a parse bug.
        undated_time  the AUTHORITATIVE time axis has codes, and NOT ONE of them (nor its label)
                   is dated by parse_date. Measured 2026-10-18 on 59 matrices that led cso's
                   queue every run: CPNI09..53 '2021/2022' (the joint IE 2022 + NI 2021 census),
                   EOSA01..14 '2012/17' / '2017/21', EAACC05 '2013/16', EAACC21/22 '2023/2024'.
                   These are NOT dated here on purpose: '2021/2022' through the split-year rule
                   would put Census 2022 at 2021-12-31. Which date such a code stands for is a
                   convention for the owner, so the body is named, not guessed at.
        unparsed   anything else: a real gap in OUR parser (no authoritative time axis, or some
                   time codes date and still no observation came out).
    """
    try:
        vals = data.get("value")
        if isinstance(vals, dict):
            vals = list(vals.values())
        if isinstance(vals, list) and vals and all(v is None for v in vals):
            return "all_null"
        role_time = (data.get("role") or {}).get("time") or []
        ids = data.get("id") or []
        # the SAME authoritative rule parse_jsonstat2 applies before its heuristic fallback
        tdim = next((d for d in ids if d in role_time or str(d).upper().startswith("TLIST")
                     or str(d).upper() in ("TIME", "YEAR", "PERIOD", "TID")), None)
        if tdim is not None:
            idx = (data.get("dimension") or {}).get(tdim, {}).get("category", {}).get("index")
            codes = list(idx.keys()) if isinstance(idx, dict) else list(idx or [])
            spans = [_SPAN.match(str(c)) for c in codes]
            if codes and all(m and int(m.group(2)) > int(m.group(1)) + 1 for m in spans):
                return "span_time"
            # parse_jsonstat2 tries the code, then the label; so does this. parse_date is looked
            # up as a module global, so under the fetcher it is the SAME wrapped parser the rows
            # went through (_parse_period), never a second grammar that could disagree.
            lab = (data.get("dimension") or {}).get(tdim, {}).get("category", {}).get("label")
            lab = lab if isinstance(lab, dict) else {}
            if codes and not any(parse_date(str(c)) is not None
                                 or parse_date(str(lab.get(c, ""))) is not None for c in codes):
                return "undated_time"
    except (AttributeError, TypeError, ValueError):
        pass
    return "unparsed"


def fetch_table(mtr_code: str) -> list[tuple[str, dt.date, float]]:
    """Rows only. Kept for the bulk ingest path, which has no use for the outcome."""
    return fetch_table_detailed(mtr_code)[0]


def main():
    os.makedirs(OUT, exist_ok=True)

    catalog = build_catalog()
    log(f"Processing {len(catalog)} CSO Ireland tables")

    # Group by subject
    by_subject: dict[str, list] = defaultdict(list)
    for t in catalog:
        sbj = f"{t['SbjCode']}_{t['SbjValue'][:30].replace(' ','_').replace('/','_')}"
        by_subject[sbj].append(t)

    log(f"Found {len(by_subject)} subjects")
    total_obs = 0

    for sbj_key in sorted(by_subject.keys(), key=lambda x: int(x.split("_")[0])):
        tables = by_subject[sbj_key]
        out_path = os.path.join(OUT, f"{sbj_key[:50]}.parquet")
        if os.path.exists(out_path):
            n = pq.read_metadata(out_path).num_rows
            log(f"  Skip {sbj_key[:40]}: {n:,} rows")
            total_obs += n
            continue

        log(f"  Subject {sbj_key[:40]}: {len(tables)} tables")
        all_keys, all_dates, all_vals = [], [], []
        seen: set[tuple] = set()

        for i, t in enumerate(tables):
            mtr = t["MtrCode"]
            if not mtr:
                continue
            try:
                rows = fetch_table(mtr)
                n = 0
                for key, d, v in rows:
                    tok = (key, d)
                    if tok not in seen:
                        seen.add(tok)
                        all_keys.append(key)
                        all_dates.append(d)
                        all_vals.append(v)
                        n += 1
                if n > 0:
                    log(f"    [{i+1}/{len(tables)}] {mtr}: {n:,} obs")
            except Exception as e:
                log(f"    [{i+1}] {mtr} ERR: {e}")

        if all_vals:
            tbl = pa.table({
                "series_key": pa.array(all_keys,  pa.string()),
                "obs_date":   pa.array(all_dates, pa.date32()),
                "value":      pa.array(all_vals,  pa.float64()),
            })
            pq.write_table(tbl, out_path, compression="zstd")
            n = pq.read_metadata(out_path).num_rows
            log(f"  {sbj_key[:40]}: {n:,} obs saved")
            total_obs += n
        else:
            log(f"  {sbj_key[:40]}: 0 obs")

    log(f"DONE: {total_obs:,} total CSO Ireland observations")


if __name__ == "__main__":
    main()
