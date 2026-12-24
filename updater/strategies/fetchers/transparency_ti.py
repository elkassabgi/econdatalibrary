"""S1 fetcher — Transparency International Corruption Perceptions Index (CPI).

License: CC BY 4.0 both ways. The earlier note here said "CC BY-ND 4.0 (TI)", which conflated
TI's SITE-CONTENT licence with its DATASET licence — DATABASE_LICENSES_VERBATIM.md records the
distinction verbatim and CONFIRMED: "the CPI and datasets are licensed under CC BY 4.0", while
"Except where otherwise noted, this work is licensed under CC BY-ND 4.0" covers the rest of the
site. So there is NO licensing reason to prefer the older copy. ~180 countries, annual, 2012-present.

TWO READS SINCE 2026-12-24. The copy at Our World in Data still ended in 2024, ten months after TI published
CPI 2025. So the run now also reads the table that the Humanitarian Data Exchange (HDX, United Nations) publishes
for the organisation Transparency International: every country and year since 2012, licence CC BY in its own record. Measured on
that day: all 2,312 values of the copy are in it, none different; it alone has 2025 (182 countries). HDX wins
where both have a value. The licence is read on every run: another one stops this read. Kosovo is KSV at TI and
OWID_KOS in our ids; our id stays. A country that is new (Belize in 2025) needs a catalogue row before a page
shows it. TI's own web host is not asked.
Single grouped parquet clean_full/transparency_ti/transparency_ti.parquet, schema
(series_key, obs_date, value) with series_key = "TI_CPI:cpi_score:{iso3}" and
obs_date = Dec-31 of the survey year.

Vintage: the max year of the copy AND the change time of the table at HDX. The CSV of the older copy returns ALL years on every call, so a per-obs delta is
meaningless — a new edition = a newer max year. The OWID host serves the CSV
dynamically (Last-Modified == request time, no ETag/Content-Length), so HEAD-based
http_vintage is useless here. Instead we cheaply GET the small (~67KB) CSV and use
its MAX YEAR as the vintage token (registry vintage_signal: "max-year compare vs
stored parquet; rewrite only if a newer year appears"). We re-fetch the whole table
each time and MERGE (dedup series_key+obs_date, new wins on a CPI revision, never
shrink). A 200 that parses 0 rows from a real body is a structural break.

ONE OF THE TWO IN ANOTHER FORM: the good one goes in, the run is partial and names the other. finalize() raises on a
structural break, and after the merge that would leave new rows in the store without a CSV: the next good run finds
nothing new. So a break is structural only when neither read gave a value, and then nothing was written.
"""
from __future__ import annotations
import csv
import datetime as dt
import io
import os
import re

import pyarrow as pa
import requests

from ... import config, blob, merge
from ..base import Result
from ._common import Tally, finalize
from ._vintage import UA

# OWID mirrors TI CPI — confirmed working 2026-06 (reliably public, CC BY).
#
# Until 2026-12-24 this was the only address, and the citation of the 182 catalogue rows names it (corrected
# 2026-08-01). Since then the table at HDX is read too; the citation needs both names.
URL = "https://ourworldindata.org/grapher/ti-corruption-perception-index.csv"

# The record of the table at HDX: its licence, and the address and change time of its files.
HDX = "https://data.humdata.org/api/3/action/package_show?id=global-corruption-perceptions-index"
HDX_FILE = "global_cpi_all.csv"
HDX_LICENCES = ("cc-by", "cc-by-igo")
HDX_YEAR = 2025                              # the newest year of the table when this was written: it cannot go back
MIN_COUNTRIES = 150                          # 182 in CPI 2025; far fewer is a changed table, not an edition
OUR_CODE = {"KSV": "OWID_KOS"}
SOURCE = "transparency_ti"
DEDUP = ("series_key", "obs_date")


def _parse_owid_csv(data: bytes):
    """OWID grapher CSV: Entity, Code, Year, Corruption Perceptions Index, ...
    Returns (keys, dates, vals, max_year)."""
    text = data.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))
    headers = reader.fieldnames or []
    code_col = next((h for h in headers if h.strip() in ("Code", "iso3", "ISO3", "code")), None)
    entity_col = next((h for h in headers if h.strip().lower() in ("entity", "country", "name")), None)
    year_col = next((h for h in headers if h.strip().lower() in ("year", "yr")), None)
    score_col = next((h for h in headers if "corruption" in h.lower() or "cpi" in h.lower()
                      or "perception" in h.lower()), None)
    if not year_col or not score_col:
        return [], [], [], None

    keys, dates, vals = [], [], []
    max_year = None
    for row in reader:
        iso3 = (row.get(code_col) or "").strip() if code_col else ""
        if not iso3 and entity_col:
            iso3 = (row.get(entity_col) or "").strip().replace(" ", "_")[:30]
        if not iso3:
            continue
        yr_raw = (row.get(year_col) or "").strip()
        try:
            yr = int(float(yr_raw))
            obs_d = dt.date(yr, 12, 31)
        except (ValueError, TypeError):
            continue
        v_raw = (row.get(score_col) or "").strip()
        if not v_raw or v_raw in ("NA", "N/A", "nan"):
            continue
        try:
            v = float(v_raw)
        except (ValueError, TypeError):
            continue
        if v != v:  # NaN
            continue
        keys.append(f"TI_CPI:cpi_score:{iso3}")
        dates.append(obs_d)
        vals.append(v)
        if max_year is None or yr > max_year:
            max_year = yr
    return keys, dates, vals, max_year


def _hdx_file():
    """({"url", "at"}, None) of the table, or (None, why). Raises requests' errors."""
    r = requests.get(HDX, headers=UA, timeout=60, allow_redirects=True)
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    try:
        p = r.json()["result"]
        files = [x for x in p["resources"] if x["name"] == HDX_FILE]
        licence, at, url = p["license_id"], files[0]["last_modified"], files[0]["url"]
    except (ValueError, KeyError, IndexError, TypeError):
        return None, "its record has another form"
    if licence not in HDX_LICENCES:
        return None, f"its licence is now {licence!r}: a person must look"
    if not at or not str(url).startswith("https://data.humdata.org/"):
        return None, "its record has another form"
    return {"url": url, "at": at}, None


def _parse_hdx(data: bytes) -> dict:
    """{(code, year): score}. {} when the table is not what we know: another header, a code or a score that is none,
    two scores for one country and year, or too few countries in its newest year."""
    rows = csv.DictReader(io.StringIO(data.decode("utf-8-sig", errors="replace")))
    if not {"iso3", "year", "score"} <= set(rows.fieldnames or []):
        return {}
    out: dict = {}
    for row in rows:
        code, year, score = ((row[c] or "").strip() for c in ("iso3", "year", "score"))
        if not score:
            continue
        try:
            y, v = int(year), float(score)
        except ValueError:
            return {}
        k = (OUR_CODE.get(code, code), y)
        if not re.fullmatch(r"[A-Z]{3}", code) or not 2012 <= y <= 2100 or not 0 <= v <= 100 or k in out:
            return {}
        out[k] = v
    newest = max((y for _c, y in out), default=0)
    return out if newest >= HDX_YEAR and sum(1 for _c, y in out if y == newest) >= MIN_COUNTRIES else {}


def current_vintage(unit):
    """Cheap probe: the max year of the small CSV of the older copy, and the change time of the table at HDX.
    Changes iff one of them moves. None if either can't be determined cheaply
    (the strategy then fetches anyway, which is safe)."""
    try:
        hdx, _why = _hdx_file()
    except (requests.Timeout, requests.ConnectionError):
        return None
    if not hdx:
        return None
    try:
        r = requests.get(URL, headers=UA, timeout=60, allow_redirects=True)
    except (requests.Timeout, requests.ConnectionError):
        return None
    if r.status_code != 200 or len(r.content) < 200:
        return None
    _, _, _, max_year = _parse_owid_csv(r.content)
    return f"copy:maxyear:{max_year}|hdx:{hdx['at']}" if max_year is not None else None


def _series_maxes(tbl):
    out = {}
    if tbl.num_rows == 0:
        return out
    for k, d in zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()):
        if d is None:
            continue
        if k not in out or d > out[k]:
            out[k] = d
    return {k: v.isoformat() for k, v in out.items()}


def _owid(tally, broken) -> dict:
    """{(code, year): score} of the copy; a failure is counted, and the table of HDX still goes in."""
    try:
        r = requests.get(URL, headers=UA, timeout=120, allow_redirects=True)
    except (requests.Timeout, requests.ConnectionError):
        tally.transient_unit("copy")
        return {}
    if r.status_code in (429, 500, 502, 503, 504):
        tally.transient_unit("copy")
        return {}
    keys, dates, vals = _parse_owid_csv(r.content)[:3] if r.status_code == 200 and len(r.content) >= 200 else ([], [], [])
    if not keys:
        broken.append("copy")          # 200 but parsed nothing -> schema break, not a quiet day
        return {}
    return {(k.rsplit(":", 1)[1], d.year): v for k, d, v in zip(keys, dates, vals)}


def _hdx(tally, broken) -> dict:
    """{(code, year): score} of the table at HDX."""
    try:
        found, why = _hdx_file()
        if not found:
            tally.transient_unit(f"HDX: {why}")
            return {}
        r = requests.get(found["url"], headers=UA, timeout=120, allow_redirects=True)
    except (requests.Timeout, requests.ConnectionError):
        tally.transient_unit("HDX: no answer")
        return {}
    if r.status_code != 200:
        tally.transient_unit(f"HDX: HTTP {r.status_code}")
        return {}
    got = _parse_hdx(r.content)
    if not got:
        broken.append(f"HDX: {HDX_FILE} has another form")
    return got


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "transparency_ti.parquet")
    before = blob.row_count(path)
    tally = Tally()

    broken: list = []                         # the reads whose answer has another form
    scores = _owid(tally, broken)
    scores.update(_hdx(tally, broken))        # TI's own table wins over the copy
    for label in broken:
        (tally.transient_unit if scores else tally.structural_unit)(label)
    if not scores:
        return finalize(tally, before, None, source=SOURCE)
    rows = sorted(scores.items())
    tbl = pa.table({"series_key": pa.array([f"TI_CPI:cpi_score:{c}" for (c, _y), _v in rows], pa.string()),
                    "obs_date": pa.array([dt.date(y, 12, 31) for (_c, y), _v in rows], pa.date32()),
                    "value": pa.array([v for _k, v in rows], pa.float64())})

    n, md, changed = merge.merge_and_write(path, tbl, mode="merge", whole=True, dedup_keys=DEDUP, report_changed_keys=True)
    if n > before:
        tally.added_unit(n - before)
    elif changed:
        tally.revised_unit("scores of earlier years")      # a corrected score adds no row and must reach the CSVs
    else:
        tally.empty_unit()
    res = finalize(tally, n, md, source=SOURCE, series_cursors=_series_maxes(tbl))
    res.changed_keys = changed
    return res
