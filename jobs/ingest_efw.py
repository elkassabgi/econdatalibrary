"""Ingest Economic Freedom of the World (Fraser Institute) -> clean_full/efw/efw.parquet.

PERMISSION: written grant on file (DATABASE_LICENSES_VERBATIM.md, "Economic Freedom of
the World" section, 2026-08-10): non-commercial re-host with attribution + link-back to
efotw.org, annual refresh cadence. Data acquisition is the publisher's own published
annual dataset download on efotw.org - nothing is crawled beyond it.

SOURCE (since 2026-12-09). efotw.org was rebuilt on 2026-12-07 as static pages. The JSON
API this module used to read (https://efotw.org/api/v1/ftw_get_all_data) now answers
404 with an HTML "Page not found" page. The only data the site publishes is ONE workbook,
linked from the dataset page:

  DATASET_PAGE  https://efotw.org/dataset/
                its schema.org Dataset JSON-LD lists the workbook as
                distribution[].contentUrl, e.g.
                https://efotw.org/downloads/EFW_2026_For_Researchers.xlsx
                (2026 edition: 4,354,953 bytes, Last-Modified 2026-12-07 21:18:06 GMT)

The file name carries the edition year, so the URL is DISCOVERED from the dataset page on
every run, never pinned (a pinned edition URL misses the next edition - the yale_epi and
maddison class, ledger R78/R159).

WORKBOOK LAYOUT (2026 edition). Sheet "EFW Ratings": rows 1-3 are area / component
group headers, row 4 is the column header row, one data row per (year, jurisdiction).
165 jurisdictions; years 1970, 1975, ..., 1995 (five-yearly) and 2000..2024 (annual).
Cells are a mix of int, float and numeric TEXT ("8.53"); an empty cell is "" or None.
Values are stored AS PUBLISHED (unrounded). The API served the five area scores at 2 dp;
the workbook carries full floats (USA area1 1970: API 5.42, workbook 5.419644990608869).
Index, rank and quartile are 2 dp / integers in both. Nothing is rounded to match the past.
The ~70 component columns (1A..5D) are not ingested (outside the 13-measure series set).
Other sheets ("EFW Panel Dataset", the chain-linked panel; "EFW Ratings 1950-1965",
keyed by country NAME) are not read: neither carries the 13 measures below.

SERIES DESIGN (unchanged from the API era - same keys, same grain):
  series_key = "<ISO3>:<measure>", measure one of
    index | rank | quartile | area1..area5 | area1_rank..area5_rank   (13 per jurisdiction)
  obs_date = Dec-31 of the year (period-END), value = float.

COLUMN MAP - every measure is mapped to ONE exact header text (case and whitespace
folded), never to a column position:

  index       "ECONOMIC FREEDOM ALL AREAS"     (the API's summary_index)
  rank        "EFW RANK"                       (the API's rank)
  quartile    "EFW QUARTILE"                   (the API's quartile)
  area1       "Area 1 Size of Government"
  area2       "Area 2 Legal System & Property Rights -- With Gender Adjustment"
                (the API's Area2 was labelled "Legal Sys & Prop. Rights (Adj.)" - the
                 gender-ADJUSTED area. The workbook also carries the unadjusted column
                 "... -- Without Gender Adjustment", which is NOT used.)
  area3       "Area 3 Sound Money"
  area4       "Area 4 Freedom to trade internationally"
  area5       "Area 5 Regulation"
  areaN_rank  "Area N Rank"

The mapping was proved on 2026-12-09 against the API-era store (2026-08-11 copy, 58,486
rows) by ARGMAX, not by equality - the 2026 edition restates history, so few values are
equal. For each of the 13 measures, the mapped column is the one of all numeric columns of
the sheet that agrees best with the stored series, and the runner-up is far behind (Area 2
"With" vs "Without Gender Adjustment" is the close call; numbers in the PR).

A missing header, a header found twice, or a missing sheet is a STRUCTURAL break and
raises LayoutError - the fetcher then keeps the stored data and reports the break.
"""
from __future__ import annotations

import datetime as dt
import html as _html
import io
import json
import os
import re
import sys
from urllib.parse import urljoin, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATASET_PAGE = "https://efotw.org/dataset/"
# The last workbook URL the dataset page listed (2026-12-09). Used ONLY when the page answers
# 200 and lists NO .xlsx at all (a page re-layout), and the run note then says so. When the page
# lists workbooks but none is a single choice, that is a structural break naming them - never
# this fallback, which would read last year's edition behind a green run.
FALLBACK_XLSX_URL = "https://efotw.org/downloads/EFW_2026_For_Researchers.xlsx"
PUBLISHER_HOST = "efotw.org"
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
OUT_DIR = os.path.join(ROOT, "data", "clean_full", "efw")

SHEET = "EFW Ratings"
YEAR_COL = "year"
ISO_COL = "iso_code"
COUNTRY_COL = "countries"

# measure -> the ONE header text (folded by _fold) the measure is read from.
MEASURE_HEADERS = (
    ("index", "economic freedom all areas"),
    ("rank", "efw rank"),
    ("quartile", "efw quartile"),
    ("area1", "area 1 size of government"),
    ("area2", "area 2 legal system & property rights -- with gender adjustment"),
    ("area3", "area 3 sound money"),
    ("area4", "area 4 freedom to trade internationally"),
    ("area5", "area 5 regulation"),
    ("area1_rank", "area 1 rank"),
    ("area2_rank", "area 2 rank"),
    ("area3_rank", "area 3 rank"),
    ("area4_rank", "area 4 rank"),
    ("area5_rank", "area 5 rank"),
)
MEASURES = tuple(m for m, _ in MEASURE_HEADERS)

# Area labels for the cataloguer's sidecar (tools/_cat_efw.py reads _efw_meta.json).
# These are the API-era labels VERBATIM (the 2026-08-11 _efw_meta.json): the workbook's own
# header texts differ, and a cataloguer re-run on new labels would RETITLE 165 served series.
AREA_LABELS = {
    "area1": "Size of Government",
    "area2": "Legal Sys & Prop. Rights (Adj.)",
    "area3": "Sound Money",
    "area4": "Freedom to Trade Internationally",
    "area5": "Regulation",
}

_HEADER_SCAN_ROWS = 10      # the header row is searched for in the first N rows
_MISSING = {"", "-", "n/a", "na", "..", "."}


class LayoutError(ValueError):
    """The workbook does not have the layout this parser was proved against (structural)."""


def _fold(s) -> str:
    return re.sub(r"\s+", " ", str(s)).strip().casefold()


# --------------------------------------------------------------------- discovery

_LDJSON = re.compile(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
                     re.S | re.I)
_XLSX_HREF = re.compile(r'(?:href|contentUrl)["\']?\s*[=:]\s*["\']([^"\']+\.xlsx)["\']', re.I)


def _edition_year(url: str) -> int:
    m = re.findall(r"(19|20)(\d\d)", os.path.basename(urlparse(url).path))
    return int(m[-1][0] + m[-1][1]) if m else -1


def xlsx_candidates(page_html: str, base: str = DATASET_PAGE) -> list[str]:
    """Every workbook URL the dataset page lists on the publisher's host, sorted.

    Reads the schema.org Dataset JSON-LD first (distribution[].contentUrl), then any
    .xlsx link on the page. Only https files on efotw.org count.
    """
    found: set[str] = set()
    for block in _LDJSON.findall(page_html or ""):
        try:
            doc = json.loads(_html.unescape(block))
        except ValueError:
            continue
        docs = doc if isinstance(doc, list) else [doc]
        for d in docs:
            if not isinstance(d, dict) or d.get("@type") != "Dataset":
                continue
            dist = d.get("distribution") or []
            for item in (dist if isinstance(dist, list) else [dist]):
                if isinstance(item, dict):
                    u = item.get("contentUrl") or ""
                    if u.lower().endswith(".xlsx"):
                        found.add(urljoin(base, u))
    if not found:
        for u in _XLSX_HREF.findall(page_html or ""):
            found.add(urljoin(base, _html.unescape(u)))
    found = {u for u in found
             if (urlparse(u).hostname or "").lower() in (PUBLISHER_HOST, "www." + PUBLISHER_HOST)
             and urlparse(u).scheme == "https"}
    return sorted(found)


def choose_xlsx(candidates) -> str | None:
    """The one workbook to read from `candidates`, or None when no single choice exists.

    A file whose name says "Researchers" (the research dataset) is preferred over any
    other workbook; among those, the newest edition (largest year in the file name) wins.
    A tie between distinct files is refused (None), never guessed - the caller books it
    as a structural break naming the candidates.
    """
    cands = sorted(set(candidates or ()))
    if not cands:
        return None
    pref = [u for u in cands if "researchers" in os.path.basename(urlparse(u).path).casefold()]
    pool = pref or cands
    best = max(_edition_year(u) for u in pool)
    top = [u for u in pool if _edition_year(u) == best]
    return top[0] if len(top) == 1 else None


def discover_xlsx_url(page_html: str, base: str = DATASET_PAGE) -> str | None:
    """The workbook URL the dataset page publishes, or None (none listed, or no single choice)."""
    return choose_xlsx(xlsx_candidates(page_html, base))


def is_xlsx(body: bytes) -> bool:
    """An xlsx is a zip archive; anything else (an HTML error page, a JSON body) is not."""
    return bool(body) and body[:4] == b"PK\x03\x04"


# --------------------------------------------------------------------- parse

def _num(v):
    """float for a numeric cell, None for an empty one, raises ValueError for anything else."""
    if v is None:
        return None
    if isinstance(v, bool):
        raise ValueError(v)
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    if s.casefold() in _MISSING:
        return None
    return float(s)


def _year(v) -> int | None:
    try:
        y = int(float(str(v).strip()))
    except (TypeError, ValueError):
        return None
    return y if 1900 <= y <= 2200 else None


def build_table_xlsx(body: bytes):
    """Parse the EFW workbook into the store table.

    Returns (table[series_key, obs_date, value], countries{iso: name}, area_labels, skipped).
    Raises LayoutError when the sheet or a mapped header is missing or ambiguous.
    """
    import openpyxl     # lazy: requirements-updater.txt carries it (edgar_jrc, IEP workbooks)
    from openpyxl.utils.exceptions import InvalidFileException
    import zipfile

    try:
        wb = openpyxl.load_workbook(io.BytesIO(body), read_only=True, data_only=True)
    except (zipfile.BadZipFile, InvalidFileException, KeyError, OSError) as e:
        raise LayoutError(f"not a readable xlsx workbook: {type(e).__name__}: {e}") from e
    try:
        if SHEET not in wb.sheetnames:
            raise LayoutError(f"sheet {SHEET!r} missing (sheets: {wb.sheetnames})")
        rows = wb[SHEET].iter_rows(values_only=True)

        header = None
        for _ in range(_HEADER_SCAN_ROWS):
            r = next(rows, None)
            if r is None:
                break
            # The header row is found by CONTENT (it holds both 'Year' and 'ISO_Code'), never by a
            # fixed index: rows 1-3 are banners whose texts ("Area 1: Size of Government" over the
            # 1Ai column) would map measures onto component columns.
            folded = [(_fold(c) if c is not None else "") for c in (r or ())]
            if YEAR_COL in folded and ISO_COL in folded:
                header = folded
                break
        if header is None:
            raise LayoutError(f"no header row holding 'Year' and 'ISO_Code' in the first "
                              f"{_HEADER_SCAN_ROWS} rows of {SHEET!r}")

        def col(name: str) -> int:
            hits = [i for i, h in enumerate(header) if h == name]
            if len(hits) != 1:
                raise LayoutError(f"header {name!r} found {len(hits)} times in {SHEET!r} (need 1)")
            return hits[0]

        i_year, i_iso, i_country = col(YEAR_COL), col(ISO_COL), col(COUNTRY_COL)
        cols = [(m, col(h)) for m, h in MEASURE_HEADERS]

        keys, dates, vals = [], [], []
        seen: set[tuple[str, int]] = set()
        countries: dict[str, str] = {}
        skipped = 0
        for r in rows:
            if r is None or all(v is None or str(v).strip() == "" for v in r):
                continue
            y = _year(r[i_year] if i_year < len(r) else None)
            iso = str(r[i_iso]).strip().upper() if i_iso < len(r) and r[i_iso] is not None else ""
            if y is None or not re.fullmatch(r"[A-Z]{3}", iso):
                skipped += 1
                continue
            if (iso, y) in seen:
                raise LayoutError(f"jurisdiction-year {iso} {y} appears twice in {SHEET!r}")
            seen.add((iso, y))
            name = r[i_country] if i_country < len(r) else None
            countries.setdefault(iso, (str(name).strip() if name else iso))
            d = dt.date(y, 12, 31)
            for measure, i in cols:
                try:
                    v = _num(r[i] if i < len(r) else None)
                except (TypeError, ValueError):
                    skipped += 1
                    continue
                if v is None:
                    continue
                keys.append(f"{iso}:{measure}")
                dates.append(d)
                vals.append(v)
    finally:
        wb.close()
    tbl = pa.table({"series_key": pa.array(keys, pa.string()),
                    "obs_date": pa.array(dates, pa.date32()),
                    "value": pa.array(vals, pa.float64())})
    return tbl, countries, dict(AREA_LABELS), skipped


# --------------------------------------------------------------------- manual ingest

def fetch() -> tuple[str, bytes]:
    page = requests.get(DATASET_PAGE, headers=UA, timeout=120)
    page.raise_for_status()
    cands = xlsx_candidates(page.text)
    url = choose_xlsx(cands) if cands else FALLBACK_XLSX_URL
    if not url:
        raise LayoutError(f"{DATASET_PAGE} lists {len(cands)} workbooks and none is a single "
                          f"choice: {cands}")
    r = requests.get(url, headers=UA, timeout=300)
    r.raise_for_status()
    if not is_xlsx(r.content):
        raise LayoutError(f"{url} did not return an xlsx body")
    return url, r.content


def main() -> int:
    url, body = fetch()
    tbl, countries, labels, skipped = build_table_xlsx(body)
    if tbl.num_rows == 0:
        print("FATAL: parsed 0 rows from a real workbook - refusing to write")
        return 1
    os.makedirs(OUT_DIR, exist_ok=True)
    pq.write_table(tbl, os.path.join(OUT_DIR, "efw.parquet"))
    # Sidecar for the cataloguer: country names from the publisher's own workbook.
    with open(os.path.join(OUT_DIR, "_efw_meta.json"), "w", encoding="utf-8") as fh:
        json.dump({"countries": countries, "area_labels": labels, "source_url": url,
                   "fetched_utc": dt.datetime.now(dt.timezone.utc).isoformat()},
                  fh, indent=1, sort_keys=True)
    with open(os.path.join(OUT_DIR, "_provider.json"), "w", encoding="utf-8") as fh:
        json.dump({"provider": "Fraser Institute — Economic Freedom of the World",
                   "endpoint": url, "licence": "written permission on file "
                   "(DATABASE_LICENSES_VERBATIM.md): NC, attribution, link to efotw.org"},
                  fh, indent=1)
    distinct = len(set(tbl.column("series_key").to_pylist()))
    years = sorted({d.year for d in tbl.column("obs_date").to_pylist()})
    print(f"rows={tbl.num_rows:,} distinct_series={distinct:,} "
          f"countries={len(countries)} years={years[0]}..{years[-1]} "
          f"({len(years)}) skipped_values={skipped}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
