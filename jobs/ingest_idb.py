#!/usr/bin/env python3
"""IDB (Inter-American Development Bank) CKAN open-data ingest.

Source: https://data.iadb.org  (CKAN portal, no API key required)
License: CC BY (IDB open data)

Fetches all 217+ datasets from the IDB CKAN portal via the datastore API.
Converts each resource to long-format parquet: {series_key, obs_date, value}.

For datasets with clear indicator+country+date+value structure, these are used
directly. For other shapes, numeric columns become separate series.

Run: python jobs/ingest_idb.py
     python jobs/ingest_idb.py --list    # list packages, no download
"""
from __future__ import annotations
import datetime as dt, json, os, sys, time
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
OUT  = os.path.join(ROOT, "data", "clean_full", "idb")
UA   = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
BASE = "https://data.iadb.org/api/3/action"
RATE = 0.3       # seconds between requests
PAGE = 5000      # rows per page
MAX_RESOURCE_ROWS = 500_000   # skip panel/micro datasets that won't parse to long format


def log(m):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    except UnicodeEncodeError:
        print(f"[{time.strftime('%H:%M:%S')}] {str(m).encode('ascii','replace').decode()}", flush=True)


def get_json(url: str, params: dict | None = None, retries: int = 4,
             timeout: int = 60) -> dict | None:
    for attempt in range(retries):
        try:
            r = requests.get(url, params=params, headers=UA, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 404):
                return None
            if r.status_code == 429:
                log("  429 rate-limit, sleeping 60s"); time.sleep(60); continue
            log(f"  HTTP {r.status_code} attempt {attempt+1}: {url[-80:]}")
        except Exception as e:
            log(f"  ERR attempt {attempt+1}: {e}")
        time.sleep(5 * (attempt + 1))
    return None


def parse_date(s: str | int | None) -> dt.date | None:
    """Best-effort date parse from heterogeneous IDB date strings."""
    if s is None:
        return None
    s = str(s).strip()
    try:
        if len(s) == 4 and s.isdigit():
            return dt.date(int(s), 12, 31)
        if len(s) == 7 and s[4] == "-":
            return dt.date(int(s[:4]), int(s[5:7]), 1)
        if len(s) == 10 and s[4] == "-":
            return dt.date.fromisoformat(s[:10])
        if len(s) == 19 and s[4] == "-":     # datetime string
            return dt.date.fromisoformat(s[:10])
        if s.isdigit() and 1900 <= int(s) <= 2100:
            return dt.date(int(s), 12, 31)
    except (ValueError, TypeError):
        pass
    return None


def detect_columns(fields: list[dict]) -> dict:
    """Detect date, country, indicator, value columns by name heuristics."""
    names = {f["id"].lower(): f["id"] for f in fields if f["id"] != "_id"}
    out = {}

    # Date column candidates (in priority order)
    for cand in ["dt", "date", "year", "periodo", "periodo_end",
                 "anio", "ano", "fecha", "time", "period"]:
        if cand in names:
            out["date"] = names[cand]; break

    # Country column
    for cand in ["isoalpha3", "iso3", "iso_alpha3", "country_iso",
                 "countryiso3code", "country", "pais", "isoalpha2", "iso"]:
        if cand in names:
            out["country"] = names[cand]; break

    # Indicator column
    for cand in ["indicator", "indicador", "variable", "series",
                 "indicator_code", "ind_code", "varname"]:
        if cand in names:
            out["indicator"] = names[cand]; break

    # Value column
    for cand in ["value", "valor", "val", "obs_value", "data", "amount"]:
        if cand in names:
            out["value"] = names[cand]; break

    return out


def fetch_resource_all_rows(rid: str, total: int) -> list[dict]:
    """Paginate through all rows of a datastore resource."""
    rows = []
    offset = 0
    while offset < total:
        j = get_json(f"{BASE}/datastore_search",
                     params={"resource_id": rid, "limit": PAGE, "offset": offset})
        if not j:
            break
        batch = j.get("result", {}).get("records", [])
        if not batch:
            break
        rows.extend(batch)
        offset += len(batch)
        time.sleep(RATE)
    return rows


# THE PUBLIC ID IS <package>:<indicator>:<country>, SO IT CAN HOLD ONE VALUE PER DATE: THE NATIONAL TOTAL.
# The files of this package also hold the same indicator for each sex, area, age group, income quintile and so on,
# one row each. rows_to_long dropped those columns, so one id got the total and all its parts, up to 90 different
# values on one date, and nobody could tell them apart (R669, R801: 11,339 series). Each part row names itself in
# these columns; the total has "Total" in all of them. Asked of the publisher on 2026-12-23 for its main dataset
# (ba412771, the 12,633 catalogued series it holds): 202,783 of 205,981 series-dates have exactly one total value.
# Another package is added here only after the same question was asked for it.
TOTAL_ROW_PACKAGES = frozenset({"social-indicators-of-latin-america-and-the-caribbean"})
BREAKDOWNS = ("area", "quintile", "sex", "education_level", "age", "ethnicity", "language", "disability",
              "migration", "management", "funding")
# The package also has one file with the totals of ALL its indicators ("... - Totals"), older than the files of the
# single indicators: it was read 2026-08-05, they 2026-09-04 to 09-07, and in a sample of 12,782 shared
# series-dates 293 values differ. Both files give the same public id, so a date would get two values. The file of
# the indicator wins; from the totals file only the indicators with no file of their own are taken (2026-12-23).
TOTALS_FILE = "adaf2867-d1c4-4850-96fd-dad6d5950704"
TOTALS_FILE_ONLY = frozenset({
    "inglaboral_ppp2017_formales", "inglaboral_ppp2017_informales", "ingreso_mens_prom_ppp2017",
    "ingreso_mens_prom_pri_ppp2017", "middle_lp2017", "niv_edu_25_0", "niv_edu_25_1", "niv_edu_25_2", "niv_edu_25_3",
    "niv_edu_25_4", "niv_edu_25_5", "niv_edu_25_6", "niv_edu_25_7", "niv_edu_25_8", "pobr_laboral_lp2017",
    "pobreza31_lp2017", "pobreza_lp2017", "pobreza_under5_lp2017", "razonesnoasis_acceso_12_17",
    "razonesnoasis_acceso_18_24", "razonesnoasis_cuidados_12_17", "razonesnoasis_cuidados_18_24",
    "razonesnoasis_econ_12_17", "razonesnoasis_econ_18_24", "razonesnoasis_interes_12_17",
    "razonesnoasis_interes_18_24", "razonesnoasis_otros_12_17", "razonesnoasis_otros_18_24", "rich_lp2017",
    "sanambiente_ch", "tasa_aban_12_17", "tasa_asis", "tasa_asis_pub", "tasa_bruta_asis_seco_alta",
    "tasa_bruta_asis_seco_baja", "tasa_industria", "tasa_neta_asis_seco_alta", "tasa_neta_asis_seco_baja",
    "tasa_sobre_edad_secalta", "tasa_sobre_edad_secbaja", "tasa_sobre_edad_secundaria", "tasa_solamente_estudia",
    "tasa_terminacion_c_secund_baja", "tasa_terminacion_eo_primar", "tasa_terminacion_eo_secalta",
    "tasa_terminacion_eo_secbaja", "vulnerable_lp2017",
})
SAME_VALUE = 1e-6        # relative: 0.0042993 and 0.0042993000149726 are one value, printed twice


def national_totals(rows: list[dict], fields: list[dict], only=None) -> tuple[list[dict], list[tuple]]:
    """(the rows to keep, the refused (indicator, country, year, reason)) of one file of TOTAL_ROW_PACKAGES.

    Kept: the one national row with "Total" (or nothing) in every breakdown column. NEVER A CHOICE: a date with
    two different totals, or with parts and no total, is refused and named, and gets no value. `only`: the indicators
    to read (None = all)."""
    dims = [f["id"] for f in fields if f["id"] in BREAKDOWNS]
    if not dims:
        return rows, []
    seen: dict[tuple, list] = {}
    for r in rows:
        if only is not None and r.get("indicator") not in only:
            continue
        if r.get("value") in (None, "", "N/A", "NA"):
            continue
        at = seen.setdefault((str(r.get("indicator") or ""), str(r.get("isoalpha3") or ""), r.get("year")), [])
        if (r.get("idgeo") or "country") == "country" and all((r.get(d) or "Total") == "Total" for d in dims):
            at.append(r)
    keep, refused = [], []
    for at, totals in seen.items():
        vals = [float(r["value"]) for r in totals]
        if not vals:
            refused.append((*at, "no national total"))
        elif max(vals) - min(vals) > SAME_VALUE * max(abs(v) for v in vals):
            refused.append((*at, "different totals"))
        else:
            keep.append(totals[-1])
    return keep, refused


def rows_to_long(rows: list[dict], pkg_slug: str, res_name: str,
                 fields: list[dict]) -> tuple[list, list, list]:
    """Convert raw CKAN rows to long format (series_key, obs_date, value) lists."""
    col = detect_columns(fields)
    all_keys, all_dates, all_vals = [], [], []

    # Get numeric field names (excluding id, known non-numeric cols)
    skip_fields = {"_id"}
    if "date" in col:
        skip_fields.add(col["date"].lower())
    if "country" in col:
        skip_fields.add(col["country"].lower())
    if "indicator" in col:
        skip_fields.add(col["indicator"].lower())

    numeric_fields = []
    for f in fields:
        fname = f["id"]
        if fname.lower() in skip_fields:
            continue
        ftype = f.get("type", "")
        if ftype in ("int", "float", "numeric", "number", "double precision",
                     "integer", "bigint", "real"):
            numeric_fields.append(fname)

    for rec in rows:
        # Get date
        d = None
        if "date" in col:
            d = parse_date(rec.get(col["date"]))
        elif "year" in {f["id"].lower() for f in fields}:
            yr = rec.get("year")
            if yr:
                d = parse_date(yr)
        if d is None:
            continue

        # Build country suffix
        ctry = ""
        if "country" in col:
            ctry = str(rec.get(col["country"], "") or "")

        # Build indicator prefix
        ind = ""
        if "indicator" in col:
            ind = str(rec.get(col["indicator"], "") or "")

        if "value" in col:
            # Already narrow format: one value column
            raw_v = rec.get(col["value"])
            if raw_v not in (None, "", "N/A", "NA"):
                try:
                    v = float(raw_v)
                    parts = [x for x in [pkg_slug, ind, ctry] if x]
                    key = "IDB:" + ":".join(parts)
                    all_keys.append(key); all_dates.append(d); all_vals.append(v)
                except (TypeError, ValueError):
                    pass
        else:
            # Wide format: each numeric column is a series
            for fname in numeric_fields:
                raw_v = rec.get(fname)
                if raw_v not in (None, "", "N/A", "NA"):
                    try:
                        v = float(raw_v)
                        parts = [x for x in [pkg_slug, fname, ctry] if x]
                        key = "IDB:" + ":".join(parts)
                        all_keys.append(key); all_dates.append(d); all_vals.append(v)
                    except (TypeError, ValueError):
                        pass

    return all_keys, all_dates, all_vals


def ingest_package(pkg: dict) -> int:
    slug = pkg.get("name", "")
    title = str(pkg.get("title") or "")[:60]
    resources = pkg.get("resources", [])

    pkg_rows = 0
    for res in resources:
        if not res.get("datastore_active"):
            continue
        rid = res.get("id", "")
        rname = (res.get("name") or res.get("description") or slug)[:40]
        out_path = os.path.join(OUT, f"{slug}__{rid[:8]}.parquet")
        if os.path.exists(out_path):
            n = pq.read_metadata(out_path).num_rows
            log(f"    skip {rname}: {n:,} rows")
            pkg_rows += n
            continue

        # Get total row count and field definitions
        j0 = get_json(f"{BASE}/datastore_search",
                      params={"resource_id": rid, "limit": 0})
        if not j0:
            continue
        result0 = j0.get("result", {})
        total = result0.get("total", 0)
        fields = result0.get("fields", [])
        if total == 0:
            continue
        if total > MAX_RESOURCE_ROWS:
            log(f"    {rname}: {total:,} rows -> SKIP (>{MAX_RESOURCE_ROWS:,} row limit)")
            continue

        log(f"    {rname}: {total:,} rows, {len(fields)} fields -> fetching...")
        rows = fetch_resource_all_rows(rid, total)
        if not rows:
            continue

        if slug in TOTAL_ROW_PACKAGES:
            rows, refused = national_totals(rows, fields, TOTALS_FILE_ONLY if rid == TOTALS_FILE else None)
            log(f"      national totals: {len(rows):,} kept, {len(refused):,} series-date(s) refused")
        keys, dates, vals = rows_to_long(rows, slug, rname, fields)
        if not vals:
            log(f"      -> 0 convertible obs (no date+value pattern)")
            continue

        tbl = pa.table({
            "series_key": pa.array(keys,  pa.string()),
            "obs_date":   pa.array(dates, pa.date32()),
            "value":      pa.array(vals,  pa.float64()),
        })
        pq.write_table(tbl, out_path, compression="zstd")
        n = pq.read_metadata(out_path).num_rows
        log(f"      -> {n:,} obs saved")
        pkg_rows += n

    return pkg_rows


def main():
    list_only = "--list" in sys.argv
    os.makedirs(OUT, exist_ok=True)

    log("Fetching IDB CKAN package list...")
    j = get_json(f"{BASE}/package_list")
    if not j:
        log("ERROR: could not fetch package list"); return
    slugs = j.get("result", [])
    log(f"Found {len(slugs)} packages")

    if list_only:
        for s in slugs:
            print(f"  {s}")
        return

    total_obs = 0
    for i, slug in enumerate(slugs, 1):
        # Check if all resources for this package already exist
        j2 = get_json(f"{BASE}/package_show", params={"id": slug})
        if not j2:
            continue
        pkg = j2.get("result", {})
        if not isinstance(pkg, dict):
            continue
        title = str(pkg.get("title") or slug)[:60]
        active = [r for r in pkg.get("resources", []) if r.get("datastore_active")]
        if not active:
            time.sleep(RATE)
            continue

        log(f"[{i}/{len(slugs)}] {slug[:50]} ({len(active)} active resources)")
        n = ingest_package(pkg)
        total_obs += n
        time.sleep(RATE)

    log(f"GRAND TOTAL: {total_obs:,} IDB observations")


if __name__ == "__main__":
    main()
