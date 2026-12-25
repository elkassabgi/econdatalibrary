#!/usr/bin/env python3
"""Czech National Bank (CNB) — Exchange rate fixing, 1991–present.

License: Open data (CNB public data policy)
Source: https://www.cnb.cz/en/financial_markets/foreign_exchange_market/
No API key required.

Coverage:
  * ~30 currencies vs CZK, daily business day rates, 1991–present
  * AUD, BGN, BRL, CAD, CHF, CNY, DKK, EUR, GBP, HKD, HUF, IDR, ILS,
    INR, ISK, JPY, KRW, MXN, MYR, NOK, NZD, PHP, PLN, RON, SEK, SGD,
    THB, TRY, USD, XDR, ZAR
  * Year files: pipe-delimited, daily data per calendar year

Run: python jobs/ingest_cnb.py (first load only: it stops when the file exists. To read the whole history again and
compare it with the stored one: tools/repair_cnb_history.py)
"""
from __future__ import annotations
import datetime as dt, os, sys, time
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
from updater.strategies.fetchers.cnb import _parse_year  # noqa: E402 - one parser for this source

OUT  = os.path.join(ROOT, "data", "clean_full", "cnb")
BASE = "https://www.cnb.cz/en/financial_markets/foreign_exchange_market/exchange_rate_fixing/year.txt"
UA   = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
START_YEAR = 1991  # CNB fixing data from 1991


def log(m):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    except UnicodeEncodeError:
        print(f"[{time.strftime('%H:%M:%S')}] {str(m).encode('ascii','replace').decode()}", flush=True)


def parse_cnb_year(text: str, year: int) -> list[tuple[str, dt.date, float]]:
    """The daily fetcher's parser: it reads EVERY header line. The bank writes a new header line in the middle of a
    year file when its currency list changes (1991, 1993, 1995, 1997, 1998, 2005, 2009, 2022). The parser that stood
    here until 2026-12-24 read the first line only and gave 13,350 values to the wrong currency."""
    return [r for r in _parse_year(text) if r[1].year == year]


def main():
    os.makedirs(OUT, exist_ok=True)
    out_path = os.path.join(OUT, "cnb.parquet")
    if os.path.exists(out_path):
        n = pq.read_metadata(out_path).num_rows
        log(f"Already done: {n:,} rows"); return

    today = dt.date.today()
    all_keys, all_dates, all_vals = [], [], []
    seen: set[tuple] = set()
    n_years = 0

    for year in range(START_YEAR, today.year + 1):
        url = f"{BASE}?year={year}"
        try:
            r = requests.get(url, headers=UA, timeout=60)
            if r.status_code == 200 and len(r.content) > 100:
                text = r.content.decode("utf-8", errors="replace")
                rows = parse_cnb_year(text, year)
                n = 0
                for key, d, v in rows:
                    tok = (key, d)
                    if tok not in seen:
                        seen.add(tok)
                        all_keys.append(key)
                        all_dates.append(d)
                        all_vals.append(v)
                        n += 1
                log(f"  {year}: {n:,} obs")
                n_years += n > 0
            else:
                log(f"  {year}: HTTP {r.status_code}")
        except Exception as e:
            log(f"  {year}: ERR {e}")
        time.sleep(0.2)

    if n_years != today.year - START_YEAR + 1:
        log("a year is missing: nothing written"); return 1

    tbl = pa.table({
        "series_key": pa.array(all_keys,  pa.string()),
        "obs_date":   pa.array(all_dates, pa.date32()),
        "value":      pa.array(all_vals,  pa.float64()),
    })
    pq.write_table(tbl, out_path, compression="zstd")
    n = pq.read_metadata(out_path).num_rows
    log(f"DONE: {n:,} CNB Czech exchange rate observations ({n_years} years, {len(set(all_keys))} currencies)")


if __name__ == "__main__":
    sys.exit(main())
