#!/usr/bin/env python3
"""Maddison Project Database 2023 — historical GDP per capita, ~180 countries, 1 AD–2022.

License: CC BY 4.0
Source: https://www.rug.nl/ggdc/historicaldevelopment/maddison/
No API key required (direct XLSX download).

Variables: gdppc (real GDP per capita, 2011 USD PPP), pop (population, thousands),
           cgdppc (current GDP per capita), rgdpnapc (national-accounts per capita)

This file loads nothing: it holds the edition, its URL and the parser for updater/strategies/fetchers/maddison.py.
"""
from __future__ import annotations
import datetime as dt, io, math, time

# ONE edition, named. No fallback to another edition: two editions must never mix under one id
# (until 2026-12-24 the 2020 workbook came first here, and the ids carried the 2020 edition).
EDITION = "2023"
DATAVERSE_FILE = "421302"                                # mpd2023_web.xlsx
URLS = [f"https://dataverse.nl/api/access/datafile/{DATAVERSE_FILE}"]
UA   = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}

_enc = "utf-8"


def log(m):
    try:
        print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    except UnicodeEncodeError:
        print(f"[{time.strftime('%H:%M:%S')}] {str(m).encode('ascii', 'replace').decode()}", flush=True)


def parse_xlsx(content, log=log):
    """Parse a Maddison Project workbook into (keys, dates, values).

    PURE: no download, no skip rule, no writer, and no error policy — the caller decides
    what a parse failure means. EXTRACTED 2026-07-30 so the fetcher and this ingest share
    ONE parser; copying it would break the duplication invariant the moment either side
    was edited (same reason ingest_bis_cbs_lbs.iter_rows exists).
    """
    all_keys, all_dates, all_vals = [], [], []
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(content), data_only=True, read_only=True)
    log(f"Sheets: {wb.sheetnames}")

    all_keys, all_dates, all_vals = [], [], []

    for sheet_name in wb.sheetnames:
        ws = wb[sheet_name]
        rows = list(ws.iter_rows(values_only=True))
        if not rows or len(rows) < 2:
            continue

        headers = [str(h).strip().lower() if h is not None else "" for h in rows[0]]
        log(f"  Sheet '{sheet_name}': {len(headers)} cols, {len(rows)-1} rows")
        log(f"    Headers: {headers[:10]}")

        # Look for standard Maddison columns
        # Expected: countrycode, country, year, gdppc, pop, cgdppc, rgdpnapc
        country_col = next((i for i, h in enumerate(headers)
                            if h in ("countrycode", "iso3", "isocode", "iso")), None)
        year_col = next((i for i, h in enumerate(headers)
                         if h in ("year", "yr")), None)

        # A country code is required too: a sheet without one would file every column under "WLD".
        if year_col is None or country_col is None:
            log(f"  Skipping sheet '{sheet_name}': no year or no country code column")
            continue

        skip_cols = {country_col, year_col}
        skip_names = {"country", "countryname", "country_name", "name", "region", "note"}
        val_cols = [(i, headers[i]) for i in range(len(headers))
                    if i not in skip_cols and headers[i] and headers[i] not in skip_names
                    and headers[i] not in ("", "none")]

        sheet_count = 0
        for row in rows[1:]:
            yr_raw = row[year_col] if year_col is not None else None
            if yr_raw is None:
                continue
            try:
                yr = int(yr_raw)
                if yr < 1 or yr > 2100:
                    continue
                d = dt.date(yr, 12, 31)
            except (ValueError, TypeError, OverflowError):
                continue

            if row[country_col] is None:
                continue
            iso = str(row[country_col]).strip()[:20]

            for col_idx, col_name in val_cols:
                v_raw = row[col_idx]
                if v_raw is None:
                    continue
                try:
                    v = float(v_raw)
                except (ValueError, TypeError):
                    continue
                if not math.isfinite(v):
                    continue
                all_keys.append(f"{col_name}:{iso}")
                all_dates.append(d)
                all_vals.append(v)
                sheet_count += 1

        log(f"  Sheet '{sheet_name}': {sheet_count:,} obs collected")
    return all_keys, all_dates, all_vals


# The one place that holds the whole command. The launcher sets the self-hosted backend, the folder and the Python, takes
# the pass lock and has a hard stop. Its -Only takes maddison after T0 only (updater/pass_plan.py of the T0 tree).
ADOPT_COMMAND = (f"$env:MADDISON_ADOPT_EDITION='{EDITION}'; "
                 r"try { & powershell.exe -NoProfile -ExecutionPolicy Bypass -File "
                 r"'E:\research\econfindatalibrary\tools\run_local_heavy.ps1' -Only maddison -Force; "
                 '"exit code $LASTEXITCODE" } finally { Remove-Item Env:MADDISON_ADOPT_EDITION }')
REFUSAL = ("REFUSED: jobs/ingest_maddison.py loads nothing any more; nothing was read or written. It would write an edition "
           "without the SHA-1 check, without the sidecar that names the edition, and around the hold until T0. "
           "To take the edition, after T0 only, in PowerShell:\n" + ADOPT_COMMAND + "\n"
           "An exit code 0 is no proof: a failed download and a refused write give 0 too. The proof is in the new "
           "logs/local_heavy_updater_*.log: '338 series changed', and status ok for maddison in the table at its end. "
           "With any other status, or without that log, the edition is not taken: run the command again.")


def main() -> int:
    """Refuse. This module now gives the edition, its URL and the one parser to updater/strategies/fetchers/maddison.py."""
    log(REFUSAL)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
