"""Shared machinery for the IEP (Institute for Economics & Peace) fetchers:
gpi (kept separate — multi-URL fallback), gti, ppi, etr.

All four IEP public-release datasets were granted to the Elkassabgi Data Library
for non-commercial re-hosting under CC BY-NC-SA 4.0 (2026-07-06, via IEP's
data-licensing confirmation, info@economicsandpeace.org). Attribute the Institute
for Economics & Peace and apply ShareAlike; no commercial use.

Each concrete fetcher module defines SOURCE, URLS, and a parse(xlsx_bytes) ->
(keys, dates, vals) function, then delegates current_vintage()/update() here so the
honest-status contract (Tally/finalize), atomic dedup/never-shrink merge, and
per-series cursors are identical across the family (mirrors _giant.py's role for
the giants).
"""
from __future__ import annotations
import os
import re

import pyarrow as pa
import requests

from ... import config, blob, merge
from ..base import Result
from ._common import Tally, finalize
from ._vintage import UA

DEDUP = ("series_key", "obs_date")
_TRANSIENT_HTTP = (429, 500, 502, 503, 504)


def probe_vintage(urls):
    """Cheap change-signal: ETag/Last-Modified of the first URL that returns 200.
    A 404 (stale versioned URL) is skipped so a dead candidate never yields a junk
    vintage. Returns None if none respond 200 (strategy then fetches anyway; the
    merge dedups + never-shrinks, so that is safe)."""
    for url in urls:
        try:
            r = requests.head(url, headers=UA, timeout=60, allow_redirects=True)
        except (requests.Timeout, requests.ConnectionError):
            continue
        if r.status_code != 200:
            continue
        v = r.headers.get("ETag") or r.headers.get("Last-Modified") or r.headers.get("Content-Length")
        if v:
            return v
    return None


MEDIA_LIST = ("https://www.economicsandpeace.org/wp-json/wp/v2/media?search=Public+Release&per_page=50"
              "&orderby=date&_fields=date,source_url")
_UPLOADS = "https://www.economicsandpeace.org/wp-content/uploads/"


def newest_release(pattern: str, pinned: str) -> str:
    """The URL of the newest edition: from IEP's own list of uploads, or `pinned` when the list cannot be read or
    has nothing newer. Every IEP edition has a new URL, so a fixed URL never shows a release (ppi and etr stayed on
    their 2023 and 2024 editions that way until 2026-12).

    pattern: a regex for the FILE NAME whose group 1 is the edition year. The answer is never an older edition than
    `pinned`, and never a URL outside IEP's upload folder. Of two files of one edition, the later upload."""
    pin_year = int(re.fullmatch(pattern, pinned.rsplit("/", 1)[1]).group(1))
    try:
        r = requests.get(MEDIA_LIST, headers=UA, timeout=60)
        items = r.json() if r.status_code == 200 else []
    except (requests.RequestException, ValueError):
        items = []
    found = []
    for x in items if isinstance(items, list) else []:
        url = x.get("source_url") if isinstance(x, dict) else None
        if not isinstance(url, str) or not url.startswith(_UPLOADS):
            continue
        m = re.fullmatch(pattern, url.rsplit("/", 1)[1])
        if m and int(m.group(1)) >= pin_year:
            found.append((int(m.group(1)), str(x.get("date") or ""), url))
    return max(found)[2] if found else pinned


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


def run_update(source: str, urls, parse_fn) -> Result:
    """Try each URL in order; the first that parses >0 rows wins. Publish ONLY via
    the atomic dedup/revision-wins/never-shrink merge. Honest Tally: network/5xx/429
    -> transient; 200 that parses 0 rows (or a hard 4xx / unparseable body) ->
    structural (finalize raises DefinitiveError; existing data kept)."""
    out_dir = config.source_dir(source)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{source}.parquet")
    before = blob.row_count(path)
    tally = Tally()

    keys, dates, vals = [], [], []
    got_data = False
    for url in urls:
        try:
            r = requests.get(url, headers=UA, timeout=120, allow_redirects=True)
        except (requests.Timeout, requests.ConnectionError) as e:
            tally.transient_unit(f"{url[-58:]}: {type(e).__name__}")
            continue
        if r.status_code in _TRANSIENT_HTTP:
            tally.transient_unit(f"{url[-58:]}: HTTP {r.status_code}")
            continue
        if r.status_code != 200 or len(r.content) < 1000:
            tally.structural_unit(
                f"{url[-58:]}: HTTP {r.status_code}, {len(r.content):,} bytes "
                f"(under the 1,000-byte floor)")
            continue
        try:
            k, d, v = parse_fn(r.content)
        except Exception as e:  # noqa: BLE001
            # 200 with a body we couldn't parse -> schema break
            tally.structural_unit(f"{url[-58:]}: unparseable body — {type(e).__name__}: {str(e)[:300]}")
            continue
        if v:
            keys, dates, vals = k, d, v
            got_data = True
            break
        # 200, real body, parsed 0 rows -> structural
        tally.structural_unit(f"{url[-58:]}: real body parsed to 0 rows")

    if not got_data:
        return finalize(tally, before, None, source=source)

    tbl = pa.table({"series_key": pa.array(keys, pa.string()),
                    "obs_date": pa.array(dates, pa.date32()),
                    "value": pa.array(vals, pa.float64())})
    n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
    tally.added_unit(max(0, n - before))
    return finalize(tally, n, md, source=source, series_cursors=_series_maxes(tbl))
