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
import pyarrow.compute as pc
import requests

from ... import config, blob, merge
from ...errors import TransientError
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
    """The URL of the newest edition: from IEP's own list of uploads, or `pinned` when the list was read and has
    nothing newer. Every IEP edition has a new URL, so a fixed URL never shows a release (ppi and etr stayed on
    their 2023 and 2024 editions that way until 2026-12).

    A LIST THAT CANNOT BE READ RAISES TransientError. `pinned` is no answer then: once a newer edition is in the
    store, the pinned one would be fetched again and the merge would write its values over the newer ones. A list
    without any edition of this index counts as not read (it always holds the older ones).

    pattern: a regex for the FILE NAME whose group 1 is the edition year. The answer is never an older edition than
    `pinned`, and never a URL outside IEP's upload folder. Of two files of one edition, the later upload."""
    pin_year = int(re.fullmatch(pattern, pinned.rsplit("/", 1)[1]).group(1))
    try:
        r = requests.get(MEDIA_LIST, headers=UA, timeout=60)
        items = r.json() if r.status_code == 200 else None
    except (requests.RequestException, ValueError) as e:
        raise TransientError(f"IEP upload list not read: {type(e).__name__}") from e
    if not isinstance(items, list):
        raise TransientError(f"IEP upload list not read: HTTP {r.status_code}")
    found, editions = [], 0
    for x in items:
        url = x.get("source_url") if isinstance(x, dict) else None
        if not isinstance(url, str) or not url.startswith(_UPLOADS):
            continue
        m = re.fullmatch(pattern, url.rsplit("/", 1)[1])
        if m:
            editions += 1
            if int(m.group(1)) >= pin_year:
                found.append((int(m.group(1)), str(x.get("date") or ""), url))
    if not editions:
        raise TransientError(f"IEP upload list: no file of this index among {len(items)} entries")
    return max(found)[2] if found else pinned


def probe_newest(pattern: str, pinned: str):
    """probe_vintage of the newest edition; None ("cannot tell") when the upload list cannot be read."""
    try:
        return probe_vintage([newest_release(pattern, pinned)])
    except TransientError:
        return None


def update_newest(source: str, pattern: str, pinned: str, parse_fn) -> Result:
    """run_update with the newest edition. An unread upload list ends the pass as `partial` with nothing fetched."""
    try:
        url = newest_release(pattern, pinned)
    except TransientError as e:
        tally = Tally()
        tally.transient_unit(str(e))
        return finalize(tally, blob.row_count(os.path.join(config.source_dir(source), f"{source}.parquet")), None,
                        source=source)
    return run_update(source, [url], parse_fn, refuse_older=True)


def _newest_date(path):
    """The newest obs_date in the store, or None for an empty or absent store."""
    if not blob.row_count(path):
        return None
    return pc.max(blob.read_table(path, columns=["obs_date"]).column("obs_date")).as_py()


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


def run_update(source: str, urls, parse_fn, refuse_older: bool = False) -> Result:
    """Try each URL in order; the first that parses >0 rows wins. Publish ONLY via
    the atomic dedup/revision-wins/never-shrink merge. Honest Tally: network/5xx/429
    -> transient; 200 that parses 0 rows (or a hard 4xx / unparseable body) ->
    structural (finalize raises DefinitiveError; existing data kept).

    refuse_older: for a source whose editions re-estimate their history. A file that ends before the store does is an
    older edition, and the merge would write its values over the newer ones, so it is refused (structural)."""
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
    held = _newest_date(path) if refuse_older else None
    if held is not None and max(dates) < held:
        tally.structural_unit(f"{url[-58:]}: an older edition: it ends {max(dates)}, the store ends {held}")
        return finalize(tally, before, None, source=source)

    tbl = pa.table({"series_key": pa.array(keys, pa.string()),
                    "obs_date": pa.array(dates, pa.date32()),
                    "value": pa.array(vals, pa.float64())})
    n, md = merge.merge_and_write(path, tbl, mode="merge", whole=True, dedup_keys=DEDUP)
    tally.added_unit(max(0, n - before))
    return finalize(tally, n, md, source=source, series_cursors=_series_maxes(tbl))
