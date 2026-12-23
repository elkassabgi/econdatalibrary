"""search() and fetch() through the public API, for a user who has no local catalogue.

The package installs without a catalogue and without data. road() decides where a call goes: an ``api=`` wins, then a
local catalogue when there is one, then ``$ECONDL_API``, else the public API. Searching needs no key;
downloading needs the user's own free key (``api_key=`` or ``$ECONDL_API_KEY``).
"""
from __future__ import annotations

import os
import re
import warnings
from typing import Any

import pandas as pd

from . import _catalog
from ._http import HttpClient, HttpResolveError

PUBLIC_API = "https://econdl-api.elkassabgi.workers.dev"
PAGE = 500              # the largest page that the API gives
MAX_LISTED = 10_000     # catalogue rows that one fetch() reads to find its series
MAX_SERIES = 200        # downloads that one fetch() makes unless the caller allows more
_told = False           # the message of road() was given


def road(api: str | None = None, db: str | None = None, data_root: str | None = None) -> str | None:
    """The API address this call must use, or None for the local catalogue."""
    if api:
        return api
    if db or data_root:
        return None
    # A catalogue that was named, or that the checkout's rule names, must be there: connect() says so when it is not.
    if os.environ.get("ECONDL_CATALOG") or _catalog._cut_over() or os.path.exists(_catalog.default_db()):
        return None
    address = os.environ.get("ECONDL_API") or PUBLIC_API
    global _told
    if _catalog._CUTOVER_FLAG is not None and not _told:     # a checkout of the library: its catalogue was expected
        _told = True
        warnings.warn(f"econdl: this checkout has no {_catalog.default_db()}, so search() and fetch() ask {address}. "
                      "Name a local catalogue with db= or $ECONDL_CATALOG to stay local.", stacklevel=4)
    return address


class SearchResults(list):
    """The rows found, as dicts, and what the API says about them."""

    total: int = 0                        # how many series match
    total_is_lower_bound: bool = False    # True: "at least" total
    suggested: list = []                  # usual series for a common question; not counted in total
    note: str | None = None


def _rows(body: dict) -> list[dict[str, Any]]:
    # `source_id` is the name of that column in a local catalogue: the same code reads both.
    return [{**r, "source_id": r.get("source")} for r in body.get("results") or []]


def search(client: HttpClient, query: str, *, source: str | None, limit: int) -> SearchResults:
    out = SearchResults()
    while len(out) < limit:
        body = client.catalog_page(query, source=source, limit=min(PAGE, limit - len(out)), offset=len(out))
        rows = _rows(body)
        if not len(out):
            out.total = int(body.get("total") or 0)
            out.total_is_lower_bound = bool(body.get("total_is_lower_bound"))
            out.suggested = _rows({"results": body.get("suggested")})
            out.note = body.get("note")
        out.extend(rows)
        if not rows or len(out) >= out.total:
            break
    if not out and out.suggested:
        warnings.warn(
            f"econdl.search({query!r}): no title holds all these words. The usual series for this question: "
            + ", ".join(r["series_id"] for r in out.suggested) + " (in .suggested)", stacklevel=3)
    return out


def matching_ids(client: HttpClient, provider: str, dataset: str | None, filters: dict[str, list[str] | None]) -> list[str]:
    """The ids that resolve_mask() would give, from the API's catalogue. ``filters``: column -> allowed values or None."""
    base = f"{provider}:{dataset}"
    if dataset is not None and not re.fullmatch(r"[\x21-\x7e]+", dataset):
        raise ValueError(f"econdl.fetch: dataset {dataset!r} must be the code in the series id, for example "
                         "'NY.GDP.MKTP.CD'. Find it with econdl.search().")
    ids: dict[str, None] = {}
    offset = 0
    while True:
        if offset >= MAX_LISTED:
            raise ValueError(f"econdl.fetch({provider!r}, {dataset!r}): more than {MAX_LISTED:,} catalogue rows to look "
                             "through. Name a dataset, or find the series with econdl.search() and pass their ids to "
                             "econdl.bundle(series_ids=[...], api=...).")
        body = (client.catalog_page(None, source=provider, limit=PAGE, offset=offset) if dataset is None
                else client.catalog_page(base, limit=PAGE, offset=offset))
        rows = _rows(body)
        for r in rows:
            sid = str(r["series_id"])
            if dataset is not None and sid != base and not sid.startswith(base + ":"):
                continue
            if all(allowed is None or str(r.get(col)) in allowed for col, allowed in filters.items()):
                ids[sid] = None
        offset += PAGE
        if not rows or (len(rows) < PAGE and not body.get("total_is_lower_bound") and offset >= int(body.get("total") or 0)):
            return sorted(ids)


def download(client: HttpClient, ids: list[str], max_series: int) -> dict[str, list]:
    """Each series through its .csv. A series that the API cannot give is listed, never dropped; an answer that holds
    for every series (no key, too many requests, service busy, no connection) ends the call."""
    if len(ids) > max_series:
        raise ValueError(f"econdl.fetch: {len(ids):,} series match, and one call downloads at most {max_series:,}. Name "
                         f"fewer (freq=, geo=, unit=), or allow it with max_series={len(ids)}.")
    got: dict[str, list] = {"parts": [], "resolved": [], "unresolved": [], "native_only": [], "proxied": []}
    for sid in ids:
        try:
            frame: pd.DataFrame = client.fetch_series_csv(sid)
        except HttpResolveError as e:
            if e.status in (401, 403):
                raise HttpResolveError(
                    "econdl.fetch: the API did not accept the key. Downloads need your own free key: get one at "
                    f"https://econdatalibrary.com, then pass api_key=... or set ECONDL_API_KEY. ({e})",
                    status=e.status, error=e.error, payload=e.payload) from e
            if e.ask_later or (e.status is None and e.error != "truncated"):
                raise
            if e.error == "native_only":
                got["native_only"].append(sid)
                got["resolved"].append(sid)
            elif e.status == 451:
                got["proxied"].append(sid)
            else:
                got["unresolved"].append((sid, str(e)))
            continue
        got["parts"].append(frame)
        got["resolved"].append(sid)
    return got
