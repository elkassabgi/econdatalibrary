"""CSO Ireland: the list of ALL tables, by one Search request per subject.

WHY. `Navigation_API.Search {"LngIsoCode": "en"}` gave every table in one answer until 2026-09-06 (run
34027525399). Since 2026-09-12 (run 34716368620) it answers -32099 "Validation failed": Search now needs a
filter. ReadCollection does not show every table (664 of 14,003 were missing on 2026-12-24), so the list is
built from the subjects. A KEYWORD search is cut at 100 rows; a subject search is not (797 rows for Census 2016).

HOW A SHORT ANSWER IS SEEN. `Navigation_API.Read` gives the subjects and how many tables each one has. On
2026-12-24 the answer had exactly that many tables for 6 of 6 subjects asked. Fewer means: not read.

WHAT THIS NEVER SAYS. A table that is not in the list is not withdrawn (ledger R510). A caller keeps what it knows.
Used by jobs/ingest_cso_ireland.py (catalogue) and updater/strategies/fetchers/cso.py (release dates, dimensions).
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

import requests

URL = "https://ws.cso.ie/public/api.jsonrpc"
API = "PxStat.System.Navigation.Navigation_API"
PAUSE = 1.0          # seconds between two requests; 98 subjects on 2026-12-24
MINUTES = 10         # the whole list; 14 measured Search answers took 0.7 to 5.9 s each
TRIES = 3
FAILS_IN_ROW = 5     # the site is down: do not ask the other subjects


@dataclass
class Found:
    rows: dict = field(default_factory=dict)     # {MtrCode: the publisher's row}
    failed: dict = field(default_factory=dict)   # {subject or table: why it was not read}
    asked: int = 0                               # subjects (or tables) that belong to the list

    @property
    def complete(self) -> bool:
        return self.asked > 0 and not self.failed

    def reasons(self) -> dict:
        """{reason: [what]}: one message for each cause, never one for each subject."""
        out: dict = {}
        for what, why in self.failed.items():
            out.setdefault(why, []).append(what)
        return out


def _ask(method: str, params: dict, headers: dict, timeout: int) -> tuple:
    """(result list, None) or (None, reason). A refusal (403, 429) and a JSON-RPC error are not asked again."""
    why = "no answer"
    for attempt in range(TRIES):
        if attempt:
            time.sleep(5 * attempt)
        try:
            r = requests.post(URL, json={"jsonrpc": "2.0", "id": 1, "method": f"{API}.{method}",
                                         "params": {"LngIsoCode": "en", **params}}, headers=headers, timeout=timeout)
            if r.status_code != 200:
                why = f"HTTP {r.status_code}"
                if r.status_code in (403, 429):
                    return None, why
                continue
            d = r.json()
        except (requests.RequestException, ValueError) as e:
            why = type(e).__name__
            continue
        if not isinstance(d, dict) or d.get("error"):
            err = d.get("error") if isinstance(d, dict) else None
            return None, f"JSON-RPC error {err.get('code') if isinstance(err, dict) else err}"
        if not isinstance(d.get("result"), list):
            return None, "answer without a list"
        return d["result"], None
    return None, why


def _rows(result) -> dict:
    """A row without a table code or without a release date tells us nothing: it does not count as read."""
    return {r["MtrCode"]: r for r in result
            if isinstance(r, dict) and r.get("MtrCode") and r.get("RlsLiveDatetimeFrom")}


def _sweep(todo, headers, timeout, minutes) -> Found:
    """`todo`: [(name, Search filter, lowest number of tables, reason when there is none)]."""
    got = Found(asked=len(todo))
    end = time.monotonic() + minutes * 60
    in_row, stop = 0, None
    for name, where, least, none in todo:
        if stop is None and time.monotonic() >= end:
            stop = f"not asked: {minutes:g} min spent"
        if stop:
            got.failed[name] = stop
            continue
        time.sleep(PAUSE)
        result, why = _ask("Search", where, headers, timeout)
        rows = _rows(result or [])
        got.rows.update(rows)                      # what a short answer does show is still true
        if why is None and len(rows) < least:
            why = "short answer, fewer tables than the subject list counts" if rows else none
        if why is None:
            in_row = 0
            continue
        got.failed[name] = why
        in_row += 1
        if why in ("HTTP 403", "HTTP 429"):
            stop = f"not asked after {why}"
        elif in_row >= FAILS_IN_ROW:
            stop = f"not asked after {in_row} failures in a row"
    return got


def by_subject(headers: dict, timeout: int = 60, minutes: float = MINUTES) -> Found:
    """Every table that CSO indexes. `failed` names each subject that was not read in full."""
    nav, why = _ask("Read", {}, headers, timeout)
    subjects = {}
    for theme in nav or []:
        for s in (theme.get("subject") or []) if isinstance(theme, dict) else []:
            if s.get("SbjCode") is not None:
                subjects[s["SbjCode"]] = sum(int(p.get("PrcReleaseCount") or 0) for p in s.get("product") or [])
    if not subjects:
        return Found(failed={"the subject list": why or "empty"}, asked=1)
    return _sweep([(str(c), {"SbjCode": c}, n, "no table") for c, n in sorted(subjects.items())],
                  headers, timeout, minutes)


def by_table(tables, headers: dict, timeout: int = 60, minutes: float = MINUTES) -> Found:
    """The rows of NAMED tables, one request each. `failed` names each one that Search does not give."""
    got = _sweep([(m, {"MtrCode": m}, 1, "Search has no such table") for m in sorted(tables)],
                 headers, timeout, minutes)
    got.rows = {m: r for m, r in got.rows.items() if m in set(tables)}
    for m in tables:
        if m not in got.rows and m not in got.failed:
            got.failed[m] = "Search has no such table"
    return got


def catalogue_row(m: dict) -> dict:
    """One row of `_catalog.json`, the shape that the ingester has always written."""
    return {"MtrCode": m["MtrCode"], "MtrTitle": m.get("MtrTitle", ""), "SbjCode": m.get("SbjCode", 0),
            "SbjValue": m.get("SbjValue", ""), "ThmCode": m.get("ThmCode", 0), "ThmValue": m.get("ThmValue", ""),
            "PrcCode": m.get("PrcCode", ""), "FrqCode": m.get("FrqCode", ""),
            "Archived": m.get("RlsArchiveFlag", False)}


def dimensions(row: dict) -> frozenset:
    """The dimension names that a series key of this table must have: STATISTIC and each class code (12 of 12
    tables read on 2026-12-24). Time is not in a key. Empty when the row names no class: then nothing is checked."""
    codes = {c.get("ClsCode") for c in row.get("classification") or [] if c.get("ClsCode")}
    return frozenset(codes | {"STATISTIC"}) if codes else frozenset()
