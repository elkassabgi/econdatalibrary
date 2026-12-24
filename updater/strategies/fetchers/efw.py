"""S1 fetcher — Economic Freedom of the World (Fraser Institute; annual, 165 juris.).

PERMISSION: written grant on file (DATABASE_LICENSES_VERBATIM.md, 2026-08-10): NC
re-host, attribution, link-back to efotw.org, ANNUAL refresh cadence. This fetcher
honours that cadence: registry polls irregular/annual, and each poll touches only
the publisher's own dataset page and the ONE workbook that page publishes.

SOURCE (changed 2026-12-09). efotw.org was rebuilt on 2026-12-07 as static pages and
the JSON API this fetcher read (https://efotw.org/api/v1/ftw_get_all_data) now answers
404 with an HTML "Page not found" page - econ daily run 48240498885 gated efw, and the
digest called that 404 "returned 200 but parsed 0 rows" because the structural call
carried no label. The site publishes the data as one workbook, linked from
https://efotw.org/dataset/ (schema.org Dataset JSON-LD, distribution[].contentUrl;
2026 edition EFW_2026_For_Researchers.xlsx). The workbook URL carries the edition year,
so it is DISCOVERED from the dataset page each run; ingest_efw.FALLBACK_XLSX_URL is used
only when the page answers but lists none. Parsing and the column map live in
jobs/ingest_efw.py (build_table_xlsx; only the "EFW Ratings" sheet is read).

Store: clean_full/efw/efw.parquet [series_key, obs_date, value], series_key
"<ISO3>:<measure>" (13 measures/jurisdiction), obs_date Dec-31 - the SAME keys and grain
as the API era (2,145 series). API-era store: 58,486 obs, 1970..2023. 2026 workbook:
61,888 obs, 1970..2024. Values are stored as published, UNROUNDED: the API gave the area
scores at 2 dp, the workbook full floats.

VINTAGE: "<workbook url>#sha1:<body hash>", computed from the bytes update() parses (the
probe's download is reused by update() in the same process). This module does NOT opt in
to the pre-run probe stamp (base.py's opt-in flag; tests/test_probe_stamp_optin.py pins that
no fetcher names it), so the orchestrator stores finalize()'s "date-tail" placeholder and the unit
is fetched at every due tick (base.py, R1154) - that is why the runbook shows "date-tail".

OVERWRITE, NOT MERGE: annual editions restate history in place (the 2026 edition revised
most of the 58,459 (key, date) points both editions hold - see the PR), so the store is
replaced by the newest edition; merging two editions would splice two vintages into one
series. Guards before the write, each a STRUCTURAL break that keeps the stored data:
  * never-shrink: no fewer rows than the store;
  * key containment: EVERY stored series_key is in the new snapshot (no id disappears);
  * newest year >= the stored newest year;
  * (key, date) points the publisher withdrew: at most DROP_FLOOR of the stored points.
    Some are expected - the 2026 edition withdrew 27 (IRQ 2000-2002, KGZ 2000, SRB
    2000-2001 on index/rank/quartile/area1/area1_rank). They are dropped deliberately and
    NAMED in the run note, never silently.
The guards need a stored snapshot to compare with, so the store is classified EXPLICITLY
first: ABSENT (blob.exists is False) -> first write, no guard applies, and the note says so;
PRESENT and readable -> every guard runs; PRESENT but UNREADABLE (exists, but the read
raises) -> transient, nothing written. blob.row_count is not used for this: it returns 0
both for an absent object and for a failed footer read, which would skip every guard.
The write goes through blob.write_table_atomic: the old raw pq.write_table wrote only the
runner's scratch path, so under AQUEDUCT_BACKEND=r2 the object never reached R2 (the
2026-10 footer_diff lists efw as "local_only"). That is about R2 only; it says nothing
about the self-hosted store, which held efw (2,145/2,145 in the 2026-09-06 store audit).

A STORED EDITION IS SETTLED ONLY AFTER THE CSV STEP (_csv_pending.py, 2026-12-23). A workbook equal to the store reads as
"nothing to do", so a pass that died between the write and its CSV step left old CSVs that nobody owed. The write is
now marked first. While the mark stands, an equal workbook is written again and all its series are reported: the CSV
step reads the file on this runner, and a new cloud runner has none.

DISCOVERY: the page's efotw.org .xlsx links are the candidates. A "Researchers" file is
preferred, then the newest edition year. No candidate at all -> FALLBACK_XLSX_URL, named in
the note. Candidates but no single choice (a tie) -> structural, naming the candidates.

ERROR CLASSES (every structural call is labelled with its real cause)
  network error / timeout, HTTP 429 or 5xx (page or workbook),
  a stored snapshot that exists but cannot be read              -> transient (retry)
  any other non-200 (404, 403, 410 ...), a body that is not an
  xlsx (an HTML error page), no single workbook among several,
  a workbook missing the sheet or a mapped header (0 or >1
  matches), a repeated (ISO, year) row, 0 rows, any guard above  -> structural (data kept)
"""
from __future__ import annotations

import hashlib
import os

import requests

from ... import config, blob
from ..base import Result
from ._common import Tally, finalize
from ._csv_pending import CsvPending, csvs_wait
from ._vintage import UA

SOURCE = "efw"
DROP_FLOOR = 0.01             # most stored (key, date) points one edition may withdraw
_TRANSIENT_HTTP = (429, 500, 502, 503, 504)
_NAMED_DROPS = 30             # how many withdrawn points the note names

# The probe's download, handed to update() in the same process so the vintage token and the
# parsed data are the SAME bytes. Popped on use; never read across runs.
_PROBED: dict = {}


class _Transient(Exception):
    pass


class _Structural(Exception):
    pass


def _ingest():
    from jobs import ingest_efw      # lazy, as before: openpyxl is imported only when parsing
    return ingest_efw


def _get(url: str, timeout: int):
    try:
        r = requests.get(url, headers=UA, timeout=timeout)
    except (requests.Timeout, requests.ConnectionError) as e:
        raise _Transient(f"{url}: {type(e).__name__}") from e
    if r.status_code in _TRANSIENT_HTTP:
        raise _Transient(f"{url}: HTTP {r.status_code}")
    if r.status_code != 200:
        raise _Structural(f"{url}: HTTP {r.status_code}")
    return r


def _download() -> tuple[str, bytes, list]:
    """(workbook url, workbook bytes, notes) or raises _Transient / _Structural."""
    ing = _ingest()
    page = _get(ing.DATASET_PAGE, timeout=120)
    cands = ing.xlsx_candidates(page.text)
    notes = []
    if not cands:
        url = ing.FALLBACK_XLSX_URL
        notes.append(f"{ing.DATASET_PAGE} lists no efotw.org workbook; read the fallback {url}")
    else:
        url = ing.choose_xlsx(cands)
        if not url:
            raise _Structural(f"{ing.DATASET_PAGE} lists {len(cands)} workbooks and none is a single "
                              f"choice (Researchers file, newest year): {cands}")
    r = _get(url, timeout=300)
    if not ing.is_xlsx(r.content):
        raise _Structural(f"{url}: body is not an xlsx (no zip magic; "
                          f"Content-Type {r.headers.get('Content-Type')!r}, {len(r.content)} bytes)")
    return url, r.content, notes


def _token(url: str, body: bytes) -> str:
    return f"{url}#sha1:{hashlib.sha1(body).hexdigest()}"


def current_vintage(unit):
    _PROBED.clear()
    if csvs_wait(config.source_dir(SOURCE), SOURCE):
        return None                   # a stored edition still waits for its CSVs
    try:
        dl = _download()
    except (_Transient, _Structural):
        return None                   # undeterminable -> update() runs and names the cause
    _PROBED["dl"] = dl
    return _token(dl[0], dl[1])


def _with_notes(res: Result, notes: list) -> Result:
    if notes:
        res.error = "; ".join([res.error] + notes if res.error else notes)
    return res


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "efw.parquet")
    tally = Tally()
    pending = CsvPending(out_dir, SOURCE)
    pending.begin(lambda parts: None)                          # efw notes no version: a settled mark only goes

    # The stored snapshot, classified EXPLICITLY (not via blob.row_count, which reads 0 for an
    # absent object AND for a failed footer read - the latter would skip every guard).
    try:
        present = blob.exists(path)
    except Exception as e:                                      # noqa: BLE001 - store probe failed
        tally.transient_unit(f"{path}: store existence check failed: {type(e).__name__}: {e}")
        return finalize(tally, None, None, source=SOURCE)
    old = None
    if present:
        try:
            old = blob.read_table(path, columns=["series_key", "obs_date", "value"])
        except Exception as e:                                  # noqa: BLE001 - UNREADABLE, keep it
            tally.transient_unit(f"{path}: stored snapshot exists but cannot be read "
                                 f"({type(e).__name__}: {e}); nothing written")
            return finalize(tally, None, None, source=SOURCE)
    before = old.num_rows if old is not None else 0

    try:
        dl = _PROBED.pop("dl", None) or _download()
    except _Transient as e:
        tally.transient_unit(str(e))
        return finalize(tally, before, None, source=SOURCE)
    except _Structural as e:
        tally.structural_unit(str(e))
        return finalize(tally, before, None, source=SOURCE)
    url, body, notes = dl
    notes = list(notes)

    ing = _ingest()
    try:
        tbl, _countries, _labels, skipped = ing.build_table_xlsx(body)
    except ing.LayoutError as e:
        tally.structural_unit(f"{url}: {e}")
        return finalize(tally, before, None, source=SOURCE)
    if skipped:
        notes.append(f"{skipped} workbook cell(s)/row(s) skipped as non-numeric or without a "
                     f"valid year/ISO3")
    if tbl.num_rows == 0:
        tally.structural_unit(f"{url}: workbook parsed to 0 rows")
        return finalize(tally, before, None, source=SOURCE)
    if tbl.num_rows < before:
        # never-shrink: a smaller snapshot is a publisher regression or a partial body -
        # keep the store and flag, don't overwrite.
        tally.structural_unit(f"{url}: {tbl.num_rows} rows < {before} stored (never-shrink)")
        return finalize(tally, before, None, source=SOURCE)

    dropped: list = []
    if old is None or old.num_rows == 0:
        notes.append("no stored snapshot to compare with (store "
                      f"{'empty' if old is not None else 'absent'}): first write, no overwrite guard applied")
    else:
        okeys = old.column("series_key").to_pylist()
        odates = old.column("obs_date").to_pylist()
        nkeys = tbl.column("series_key").to_pylist()
        ndates = tbl.column("obs_date").to_pylist()
        lost_keys = set(okeys) - set(nkeys)
        if lost_keys:
            tally.structural_unit(f"{url}: key containment - {len(lost_keys)} stored series_key(s) "
                                  f"missing from the workbook, e.g. {sorted(lost_keys)[:5]}")
            return finalize(tally, before, None, source=SOURCE)
        if max(ndates) < max(odates):
            tally.structural_unit(f"{url}: newest obs {max(ndates)} is older than the stored "
                                  f"{max(odates)}")
            return finalize(tally, before, None, source=SOURCE)
        dropped = sorted(set(zip(okeys, odates)) - set(zip(nkeys, ndates)))
        if len(dropped) > DROP_FLOOR * len(okeys):
            tally.structural_unit(f"{url}: the workbook withdraws {len(dropped)} of {len(okeys)} stored "
                                  f"(key, date) points (> {DROP_FLOOR:.0%}), e.g. "
                                  f"{[f'{k}@{d}' for k, d in dropped[:5]]}")
            return finalize(tally, before, None, source=SOURCE)
        if not pending.parts and old.sort_by([("series_key", "ascending"), ("obs_date", "ascending")]).equals(
                tbl.sort_by([("series_key", "ascending"), ("obs_date", "ascending")])):
            tally.empty_unit(url)     # the store already holds exactly this snapshot
            return _with_notes(finalize(tally, before, None, source=SOURCE, merged_rows=0), notes)

    pending.replaced("efw", _token(url, body))
    pending.save()                    # BEFORE the write: once the store holds the edition, only this mark shows the debt
    blob.write_table_atomic(path, tbl)
    if tbl.num_rows > before:
        tally.added_unit(tbl.num_rows - before, url)
    else:
        tally.revised_unit(url)       # same row count, other values or CSVs that are owed: still a change to derive
    maxes = {}
    for k, d in zip(tbl.column("series_key").to_pylist(),
                    tbl.column("obs_date").to_pylist()):
        if k not in maxes or d > maxes[k]:
            maxes[k] = d
    res = pending.result(tally, tbl.num_rows, None, merged_rows=tbl.num_rows,
                         series_cursors={k: v.isoformat() for k, v in maxes.items()})
    if dropped:
        names = ", ".join(f"{k}@{d}" for k, d in dropped[:_NAMED_DROPS])
        more = f" (+{len(dropped) - _NAMED_DROPS} more)" if len(dropped) > _NAMED_DROPS else ""
        notes.insert(0, f"{len(dropped)} stored (key, date) point(s) withdrawn by the publisher's "
                        f"new edition and dropped by the overwrite: {names}{more}")
    return _with_notes(res, notes)
