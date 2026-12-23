"""S1 fetcher — Economic Policy Uncertainty (EPU), Baker/Bloom/Davis.

Public (free for academic use). Single grouped parquet clean_full/epu/epu.parquet,
schema (series_key, obs_date, value). Each policyuncertainty.com workbook is
republished as a FULL Year/Month history (back-revisions included, no since param),
and 16 workbooks feed one combined file — so we re-fetch every workbook and MERGE
(dedup series_key+obs_date, new wins on revision, never-shrink). The parse logic is
reused verbatim from jobs/ingest_epu.py (do not re-discover the workbook list/format).

current_vintage probes the primary multi-country workbook (All_Country_Data.xlsx)
via HEAD ETag/Last-Modified — it carries ~30 countries and is republished whenever
the panel refreshes, so its tag is a faithful cheap signal for the whole source.

HONEST-STATUS CONTRACT (Tally + finalize): each workbook URL is a sub-unit.
  added_unit(n)    rows merged for the workbook (n>0 new, n==0 nothing new)
  empty_unit()     only a workbook in NOT_READ, which the unit's note names on every pass
  structural_unit()a 200 with a real body that parsed 0 rows (schema/format break)
  transient_unit() no workbook came back, whatever the reason: timeout, 5xx, 429, network, and also a 403, a 404
                   or a tiny body. Until 2026-12-23 a 404 counted as empty, so nine dead addresses of 23 were
                   never named by any run. A dead address does not heal by a retry, but 'partial' is the right
                   status for it: the other workbooks are merged and their CSVs are made, the unit is not green,
                   and the note names the address. Also a workbook without a column that KEEP_NAMES asks for: a
                   structural error would stop the CSVs of all the other workbooks after their merge.
finalize() returns 'ok'/'no_change' only when nothing transient/structural-failed, and 'partial' on any transient.
"""
from __future__ import annotations
import datetime as dt
import importlib.util
import os

import pyarrow as pa
import requests

from ... import config, blob, merge
from ..base import Result
from ._common import Tally, finalize
from ._vintage import http_vintage, UA

SOURCE = "epu"
DEDUP = ("series_key", "obs_date")

# Primary cheap vintage signal: the multi-country workbook (the dominant data source,
# ~30 countries) carries an ETag/Last-Modified and is republished on each panel refresh.
VINTAGE_URL = "https://www.policyuncertainty.com/media/All_Country_Data.xlsx"

# Workbooks that the ingester's Year/Month parser has NEVER read: each holds one date column in place of Year and
# Month, so every run gets a real body and 0 rows. Nothing of them is published. Structural would stop this healthy
# source for ever, so they count as empty, and the note of every pass names them. Any OTHER 200-but-0-rows IS
# structural. The two files, read 2026-12-23:
#   EPU_KOR  dates as M/YYYY text. An old copy, to 2021-01, of the Korea index that All_Country_Data gives us and that
#            goes on to today: 371 of its 373 months are equal.
#   EPU_NLD  dates as day numbers in a column without a name. Two Dutch indexes, 2003-03 to 2020-12, that we do not
#            have: EBO (all policy uncertainty in Dutch newspapers) and EBO-NL (domestic only).
NOT_READ = {"EPU_KOR", "EPU_NLD"}


def _ingest():
    """Load jobs/ingest_epu.py so its workbook list + parsers stay single-sourced."""
    path = os.path.join(config.JOBS_DIR, "ingest_epu.py")
    spec = importlib.util.spec_from_file_location("_epu_ingest", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def current_vintage(unit):
    # ETag/Last-Modified of the All_Country workbook; None if the server exposes
    # none (strategy then fetches anyway — safe, merge dedups + never-shrinks).
    return http_vintage(VINTAGE_URL)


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


def update(unit, since) -> Result:
    job = _ingest()
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "epu.parquet")
    before = blob.row_count(path)
    tally = Tally()

    keys, dates, vals, seen = [], [], [], set()

    for label, url, code in job.EPU_SOURCES:
        # No workbook is never "no data" (see the module docstring): `why` names what came back.
        data, why = None, ""
        for attempt in range(3):
            try:
                r = requests.get(url, headers=UA, timeout=60, allow_redirects=True)
            except (requests.Timeout, requests.ConnectionError) as e:
                why = type(e).__name__
                continue
            if r.status_code == 200 and len(r.content) > 1000:
                data = r.content
                break
            why = f"HTTP {r.status_code}, {len(r.content)} bytes"
            if r.status_code not in (429, 500, 502, 503, 504):
                break  # asking again does not change a 404

        if data is None:
            # the reason first: the daily mail cuts this text after about 72 characters
            tally.transient_unit(f"{label}: {why}, no workbook at {url}")
            continue

        try:
            k, d, v = job.parse_workbook(label, data, code)
        except job.MissingColumn as e:
            tally.transient_unit(f"{label}: {e}")
            continue
        except Exception as e:  # noqa: BLE001
            # a 200 with a real body we could not parse
            if label in NOT_READ:
                tally.empty_unit(f"{label}: known-unparseable layout, body did not parse")
            else:
                # fresh schema/format break
                tally.structural_unit(f"{label}: body will not parse — {type(e).__name__}")
            continue

        if not v:
            # 200, non-trivial body, but parsed 0 rows
            if label in NOT_READ:
                # long-standing layout this parser can't read
                tally.empty_unit(f"{label}: known-unparseable layout, 0 rows")
            else:
                # a workbook that used to parse now doesn't -> break
                tally.structural_unit(f"{label}: real body parsed 0 rows")
            continue

        added = 0
        for ki, di, vi in zip(k, d, v):
            token = (ki, di)
            if token in seen:
                continue
            seen.add(token)
            keys.append(ki); dates.append(di); vals.append(vi)
            added += 1
        tally.added_unit(added)

    tbl = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date":   pa.array(dates, pa.date32()),
        "value":      pa.array(vals, pa.float64()),
    })

    # Nothing usable came back at all -> let finalize raise (wholesale outage) or
    # surface partial; never publish 0 rows (merge would refuse anyway).
    if tbl.num_rows == 0:
        return finalize(tally, before, None, source=SOURCE)

    n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)

    # Report the rows actually NEW to the PUBLISHED file (not the in-memory dedup
    # count): on a quiet month every workbook re-states its existing history, so
    # n-before is the true delta. We re-state the Tally's added/empty from this
    # delta while PRESERVING transient/structural counts (the honest-failure bits).
    delta = max(0, n - before)
    tally.added = delta
    # We just published a healthy, non-shrinking table from real parsed rows, so the
    # source is demonstrably alive — a 0-delta here is a genuine quiet month, never
    # the wholesale-outage case the all-empty guard is meant to catch. Clearing the
    # empty count (workbooks that parsed but added nothing new) keeps that guard from
    # mis-firing on a healthy quiet month while leaving transient/structural intact.
    tally.empty = 0
    not_read = [x.split(":")[0] for x in tally.empty_ids if x.split(":")[0] in NOT_READ]
    res = finalize(tally, n, md, source=SOURCE, series_cursors=_series_maxes(tbl))
    if not_read:
        # Names only: the reason of a failed CSV phase is added after this text, and the daily mail shows about 72
        # characters of the whole.
        res.error = f"{res.error}; not read: {', '.join(not_read)}"
    return res
