"""S1 bulk fetcher - Maddison Project Database, edition 2023 (GGDC, University of Groningen).

One workbook (mpd2023_web.xlsx, Dataverse file 421302), sheet "Full data": GDP per capita and
population, 39,241 observations in 338 series, year 1 to 2022 (counted 2026-12-24 from the file).

ONE EDITION UNDER ONE ID, REPLACED AND NOT MERGED (2026-12-24). Until then these ids carried the 2020
edition (newest year 2018) while the terms link named the 2023 edition. The 2023 edition has the SAME
338 ids, so no id moves. It gives other values for 9,342 of the 36,905 stored observations, adds 2,829,
and no longer publishes 493 (484 of them gdppc:ITA between 1310 and 1800, now 1451, 1501 ... 1751 only).
A merge would keep those 493 next to the new values: a series that no edition ever published. So the
new workbook is written over the old file. The 2020 edition stays available as ggdc:MADDISON:<var>:<ISO>.

WHAT REFUSES A BAD WORKBOOK, since an overwrite has no old rows to fall back on:
  * the SHA-1 of the download must equal the one Dataverse publishes (when Dataverse gives one);
  * a workbook that lacks a stored id is refused: an id must never vanish from the public site;
  * merge.merge_and_write refuses a result under 97 % of the stored rows.

CHANGED SET. merge_and_write reports it in merge mode only, so it is measured here: each key whose rows
differ from the stored rows, a removed observation included (its CSV must lose the row too).

HELD UNTIL AFTER T0, AND TAKEN BY HAND ONCE. The new values and the new titles must reach the user together,
and the catalogue is free to write only after the switch to self-hosting (T0). So a normal pass never loads an
edition that the store does not carry yet: while the sidecar names another edition (the 2020 store names none)
update() asks nothing of the publisher, writes nothing and says "held" (only the strategy's probe reads the SHA-1). One pass by hand takes the edition:
MADDISON_ADOPT_EDITION=2023 (run jobs/ingest_maddison.py: it loads nothing and prints the whole command); before T0
even that is refused.
From then on the sidecar carries the edition and normal passes work.
A pass that was cut can be repeated: while the variable is set the "unchanged" exit is not taken and ALL keys are
handed over as changed, whatever the store holds. So a stop after the merge or after the sidecar cannot leave the
user's files on the old edition: run it again. Unset the variable afterwards.

VINTAGE. The Dataverse file API gives SHA-1 and size (a HEAD on the file answers 403, a GET works;
fetchers/ggdc.py reads the same file the same way). An edition is a fixed file: `no_change` is the
honest answer until GGDC ships a new one, and a new edition is a NEW file id - then change
EDITION and DATAVERSE_FILE in jobs/ingest_maddison.py, the edition in configs/ and the titles.

HONEST-STATUS: download failure -> TransientError (retried, data kept). A workbook that parses to ZERO
rows -> DefinitiveError via finalize, with the vintage NOT recorded, so a parser break resurfaces.
"""
from __future__ import annotations
import hashlib
import json
import os

import pyarrow as pa
import requests

from core import cutover
from ... import blob, config, merge
from ...errors import DefinitiveError, TransientError
from ..base import Result
from ._common import Tally, cursors_from_parquet, finalize
from .ggdc import _dv_vintage
from jobs import ingest_maddison as ig     # the edition, its URL and the one parser

SOURCE = "maddison"
SIDECAR = "_workbook_vintage.json"
DEDUP = ("series_key", "obs_date")
PRIMARY = ig.URLS[0]
LABEL = f"edition {ig.EDITION}"
ADOPT = "MADDISON_ADOPT_EDITION"


def current_vintage(unit):
    """'<file id>:<SHA-1>:<size>' from the Dataverse file API. Moves iff GGDC republishes the file."""
    v = _dv_vintage(ig.DATAVERSE_FILE)
    return f"maddison:{v}" if v else None


def _by_key(tbl) -> dict:
    """{series_key: {obs_date: value}}"""
    out: dict = {}
    for k, d, v in zip(*(tbl.column(c).to_pylist() for c in ("series_key", "obs_date", "value"))):
        out.setdefault(k, {})[d] = v
    return out


def _changed(old: dict, new: dict) -> dict:
    """{series_key: newest changed obs_date} between two editions; a removed observation is a change."""
    out = {}
    for k in old.keys() | new.keys():
        a, b = old.get(k, {}), new.get(k, {})
        ds = [d for d in a.keys() | b.keys() if d not in a or d not in b or a[d] != b[d]]
        if ds:
            out[k] = max(ds).isoformat()
    return out


def _load(out_dir) -> dict:
    raw = blob.read_bytes(os.path.join(out_dir, SIDECAR))
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "maddison.parquet")

    sidecar = _load(out_dir)
    tally = Tally()
    adopt = os.environ.get(ADOPT, "").strip() == ig.EDITION
    if adopt and not cutover.is_cut_over():
        raise DefinitiveError(f"maddison: {LABEL} may be taken only after T0; nothing written, existing data kept")
    if not adopt:
        if sidecar.get("edition") != ig.EDITION:             # the store does not carry this edition yet
            res = finalize(tally, blob.row_count(path), since or None, source=SOURCE)
            res.error = (f"{LABEL} is held: the store carries an earlier edition, and the new one is taken once by "
                         f"hand after T0, together with its titles ({ADOPT}={ig.EDITION}); nothing was written")
            return res

    cur_v = _dv_vintage(ig.DATAVERSE_FILE) or ""             # unknown -> fetch anyway
    if not adopt and cur_v and sidecar.get("primary") == cur_v and blob.exists(path):
        print(f"[maddison] workbook unchanged ({cur_v}) — skipped", flush=True)
        return finalize(tally, blob.row_count(path), since or None, source=SOURCE)

    try:
        r = requests.get(PRIMARY, headers=ig.UA, timeout=300)
        r.raise_for_status()
        content = r.content
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"maddison: workbook download failed: {e!r}") from e
    if cur_v and hashlib.sha1(content).hexdigest() != cur_v.split(":")[1]:
        raise TransientError(f"maddison: the download ({len(content):,} bytes) does not have the SHA-1 "
                             f"that Dataverse gives; nothing written")

    try:
        keys, dates, vals = ig.parse_xlsx(content)
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"maddison: workbook parse failed: {e!r}") from e

    if not vals:
        # Downloaded fine, parsed to nothing — a real break. The vintage is NOT recorded, so
        # this resurfaces next run instead of being sealed in behind a green status.
        tally.structural_unit(f"{LABEL}: the workbook parsed to 0 observations")
        return finalize(tally, blob.row_count(path) if blob.exists(path) else 0,
                        since or None, source=SOURCE)

    tbl = pa.table({
        "series_key": pa.array(keys, pa.string()),
        "obs_date": pa.array(dates, pa.date32()),
        "value": pa.array(vals, pa.float64()),
    })
    new = _by_key(tbl)
    if sum(map(len, new.values())) != tbl.num_rows:
        raise DefinitiveError(f"maddison: {LABEL} gives one key two values for one year; nothing written")
    old = _by_key(blob.read_table(path)) if blob.exists(path) else {}
    gone = sorted(old.keys() - new.keys())
    if gone:
        raise DefinitiveError(f"maddison: {LABEL} lacks {len(gone)} stored id(s), e.g. {gone[:3]}; "
                              f"nothing written, existing data kept")
    before = sum(map(len, old.values()))
    changed = _changed(old, new)
    if adopt:                                                # also what an earlier, cut adoption stored but never served
        changed = {k: max(v).isoformat() for k, v in new.items()}
    total, maxd = merge.merge_and_write(path, tbl.sort_by([(k, "ascending") for k in DEDUP]),
                                        mode="overwrite", dedup_keys=DEDUP)
    if total > before:
        tally.added_unit(total - before, LABEL)
    elif changed:
        tally.revised_unit(LABEL)
    else:
        tally.empty_unit(LABEL)
    print(f"[maddison] {LABEL}: {total:,} obs / {len(new):,} series (store had {before:,}); "
          f"{len(changed):,} series changed", flush=True)

    # The edition is written even when Dataverse gave no vintage: the store carries it now ("" is fetched again).
    blob.write_bytes_atomic(
        os.path.join(out_dir, SIDECAR),
        json.dumps({"primary": cur_v, "url": PRIMARY, "edition": ig.EDITION}, indent=1).encode("utf-8"))
    res = finalize(tally, total, maxd or (since or None), source=SOURCE,
                   series_cursors=cursors_from_parquet(path))
    res.changed_keys = changed                               # the CSV phase derives exactly these
    return res
