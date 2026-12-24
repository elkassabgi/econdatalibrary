"""Asian Development Bank, Key Indicators Database (KIDB), SDMX 3.0 REST API v5. ADB open-data terms (attribution). No API key.

STORE (first made by jobs/ingest_adb_kidb.py): one parquet for each DATAFLOW OF THE OLD API, clean_full/adb/<FLOW>.parquet, with
  series_key "ADB:{FLOW}:{INDICATOR}:{ECONOMY_CODE}", obs_date date32 (a year is Dec-31), value float64.
The same series stands in more than one flow (EO, EO_NA and EO_NA_CURR hold the same GDP); each is a public id and stays one.

WHAT WAS WRONG UNTIL 2026-12-24.
  1. ADB moved the API. /api/v4 answers 404 for everything, and this loader read a 404 as "no data for this indicator".
     Now a table that does not come is an error, whatever the status is.
  2. Only the newest stored year was asked, so a revision of an old year never came: 203,262 of 896,439 stored values that ADB
     still gives had another value (evidence in the pull request).

NOW. ADB gives each of its 15 top tables whole in one request ("A.." = annual, all indicators, all economies): 15 requests, about
40 seconds, 547,247 values on 2026-12-24. Every pass reads all of them, so there is no newest-year question.
  - The table names changed (EO_NA is DF_NA), the codes of indicators and economies mostly did not. A stored series takes
    today's answer for its indicator and economy.
  - INDICATORS and ECONOMIES hold the codes that ADB changed. A changed indicator code is only followed when the numbers agree
    (_agree); if they do not, the stored series stays as it is and is counted.
  - ONE SERIES = ONE EDITION. A stored year that ADB does not give now stays only if the series is still on the same base
    (_same_base). If ADB moved it to another base year, unit or multiplier, those old years would stand beside numbers they
    cannot be compared with: they go to _old_edition.json first, and then out of the series.
  - A series that ADB does not give at all stays whole. An indicator that ADB does not have at all is counted as "held, not in
    the publisher's list".
  - A series of ADB that we do not hold is counted in the log. It needs a catalogue row first.
  - An answer much shorter than the last whole one (_tables.json) is not used.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import re
import statistics
import time

import pyarrow as pa
import pyarrow.compute as pc
import requests

from ... import blob, config, merge
from ...errors import DefinitiveError, TransientError
from ..base import Result
from ._common import (CURSOR_CAP, Deadline, Tally, finalize, load_rotation, merge_cursor_map, rotate_after,
                      save_rotation)

BUDGET_MIN = 25       # for the requests; the merges after them take about a minute
SOURCE = "adb"
BASE = "https://kidb.adb.org/api/v5/sdmx/data/ADB,DF_"
TABLES = ("PPSI", "LFE", "NA", "PI", "ENE", "ENV", "PRI", "MF", "GOV", "GLOB", "TC", "IL", "ER", "EXT", "SDG")
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DEDUP = ("series_key", "obs_date")
RATE = 2.0            # seconds between two requests
MAX_ATTEMPTS = 3
TIMEOUT = 180
BAN_COOLDOWN = 90     # seconds to wait after a 403 "temporarily banned" (a rate limit, not a refusal)
SHORT = 0.8           # an answer with less than this share of the values of the last whole one is not used
SIZES, OLD_EDITION = "_tables.json", "_old_edition.json"
COLUMNS = {"INDICATOR", "ECONOMY_CODE", "TIME_PERIOD", "OBS_VALUE"}

ECONOMIES = {"NAU": "NRO"}      # ADB's code of Nauru (its name in the list is now Naoero)
# our indicator code: the codes that ADB uses now. The second one is for economies whose accounts follow the older manual.
INDICATORS = {
    "DT_DOD_DECT_CD_RT_PS": ("DT_DOD_DECT_CD",),
    "DT_DOD_DECT_GN_ZS_RT_PS": ("DT_DOD_DECT_GN_ZS",),
    "DT_DOD_DPPG_CD_RT_PS": ("DT_DOD_DPPG_CD",),
    "ENDA_XDC_USD_RATE": ("ENDA_XDC_USD_RATE_AP",),
    "FMDMB_OD_XDC_PS": ("FMIR_LIBM_OD_XDC_PS",),
    "FMIR_DC_CNFPE_XDC_PS": ("FMIR_DC_CPNFC_XDC_PS",),
    "FMS_OTS_XDC_PS": ("FMIR_LIBM_SOTS_XDC_PS",),
    "GEFTE_E_XGDP_RT_PS": ("GEFTE_E_XGDP_PS",),
    "GEFTE_H_XGDP_RT_PS": ("GEFTE_H_XGDP_PS",),
    "GEFTE_SP_XGDP_RT_PS": ("GEFTE_SP_XGDP_PS",),
    "GRT_G14_GG_XGDP_RT_PS": ("GRT_G14_GG_XGDP_PS", "GTRG_CRT_G86_XGDP_PS"),
    "GR_G14_GG_XGDP_RT_PS": ("GR_G14_GG_XGDP_PS", "GTRG_TR_G86_XGDP_PS"),
    "GXCNL_G14_GG_XGDP_RT_PS": ("GXCNL_G14_GG_XGDP_PS", "GOBSD_G86_XGDP_PS"),
    "GX_G14_GG_XGDP_RT_PS": ("GX_G14_GG_XGDP_PS", "GTENL_TE_G86_XGDP_PS"),
    "NCGG_PTX_RT_PS": ("NCGG_PTX_PS",),
    "NCGG_XGDP_RT_PS": ("NCGG_XGDP_PS",),
    "NC_HFC_PTX_RT_PS": ("NC_HFC_PTX_PS",),
    "NC_HFC_XGDP_RT_PS": ("NC_HFC_XGDP_PS",),
    "NGDPSO_AGR_XGDP_RT_PS": ("NGDPSO_AGR_XGDP_PS",),
    "NGDPSO_IND_XGDP_RT_PS": ("NGDPSO_IND_XGDP_PS",),
    "NGDPSO_SER_XGDP_RT_PS": ("NGDPSO_SER_XGDP_PS",),
    "NGDPVA_AGR_R_PTX_RT_PS": ("NGDPVA_R_ISIC4_A_PC_CP_A_PT",),
    "NGDPVA_IND_R_PTX_RT_PS": ("NGDPVA_IND_R_PTX_PS",),
    "NGDPVA_SER_R_PTX_RT_PS": ("NGDPVA_SER_R_PTX_PS",),
    "NGDP_R_PTX_RT_PS": ("NGDP_R_PTX_PS",),
    "NIF_GDS_XGDP_RT_PS": ("NIF_GDS_XGDP_PS",),
    "NINV_XGDP_RT_PS": ("NINV_XGDP_PS",),
    "NI_PTX_RT_PS": ("NI_PTX_PS",),
    "NI_XGDP_RT_PS": ("NI_XGDP_PS",),
}


def _parse_tp(s: str) -> dt.date | None:
    """verbatim from jobs/ingest_adb_kidb.py"""
    t = (s or "").strip()
    try:
        m = re.fullmatch(r"(\d{4})", t)
        if m:
            return dt.date(int(m.group(1)), 12, 31)
        m = re.fullmatch(r"(\d{4})-?Q([1-4])", t, re.IGNORECASE)
        if m:
            return dt.date(int(m.group(1)), (int(m.group(2)) - 1) * 3 + 1, 1)
        m = re.fullmatch(r"(\d{4})[-M](\d{1,2})", t, re.IGNORECASE)
        if m and 1 <= int(m.group(2)) <= 12:
            return dt.date(int(m.group(1)), int(m.group(2)), 1)
        m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", t)
        if m:
            return dt.date.fromisoformat(t)
    except ValueError:
        return None
    return None


def _parse(text: str) -> dict | None:
    """{(indicator, economy): {date: value}} of one SDMX-CSV answer; None if it is not that table (ADB sends its error
    messages as XML with status 200). ADB gives some values twice, once rounded: the one with more digits is taken."""
    rdr = csv.DictReader(io.StringIO(text))
    if not COLUMNS <= set(rdr.fieldnames or ()):
        return None
    out, digits = {}, {}
    for row in rdr:
        d, raw = _parse_tp(row["TIME_PERIOD"]), (row["OBS_VALUE"] or "").strip()
        try:
            v = float(raw)
        except ValueError:
            continue
        k = (row["INDICATOR"], row["ECONOMY_CODE"])
        if d is None or v != v or len(raw) < digits.get((k, d), 0):
            continue
        digits[k, d] = len(raw)
        out.setdefault(k, {})[d] = v
    return out


def _table(sess, name: str) -> dict:
    """One whole table. Raises TransientError (try in a later pass) or DefinitiveError (the address or the form changed)."""
    for attempt in range(MAX_ATTEMPTS):
        try:
            r = sess.get(f"{BASE}{name}/A..?format=sdmx-csv", headers=UA, timeout=TIMEOUT)
        except requests.RequestException as e:
            why, wait = type(e).__name__, 5 * (attempt + 1)
        else:
            why = f"HTTP {r.status_code}"
            if r.status_code == 200:
                got = _parse(r.content.decode("utf-8-sig", "replace"))
                if got is None:
                    raise DefinitiveError(f"adb DF_{name}: 200, but not the SDMX-CSV table: {r.text[:120]!r}")
                return got
            if r.status_code == 403 and "temporarily banned" in (r.text or "").lower():
                wait = BAN_COOLDOWN
            elif r.status_code == 429:
                wait = 60
            elif r.status_code >= 500:
                wait = 5 * (attempt + 1)
            else:                                        # a 404 too: these are ADB's own top tables, never "no data"
                raise DefinitiveError(f"adb DF_{name}: {why} - ADB does not give this table at our address")
        if attempt < MAX_ATTEMPTS - 1:
            time.sleep(wait)
    raise TransientError(f"adb DF_{name}: {why}")


def _near(a: float, b: float) -> bool:
    return abs(a - b) <= max(0.01 * abs(b), 0.05)


def _agree(old: dict, new: dict) -> bool:
    """Is `new`, an answer under another indicator code, this series? At least 3 common years, half of them (nearly) equal."""
    com = [d for d in old if d in new]
    return len(com) >= 3 and 2 * sum(_near(new[d], old[d]) for d in com) >= len(com)


def _same_base(old: dict, new: dict) -> bool:
    """Do the years that only we hold still belong to this series? The middle ratio of the common years is 1 within 1 %.
    Without a common year (surveys: ADB shows only the newest one) nothing says that the base is another one: they stay."""
    com = [d for d in old if d in new]
    if not com:
        return True
    r = [new[d] / old[d] for d in com if old[d]]
    return abs(statistics.median(r) - 1) <= 0.01 if r else any(new[d] == old[d] for d in com)


def _answer(ind: str, eco: str, old: dict, now: dict) -> dict | None:
    """Today's numbers of ADB for a stored series, or None."""
    e = eco if (ind, eco) in now else ECONOMIES.get(eco, eco)
    if (ind, e) in now:
        return now[ind, e]
    return next((now[i, e] for i in INDICATORS.get(ind, ()) if (i, e) in now and _agree(old, now[i, e])), None)


def _json(path: str) -> dict:
    """A sidecar; {} only when there is none. One that cannot be read is an error, or it would be written over."""
    b = blob.read_bytes(path)
    if b is None:
        return {}
    try:
        got = json.loads(b)
    except ValueError as e:
        raise DefinitiveError(f"adb: {os.path.basename(path)} cannot be read ({e}); nothing was written") from None
    if not isinstance(got, dict):
        raise DefinitiveError(f"adb: {os.path.basename(path)} is not a table; nothing was written")
    return got


def _write_json(path: str, obj: dict) -> None:
    blob.write_bytes_atomic(path, json.dumps(obj, sort_keys=True).encode())


def _pull(out_dir: str, tally: Tally) -> tuple[dict, bool]:
    """(all numbers of today, did every table come). A table that did not come is named in the tally; if none came because
    the address or the form changed, that is an error of the source."""
    now, sizes, came, broken = {}, _json(os.path.join(out_dir, SIZES)), 0, []
    sess, deadline = requests.Session(), Deadline(minutes=BUDGET_MIN)
    for name in rotate_after(list(TABLES), load_rotation(out_dir)):
        if deadline.spent():
            tally.transient_unit(f"DF_{name}: not asked, {BUDGET_MIN} minutes are over")
            continue
        try:
            got = _table(sess, name)
        except TransientError as e:
            tally.transient_unit(str(e))
            continue
        except DefinitiveError as e:
            broken.append(str(e))
            tally.transient_unit(str(e))
            continue
        n = sum(map(len, got.values()))
        if not n or n < SHORT * sizes.get(name, 0):
            tally.transient_unit(f"DF_{name}: {n:,} values, {sizes.get(name, 0):,} the last time - not used")
            continue
        now.update(got)
        sizes[name] = n
        came += 1
        save_rotation(out_dir, name)
        time.sleep(RATE)
    if broken and not came:
        raise DefinitiveError(f"adb: no table came; {len(broken)} answers say that the address or the form changed: {broken[0]}")
    if came:
        _write_json(os.path.join(out_dir, SIZES), sizes)
    print(f"[adb] {came} of {len(TABLES)} tables, {sum(map(len, now.values())):,} values, {len(now):,} series", flush=True)
    return now, came == len(TABLES)


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    # blob-routed: the local store dir is absent on a CI runner
    files = [f for f in blob.list_parquets(out_dir) if not f.startswith("_")]
    if not files:
        raise DefinitiveError(f"no adb parquet files under {out_dir}")
    tally = Tally()
    kept = _json(os.path.join(out_dir, OLD_EDITION))
    now, all_came = _pull(out_dir, tally)
    total, last, changed, held, still, moved = 0, None, {}, set(), {}, 0

    for fn in files if now else ():
        path, flow = os.path.join(out_dir, fn), fn[:-len(".parquet")]
        t = blob.read_table(path, columns=["series_key", "obs_date", "value"])
        old: dict[str, dict] = {}
        for k, d, v in zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist()):
            old.setdefault(k, {})[d] = v
        fresh, out, rows_new = {}, {}, 0
        for k, have in old.items():
            ind, eco = k.split(":", 3)[2:]
            held.add((ind, ECONOMIES.get(eco, eco)))
            got = _answer(ind, eco, have, now)
            if got is None:
                still.setdefault(ind, set()).add(eco)
                continue
            only = {d: v for d, v in have.items() if d not in got}
            if only and not _same_base(have, got):
                out[k] = only
            diff = [d for d, v in got.items() if have.get(d) != v]
            rows_new += sum(d not in have for d in diff)
            if diff or k in out:
                fresh[k] = got
                changed[k] = max(diff or got).isoformat()
        if not fresh:
            tally.empty_unit(f"{fn}: nothing changed")
            total += t.num_rows
            continue
        rows = [(k, d, v) for k, got in fresh.items() for d, v in got.items()]
        new = pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                        "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                        "value": pa.array([r[2] for r in rows], pa.float64())})
        if out:                                          # the old years go into the sidecar BEFORE they leave the file
            for k, only in out.items():
                kept.setdefault(k, {}).update({d.isoformat(): v for d, v in only.items()})
                moved += len(only)
            _write_json(os.path.join(out_dir, OLD_EDITION), kept)
            stay = t.filter(pc.invert(pc.is_in(t["series_key"], value_set=pa.array(sorted(fresh), pa.string()))))
            keep = [(k, d, old[k][d]) for k in fresh if k not in out for d in old[k] if d not in fresh[k]]
            extra = pa.table({"series_key": pa.array([r[0] for r in keep], pa.string()),
                              "obs_date": pa.array([r[1] for r in keep], pa.date32()),
                              "value": pa.array([r[2] for r in keep], pa.float64())})
            whole = pa.concat_tables([stay.cast(new.schema), extra, new])
            # the file may lose the years that went to the sidecar, and not one row more
            n, md = merge.merge_and_write(path, whole, mode="overwrite", dedup_keys=DEDUP,
                                          min_ratio=(t.num_rows - sum(map(len, out.values()))) / t.num_rows)
        else:
            n, md = merge.merge_and_write(path, new, mode="merge", dedup_keys=DEDUP)
        total += n
        last = max(filter(None, (last, md)), default=None)
        if rows_new:
            tally.added_unit(rows_new, flow)
        else:
            tally.revised_unit(flow)

    if all_came:
        given = {i for i, _e in now}
        tally.not_listed(SOURCE, [i for i in still if not given & {i, *INDICATORS.get(i, ())}])
        more = {k for k in now if k not in held}
        print(f"[adb] {len(changed):,} stored series changed; {moved:,} old years of another base went to {OLD_EDITION}; "
              f"{len(more):,} series of ADB have no row here (some under a changed code); "
              f"{sum(map(len, still.values())):,} of ours have no answer and stay as they are", flush=True)
    cursors: dict[str, str] = {}
    merge_cursor_map(cursors, changed, cap=CURSOR_CAP)
    # every table read and nothing new is a quiet pass, never "all sub-units empty"
    res = finalize(tally, total or sum(blob.row_count(os.path.join(out_dir, f)) for f in files), last or since, source=SOURCE, series_cursors=cursors,
                   empty_window_floor=len(files) + len(TABLES))
    res.changed_keys = changed
    return res
