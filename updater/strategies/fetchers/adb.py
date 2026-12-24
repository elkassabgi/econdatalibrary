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
  - INDICATORS and ECONOMIES hold the codes that ADB changed. An indicator with ONE new code is followed for every economy: ADB's
    words of the two codes say the same, and on 2026-12-24 the numbers of 1,083 of 1,154 series agreed; the others were revised.
    The four indicators of government finance have TWO new codes (general government, and the older form), so there the numbers
    choose (_agree). A series that fits neither code stays as it is and is named.
  - NO ROW EVER LEAVES. A stored year that ADB does not give now stays, and the years that ADB gives get its values.
  - ONE EXCEPTION, _new_base: ADB moved the level of a series that has a base year (or its multiplier), and we hold years that it
    does not give on the new level. Old and new numbers side by side would show a false step, and no program takes rows out. So
    the series stays whole as it was, _new_base.json lists it with the years and the ratio, the note of the pass counts it, and
    a person decides.
  - THE UNIT IS NOT IN THE NUMBER. ADB sends a unit and a multiplier (a power of 10) for each series, and they differ between
    economies: 1,000 can be thousands or millions of dollars. _units.json keeps both, and the base years, as ADB sent them; the catalogue takes the
    public unit from there. A change is listed in _unit_changes.json with its day, because the public unit is then not true any
    more. Every pass names that list until a person has renewed the public units and emptied it.
  - An answer much shorter than the largest one until now (_tables.json) is not used.
  - The names of the changed series are kept in _changed.json before each file is written, until the pass is finished: a pass that is stopped
    after 30 of 54 files must not leave 30 files whose CSVs nobody makes.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import math
import os
import re
import statistics
import time

import pyarrow as pa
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
SHORT = 0.8           # an answer with less than this share of the values of the largest one until now is not used
SIZES, WAITING, CHANGED = "_tables.json", "_new_base.json", "_changed.json"
UNITS, UNIT_CHANGES = "_units.json", "_unit_changes.json"
COLUMNS = {"INDICATOR", "ECONOMY_CODE", "TIME_PERIOD", "OBS_VALUE", "UNIT", "UNIT_MULT"}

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


def _parse(text: str) -> tuple[dict, dict] | None:
    """({(indicator, economy): {date: value}}, {(indicator, economy): "unit multiplier base years"}) of one SDMX-CSV answer; None if it is not that
    table (ADB sends its error messages as XML with status 200). ADB gives some values twice, once rounded: the one with more
    digits is taken."""
    rdr = csv.DictReader(io.StringIO(text))
    if not COLUMNS <= set(rdr.fieldnames or ()):
        return None
    out, unit, digits, base = {}, {}, {}, {}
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
        unit[k] = f'{row["UNIT"] or "-"} {row["UNIT_MULT"] or 0}'      # "USD 6" = millions of US dollars
        if row.get("BASE_YEAR"):                         # only for the list of units: a table without this column is still read
            base.setdefault(k, set()).add(row["BASE_YEAR"].strip())      # one series can have more than one
    return out, {k: " ".join((u, *(["; ".join(sorted(base[k]))] if k in base else []))) for k, u in unit.items()}


def _table(sess, name: str) -> tuple[dict, dict]:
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


def _agree(old: dict, new: dict, part: float) -> bool:
    """Is `new`, an answer under one of two new codes, this series? At least 3 common years, half of them equal within `part` or 0.05."""
    com = [d for d in old if d in new]
    return len(com) >= 3 and 2 * sum(abs(new[d] - old[d]) <= max(part * abs(old[d]), 0.05) for d in com) >= len(com)


def _new_base(ind: str, unit: str, old: dict, new: dict) -> float | None:
    """The ratio new/old, if old years that only we have must not stand beside ADB's numbers of today; else None.
    A unit with a base year (an index, constant dollars, accounts at constant prices): the common year nearest to such an old
    year, or the middle of all common years, moved by more than 5 %. Any unit: a new multiplier (5 or more common years, one
    ratio, a power of 10, 1,000 or more). Percentages, shares and counts have no base year: a revised one is a revision."""
    r = {d: new[d] / old[d] for d in old if d in new and old[d]}
    if not r:
        return None
    m = statistics.median(r.values())
    if unit == "INDEX" or unit.startswith("CONST_") or ("_R_" in ind and re.fullmatch("[A-Z]{3}", unit) and unit != "PCT"):
        seams = [r[min(r, key=lambda d, y=y: abs((d - y).days))] for y in old if y not in new]
        return next((x for x in (*seams, m) if abs(x - 1) > 0.05), None)
    if m <= 0 or len(r) < 5 or sum(abs(x / m - 1) <= 0.05 for x in r.values()) < 0.9 * len(r):
        return None
    p = math.log10(m)
    return m if abs(p) > 2.9 and abs(p - round(p)) < 0.02 else None


def _answer(ind: str, eco: str, old: dict, now: dict) -> tuple | None:
    """The key of ADB's series for a stored one, or None."""
    e = eco if (ind, eco) in now else ECONOMIES.get(eco, eco)
    codes = (ind, *INDICATORS.get(ind, ()))
    given = [(i, e) for i in codes if (i, e) in now]
    if not given or given[0][0] == ind or len(codes) == 2:
        return given[0] if given else None
    # government finance: the code that agrees within 1 %, else within 5 % (these shares of GDP were revised with the GDP)
    return next((k for part in (0.01, 0.05) for k in given if _agree(old, now[k], part)), None)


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


def _pull(out_dir: str, tally: Tally) -> tuple[dict, dict, bool]:
    """(all numbers of today, their units, did every table come). A table that did not come is named in the tally; if none came because
    the address or the form changed, that is an error of the source."""
    now, units, sizes, came, broken = {}, {}, _json(os.path.join(out_dir, SIZES)), 0, []
    sess, deadline = requests.Session(), Deadline(minutes=BUDGET_MIN)
    for name in rotate_after(list(TABLES), load_rotation(out_dir)):
        if deadline.spent():
            tally.deferred_unit(f"DF_{name}")                 # 15 requests: the next pass asks all tables again
            continue
        try:
            got, unit = _table(sess, name)
        except TransientError as e:
            tally.transient_unit(str(e))
            continue
        except DefinitiveError as e:
            broken.append(str(e))
            tally.transient_unit(str(e))
            continue
        n = sum(map(len, got.values()))
        if not n or n < SHORT * sizes.get(name, 0):
            tally.transient_unit(f"DF_{name}: {n:,} values, {sizes.get(name, 0):,} before - not used")
            continue
        now.update(got)
        units.update(unit)
        sizes[name] = max(n, sizes.get(name, 0))
        came += 1
        save_rotation(out_dir, name)
        time.sleep(RATE)
    if broken and not came:
        raise DefinitiveError(f"adb: no table came; {len(broken)} answers say that the address or the form changed: {broken[0]}")
    if came:
        _write_json(os.path.join(out_dir, SIZES), sizes)
    print(f"[adb] {came} of {len(TABLES)} tables, {sum(map(len, now.values())):,} values, {len(now):,} series", flush=True)
    return now, units, came == len(TABLES)


def _keep_units(out_dir: str, units: dict) -> int:
    """Write the units of this pass and list each one that is not the one of the pass before. (length of the list that a person has not emptied)."""
    path = os.path.join(out_dir, UNITS)
    was = _json(path)
    now = {**was, **{f"{i}:{e}": u for (i, e), u in units.items()}}
    waits = _json(os.path.join(out_dir, UNIT_CHANGES))
    moved = {k: [waits[k][0] if k in waits else was[k], u, dt.date.today().isoformat()] for k, u in now.items() if k in was and was[k] != u}
    if moved:                                            # the list first: a stop between the two writes only lists them again
        _write_json(os.path.join(out_dir, UNIT_CHANGES), {**waits, **moved})
        print(f"[adb] unit, multiplier or base year changed ({len(moved)}): " + ", ".join(f"{k} {a} -> {b}" for k, (a, b, _d) in sorted(moved.items())), flush=True)
    if now != was:
        _write_json(path, now)
    return len({**waits, **moved})


def _renew(path: str, now: dict, units: dict, seen: dict, book) -> tuple[int, str | None, int, dict]:
    """One stored file. (rows of the file after it, last date, new rows, {series: (last changed date, last date)}).
    book() gets the last one before the write: a pass that stops after the write must not lose the names."""
    t = blob.read_table(path, columns=["series_key", "obs_date", "value"])
    old: dict[str, dict] = {}
    for k, d, v in zip(t["series_key"].to_pylist(), t["obs_date"].to_pylist(), t["value"].to_pylist()):
        old.setdefault(k, {})[d] = v
    rows, changed, rows_new = [], {}, 0
    for k, have in old.items():
        ind, eco = k.split(":", 3)[2:]
        at = _answer(ind, eco, have, now)
        if at is None:
            seen["still"].setdefault(ind, set()).add(k)
            continue
        seen["held"].add(at)
        got = now[at]
        only = [d for d in have if d not in got]
        name = units.get(at, "").split(" ")[0]
        factor = _new_base(ind, name, have, got) if only else None
        if factor:
            seen["waiting"][k] = {"new_to_old": round(factor, 6), "unit": name, "years_only_here": sorted(d.isoformat() for d in only)}
            continue
        diff = [d for d, v in got.items() if have.get(d) != v]
        if diff:
            rows += [(k, d, got[d]) for d in diff]
            rows_new += sum(d not in have for d in diff)
            changed[k] = (max(diff).isoformat(), max(max(have), max(got)).isoformat())
    if not rows:
        return t.num_rows, None, 0, {}
    book(changed)
    new = pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                    "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                    "value": pa.array([r[2] for r in rows], pa.float64())})
    # The guard counts the new rows apart: every stored row AND every new one must be there, or nothing is written. (A share of
    # the old size would let new rows hide lost ones.)
    want = sum(map(len, old.values())) + rows_new
    n, last = merge.merge_and_write(path, new, mode="merge", dedup_keys=DEDUP, min_ratio=(want - 0.5) / t.num_rows)
    return n, last, rows_new, changed


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    # blob-routed: the local store dir is absent on a CI runner
    files = [f for f in blob.list_parquets(out_dir) if not f.startswith("_")]
    if not files:
        raise DefinitiveError(f"no adb parquet files under {out_dir}")
    tally = Tally()
    changed = _json(os.path.join(out_dir, CHANGED))      # of a pass that was stopped; {} after a finished one
    left = bool(changed)
    now, units, all_came = _pull(out_dir, tally)
    unit_moved = _keep_units(out_dir, units)
    total, last, cursors, note = 0, None, {}, ""
    seen = {"held": set(), "still": {}, "waiting": {}}

    def book(moved: dict) -> None:
        nonlocal left
        left = True
        changed.update({k: v[0] for k, v in moved.items()})
        _write_json(os.path.join(out_dir, CHANGED), changed)

    for fn in files:
        path = os.path.join(out_dir, fn)
        if not now:
            total += blob.row_count(path)
            continue
        try:
            n, md, rows_new, moved = _renew(path, now, units, seen, book)
        except Exception as e:                           # noqa: BLE001 - one file must not lose the names of the others
            if type(e).__name__ == "UnitTimeout" or merge._interrupted(e) or merge._unit_timeout_fired():
                raise
            tally.transient_unit(f"{fn}: {type(e).__name__}: {str(e)[:120]}")
            continue
        total += n
        last = max(filter(None, (last, md)), default=None)
        if not moved:
            tally.empty_unit(f"{fn}: nothing changed")
            continue
        merge_cursor_map(cursors, {k: v[1] for k, v in moved.items()}, cap=CURSOR_CAP)
        if rows_new:
            tally.added_unit(rows_new, fn)
        else:
            tally.revised_unit(fn)

    if all_came:
        given, still, waiting = {i for i, _e in now}, seen["still"], seen["waiting"]
        tally.not_listed(SOURCE, [i for i in still if not given & {i, *INDICATORS.get(i, ())}])
        other = sorted(k for i, ks in still.items() for k in ks
                       if any((c, e) in now for c in INDICATORS.get(i, ()) for e in (k.split(":")[3], ECONOMIES.get(k.split(":")[3]))))
        if waiting != _json(os.path.join(out_dir, WAITING)):
            _write_json(os.path.join(out_dir, WAITING), waiting)
        note = "; ".join(filter(None, (
            waiting and f"{len(waiting)} series are on another level (base year or multiplier) at ADB, which gives fewer years: kept as they were, a person decides ({WAITING})",
            other and f"{len(other)} series fit neither of the two new codes at ADB: kept as they were")))
        print(f"[adb] {len(changed):,} stored series changed; {sum(map(len, still.values())):,} have no answer and stay as they are; "
              f"{len(set(now) - seen['held']):,} series of ADB have no row here", flush=True)
        for name, ks in (("another level, fewer years", sorted(waiting)), ("fits neither of the two new codes", other)):
            if ks:
                print(f"[adb] {name} ({len(ks)}): " + ", ".join(ks), flush=True)
    # every table read and nothing new is a quiet pass, never "all sub-units empty"
    res = finalize(tally, total, last or since, source=SOURCE, series_cursors=cursors,
                   empty_window_floor=len(files) + len(TABLES))
    res.changed_keys = changed
    if unit_moved:
        note = "; ".join(filter(None, (f"{unit_moved} series of ADB have another unit, multiplier or base year: renew the public units, then empty {UNIT_CHANGES}", note)))
    if note:
        res.error = f"{res.error}; {note}"
    if changed and res.status == "no_change":            # only the names of the stopped pass: their CSVs are still to be made
        res.status = "ok"
    if left:
        _write_json(os.path.join(out_dir, CHANGED), {})
    return res
