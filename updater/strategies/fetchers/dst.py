"""S1 fetcher — Statistics Denmark (DST/Danmarks Statistik) StatBank.

License CC BY 4.0; no API key. Layout: ONE parquet per subject-group under
clean_full/dst/<SUBJ>.parquet (~705 files, SUBJ = table-id with trailing digits
stripped, first 6 chars — e.g. AKU110A -> AKU110), schema
(series_key str, obs_date date32, value float64), dedup keys (series_key, obs_date).
series_key = "DST:<table>:DIM=code:DIM=code...". URL + parse logic are reused
VERBATIM from jobs/ingest_dst.py (get_json/post_json/query_table/parse_jsonstat).

Why S1 (overwrite_if_changed): DST /v1/data has NO startPeriod param, so every
table is re-pulled over its WHOLE history and merged (new wins on revision,
never-shrink). The cheap vintage probe is the catalog's per-table 'updated'
timestamps (GET /v1/tables) — a content hash over (id, updated) pairs that moves
iff any table was republished or added/removed.

REFRESH MODEL (registry vintage_signal: per-table 'updated' > last_run):
  A manifest clean_full/dst/_vintage_manifest.json stores {table_id: updated} from
  prior runs. update() re-pulls ONLY tables whose 'updated' moved OR whose subject
  parquet is missing on disk, under a per-run table budget (DST_MAX_TABLES_PER_RUN,
  default 40) so a single tick stays bounded; manifest progress persists so the
  remaining changed/new tables drain over subsequent runs. On a genuine cold start
  (no manifest) the already-complete on-disk subject files are adopted as the
  baseline (their tables seeded into the manifest), so we don't needlessly re-pull
  the whole 2,300-table StatBank — only genuinely new/changed tables are fetched.

HONEST STATUS (Tally + finalize):
  catalog GET timeout/5xx/429/network -> transient (TransientError surfaces it);
  catalog 200 that parses to 0 tables  -> structural (DefinitiveError);
  per-table data fetch timeout/5xx     -> tally.transient_unit() (-> partial, requeued);
  per-table 200 parsing 0 rows         -> tally.empty_unit() (many DST tables are
                                          legitimately empty, e.g. AKU100K);
  per-table net-new rows merged        -> tally.added_unit(n).
NEVER writes parquet directly; publishes only via merge.merge_and_write.
"""
from __future__ import annotations
import datetime as dt
import json
import os
import re
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import requests

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._table_width import Narrow, Width
from ._common import UNBOOKED_STOP, Deadline, Tally, finalize, sane_since
from ._vintage import content_hash
from ._state_file import load_state

# Reuse the ingester's URLs + parse logic VERBATIM (do not re-implement).
from core import pxweb as _pxweb
from jobs import ingest_dst as ing

SOURCE = "dst"
BASE = ing.BASE                       # https://api.statbank.dk/v1
UA = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"}
DEDUP = ("series_key", "obs_date")
RATE = ing.RATE                       # 0.3s self-throttle, matches ingester
MANIFEST_NAME = "_vintage_manifest.json"
# Per-run table budget so one tick is bounded (steady-state monthly runs touch only
# the handful of tables whose 'updated' moved; the budget mainly bounds cold-catchup).
MAX_TABLES = int(os.environ.get("DST_MAX_TABLES_PER_RUN", "40"))
# Wall-clock budget for one dst run. The CHUNK size above bounds memory per merge; this
# bounds the run. Before they were the same knob, so draining more tables meant holding
# more rows before a single end-of-run manifest write — see the drain loop in update().
BUDGET_MIN = float(os.environ.get("DST_BUDGET_MIN", "20"))


def _subj(tid: str) -> str:
    """Subject-group key — IDENTICAL to jobs/ingest_dst.py (trailing digits stripped,
    first 6 chars), so we write the SAME per-subject file the ingester created."""
    return re.sub(r"\d+$", "", tid)[:6] or tid[:2]


def _subj_path(subj: str) -> str:
    return os.path.join(config.source_dir(SOURCE), f"{subj}.parquet")


CATALOG_CONNECT_S = 15      # seconds to wait for a connection; see _fetch_catalog


def _fetch_catalog(tries: int = 4):
    """GET /v1/tables (the cheap catalog). Returns list of active table dicts.
    Raises TransientError on timeout/5xx/429/network; DefinitiveError on a 200 that
    parses to 0 tables (structural break) or a hard 4xx."""
    url = f"{BASE}/tables?lang=en"
    for a in range(tries):
        try:
            # (connect, read). A host that does not accept the connection is known in seconds: with one 90 s
            # limit for both, the days when api.statbank.dk was not reachable cost 859 s of each daily run
            # (2026-12-23), the probe and the update each trying four times. An answer that is slow to come
            # keeps its 90 s.
            r = requests.get(url, headers=UA, timeout=(CATALOG_CONNECT_S, 90))
        except (requests.Timeout, requests.ConnectionError) as e:
            if a == tries - 1:
                raise TransientError(f"DST catalog: {e}")
            time.sleep(min(2 ** a, 30)); continue
        if r.status_code == 200:
            try:
                data = r.json()
            except ValueError as e:
                if a == tries - 1:
                    raise TransientError(f"DST catalog: bad json: {e}")
                time.sleep(min(2 ** a, 30)); continue
            tables = [t for t in (data or []) if t.get("active", True)]
            if not tables:
                raise DefinitiveError("DST catalog: 200 but 0 active tables (structural break)")
            return tables
        if r.status_code in (429, 500, 502, 503, 504):
            if a == tries - 1:
                raise TransientError(f"DST catalog HTTP {r.status_code}")
            time.sleep(min(2 ** a, 30)); continue
        raise DefinitiveError(f"DST catalog HTTP {r.status_code}")
    raise TransientError("DST catalog: no response after retries")


def _catalog_token(tables) -> str:
    """Stable hash over (id, updated) pairs — moves iff any table changed/added/removed."""
    pairs = sorted((t.get("id", ""), str(t.get("updated", ""))) for t in tables)
    return content_hash(("\n".join(f"{i}\t{u}" for i, u in pairs)).encode("utf-8"))


def _with_catalog_token(res: Result, tables) -> Result:
    """Stamp the catalogue token on a CLEAN pass, not finalize's "date-tail" placeholder.

    finalize() stamps new_vintage="date-tail" on every Result, and overwrite_if_changed fills in the probed
    token only when a fetcher returns None - so dst's unit stored "date-tail", the probe never matched, and
    every daily tick ran update(): 919-1,020 s to report no_change (runs of 2026-09-05/06), mostly reading the
    ~705 subject files' max date. Same defect and fix as unctad (#83). The token is of the catalogue read at
    the START of update(), so a table republished during the pass reads as changed on a later pass - a re-pull,
    never a skipped release. Only on ok/no_change: a partial (budget spent, a transient table, a refused
    subject) leaves tables due, so it must not claim the catalogue it has not caught up with."""
    tok = _gate_token(tables)
    if res.status in ("ok", "no_change") and tok is not None:
        res.new_vintage = tok
    return res


def _gate_token(tables) -> "str | None":
    """The catalogue token for the STRATEGY's gate (probe and stamp alike), or None when no table carries an
    'updated' value: the token would then hash only the ids - a constant that matches for ever and seals
    the unit (review R1283; unctad's R1154 guard). None makes the strategy fetch and the pass stamp nothing.
    The manifest's own catalog_token is unchanged."""
    if not any(str(t.get("updated") or "").strip() for t in tables):
        return None
    return _catalog_token(tables)


def current_vintage(unit):
    """Cheap probe: a content hash of the catalog's per-table 'updated' timestamps.
    Returns None (never raise) on a transient detection failure — the strategy then
    fetches anyway, which is safe (merge dedups + never-shrinks)."""
    try:
        tables = _fetch_catalog()
    except (TransientError, DefinitiveError):
        return None
    return _gate_token(tables)


def _load_manifest() -> dict:
    # BLOB-ROUTED (R36/R355): under backend=r2 a raw os.path.exists/open here reads the
    # runner's empty scratch dir, so the manifest "never exists", every CI run cold-starts,
    # the cold start adopts the catalog's CURRENT timestamps as baseline, and nothing is
    # ever due — the store froze at 2026-04 behind four months of daily green no_change
    # while the #54 fix converged only on the workstation. The manifest is state, and
    # state lives where the store lives.
    #
    # A DAMAGED manifest is not an absent one: read as absent, the cold start below took the catalogue's present dates
    # as done, and no table that had moved until then was asked again.
    d = load_state(config.source_dir(SOURCE), MANIFEST_NAME, SOURCE,
                   'do not delete this file and do not write {}: the cold start then takes the present dates as done; '
                   'put an older copy back, or '
                   'write {"tables": {"-": ""}}: then every table is asked again')
    d.setdefault("tables", {})
    return d


def _save_manifest(man: dict) -> None:
    # Same channel as the load: blob-routed so CI checkpoints actually persist (R355).
    os.makedirs(config.source_dir(SOURCE), exist_ok=True)
    path = os.path.join(config.source_dir(SOURCE), MANIFEST_NAME)
    blob.write_bytes_atomic(path, json.dumps(man).encode("utf-8"))


# THE READS BELOW WERE BLOB-ROUTED; THE LISTINGS WERE NOT (R36).
#
# All three of these ask the store a question that decides what the run does: which subjects do
# we already hold, how many rows, how far does the data reach. Each listed the store with
# os.listdir behind an `os.path.isdir` guard — so under AQUEDUCT_BACKEND=r2, which is EVERY CI
# run, the local directory is absent, the guard returns the empty answer, and dst concludes it
# holds nothing at all: no subjects, zero rows, no frontier. Not a crash; an empty set that
# reads as a fact. blob.row_count and blob.read_table underneath were already routed, so the
# listing was the only half still addressing the wrong machine.
#
# `_`-prefixed sidecars stay excluded exactly as before.
def _store_names() -> list[str]:
    return [f for f in blob.list_parquets(config.source_dir(SOURCE))
            if not f.startswith("_")]


def _existing_subjects() -> set[str]:
    return {os.path.splitext(f)[0] for f in _store_names()}


def _total_rows() -> int:
    d = config.source_dir(SOURCE)
    return sum(blob.row_count(os.path.join(d, f)) for f in _store_names())


def _global_max_date() -> str | None:
    d = config.source_dir(SOURCE)
    best = None
    for f in _store_names():
        p = os.path.join(d, f)
        try:
            t = blob.read_table(p)
        except Exception as e:                                       # noqa: BLE001
            _reraise_unit_timeout(e)         # ~705 reads: a unit timeout here must end the pass (R1114)
            continue
        if t.num_rows == 0 or "obs_date" not in t.column_names:
            continue
        m = pc.max(t.column("obs_date")).as_py()
        if isinstance(m, dt.datetime):
            m = m.date()
        if m and (best is None or m > best):
            best = m
    return best.isoformat() if best else None


_WIDTH = Width(SOURCE)                      # what each table held in its last full period (_table_width)


def _wide_selections(table_id: str, variables: list) -> list:
    """[] when the ingester's own selection is right. Otherwise the selections, oldest periods first, that ask a table
    we hold in more series than that selection takes: every value, the periods from the last full one on.
    Raises Narrow when one period is over the limit."""
    own = ing._query_selection(variables)
    tvar = next((s for s in own if s.get("_time")), None)
    path = _subj_path(_subj(table_id))
    if tvar is None or all(s["_all"] for s in own):
        return []
    try:
        t = blob.read_table(path, columns=["series_key", "obs_date"]) if blob.exists(path) else None
    except OSError as e:
        print(f"[{SOURCE}] {table_id}: store not readable for the width check ({e}); the merge reads the same file and "
              f"refuses then", flush=True)
        return []
    last: dict[str, dt.date] = {}
    if t is not None:
        t = t.filter(pc.starts_with(t.column("series_key"), f"DST:{table_id}:"))
        for k, d in zip(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist()):
            if d is not None and sane_since(d) is not None and (k not in last or d > last[k]):
                last[k] = d
    dates = {table_id: max(last.values(), default=dt.date.min)}        # nothing stored: every period
    _WIDTH.read(last, lambda k: table_id, dates)
    from_last = [c for c in tvar["values"] if (ing.parse_date(c) or dt.date.min) >= dates[table_id]]
    query = [{"code": s["code"], "selection": {"filter": "item", "values":
              (from_last or tvar["values"][-1:]) if s is tvar else s["values"]}} for s in own]
    listed = [{"code": v["id"], "values": [x["id"] for x in v.get("values", [])]} for v in variables]
    parts = _WIDTH.plan(table_id, query, listed, tvar["code"], ing.parse_date, ing.MAX_CELLS)
    if parts[0] is query:
        return []
    return [[{"code": q["code"], "values": q["selection"]["values"], "_time": s["_time"], "_all": s is not tvar}
             for q, s in zip(part, own)] for part in parts]


def _ask_wide(table_id: str, variables: list, parts: list, suppressed):
    """(rows, outcome) of the selections of _wide_selections: all of them, or "failed"."""
    rows: list = []
    for i, part in enumerate(parts):
        got, why = ing._post_rows(table_id, part, variables, suppressed)
        if why not in ("ok", "all_null"):
            if ing._LAST_POST["status"] in (400, 403, 404) and (no := _WIDTH.refused(table_id, i + 1)):
                raise no
            return [], why
        if i and _WIDTH.alone(table_id, got):
            break
        rows += got
    flags = {s["code"]: s for s in parts[0]}

    def _old(q):
        got, why = ing._post_rows(table_id, [{**flags[x["code"]], "values": x["selection"]["values"]} for x in q],
                                  variables, suppressed)
        if why not in ("ok", "all_null") and ing._LAST_POST["status"] not in (400, 403, 404):
            raise TransientError(f"{table_id}: data POST {why}")
        return got if why in ("ok", "all_null") else None
    rows += _WIDTH.older(table_id, rows, _old)
    return rows, "ok" if rows else "all_null"


def _fetch_table_rows(table_id: str):
    """Re-pull one table's whole history via the ingester's query_table (which itself
    GETs /tableinfo then POSTs /data and parses JSON-stat). Returns
    (rows, transient): rows is list[(series_key, date, value)]; transient True iff a
    network/5xx fault prevented a clean fetch (so the table is NOT marked processed)."""
    try:
        meta = ing.get_json(f"{BASE}/tableinfo?id={table_id}&lang=en")
    except Exception as e:                                           # noqa: BLE001
        _reraise_unit_timeout(e)
        return [], True
    _fence_check("the tableinfo GET")
    time.sleep(RATE)
    if not meta:
        # get_json returns None on 400/404 (definitively gone) OR after exhausting
        # retries on 5xx/timeout. Treat as transient: a real retired table just yields
        # 0 rows next time; we must not silently freeze on a wholesale outage.
        return [], True
    variables = meta.get("variables", [])
    if not variables:
        return [], False  # genuinely no variables -> legitimately empty table
    n0 = len(ing.BULK_FALLBACKS)
    try:
        parts = _wide_selections(table_id, variables)
        # the table's own suppressedDataValue: DST's value for a cell its BULK format leaves out (ingest_dst)
        rows, outcome = (_ask_wide(table_id, variables, parts, meta.get("suppressedDataValue")) if parts else
                         ing.query_table_detailed(table_id, variables,
                                                  suppressed=meta.get("suppressedDataValue")))
    except Narrow:
        raise
    except Exception as e:                                           # noqa: BLE001
        _reraise_unit_timeout(e)
        return [], True
    _fence_check("the data POST")
    if outcome == "ok" and not _fill_guard(table_id, ing.BULK_FALLBACKS[n0:]):
        return [], True
    # A FAILED DATA POST IS NOT A QUIET TABLE (review R1283). query_table returned [] for a POST that failed
    # (5xx/timeout after retries, 403) exactly as for a table with no rows, so the table was booked empty and
    # its manifest entry ADVANCED: that release was never taken until DST republished it. Measured
    # 2026-09-29: DNVALD answered HTTP 500 three times (too many time values in one POST - the ingester now
    # retries in time chunks), DNINDEX's 1,121 daily values parsed to 0 rows (the daily grammar was missing).
    if outcome == "failed":
        # "(even in time chunks)" was printed here for every failed table, chunked or not; VNASFK/VNKSFK were never
        # chunked (31 and 110 time values against TIME_CHUNK 1,000). The ingester's log names the HTTP answer.
        print(f"[{SOURCE}] {table_id}: the data POST failed - transient, stays owed", flush=True)
        return [], True
    if outcome == "unparsed":
        print(f"[{SOURCE}] {table_id}: HTTP 200 with values that parsed to 0 rows - OUR parser gap, not an "
              f"empty table; stays owed", flush=True)
        return [], True
    if outcome == "span_time":
        # every period is a window (multi-year, or part of a year): the dating convention is not chosen (cso's
        # span_time) - nothing is stored, and the table counts as processed so it is not re-pulled every run
        print(f"[{SOURCE}] {table_id}: every period is a multi-year or part-year window - not dated, nothing "
              f"stored", flush=True)
    if why := _pxweb.time_in_key(rows, table_id, next((v.get("id") for v in variables if v.get("time")), None)):
        raise Narrow(why)
    return rows, False


def _reraise_unit_timeout(e) -> None:
    """The orchestrator's unit timeout must end the pass, never read as one table's failure (R1114)."""
    orch = sys.modules.get("updater.orchestrate")
    if orch is not None and (getattr(orch, "UNIT_TIMEOUT_FIRED", False) or
                             isinstance(e, getattr(orch, "UnitTimeout", ()))):
        raise e


def _fence_check(where: str) -> None:
    """Raise the unit timeout if it fired DURING an ingester call that returned normally. The alarm usually lands
    inside requests, and a library's own `except Exception` can absorb it before any of ours sees it: the call then
    returns None and the table would read as one more transient failure while the pass ran on (review R1297)."""
    orch = sys.modules.get("updater.orchestrate")
    if orch is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False):
        raise orch.UnitTimeout(f"{SOURCE}: unit timeout fired during {where}")


# THE STORE-SIDE FILL GUARD (review AR-349 C4c). merge lets new rows win, so a filled cell overwrites a stored value.
# A genuine revision to 0 touches few cells; a body cut short on DST's side fills a whole block, and on a table we
# already hold only the store can see it (the second read catches a cut that differs between reads; a cut that
# repeats exactly in both shapes is the residue). So the fill is refused - the table stays owed, transient - when it
# would overwrite more stored non-zero values than max(FILL_OVERWRITE_FLOOR, FILL_OVERWRITE_SHARE x the table's
# stored non-zero cells). 1%: a whole-block cut on any table of real size is far above it, a revision is far below.
# The floor of 10: on a small table one genuine revision must not hold it owed for ever. On a first pull nothing is
# stored and the second read is the guard.
FILL_OVERWRITE_FLOOR = 10
FILL_OVERWRITE_SHARE = 0.01


def _fill_overwrites(table_id: str, filled_cells: set, fill_value) -> "tuple[int, int] | None":
    """(filled cells whose stored value is a non-zero number other than the fill value, the table's stored non-zero
    cells), from the table's subject parquet; (0, 0) when nothing is stored; None when the store cannot be read."""
    path = _subj_path(_subj(table_id))
    try:
        if not blob.exists(path):
            return 0, 0
        t = blob.read_table(path)
    except Exception as e:                                           # noqa: BLE001
        _reraise_unit_timeout(e)
        print(f"[{SOURCE}] {table_id}: cannot read the stored subject file to check the BULK fill: {e}", flush=True)
        return None
    sub = t.filter(pc.starts_with(t.column("series_key"), f"DST:{table_id}:"))
    fill = ing._finite(fill_value)
    over = nonzero = 0
    for k, d, v in zip(sub.column("series_key").to_pylist(), sub.column("obs_date").to_pylist(),
                       sub.column("value").to_pylist()):
        if v is None or v != v or v == 0:
            continue
        nonzero += 1
        if (k, d) in filled_cells and v != fill:
            over += 1
    return over, nonzero


def _fill_guard(table_id: str, recs: list) -> bool:
    """True when this table's BULK fill (if any) may be stored. Records the overwrite count on each record."""
    filled = set().union(*(r.get("filled_cells") or set() for r in recs)) if recs else set()
    if not filled:
        return True
    res = _fill_overwrites(table_id, filled, recs[0].get("fill_value"))
    if res is None:
        for r in recs:
            r["status"] = "fill_unchecked"
        return False
    over, nonzero = res
    bound = max(FILL_OVERWRITE_FLOOR, int(FILL_OVERWRITE_SHARE * nonzero))
    for r in recs:
        r["overwrites"], r["bound"] = over, bound
    if over > bound:
        for r in recs:
            r["status"] = "fill_refused"
        print(f"[{SOURCE}] {table_id}: BULK FILL REFUSED - {over:,} filled cells would overwrite stored non-zero "
              f"values (bound {bound:,} of {nonzero:,} stored non-zero cells); a body cut short? stays owed",
              flush=True)
        return False
    if over:
        print(f"[{SOURCE}] {table_id}: the BULK fill overwrites {over:,} stored non-zero value(s) "
              f"(bound {bound:,}) - stored", flush=True)
    return True


def _bulk_fallback_note() -> str:
    """The pass's BULK fallbacks (jobs/ingest_dst._post_rows), printed and returned as a note fragment - '' if none.
    A fallback is a publisher fault worked around, so it is counted where an operator reads it, never silent: per
    table, the cells streamed, filled with the table's suppressedDataValue, left out with no fill value, the stored
    non-zero values a fill overwrote, and every POST whose BULK answer was not used, by reason."""
    per: dict = {}                       # a chunked table can fall back once per chunk: one entry per table
    for r in ing.BULK_FALLBACKS:
        t = per.setdefault(r["table"], {"cells": 0, "streamed": 0, "filled": 0, "nofill": 0, "over": 0,
                                        "fill": r.get("fill_value"), "bad": {}})
        t["cells"] += r["cells"]
        if r["status"] in ("ok", "fill_refused") and r.get("streamed") is not None:
            t["streamed"] += r["streamed"]
            t["filled"] += r["filled"]
            t["nofill"] += r["nofill"]
        t["over"] = max(t["over"], r.get("overwrites") or 0)
        if r["status"] != "ok":
            t["bad"][r["status"]] = t["bad"].get(r["status"], 0) + 1
    if not per:
        return ""
    parts = []
    for tid, t in per.items():
        s = (f"{tid} ({t['streamed']:,} of {t['cells']:,} cells streamed, {t['filled']:,} filled with "
             f"suppressedDataValue {t['fill']!r}, {t['nofill']:,} left out with no fill value, {t['over']:,} stored "
             f"non-zero overwritten")
        s += "".join(f", {n} {why.replace('_', ' ')}" for why, n in sorted(t["bad"].items()))
        parts.append(s + ")")
    msg = f"BULK fallback for {len(per)} table(s) after a JSONSTAT HTTP 500: [{', '.join(parts)}]"
    print(f"[{SOURCE}] {msg}", flush=True)
    return msg


def _with_note(res: Result, note: str) -> Result:
    if note:
        res.error = "; ".join(x for x in (res.error, note) if x)
    return res


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    ing.BULK_FALLBACKS.clear()               # this pass's count only
    before = _total_rows()

    # Catalog drives both change-detection and the work set. A transient/definitive
    # here propagates (honest: do not stamp success on a catalog outage).
    man = _load_manifest()
    tables = _fetch_catalog()
    by_id = {t["id"]: t for t in tables if t.get("id")}

    seen = man.get("tables", {})  # {table_id: updated} processed in prior runs
    on_disk = _existing_subjects()

    # COLD START: no manifest yet but data already on disk. Adopt the existing
    # subject files as the baseline so we don't re-pull the whole StatBank — seed the
    # manifest for every table whose subject parquet already exists, and only treat
    # genuinely new/missing or moved tables as work.
    cold = not seen
    if cold and on_disk:
        for tid, t in by_id.items():
            if _subj(tid) in on_disk:
                seen[tid] = str(t.get("updated", ""))

    # Work set: a table is "due" if its 'updated' moved vs the manifest, OR its
    # subject parquet is missing on disk (never ingested / new table).
    due = []
    for tid, t in by_id.items():
        upd = str(t.get("updated", ""))
        if seen.get(tid) != upd or _subj(tid) not in on_disk:
            due.append(tid)
    # Deterministic order so progress across budgeted runs is stable.
    due.sort()

    tally = Tally()
    cursors: dict[str, str] = {}

    if not due:
        # Everything current. Persist baseline + report the honest on-disk frontier.
        man["tables"] = seen
        man["catalog_token"] = _catalog_token(tables)
        _save_manifest(man)
        return _with_catalog_token(finalize(tally, before, _global_max_date(), source=SOURCE,
                                            series_cursors=cursors, empty_window_floor=10 ** 9), tables)

    # DRAIN IN CHECKPOINTED CHUNKS, bounded by wall clock rather than a table count.
    #
    # This used to fetch exactly MAX_TABLES tables and write the manifest ONCE, at the
    # very end. Two consequences, both measured 2026-08-02: (1) with 623 tables due
    # (445 behind upstream + 178 never tracked) against 40 per run, dst could not catch
    # up with a publisher that moves ~10 tables a day; (2) a run stopped by the
    # orchestrator's per-source wall-clock cap persisted NOTHING, so the next run
    # re-fetched the same prefix — raising the count alone would have made that worse.
    #
    # Each chunk now fetches, merges AND checkpoints, so partial progress always
    # survives, and the deadline (not the count) is what ends the run. MAX_TABLES stays
    # as the CHUNK size: it bounds how many tables' rows are held in memory before a
    # merge, which is a real constraint and a different one from the time budget.
    #
    # Deadline's contract requires a budgeted fetcher to skip already-fresh sub-units so
    # a bound is a budget and not a truncation. dst satisfies that via the per-table
    # manifest: `due` is recomputed from it every run, so each run starts somewhere new.
    dl = Deadline(minutes=BUDGET_MIN)
    _WIDTH.deadline = dl
    drained = 0
    capped = False

    for start in range(0, len(due), MAX_TABLES):
        if dl.spent():
            capped = True
            break
        batch = due[start:start + MAX_TABLES]

        # Accumulate per-subject so each subject parquet is merged once (read+append+dedup
        # then atomic publish), matching the ingester's per-subject file layout.
        by_subject: dict[str, list[tuple[str, dt.date, float]]] = {}
        processed_ok: dict[str, str] = {}  # table_id -> updated, only for clean fetches

        for tid in batch:
            try:
                rows, transient = _fetch_table_rows(tid)
            except Narrow as e:
                e.book(tally)   # -> partial; NOT marked processed: it stays owed, by name
                continue
            if transient:
                tally.transient_unit(tid)  # -> partial; table NOT marked processed; requeued (named)
                continue
            if not rows:
                tally.empty_unit()  # 200 parsed 0 rows (legitimately empty DST table)
                processed_ok[tid] = str(by_id[tid].get("updated", ""))
                continue
            by_subject.setdefault(_subj(tid), []).extend(rows)
            owed = tid in _WIDTH.left
            _WIDTH.book(tally, tid)
            if owed:                           # its later periods
                continue
            processed_ok[tid] = str(by_id[tid].get("updated", ""))

        # Merge each affected subject parquet via merge_and_write (atomic/dedup/never-shrink).
        for subj, rows in by_subject.items():
            path = _subj_path(subj)
            # In-memory dedup on (key,date) before merge (the ingester did this too).
            seen_kd: set = set()
            keys, dates, vals = [], [], []
            for k, d, v in rows:
                kd = (k, d)
                if kd in seen_kd:
                    continue
                seen_kd.add(kd)
                keys.append(k); dates.append(d); vals.append(v)
            tbl = pa.table({
                "series_key": pa.array(keys, pa.string()),
                "obs_date":   pa.array(dates, pa.date32()),
                "value":      pa.array(vals, pa.float64()),
            })
            if tbl.num_rows == 0:
                continue
            sbefore = blob.row_count(path)
            try:
                n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
            except DefinitiveError:
                # A never-shrink / column-drop refusal for ONE subject must not abort the
                # whole run or fake success: count it transient so status is 'partial' and
                # the affected tables are retried (their manifest entries are NOT advanced).
                tally.transient_unit(f"{subj}: merge refused")
                for tid in batch:
                    if _subj(tid) == subj:
                        processed_ok.pop(tid, None)
                continue
            tally.added_unit(max(0, n - sbefore))
            if md:
                cursors[f"DST:{subj}"] = md

        # CHECKPOINT: advance the manifest only for cleanly-fetched tables. Written per
        # chunk so a cap kill cannot throw away everything this run fetched.
        seen.update(processed_ok)
        man["tables"] = seen
        man["catalog_token"] = _catalog_token(tables)
        _save_manifest(man)
        drained += len(batch)

    remaining = max(0, len(due) - drained)
    print(f"[{SOURCE}] {drained}/{len(due)} due table(s) drained in "
          f"{dl.elapsed_min():.1f} min"
          + (f"; BUDGET SPENT with {remaining} still due — a later pass drains them "
             f"(manifest checkpointed)" if capped else "; backlog clear"), flush=True)

    total = _total_rows()
    last = _global_max_date()
    # empty_window_floor huge: a budget batch that legitimately hits only empty DST
    # tables (e.g. AKU100K) is NOT a wholesale outage — real outages surface as
    # transient at the catalog/table HTTP layer, not as "200 parsed 0 rows".
    res = finalize(tally, total, last, source=SOURCE,
                   series_cursors=cursors, empty_window_floor=10 ** 9)

    # A run that stopped on its budget with tables still due has NOT finished the work.
    # Reporting `ok` there would set last_success_utc and read as healthy while our copy
    # is knowingly behind the publisher — the same false green that let this source sit
    # 472 tables behind Statistics Denmark while reporting "no new rows". `partial` does
    # not set last_success_utc, which is exactly the honest signal, and it matches the
    # convention Deadline documents for a budgeted fetcher.
    if capped and (res.status in ("ok", "no_change") or (res.error or "").startswith(UNBOOKED_STOP)):
        res = Result(status="partial", obs=res.obs, last_obs_date=res.last_obs_date,
                     new_vintage=res.new_vintage, series_cursors=res.series_cursors,
                     merged_rows=res.merged_rows, cursor_cap_hit=res.cursor_cap_hit,
                     changed_keys=res.changed_keys, window_stop=res.window_stop,
                     build_receipt=res.build_receipt, turn_end_ts=res.turn_end_ts,
                     csv_batch=res.csv_batch, withdrawn_numbers=res.withdrawn_numbers,
                     error=f"budget spent with {remaining} of {len(due)} due table(s) "
                           f"still behind upstream; manifest checkpointed, a later pass drains them")
    return _with_catalog_token(_with_note(res, _bulk_fallback_note()), tables)
