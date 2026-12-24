"""The catalogue's start_date and end_date follow the CSV that a pass publishes.

WHY (2026-12-23, review of PR 384, F7). Nothing refreshed those two dates after a series was catalogued, except the
tools for sec_edgar and for the PxWeb table sources. The CSV had the new observations while /v1/series metadata, the
catalogue list and the MCP server gave the old end: 30 of 30 sampled ids that were re-derived in December.
core/sync_catalog_d1.py does not repair it: it copies the row that the local catalogue holds.

HOW. updater/derive.py gives every CSV body that it has just PUT (or proved current) to note(). The dates come from
that body, so they are the dates of the file a user downloads, and no store file is read again. Only a row with a
value counts: an empty future period is not data. derive books the dates in the state table coverage_owed every
BOOK_EVERY CSVs and before it returns, so before any retry row of those CSVs is cleared: a killed pass keeps them.
After each unit, and after the leftover drain, updater/orchestrate.py calls flush(), which writes what is owed to the
catalogue and clears it. A write that fails leaves the rows owed, and the next flush pays them. A booking that fails
leaves the dates in memory, so the end of the pass (of_a_pass) books what is left with a new connection to the same
state. When that fails too the pass ends as failed and names the ids: nothing else would write these dates.

AFTER T0 ONLY. Before the switch the catalogue that a pass opens is a copy that is thrown away (CI), or a file whose
rows reach no user (D1 is the served catalogue and its sync is frozen, R542). So note() keeps nothing before T0 and a
pass costs what it did. The rows that are already old are corrected once, at the catalogue rebuild of the switch.

REFUSED: the catalogue keeps its old dates, and the id stays in the state table coverage_refused with the reason until
a later CSV of it is accepted. updater/health.py and the mail show the count for each source:
  * a new end more than FAR_DAYS after today when the stored end is not that far, a start before 1500 when the stored
    start is not (after tools/refresh_flowgrain_dates.py, ledger R722), an end after LAST_DATE that is not stored yet;
  * a date that is not YYYY-MM-DD; a CSV with no obs_date column, with no dated value, or that cannot be read;
  * a CSV with the publisher's time axis inside its series keys (TIME_IN_KEY). Time cannot be part of a key, so its
    obs_date was read from another axis (R724: year of birth, year of reception). Judged by key shape, for the whole
    source. stat_estonia, stat_latvia, stat_slovenia and bfs have no shape here yet;
  * an id named in tools/flowgrain_known_store_defects.txt: a wrong date with a clean key, which no shape shows (the
    X0 period codes of cbs_nl). A name is refused also when the dates agree, so the mail keeps saying that it is open.
Left alone: the sources of core.sync_state_d1.DATA_THROUGH_FROM_D1 (sec_edgar); their own refresher writes the dates.

WHO KEEPS THEM. A caller of derive.derive_and_put says after T0 where the dates go: bind(a state store), as a pass and
tools/make_servable.py do, or bind(NOT_KEPT) when it does not want them. With neither, or with a store that is closed,
keeping() raises before the first PUT, and book() answers False (it answered True and the dates were lost).

NOT COVERED: a CSV that a tool or a lane PUTs itself, without derive_and_put (tools/derive_csv_bulk.py,
core/derive_csv.py's own main, tools/derive_*_tables.py, the statcan lanes), and the last CSVs (fewer than BOOK_EVERY)
before a kill inside one derive call.

    python core/coverage_dates.py --dry-run      # what is owed and what is refused
    python core/coverage_dates.py --apply        # pay it now (after T0; the lock is taken here)
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import functools
import gzip
import io
import os
import re
import sqlite3
import sys
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path, cutover  # noqa: E402

NAMED_FILE = os.path.join(ROOT, "tools", "flowgrain_known_store_defects.txt")
FAR_DAYS = 400
LAST_DATE = "2200-01-01"
BOOK_EVERY = 25
# source -> what its publisher's time axis looks like inside a series key. Only names that the ledger or
# tools/prune_bad_grain_rows.py has already proven to be the time axis (R331, R722, R724).
TIME_IN_KEY = {"scb": r"(^|:)Tid=", "ssb": r"(^|:)Tid=", "dst": r"(^|:)Tid=", "hagstofa": r"(^|:)Ár=",
               "statfin": r"(^|:)timeperiod_", "cso": r"(^|:)TLIST\(", "ons_uk": r"(^|:)calendar-years="}
NO_COLUMN, NO_VALUE, UNREADABLE = "no obs_date column", "no dated value", "the CSV could not be read"
KEY_SHAPE, NOT_ISO = "the time axis is inside the series keys", "a date is not YYYY-MM-DD"
FAR, EARLY = f"the new end is more than {FAR_DAYS} days after today", "the new start is before 1500"
NAMED = "named in tools/flowgrain_known_store_defects.txt"
TOO_LATE = f"the new end is after {LAST_DATE}"
_EMPTY = ["", "nan", "NaN", "null"]
# The value column of a CSV: the first of these that it has; else the column that the id names last
# (treasury:debt_to_penny:<column> serves the whole table, and debt_held_public_amt is empty before 1997).
MEASURES = ("value", "cell_value", "avg_interest_rate_amt")
_ISO = re.compile(r"\d{4}-\d{2}-\d{2}")
_lock = threading.Lock()
_noted: dict = {}                     # series_id -> (start, end, why not or None), not yet in the state
_store = None                         # the state store of the running pass (bind), or NOT_KEPT
NOT_KEPT = object()                   # bind(NOT_KEPT): this caller says on purpose that no date is kept


def active() -> bool:
    return cutover.is_cut_over()


def _unbound() -> "str | None":
    """Why no date can be booked now, or None."""
    if _store is None:
        return "no state store is bound (coverage_dates.bind)"
    try:
        _ = getattr(getattr(_store, "db", None), "total_changes", None)  # no SQL: it raises on a closed connection
    except sqlite3.ProgrammingError as e:
        return f"the state store that is bound cannot be used ({e})"
    return None


def keeping() -> bool:
    """Must a derive keep the dates of what it PUTs? Asked before the first PUT: it raises when they would be lost."""
    if not active() or _store is NOT_KEPT:
        return False
    why = _unbound()
    if why:
        raise RuntimeError(f"the dates of the CSVs would be lost: {why}. Bind the state store of this run, or "
                           f"coverage_dates.NOT_KEPT if they are not wanted. Nothing was PUT.")
    return True


def bind(store) -> None:
    """The state store in which derive books the dates of this pass; NOT_KEPT; or None when the store is closed."""
    global _store
    _store = store


def header(body: bytes) -> list:
    """The column names of a CSV, gzipped or not."""
    raw = io.BytesIO(body)
    with io.TextIOWrapper(gzip.GzipFile(fileobj=raw) if body[:2] == b"\x1f\x8b" else raw, encoding="utf-8",
                          newline="") as fh:
        return next(csv.reader(fh))


def value_column(head: list, series_id: str = "") -> "str | None":
    """The column that holds the values: one of MEASURES, else the one that the id names last. None: no such column."""
    return next((c for c in (*MEASURES, series_id.rsplit(":", 1)[-1]) if c in head and c != "obs_date"), None)


def span(body: bytes, time_in_key: "str | None" = None, series_id: str = "") -> tuple:
    """(first obs_date, last obs_date, None) over the rows that have a value, of a CSV gzipped or not; or
    (None, None, reason). A CSV with no value column (MEASURES, or the last part of the id) counts every dated row."""
    import pyarrow as pa                                                 # noqa: PLC0415
    import pyarrow.compute as pc                                         # noqa: PLC0415
    import pyarrow.csv as pacsv                                          # noqa: PLC0415
    gz = body[:2] == b"\x1f\x8b"
    head = header(body)
    if "obs_date" not in head:
        return None, None, NO_COLUMN
    key = next((c for c in ("series_key", "series_id") if c in head), None) if time_in_key else None
    measure = value_column(head, series_id)
    cols = ["obs_date"] + [c for c in (measure, key) if c in head]
    reader = pacsv.open_csv(
        pa.input_stream(io.BytesIO(body), compression="gzip" if gz else None),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(include_columns=cols, strings_can_be_null=True, null_values=_EMPTY,
                                             column_types={c: pa.string() for c in cols}))
    lo = hi = None
    for batch in reader:                                                 # in blocks: a flow CSV can be very large
        if key and pc.any(pc.match_substring_regex(batch.column(cols.index(key)), time_in_key)).as_py():
            return None, None, KEY_SHAPE
        dates = batch.column(0)
        if measure:
            dates = dates.filter(pc.is_valid(batch.column(cols.index(measure))))
        m = pc.min_max(dates).as_py()
        if m["min"] is not None:
            lo = m["min"] if lo is None or m["min"] < lo else lo
            hi = m["max"] if hi is None or m["max"] > hi else hi
    return (None, None, NO_VALUE) if lo is None else (lo[:10], hi[:10], None)


def _is_fence(e) -> bool:
    return type(e).__name__ == "UnitTimeout"             # the orchestrator's hard limit: always passed on


def note(series_id: str, body: bytes) -> None:
    """Remember the dates of a CSV that is now served. Never raises: a date must not fail a good publish."""
    if _store is NOT_KEPT:
        return
    sid = str(series_id)
    try:
        s = span(body, TIME_IN_KEY.get(sid.split(":", 1)[0]), sid)
    except Exception as e:                                               # noqa: BLE001
        if _is_fence(e):
            raise
        print(f"[coverage] {sid}: {UNREADABLE} ({type(e).__name__}: {str(e)[:80]})", flush=True)
        s = (None, None, UNREADABLE)
    with _lock:
        _noted[sid] = s


def forget(series_ids) -> None:
    """These ids have no published number now (state table csv_no_numbers): dates noted before must not be booked."""
    with _lock:
        for sid in series_ids:
            _noted.pop(str(sid), None)


def book(at_least: int = 1) -> bool:
    """Move what was noted to the state, in one transaction, when `at_least` CSVs wait. Call it from the thread that
    owns the store. False when it failed or no store is bound: then the dates stay in memory for the next call."""
    with _lock:
        got = dict(_noted) if len(_noted) >= at_least else {}
    if not got:
        return True
    if _store is NOT_KEPT:
        with _lock:
            _noted.clear()
        return True
    if _store is None:
        print(f"[coverage] the dates of {len(got):,} series are NOT booked: {_unbound()}; kept in memory only",
              flush=True)
        return False
    try:
        _store.book_coverage({s: v[:2] for s, v in got.items() if v[2] is None},
                             {s: v[2] for s, v in got.items() if v[2] is not None})
    except Exception as e:                                               # noqa: BLE001
        if _is_fence(e):
            raise
        print(f"[coverage] the dates of {len(got):,} series could not be booked in the state ({type(e).__name__}: "
              f"{str(e)[:120]}); kept in memory for the next try", flush=True)
        return False
    with _lock:
        for s, v in got.items():
            if _noted.get(s) == v:
                del _noted[s]
    return True


def named_defects() -> dict:
    """{series_id: reason} of the shared list. A missing file raises: the dates then stay owed, never written unguarded.
    tools/refresh_flowgrain_dates.py and the cataloguers read the same file."""
    with open(NAMED_FILE, encoding="utf-8") as fh:
        rows = [ln.rstrip("\r\n").partition("\t") for ln in fh if ln.strip() and not ln.startswith("#")]
    return {sid.strip(): why.strip() for sid, _tab, why in rows}


def refusal(new: tuple, old: tuple, today: dt.date) -> "str | None":
    """Why (start, end) must not be written over `old`, else None."""
    far = (today + dt.timedelta(days=FAR_DAYS)).isoformat()
    if not all(_ISO.fullmatch(str(d)) for d in new):
        return NOT_ISO
    if new[1] > LAST_DATE and new[1] != old[1]:
        return TOO_LATE
    if new[1] > far and not (old[1] or "") > far:
        return FAR
    if new[0] < "1500-01-01" and not (old[0] or "9999") < "1500-01-01":
        return EARLY
    return None


def write(spans: dict, db_path: str, today: "dt.date | None" = None) -> dict:
    """Write {series_id: (start, end)} to the catalogue rows, in one transaction. Raises when it cannot."""
    from core.sync_state_d1 import DATA_THROUGH_FROM_D1                  # noqa: PLC0415
    today = today or dt.datetime.now(dt.timezone.utc).date()
    out = {"written": 0, "same": 0, "no_row": 0, "end_moved_back": 0, "refused": []}
    todo, named = [], named_defects()
    with catalog_path.write_session():
        con = catalog_path.connect_path(db_path, write=True, timeout=60.0)
        try:
            for sid, new in sorted(spans.items()):
                if sid.split(":", 1)[0] in DATA_THROUGH_FROM_D1:
                    continue
                row = con.execute("SELECT start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
                if row is None:
                    out["no_row"] += 1
                elif sid in named:
                    out["refused"].append((sid, tuple(row), tuple(new), NAMED))
                elif tuple(row) == tuple(new):
                    out["same"] += 1
                else:
                    why = refusal(new, tuple(row), today)
                    if why:
                        out["refused"].append((sid, tuple(row), tuple(new), why))
                    else:
                        todo.append((new[0], new[1], sid))
                        out["end_moved_back"] += bool(row[1] and new[1] < row[1])
            con.executemany("UPDATE series SET start_date=?, end_date=? WHERE series_id=?", todo)
            con.commit()
            out["written"] = len(todo)
        finally:
            con.close()
    return out


def flush(store, db_path, what: str = "") -> None:
    """Write what the state owes to the catalogue; `db_path` is a path, or a function that gives it. Never raises,
    except for the orchestrator's fence."""
    if not active():
        with _lock:
            _noted.clear()
        return
    bind(store)
    book()
    n = 0
    try:
        owed = store.coverage_owed()
        n = len(owed)
        if not owed:
            return
        r = write(owed, db_path() if callable(db_path) else db_path)
        store.settle_coverage(owed, {sid: why for sid, _old, _new, why in r["refused"]})
    except Exception as e:                                               # noqa: BLE001
        print(f"[coverage] {what}: the dates of {n:,} series were NOT written ({type(e).__name__}: {str(e)[:120]}); "
              f"they stay owed (state table coverage_owed)", flush=True)
        if _is_fence(e):
            raise
        return
    print(f"[coverage] {what}: {r['written']:,} catalogue date(s) refreshed ({r['end_moved_back']:,} with an EARLIER "
          f"end), {r['same']:,} already right, {r['no_row']:,} with no catalogue row, {len(r['refused']):,} refused",
          flush=True)
    for sid, old, new, why in r["refused"][:20]:
        print(f"[coverage]   REFUSED {sid}: {old} -> {new}: {why}", flush=True)


def _end_of_pass() -> list:
    """Book what is still in memory, and let the store go: it is closed after the pass, and a later caller in this
    process must not meet it. Returns the ids whose dates are lost; they are printed."""
    global _store
    store, _store = _store, None
    with _lock:
        left = dict(_noted) if active() and store is not None else {}
        _noted.clear()
    if not left:
        return []
    why = ""
    try:
        again = type(store)(store.path)                                  # the old connection can be closed or broken
        try:
            again.book_coverage({s: v[:2] for s, v in left.items() if v[2] is None},
                                {s: v[2] for s, v in left.items() if v[2] is not None})
        finally:
            again.close()
    except Exception as e:                                               # noqa: BLE001 - said below, never quiet
        why = f"{type(e).__name__}: {str(e)[:120]}"
    if not why:
        print(f"[coverage] end of the pass: the dates of {len(left):,} series are booked with a new connection; the "
              f"next pass writes them to the catalogue", flush=True)
        return []
    print(f"[coverage] LOST at the end of the pass: the dates of {len(left):,} series are not in the state ({why}). Their "
          f"CSVs are published, and the catalogue keeps the old dates. Run tools/repair_catalogue_dates.py. The ids:",
          flush=True)
    for sid in sorted(left):
        print(f"[coverage]   LOST {sid}", flush=True)
    return sorted(left)


def of_a_pass(run):
    """For updater/orchestrate.py run_once, which binds its store. Lost dates make a pass that ended well fail; an
    exception of the pass itself is never replaced."""
    @functools.wraps(run)
    def whole(*a, **k):
        try:
            result = run(*a, **k)
        except BaseException:
            _end_of_pass()
            raise
        lost = _end_of_pass()
        if lost:
            raise SystemExit(f"[coverage] RUN FAILURE: the catalogue dates of {len(lost):,} series are lost, see LOST above")
        return result
    return whole


def refused_text(reasons: dict) -> str:
    """One source's {reason: count} as text for health and the mail."""
    return (f"{sum(reasons.values()):,} series keep their old dates in the catalogue: "
            + ", ".join(f"{n:,} {why}" for why, n in sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    from updater.state import StateStore                                 # noqa: PLC0415
    st = StateStore()
    try:
        owed = st.coverage_owed()
        print(f"{len(owed):,} series have dates that are owed to the catalogue")
        for source, reasons in sorted(st.coverage_refused_counts().items()):
            print(f"  {source}: {refused_text(reasons)}")
        if a.dry_run or not owed:
            return 0
        if not active():
            print("REFUSED: before T0 no user reads this catalogue; nothing written")
            return 2
        flush(st, catalog_path.catalog_path(), "owed")
        return 1 if st.coverage_owed() else 0
    finally:
        st.close()


if __name__ == "__main__":
    if "--apply" in sys.argv[1:]:
        with catalog_path.write_session():
            sys.exit(main())
    sys.exit(main())
