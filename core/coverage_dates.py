"""The catalogue's start_date and end_date follow the CSV that a pass publishes.

WHY (2026-12-23, review of PR 384, F7). Nothing refreshed those two dates after a series was catalogued, except the
tools for sec_edgar and for the PxWeb table sources. The CSV had the new observations while /v1/series metadata, the
catalogue list and the MCP server gave the old end: 30 of 30 sampled ids that were re-derived in December.
core/sync_catalog_d1.py does not repair it: it copies the row that the local catalogue holds.

HOW. updater/derive.py gives every CSV body that it has just PUT (or proved current) to note(). The dates come from
that body, so they are the dates of the file a user downloads, and no store file is read again. After each unit, and
after the leftover drain, updater/orchestrate.py calls flush(), which writes the changed dates to the catalogue row.

AFTER T0 ONLY. Before the switch the catalogue that a pass opens is a copy that is thrown away (CI), or a file whose
rows reach no user (D1 is the served catalogue and its sync is frozen, R542). So note() keeps nothing before T0 and a
pass costs what it did. The rows that are already old are corrected once, at the catalogue rebuild of the switch.

NOT WRITTEN, and said in the log:
  * a new end more than FAR_DAYS after today when the stored end is not that far, or a start before 1500 when the
    stored start is not (after the rule of tools/refresh_flowgrain_dates.py, ledger R722: "equal to the store" is no
    repair when the store row is wrong);
  * a date that is not YYYY-MM-DD, and an id with no catalogue row;
  * the tables of tools/flowgrain_known_store_defects.txt, whose store rows carry a wrong time axis (R722, R724);
  * the sources of core.sync_state_d1.DATA_THROUGH_FROM_D1 (sec_edgar), whose own refresher writes these columns.
A write that fails goes to the state table coverage_owed and is tried again by the next flush, so one locked file
does not freeze a date.

NOT COVERED: a CSV written outside a pass (tools/derive_csv_bulk.py, core/derive_csv.py's own main,
tools/make_servable.py, the lanes), and a pass killed between the PUT and the flush, until that id is derived again.

    python core/coverage_dates.py --dry-run      # what is owed
    python core/coverage_dates.py --apply        # pay it now (after T0; the lock is taken here)
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import os
import re
import sys
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path, cutover  # noqa: E402

FAR_DAYS = 400
KNOWN_DEFECTS = os.path.join(ROOT, "tools", "flowgrain_known_store_defects.txt")
_ISO = re.compile(r"\d{4}-\d{2}-\d{2}")
_lock = threading.Lock()
_noted: dict = {}                     # series_id -> (start, end) of the CSV published last in this process


def active() -> bool:
    return cutover.is_cut_over()


def span(body: bytes):
    """(first, last) obs_date of a series CSV, gzipped or not; None when it has no such column or no row."""
    import pyarrow as pa                                                 # noqa: PLC0415
    import pyarrow.compute as pc                                         # noqa: PLC0415
    import pyarrow.csv as pacsv                                          # noqa: PLC0415
    src = pa.input_stream(io.BytesIO(body), compression="gzip" if body[:2] == b"\x1f\x8b" else None)
    lo = hi = None
    try:
        reader = pacsv.open_csv(src, parse_options=pacsv.ParseOptions(newlines_in_values=True),
                                convert_options=pacsv.ConvertOptions(include_columns=["obs_date"],
                                                                     strings_can_be_null=True, null_values=[""],
                                                                     column_types={"obs_date": pa.string()}))
    except (KeyError, pa.ArrowKeyError):
        return None
    for batch in reader:                                                 # in blocks: a flow CSV can be very large
        m = pc.min_max(batch.column(0)).as_py()
        if m["min"] is not None:
            lo = m["min"] if lo is None or m["min"] < lo else lo
            hi = m["max"] if hi is None or m["max"] > hi else hi
    return None if lo is None else (lo[:10], hi[:10])


def note(series_id: str, body: bytes) -> None:
    """Remember the dates of a CSV that is now served. Never raises: a date must not fail a good publish."""
    try:
        s = span(body)
    except Exception as e:                                               # noqa: BLE001 - but the fence must pass
        if type(e).__name__ == "UnitTimeout":
            raise
        print(f"[coverage] {series_id}: the dates of its CSV could not be read ({type(e).__name__}: {str(e)[:80]})",
              flush=True)
        return
    if s is not None:
        with _lock:
            _noted[str(series_id)] = s


def refusal(new: tuple, old: tuple, today: dt.date) -> "str | None":
    """Why (start, end) must not be written over `old`, else None."""
    far = (today + dt.timedelta(days=FAR_DAYS)).isoformat()
    if not all(_ISO.fullmatch(str(d)) for d in new):
        return "a date is not YYYY-MM-DD"
    if new[1] > far and not (old[1] or "") > far:
        return f"the new end is more than {FAR_DAYS} days after today"
    if new[0] < "1500-01-01" and not (old[0] or "9999") < "1500-01-01":
        return "the new start is before 1500"
    return None


def known_defects() -> set:
    with open(KNOWN_DEFECTS, encoding="utf-8") as fh:
        return {ln.split("\t", 1)[0].strip() for ln in fh if ln.strip() and not ln.startswith("#")}


def write(spans: dict, db_path: str, today: "dt.date | None" = None) -> dict:
    """Write {series_id: (start, end)} to the catalogue rows, in one transaction. Raises when it cannot."""
    from core.sync_state_d1 import DATA_THROUGH_FROM_D1                  # noqa: PLC0415
    today = today or dt.datetime.now(dt.timezone.utc).date()
    out = {"written": 0, "same": 0, "no_row": 0, "refused": []}
    todo, wrong = [], known_defects()
    with catalog_path.write_session():
        con = catalog_path.connect_path(db_path, write=True, timeout=60.0)
        try:
            for sid, new in sorted(spans.items()):
                if sid in wrong or sid.split(":", 1)[0] in DATA_THROUGH_FROM_D1:
                    continue
                row = con.execute("SELECT start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
                if row is None:
                    out["no_row"] += 1
                elif tuple(row) == tuple(new):
                    out["same"] += 1
                else:
                    why = refusal(new, tuple(row), today)
                    if why:
                        out["refused"].append((sid, tuple(row), tuple(new), why))
                    else:
                        todo.append((new[0], new[1], sid))
            con.executemany("UPDATE series SET start_date=?, end_date=? WHERE series_id=?", todo)
            con.commit()
            out["written"] = len(todo)
        finally:
            con.close()
    return out


def flush(store, db_path, what: str = "") -> None:
    """Write what was noted, and what an earlier flush owes; `db_path` is a path, or a function that gives it.
    Never raises, except for the orchestrator's fence."""
    with _lock:
        spans = dict(_noted)
        _noted.clear()
    if not active():
        return
    try:
        owed = store.coverage_owed()
        spans = {**owed, **spans}                                        # the newest CSV wins
        if not spans:
            return
        r = write(spans, db_path() if callable(db_path) else db_path)
        store.clear_coverage_owed(owed)
    except Exception as e:                                               # noqa: BLE001
        try:
            store.note_coverage_owed(spans)
            kept = "they stay owed (state table coverage_owed)"
        except Exception as e2:                                          # noqa: BLE001
            kept = f"and they could NOT be booked ({type(e2).__name__}): these dates stay old until the next derive"
        print(f"[coverage] {what}: the dates of {len(spans):,} series were NOT written ({type(e).__name__}: "
              f"{str(e)[:120]}); {kept}", flush=True)
        if type(e).__name__ == "UnitTimeout":
            raise
        return
    print(f"[coverage] {what}: {r['written']:,} catalogue date(s) refreshed, {r['same']:,} already right, "
          f"{r['no_row']:,} with no catalogue row, {len(r['refused']):,} refused", flush=True)
    for sid, old, new, why in r["refused"][:20]:
        print(f"[coverage]   REFUSED {sid}: {old} -> {new}: {why}", flush=True)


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
