"""Put reviewed start_date and end_date values into the LOCAL catalogue, from a plan file. No network, no D1, no R2.

WHY (F7, 2026-12-23). Nothing refreshed these two columns after a series was catalogued, so on the day of the switch
(T0) the workstation would serve old end dates. core/coverage_dates.py keeps them right after T0; this tool repairs
them once before. The D1 copy stays as it is: its sync is frozen and T0 replaces it (R1602).

THE PLAN is a TSV: series_id, old_start, old_end, new_start, new_end, result. Only `change` rows are used; an empty old
date means NULL. The new dates come from the SERVED CSVs, and core.coverage_dates.refusal and named_defects judge each
row again here, so an old or edited plan cannot write a refused date.

    python tools/repair_catalogue_dates.py --plan DIR/plan.tsv                           # DRY: counts, no write
    python tools/repair_catalogue_dates.py --plan DIR/plan.tsv --apply --expect-rows N   # N = the dry run's count
    python tools/repair_catalogue_dates.py --plan <run>/written.tsv --rollback --apply --expect-rows N   # way back

A row that no longer holds its old dates is left alone and counted: somebody wrote it after the plan was made. Each
row is one UPDATE by primary key. --apply REFUSES: when the catalogue is not the live one; while a desktop pass runs
(logs/local_heavy.lock) or another Python process holds the catalogue open; when the count is not --expect-rows.
written.tsv (the way back) is on disk before the first write; the rows are read again after the commit.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path                              # noqa: E402
from core.coverage_dates import named_defects, refusal     # noqa: E402

HEADER = "series_id\told_start\told_end\tnew_start\tnew_end\tresult"
HEAVY = os.path.join(ROOT, "logs", "local_heavy.lock")
RECEIPTS = os.path.join(ROOT, "logs", "catalogue_dates")
BATCH = 5_000


class Refused(SystemExit):
    pass


def read_plan(path: str) -> list:
    """[(series_id, (old start, old end), (new start, new end))] of the `change` rows."""
    with open(path, encoding="utf-8") as fh:
        lines = fh.read().split("\n")
    if lines[0] != HEADER or lines[-1] != "":
        raise Refused(f"REFUSING: {path} has another header, or its last line is cut")
    out = []
    for n, ln in enumerate(lines[1:-1], 2):
        c = ln.split("\t")
        if len(c) != 6:
            raise Refused(f"REFUSING: line {n} of the plan has {len(c)} columns")
        if c[5] == "change":
            out.append((c[0], (c[1] or None, c[2] or None), (c[3] or None, c[4] or None)))
    if len({s for s, _o, _n in out}) != len(out):
        raise Refused("REFUSING: the plan names a series twice")
    return out


def judge(con, plan: list, rollback: bool, today: dt.date) -> tuple:
    """(rows to write, {reason: count of the rows left alone})."""
    todo, left, named = [], {}, named_defects()
    for sid, old, new in plan:
        row = con.execute("SELECT start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
        if rollback:
            old, new = new, old
        if row is None:
            why = "no catalogue row"
        elif tuple(row) == new:
            why = "already done"
        elif tuple(row) != old:
            why = "another value than the plan's old one"
        elif rollback:
            why = None
        elif sid in named:
            why = "named as a known wrong date"
        else:
            why = refusal(new, old, today) if all(new) else "a new date is empty"
        if why is None:
            todo.append((sid, old, new))
        else:
            left[why] = left.get(why, 0) + 1
    return todo, left


def refuse_to_write(db: str) -> None:
    live = catalog_path.under(catalog_path.LIVE_STORE_ROOT)
    if os.path.normcase(os.path.realpath(db)) != os.path.normcase(os.path.realpath(live)):
        raise Refused(f"REFUSING --apply: the catalogue is {db}, not {live}")
    if os.path.exists(HEAVY):
        raise Refused(f"REFUSING --apply: a desktop pass runs ({HEAVY})")
    from tools.catalog_statcan_tables import db_holders                  # noqa: PLC0415
    holders = db_holders(db)
    if holders:
        raise Refused(f"REFUSING --apply: other processes hold the catalogue open: {holders}")


def apply(con, todo: list, out: str) -> int:
    os.makedirs(out)                                                     # one run, one folder
    with open(os.path.join(out, "written.tsv"), "x", encoding="utf-8", newline="\n") as fh:
        fh.write(HEADER + "\n")
        fh.writelines("\t".join([s, *(d or "" for d in (*old, *new)), "change"]) + "\n" for s, old, new in todo)
        fh.flush()
        os.fsync(fh.fileno())
    con.isolation_level = None
    for i in range(0, len(todo), BATCH):
        con.execute("BEGIN IMMEDIATE")
        try:
            for sid, old, new in todo[i:i + BATCH]:
                n = con.execute("UPDATE series SET start_date=?, end_date=? WHERE series_id=? AND start_date IS ? "
                                "AND end_date IS ?", (*new, sid, *old)).rowcount
                if n != 1:
                    raise Refused(f"STOPPED: {sid} changed during the run; this batch is rolled back, {i:,} rows stay")
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
    return sum(tuple(con.execute("SELECT start_date, end_date FROM series WHERE series_id=?", (s,)).fetchone()) != new
               for s, _o, new in todo)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("--plan", required=True)
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--expect-rows", type=int)
    a = ap.parse_args(argv)
    plan = read_plan(a.plan)
    db = catalog_path.catalog_path()
    if a.apply:
        refuse_to_write(db)
    con = catalog_path.connect_path(db, write=a.apply, timeout=180)
    try:
        todo, left = judge(con, plan, a.rollback, dt.datetime.now(dt.timezone.utc).date())
        print(f"{db}: {len(plan):,} planned, {len(todo):,} to write; left alone: {left or 'none'}")
        if not a.apply:
            print(f"DRY: nothing written (--apply --expect-rows {len(todo)} to write)")
            return 0
        if a.expect_rows != len(todo):
            raise Refused(f"REFUSING --apply: {len(todo):,} rows to write, --expect-rows says {a.expect_rows}")
        if not todo:
            return 0
        out = os.path.join(RECEIPTS, dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"_{os.getpid()}")
        wrong = apply(con, todo, out)
        print(f"{'FAILED' if wrong else 'OK'}: {len(todo):,} rows written, {wrong:,} read back wrong; {out}")
        return 1 if wrong else 0
    finally:
        con.close()


if __name__ == "__main__":
    if "--apply" in sys.argv[1:]:
        with catalog_path.write_session():
            sys.exit(main())
    sys.exit(main())
