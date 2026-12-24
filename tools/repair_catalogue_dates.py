"""Put reviewed start_date and end_date values into the LOCAL catalogue, from a plan file. No network, no D1, no R2.

WHY (F7, 2026-12-23). Nothing refreshed these two columns after a series was catalogued, so on the day of the switch
(T0) the workstation would serve old end dates. core/coverage_dates.py keeps them right after T0; this tool repairs
them once before. The D1 copy stays as it is: its sync is frozen and T0 replaces it (R1602).

THE PLAN is a TSV: series_id, old_start, old_end, new_start, new_end, result. Only `change` rows are used; an empty old
date means NULL. The rows that a list left out are counted, here and in left_out.json of the receipt. The new
dates come from the SERVED CSVs, and core.coverage_dates.refusal and named_defects judge each row again here, so an old
or edited plan cannot write a refused date.

    python tools/repair_catalogue_dates.py --plan DIR/plan.tsv      # DRY: counts and the plan's sha256, no write
    python tools/repair_catalogue_dates.py --plan DIR/plan.tsv --plan-sha256 S --apply --expect-rows N
    python tools/repair_catalogue_dates.py --plan <run>/written.tsv --rollback ...       # the way back, the same options

S is the sha256 of the plan that was REVIEWED, N the count of the dry run. The dry run also gives, for each source, how
many ends move forward, move BACK or were empty, and how many starts change. An end that moves back can be right (the
served CSV is old) or the sign of a bad read: look before --apply. --source S1 takes only the rows of one source, with
the same plan and hash: a small one first. Each such run, and each stop, needs a new dry run for the next N.

A row that no longer holds its old dates is left alone and counted: somebody wrote it after the plan was made. Each
row is one UPDATE by primary key. --apply REFUSES: when the catalogue is not the live one; while a desktop pass runs
(logs/local_heavy.lock of the live folder) or another Python process holds the catalogue open; when the sha256 or the
count is not the given one. The lock is asked before each batch, the processes again each minute; then the run stops, the
written batches stay, and a new dry run gives the rest. written.tsv (the way back) and a copy of the plan are on disk
before the first write; the rows are read again after the commit.

ORDER AT S11: final series/ copy, sweep and this repair, then the last read-d1, classify, apply of
tools/selfhost/reconcile_catalogue.py, then the origin snapshot (S12b). read-d1 stores the sha256 of the catalogue, and
classify and apply refuse another one, so never repair between read-d1 and apply. The apply keeps the repaired dates
(class DEFAULT, local wins). A second repair after the apply is not needed: the only rows it inserts are those of the
sources in reconcile/c3_writers.tsv (sec_edgar), which the sweep leaves out.

BEFORE EACH --apply: `plan` had 0 NOT READ, a person read each file that the plan calls unreadable, and `fresh` of the
sweep says FRESH immediately before.
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import hashlib
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path                              # noqa: E402
from core.coverage_dates import named_defects, refusal     # noqa: E402

LEFT_OUT = "left out by the list"          # the result of a row that `plan --leave-out` of the sweep took out
HEADER = "series_id\told_start\told_end\tnew_start\tnew_end\tresult"
RECEIPTS = os.path.join(ROOT, "logs", "catalogue_dates")
BATCH = 5_000
HOLDERS_EVERY_S = 60


class Refused(SystemExit):
    pass


def pass_runs() -> bool:
    """The lock of the LIVE folder, whatever checkout runs this."""
    return os.path.exists(os.path.join(catalog_path.LIVE_STORE_ROOT, "logs", "local_heavy.lock"))


def read_plan(path: str, body: "bytes | None" = None) -> list:
    """[(series_id, (old start, old end), (new start, new end))] of the `change` rows."""
    if body is None:
        with open(path, "rb") as fh:
            body = fh.read()
    lines = body.decode("utf-8").split("\n")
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


def left_out(body: bytes, sources=None) -> dict:
    """{source: count} of the rows that the sweep left out because a list names them."""
    ids = [ln.split(":", 1)[0] for ln in body.decode("utf-8").split("\n") if ln.endswith("\t" + LEFT_OUT)]
    return dict(sorted(collections.Counter(s for s in ids if not sources or s in sources).items()))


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


def move(old: tuple, new: tuple) -> list:
    """How the dates of one row move."""
    (lo0, hi0), (lo, hi), out = old, new, []
    if hi != hi0:
        out.append("end was empty" if not hi0 else "end is emptied" if not hi else "end later" if hi > hi0 else "end BACK")
    if lo != lo0:
        out.append("start was empty" if not lo0 else "start is emptied" if not lo else "start later" if lo > lo0
                   else "start earlier")
    return out


def moves(todo: list) -> dict:
    """{source: {how a date moves: count}} of the rows to write."""
    out = collections.defaultdict(collections.Counter)
    for sid, old, new in todo:
        out[sid.split(":", 1)[0]].update(["rows", *move(old, new)])
    return {s: dict(c) for s, c in sorted(out.items())}


def quiet(db: str, holders: bool = True) -> None:
    if pass_runs():
        raise Refused("REFUSING: a desktop pass runs (logs/local_heavy.lock of the live folder)")
    if holders:
        from tools.catalog_statcan_tables import db_holders              # noqa: PLC0415
        found = db_holders(db)
        if found:
            raise Refused(f"REFUSING: other processes hold the catalogue open: {found}")


def refuse_to_write(db: str) -> None:
    live = catalog_path.under(catalog_path.LIVE_STORE_ROOT)
    if os.path.normcase(os.path.realpath(db)) != os.path.normcase(os.path.realpath(live)):
        raise Refused(f"REFUSING --apply: the catalogue is {db}, not {live}")
    quiet(db)


def apply(con, todo: list, out: str, db: str, body: bytes, sources=None) -> int:
    os.makedirs(out)                                                     # one run, one folder
    with open(os.path.join(out, "plan.tsv"), "xb") as fh:
        fh.write(body)
    with open(os.path.join(out, "moves.json"), "x", encoding="utf-8") as fh:
        json.dump(moves(todo), fh, indent=1)
    by = left_out(body, sources)
    with open(os.path.join(out, "left_out.json"), "x", encoding="utf-8") as fh:
        json.dump({"count": sum(by.values()), "sources": by}, fh, indent=1)
    with open(os.path.join(out, "written.tsv"), "x", encoding="utf-8", newline="\n") as fh:
        fh.write(HEADER + "\n")
        fh.writelines("\t".join([s, *(d or "" for d in (*old, *new)), "change"]) + "\n" for s, old, new in todo)
        fh.flush()
        os.fsync(fh.fileno())
    con.isolation_level = None
    asked = time.monotonic()
    for i in range(0, len(todo), BATCH):
        again = time.monotonic() - asked >= HOLDERS_EVERY_S
        try:
            quiet(db, holders=again)
        except Refused as e:
            raise Refused(f"STOPPED after {i:,} of {len(todo):,} rows, which stay: {e}. {out}") from None
        if again:
            asked = time.monotonic()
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
    ap.add_argument("--plan-sha256")
    ap.add_argument("--source", action="append", help="only the rows of this source (repeat it for more)")
    a = ap.parse_args(argv)
    with open(a.plan, "rb") as fh:
        body = fh.read()
    sha = hashlib.sha256(body).hexdigest()
    print(f"plan {a.plan} sha256 {sha}")
    if a.apply and a.plan_sha256 != sha:
        raise Refused(f"REFUSING --apply: --plan-sha256 is {a.plan_sha256}, not that of the plan")
    plan = [r for r in read_plan(a.plan, body) if not a.source or r[0].split(":", 1)[0] in a.source]
    db = catalog_path.catalog_path()
    if a.apply:
        refuse_to_write(db)
    con = catalog_path.connect_path(db, write=a.apply, timeout=180)
    try:
        todo, left = judge(con, plan, a.rollback, dt.datetime.now(dt.timezone.utc).date())
        print(f"{db}: {len(plan):,} planned, {len(todo):,} to write; left alone: {left or 'none'}")
        by = left_out(body, a.source)
        print(f"{LEFT_OUT}: {sum(by.values()):,} series {by}")
        for source, c in moves(todo).items():
            print(f"  {source}: {c}")
        if not a.apply:
            print(f"DRY: nothing written (--apply --expect-rows {len(todo)} --plan-sha256 {sha} to write)")
            return 0
        if a.expect_rows != len(todo):
            raise Refused(f"REFUSING --apply: {len(todo):,} rows to write, --expect-rows says {a.expect_rows}")
        if not todo:
            return 0
        out = os.path.join(RECEIPTS, dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + f"_{os.getpid()}")
        wrong = apply(con, todo, out, db, body, a.source)
        print(f"{'FAILED' if wrong else 'OK'}: {len(todo):,} rows written, {wrong:,} read back wrong; {out}")
        return 1 if wrong else 0
    finally:
        con.close()


if __name__ == "__main__":
    if "--apply" in sys.argv[1:]:
        with catalog_path.write_session():
            sys.exit(main())
    sys.exit(main())
