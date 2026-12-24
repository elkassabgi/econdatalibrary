"""tools/repair_catalogue_dates.py: writes exactly the planned dates to the local catalogue, and can put them back."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path as cp  # noqa: E402
from tools import catalog_statcan_tables as cst  # noqa: E402
from tools import repair_catalogue_dates as rd  # noqa: E402

A, B, C, D = "zz:a", "zz:b", "zz:c", "zz:d"
NEW = ("2000-01-01", "2026-06-30")
PLAN = [(A, "2000-01-01", "2024-12-31", *NEW, "change"), (B, "", "", *NEW, "change"),
        (C, "2000-01-01", "2024-12-31", *NEW, "change"), (D, "2000-01-01", "2024-12-31", *NEW, "already right"),
        ("cbs_nl:37448", "1999-12-31", "2025-09-01", "1999-12-31", "2026-07-31", "change"),
        ("zz:far", "2000-01-01", "2024-12-31", "2000-01-01", "2199-12-31", "change"),
        ("zz:gone", "2000-01-01", "2024-12-31", *NEW, "change")]
START = {A: ("2000-01-01", "2024-12-31"), B: (None, None), C: ("2000-01-01", "2025-12-31"),
         D: ("2000-01-01", "2024-12-31"), "cbs_nl:37448": ("1999-12-31", "2025-09-01"),
         "zz:far": ("2000-01-01", "2024-12-31")}


@pytest.fixture
def rig(tmp_path, monkeypatch):
    db = tmp_path / "data" / "catalog.db"
    db.parent.mkdir()
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, title TEXT, start_date TEXT, end_date TEXT)")
    con.executemany("INSERT INTO series VALUES (?, 't', ?, ?)", [(s, *v) for s, v in START.items()])
    con.commit()
    con.close()
    monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(tmp_path))
    monkeypatch.setattr(cp, "catalog_path", lambda *a, **k: str(db))
    (tmp_path / "logs").mkdir()
    monkeypatch.setattr(rd, "RECEIPTS", str(tmp_path / "receipts"))
    monkeypatch.setattr(cst, "db_holders", lambda _db: [])
    plan = tmp_path / "plan.tsv"
    plan.write_text("\n".join([rd.HEADER, *("\t".join(r) for r in PLAN), ""]), encoding="utf-8", newline="\n")
    return tmp_path, db, plan


def _apply(plan, n, *more):
    sha = hashlib.sha256(open(plan, "rb").read()).hexdigest()
    return rd.main(["--plan", str(plan), "--plan-sha256", sha, "--apply", "--expect-rows", str(n), *more])


def _rows(db):
    con = sqlite3.connect(db)
    try:
        return {s: (a, b) for s, a, b in con.execute("SELECT series_id, start_date, end_date FROM series")}
    finally:
        con.close()


def test_dry_writes_nothing_and_says_what_it_leaves(rig, capsys):
    tmp, db, plan = rig
    assert rd.main(["--plan", str(plan)]) == 0
    out = capsys.readouterr().out
    assert "6 planned, 2 to write" in out and "known wrong date" in out and "another value" in out
    assert "zz: {'rows': 2, 'end later': 1, 'end was empty': 1, 'start was empty': 1}" in out
    assert hashlib.sha256(plan.read_bytes()).hexdigest() in out
    assert _rows(db) == START and not (tmp / "receipts").exists()


def test_apply_writes_the_planned_rows_only_and_the_way_back_restores_them(rig):
    tmp, db, plan = rig
    assert _apply(plan, 2) == 0
    assert _rows(db) == {**START, A: NEW, B: NEW}
    assert _apply(plan, 0) == 0, "a second run has nothing to do"
    (run,) = os.listdir(tmp / "receipts")
    assert (tmp / "receipts" / run / "plan.tsv").read_bytes() == plan.read_bytes()
    assert json.loads((tmp / "receipts" / run / "moves.json").read_text())["zz"]["rows"] == 2
    assert _apply(tmp / "receipts" / run / "written.tsv", 2, "--rollback") == 0
    assert _rows(db) == START, "NULL dates come back as NULL"


def test_the_rows_that_a_list_left_out_are_counted_and_never_written(rig, capsys):
    tmp, db, plan = rig
    rows = ["\t".join([*r[:5], rd.LEFT_OUT] if r[0] == A else r) for r in PLAN]
    rows.append("\t".join(["yy:1", *START[A], *NEW, rd.LEFT_OUT]))
    plan.write_text("\n".join([rd.HEADER, *rows, ""]), encoding="utf-8", newline="\n")
    assert rd.main(["--plan", str(plan)]) == 0
    assert f"{rd.LEFT_OUT}: 2 series {{'yy': 1, 'zz': 1}}" in capsys.readouterr().out
    assert _apply(plan, 1, "--source", "zz") == 0
    assert _rows(db) == {**START, B: NEW}
    (run,) = os.listdir(tmp / "receipts")
    got = json.loads((tmp / "receipts" / run / "left_out.json").read_text())
    assert got == {"count": 1, "sources": {"zz": 1}}, "of the sources of this run"


@pytest.mark.parametrize("case", ["count", "sha", "nosha", "pass", "holder", "place", "cut", "twice"])
def test_apply_refuses(rig, monkeypatch, case):
    tmp, db, plan = rig
    n = "3" if case == "count" else "2"
    if case == "pass":
        (tmp / "logs" / "local_heavy.lock").write_text("")
    if case == "holder":
        monkeypatch.setattr(cst, "db_holders", lambda _db: [(1, "python.exe")])
    if case == "place":
        monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(tmp / "elsewhere"))
    if case == "cut":
        plan.write_text(plan.read_text(encoding="utf-8")[:-3], encoding="utf-8", newline="\n")
    if case == "twice":
        plan.write_text(plan.read_text(encoding="utf-8") + "\t".join(PLAN[0]) + "\n", encoding="utf-8", newline="\n")
    with pytest.raises(SystemExit, match="names a series twice" if case == "twice" else "REFUSING"):
        if case in ("sha", "nosha"):
            sha = ["--plan-sha256", "0" * 64] if case == "sha" else []
            rd.main(["--plan", str(plan), "--apply", "--expect-rows", n, *sha])
        else:
            _apply(plan, n)
    assert _rows(db) == START


def test_an_end_that_moves_back_is_counted_for_its_source():
    got = rd.moves([("a:1", ("2000", "2026"), ("2000", "2024")), ("a:2", ("2000", "2024"), ("1999", "2026")),
                    ("b:1", ("2000", "2024"), ("2001", "2024"))])
    assert got == {"a": {"rows": 2, "end BACK": 1, "end later": 1, "start earlier": 1}, "b": {"rows": 1, "start later": 1}}


def test_one_source_first_then_the_rest_with_the_same_plan(rig):
    _tmp, db, plan = rig
    plan.write_text(plan.read_text(encoding="utf-8") + "\t".join(["yy:1", *START[A], *NEW, "change"]) + "\n",
                    encoding="utf-8", newline="\n")
    con = sqlite3.connect(db)
    con.execute("INSERT INTO series VALUES ('yy:1', 't', ?, ?)", START[A])
    con.commit()
    con.close()
    assert _apply(plan, 1, "--source", "yy") == 0
    assert _rows(db) == {**START, "yy:1": NEW}
    assert _apply(plan, 2) == 0
    assert _rows(db) == {**START, "yy:1": NEW, A: NEW, B: NEW}


@pytest.mark.parametrize("what", ["pass", "holder"])
def test_a_pass_that_starts_in_the_middle_stops_the_run_between_two_batches(rig, monkeypatch, what):
    tmp, db, plan = rig
    monkeypatch.setattr(rd, "BATCH", 1)
    monkeypatch.setattr(rd, "HOLDERS_EVERY_S", 0)
    calls = []

    def holders(_db):
        calls.append(1)
        if len(calls) == 3:                                              # start, batch 1, batch 2
            if what == "holder":
                return [(1, "python.exe")]
            (tmp / "logs" / "local_heavy.lock").write_text("")
        return []
    monkeypatch.setattr(cst, "db_holders", holders)
    n = 1 if what == "holder" else 2                                     # the lock comes while batch 2 is asked
    if what == "pass":
        plan.write_text(plan.read_text(encoding="utf-8") + "\t".join(["zz:e", *START[A], *NEW, "change"]) + "\n",
                        encoding="utf-8", newline="\n")
        con = sqlite3.connect(db)
        con.execute("INSERT INTO series VALUES ('zz:e', 't', ?, ?)", START[A])
        con.commit()
        con.close()
    with pytest.raises(SystemExit, match=f"STOPPED after {n} of"):
        _apply(plan, 2 if what == "holder" else 3)
    done = [s for s, v in _rows(db).items() if v == NEW]
    assert len(done) == n
    (tmp / "logs" / "local_heavy.lock").unlink(missing_ok=True)
    monkeypatch.setattr(cst, "db_holders", lambda _db: [])
    assert _apply(plan, 1) == 0, "the rest goes with the same reviewed plan"


def test_a_row_that_changes_during_the_run_rolls_its_batch_back(rig):
    tmp, db, _plan = rig
    con = sqlite3.connect(db)
    todo = [(A, START[A], NEW), (B, ("1999-01-01", None), NEW)]          # B no longer holds this
    with pytest.raises(SystemExit, match="STOPPED"):
        rd.apply(con, todo, str(tmp / "receipts" / "x"), str(db), b"")
    con.close()
    assert _rows(db) == START
