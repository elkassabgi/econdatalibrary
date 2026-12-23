"""tools/repair_catalogue_dates.py: writes exactly the planned dates to the local catalogue, and can put them back."""
from __future__ import annotations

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
    monkeypatch.setattr(rd, "HEAVY", str(tmp_path / "local_heavy.lock"))
    monkeypatch.setattr(rd, "RECEIPTS", str(tmp_path / "receipts"))
    monkeypatch.setattr(cst, "db_holders", lambda _db: [])
    plan = tmp_path / "plan.tsv"
    plan.write_text("\n".join([rd.HEADER, *("\t".join(r) for r in PLAN), ""]), encoding="utf-8", newline="\n")
    return tmp_path, db, plan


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
    assert _rows(db) == START and not (tmp / "receipts").exists()


def test_apply_writes_the_planned_rows_only_and_the_way_back_restores_them(rig):
    tmp, db, plan = rig
    assert rd.main(["--plan", str(plan), "--apply", "--expect-rows", "2"]) == 0
    assert _rows(db) == {**START, A: NEW, B: NEW}
    assert rd.main(["--plan", str(plan), "--apply", "--expect-rows", "0"]) == 0, "a second run has nothing to do"
    (run,) = os.listdir(tmp / "receipts")
    written = str(tmp / "receipts" / run / "written.tsv")
    assert rd.main(["--plan", written, "--rollback", "--apply", "--expect-rows", "2"]) == 0
    assert _rows(db) == START, "NULL dates come back as NULL"


@pytest.mark.parametrize("case", ["count", "pass", "holder", "place", "cut", "twice"])
def test_apply_refuses(rig, monkeypatch, case):
    tmp, db, plan = rig
    n = "3" if case == "count" else "2"
    if case == "pass":
        (tmp / "local_heavy.lock").write_text("")
    if case == "holder":
        monkeypatch.setattr(cst, "db_holders", lambda _db: [(1, "python.exe")])
    if case == "place":
        monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(tmp / "elsewhere"))
    if case == "cut":
        plan.write_text(plan.read_text(encoding="utf-8")[:-3], encoding="utf-8", newline="\n")
    if case == "twice":
        plan.write_text(plan.read_text(encoding="utf-8") + "\t".join(PLAN[0]) + "\n", encoding="utf-8", newline="\n")
    with pytest.raises(SystemExit, match="REFUSING"):
        rd.main(["--plan", str(plan), "--apply", "--expect-rows", n])
    assert _rows(db) == START


def test_a_row_that_changes_during_the_run_rolls_its_batch_back(rig):
    tmp, db, _plan = rig
    con = sqlite3.connect(db)
    todo = [(A, START[A], NEW), (B, ("1999-01-01", None), NEW)]          # B no longer holds this
    with pytest.raises(SystemExit, match="STOPPED"):
        rd.apply(con, todo, str(tmp / "receipts" / "x"))
    con.close()
    assert _rows(db) == START
