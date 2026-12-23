"""The catalogue's start_date and end_date follow the CSV that a pass publishes (core/coverage_dates.py, F7).

The passes here are the REAL run_once and the REAL derive_and_put (the rig of test_drain_retry_on_no_change: a fake
strategy, a stand-in for the CSV builder, a list for the store). "After T0" is `active()` answered True for the
passes; the write itself is also run under a real CUTOVER flag and the real single-writer lock. No path outside
tmp_path is written."""
from __future__ import annotations

import datetime as dt
import gzip
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

from core import catalog_path as cp  # noqa: E402
from core import coverage_dates as cd  # noqa: E402
from core import cutover  # noqa: E402
from updater import orchestrate  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from test_drain_retry_on_no_change import SRC, _ids, _Strategy, rig  # noqa: E402,F401 - rig is a fixture

TODAY = dt.date(2026, 12, 23)
OLD = ("2000-01-01", "2024-12-31")


@pytest.fixture(autouse=True)
def _nothing_noted():
    cd._noted.clear()
    yield
    cd._noted.clear()


def _catalogue(path, rows):
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT, title TEXT, start_date TEXT, "
                "end_date TEXT)")
    con.executemany("INSERT INTO series VALUES (?,?,'t',?,?)", [(s, s.split(":")[0], *d) for s, d in rows.items()])
    con.commit()
    con.close()
    return str(path)


def _dates(path):
    con = sqlite3.connect(path)
    try:
        return {s: (a, b) for s, a, b in con.execute("SELECT series_id, start_date, end_date FROM series")}
    finally:
        con.close()


@pytest.fixture
def live(rig, tmp_path, monkeypatch):  # noqa: F811
    db = _catalogue(tmp_path / "live.db", {s: OLD for s in _ids(3)})
    monkeypatch.setattr(orchestrate, "_catalogue_file", lambda: db)
    monkeypatch.setattr(cd, "active", lambda: True)
    rig.db = db
    return rig


# ---- span ------------------------------------------------------------------------------------------------------

def test_span_is_the_first_and_last_date_in_any_row_order_gzipped_or_not():
    body = b"series_id,obs_date,value\nA,2020-01-01,1\nA,2026-11-30,2\nA,1999-05-01,3\n"
    assert cd.span(body) == ("1999-05-01", "2026-11-30") == cd.span(gzip.compress(body, mtime=0))


def test_span_reads_a_table_with_the_date_in_another_column_and_quoted_line_breaks():
    body = b'geo,note,obs_date,value\nX,"a, b\nc",2021-01-01,1\nY,,,2\nX,z,2022-01-01,\n'
    assert cd.span(body) == ("2021-01-01", "2022-01-01")


def test_span_is_none_without_the_column_or_without_a_row():
    assert cd.span(b"a,b\n1,2\n") is None
    assert cd.span(b"series_id,obs_date,value\n") is None


def test_a_body_that_cannot_be_read_never_fails_the_publish(capsys):
    cd.note("zz:A", b"")
    assert cd._noted == {} and "could not be read" in capsys.readouterr().out


# ---- a whole pass ----------------------------------------------------------------------------------------------

def test_the_drain_after_the_loop_refreshes_the_dates_of_what_it_put_only(live):
    live.seed(SRC, _ids(3))
    live.fail = {_ids(3)[2]}
    live.run()
    new = ("2026-01-01", "2026-01-01")
    assert _dates(live.db) == {_ids(3)[0]: new, _ids(3)[1]: new, _ids(3)[2]: OLD}, "a CSV that failed keeps its dates"
    assert live.state.coverage_owed() == {}


def test_a_unit_that_ran_refreshes_the_dates_in_its_own_turn(live, capsys):
    live.seed(SRC, _ids(2))
    live.run(strategy=_Strategy(vintage="v2", result=Result(status="partial", obs=1, changed_keys={})))
    assert _dates(live.db)[_ids(2)[0]] == ("2026-01-01", "2026-01-01")
    assert f"[coverage] {SRC}/_all: 2 catalogue date(s) refreshed" in capsys.readouterr().out


def test_before_t0_a_pass_reads_no_date_and_writes_none(live, monkeypatch):
    monkeypatch.setattr(cd, "active", lambda: False)
    monkeypatch.setattr(cd, "span", lambda body: pytest.fail("a date was read before T0"))
    live.seed(SRC, _ids(3))
    live.run()
    assert len(live.blob.keys) == 3 and set(_dates(live.db).values()) == {OLD}


def test_a_catalogue_that_cannot_be_written_owes_the_dates_and_the_next_pass_pays(live, monkeypatch, capsys):
    good = live.db
    monkeypatch.setattr(orchestrate, "_catalogue_file", lambda: str(live.tmp / "absent" / "no.db"))
    live.seed(SRC, _ids(3))
    live.run()
    assert len(live.blob.keys) == 3 and live.queue() == {}, "the publish stands"
    assert set(live.state.coverage_owed()) == set(_ids(3))
    assert "3 series were NOT written" in capsys.readouterr().out
    monkeypatch.setattr(orchestrate, "_catalogue_file", lambda: good)
    live.run()
    assert set(_dates(good).values()) == {("2026-01-01", "2026-01-01")} and live.state.coverage_owed() == {}


def test_a_newer_csv_wins_over_an_owed_date(tmp_path, monkeypatch):
    monkeypatch.setattr(cd, "active", lambda: True)
    db = _catalogue(tmp_path / "c.db", {"zz:A": OLD})
    st = StateStore(str(tmp_path / "state.db"))
    try:
        st.note_coverage_owed({"zz:A": ("2000-01-01", "2025-06-30")})
        cd.note("zz:A", b"obs_date\n2000-01-01\n2026-06-30\n")
        cd.flush(st, db)
        assert _dates(db)["zz:A"] == ("2000-01-01", "2026-06-30") and st.coverage_owed() == {}
    finally:
        st.close()


# ---- what is not written ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("old,new,refused", [
    (OLD, ("2000-01-01", "2026-12-31"), False),
    (OLD, ("2000-01-01", "9999-12-31"), True),
    (("2000-01-01", "2100-12-31"), ("2000-01-01", "2101-12-31"), False),       # a projection stays a projection
    (OLD, ("0001-01-01", "2026-12-31"), True),
    (("0001-01-01", "2018-12-31"), ("0001-01-01", "2022-12-31"), False),       # an old history is not frozen
    (OLD, ("2000", "2026"), True),
    ((None, None), ("2000-01-01", "2026-12-31"), False),
    ((None, None), ("2000-01-01", "9999-12-31"), True),
])
def test_a_wrong_date_is_refused_and_named(tmp_path, old, new, refused):
    db = _catalogue(tmp_path / "c.db", {"zz:A": old})
    r = cd.write({"zz:A": new}, db, TODAY)
    assert len(r["refused"]) == int(refused) and r["written"] == int(not refused)
    assert _dates(db)["zz:A"] == (old if refused else new)


def test_the_source_with_its_own_refresher_and_an_unknown_id_are_left_alone(tmp_path):
    db = _catalogue(tmp_path / "c.db", {"sec_edgar:A": OLD, "zz:A": OLD})
    r = cd.write({"sec_edgar:A": ("2000-01-01", "2026-01-01"), "zz:NEW": OLD, "zz:A": OLD}, db, TODAY)
    assert (r["written"], r["no_row"], r["same"]) == (0, 1, 1)
    assert _dates(db) == {"sec_edgar:A": OLD, "zz:A": OLD}


def test_a_table_with_a_known_wrong_time_axis_keeps_its_dates(tmp_path):
    bad = "scb:BE:BE0101:BE0101K:Adopterade"
    assert bad in cd.known_defects() and not any(s.startswith("#") for s in cd.known_defects())
    db = _catalogue(tmp_path / "c.db", {bad: OLD, "scb:OTHER": OLD})
    new = ("1911-12-31", "2025-12-31")
    assert cd.write({bad: new, "scb:OTHER": new}, db, TODAY)["written"] == 1
    assert _dates(db) == {bad: OLD, "scb:OTHER": new}


# ---- the real T0 -----------------------------------------------------------------------------------------------

@pytest.fixture
def t0(tmp_path, monkeypatch):
    db = _catalogue(tmp_path / "catalog.db", {"zz:A": OLD})
    monkeypatch.setattr(cp, "CHECKOUT_PATH", db)
    monkeypatch.setattr(cp, "BUILD_PATH", db)
    monkeypatch.setattr(cp, "LOCK_PATH", str(tmp_path / "state" / "writer.lock"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    return tmp_path


def test_the_switch_turns_the_step_on(t0):
    assert not cd.active()
    (t0 / "CUTOVER").write_text("")
    assert cd.active()


@pytest.mark.parametrize("held", [False, True])
def test_after_t0_the_write_takes_the_lock_or_uses_the_lock_of_the_run(t0, held):
    (t0 / "CUTOVER").write_text("")
    new = ("2000-01-01", "2026-11-30")
    if held:
        with cp.writer_lock():
            assert cd.write({"zz:A": new}, cp.BUILD_PATH, TODAY)["written"] == 1
    else:
        assert cd.write({"zz:A": new}, cp.BUILD_PATH, TODAY)["written"] == 1
    assert cp._held is None
    con = cp.connect()
    assert con.execute("SELECT end_date FROM series").fetchone()[0] == "2026-11-30"
    con.close()
