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
from updater import derive, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies.base import Result  # noqa: E402
from test_drain_retry_on_no_change import SRC, _ids, _Strategy, rig  # noqa: E402,F401 - rig is a fixture

TODAY = dt.date(2026, 12, 23)
OLD = ("2000-01-01", "2024-12-31")


@pytest.fixture(autouse=True)
def _nothing_noted():
    cd._noted.clear()
    cd.bind(None)
    yield
    cd._noted.clear()
    cd.bind(None)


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
    assert cd.span(body) == ("1999-05-01", "2026-11-30", None) == cd.span(gzip.compress(body, mtime=0))


def test_an_empty_value_is_no_observation():
    body = (b'geo,note,obs_date,value\nV,z,1950-01-01,\nX,"a, b\nc",2021-01-01,1\nY,,,2\nX,z,2022-01-01,0\n'
            b"X,z,2023-01-01,\nX,z,2024-01-01,nan\nX,z,2025-01-01,NaN\n")
    assert cd.span(body) == ("2021-01-01", "2022-01-01", None), "the empty first and last periods are not data"
    assert cd.span(b"obs_date\n2020-01-01\n2021-01-01\n") == ("2020-01-01", "2021-01-01", None), "no value column"


@pytest.mark.parametrize("sid, column, other", [
    ("treasury:debt_to_penny:debt_held_public_amt", "debt_held_public_amt", "tot_pub_debt_out_amt"),
    ("treasury:avg_interest_rates:marketable:treasury_bills", "avg_interest_rate_amt", "src_line_nbr"),
    ("census:marts:44X72:SM:sa", "cell_value", "sa")])
def test_the_value_column_of_a_wide_csv_is_known(sid, column, other):
    """tot_pub_debt_out_amt has values from 1993, debt_held_public_amt only from 1997, and both serve the same table."""
    body = f"obs_date,{other},{column}\n1993-04-01,5,\n1997-09-30,5,1\n2026-12-21,5,2\n2026-12-22,5,null\n".encode()
    assert cd.span(body, None, sid) == ("1997-09-30", "2026-12-21", None)
    cd.note(sid, body)
    assert cd._noted[sid] == ("1997-09-30", "2026-12-21", None), "the pass gives the id"


@pytest.mark.parametrize("body, why", [
    (b"a,b\n1,2\n", cd.NO_COLUMN), (b"series_id,obs_date,value\n", cd.NO_VALUE),
    (b"series_id,obs_date,value\nA,2020-01-01,\n", cd.NO_VALUE)])
def test_span_says_why_it_gives_no_dates(body, why):
    assert cd.span(body) == (None, None, why)


@pytest.mark.parametrize("sid, key, bad", [
    ("scb:T", "BE:Adopterade:Kon=1:Tid=2004", True), ("scb:T", "Tid=2004:Kon=1", True),
    ("scb:T", "BE:Adopterade:AltTid=2004", False), ("scb:T", "BE:Adopterade:Kon=1", False),
    ("hagstofa:T", "ICE:MAN02007.px:\u00c1r=1998", True), ("statfin:T", "mkan:11ti.px:timeperiod_y=2025", True),
    ("cso:T", "CSO:A:TLIST(A1)=1991", True), ("zz:T", "A:Tid=2004", False)])
def test_the_time_axis_inside_a_key_is_seen_by_its_shape(sid, key, bad):
    """K4: one bad row among good ones is enough, and the rule belongs to the source, not to a list of tables."""
    cd.note(sid, f"series_key,obs_date,value\nX,2020-01-01,1\n{key},1911-12-31,1\n".encode())
    assert cd._noted[sid] == ((None, None, cd.KEY_SHAPE) if bad else ("1911-12-31", "2020-01-01", None))


def test_a_body_that_cannot_be_read_never_fails_the_publish(capsys):
    cd.note("zz:A", b"")
    assert cd._noted == {"zz:A": (None, None, cd.UNREADABLE)} and "could not be read" in capsys.readouterr().out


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
    read = []
    monkeypatch.setattr(cd, "span", lambda *a, **k: read.append(a) or (None, None, cd.NO_VALUE))
    live.seed(SRC, _ids(3))
    live.run()
    assert not read, "a date was read before T0"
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


class _Killed(BaseException):
    pass


@pytest.mark.parametrize("in_the_loop", [False, True])
def test_a_pass_killed_before_the_flush_keeps_its_dates(live, monkeypatch, in_the_loop):
    """K1: the retry rows are gone when the pass dies, so only the state still knows that the dates are owed."""
    def die(store, db_path, what=""):
        if what == (f"{SRC}/_all" if in_the_loop else "csv retry drain"):
            raise _Killed()
    live.seed(SRC, _ids(3))
    with monkeypatch.context() as m:
        m.setattr(cd, "flush", die)
        with pytest.raises(_Killed):
            live.run(strategy=_Strategy(vintage="v2", result=Result(status="partial", obs=1, changed_keys={}))
                     if in_the_loop else None)
    assert live.queue() == {} and set(_dates(live.db).values()) == {OLD}
    cd._noted.clear()                                              # the process is gone
    live.run()
    assert len(live.blob.keys) == 3, "the next pass derives nothing again"
    assert set(_dates(live.db).values()) == {("2026-01-01", "2026-01-01")} and live.state.coverage_owed() == {}


def test_a_kill_inside_one_derive_loses_less_than_one_batch(live, monkeypatch):
    monkeypatch.setattr(cd, "BOOK_EVERY", 2)
    real, seen = cd.note, []

    def note(sid, body):
        seen.append(sid)
        if len(seen) == 4:
            raise _Killed()
        real(sid, body)
    monkeypatch.setattr(cd, "note", note)
    cd.bind(live.state)
    with pytest.raises(_Killed):
        derive.derive_and_put(_ids(5), live.blob)
    assert len(live.state.coverage_owed()) == 2


def test_a_state_that_cannot_be_written_keeps_the_dates_in_memory(live, monkeypatch, capsys):
    real = live.state.book_coverage

    def no(*a):
        raise sqlite3.OperationalError("locked")
    monkeypatch.setattr(live.state, "book_coverage", no)
    cd.bind(live.state)
    cd.note(_ids(1)[0], b"obs_date\n2026-01-01\n")
    cd.flush(live.state, live.db)
    assert "could not be booked" in capsys.readouterr().out and _dates(live.db)[_ids(1)[0]] == OLD
    monkeypatch.setattr(live.state, "book_coverage", real)
    cd.flush(live.state, live.db)
    assert _dates(live.db)[_ids(1)[0]] == ("2026-01-01", "2026-01-01") and cd._noted == {}


def _pass_that_ends_with_a_dead_state(live, how):
    """The last booking of the pass fails, so the date is only in memory when the pass ends."""
    @cd.of_a_pass
    def run():
        cd.bind(live.state)
        cd.note(_ids(1)[0], b"obs_date\n2026-01-01\n")
        live.state.close()                                               # the planted fault
        cd.flush(live.state, live.db)
        assert _ids(1)[0] in cd._noted, "the control: it is in memory only"
        if how == "raises":
            raise KeyError("of the pass")
        return "result"
    return run


@pytest.mark.parametrize("how", ["ends", "raises"])
def test_a_closed_state_at_the_last_booking_loses_no_date(live, capsys, how):
    run = _pass_that_ends_with_a_dead_state(live, how)
    if how == "raises":
        with pytest.raises(KeyError):
            run()
    else:
        assert run() == "result"
    assert "booked with a new connection" in capsys.readouterr().out and cd._store is None and cd._noted == {}
    again = StateStore(live.state.path)
    try:
        assert again.coverage_owed() == {_ids(1)[0]: ("2026-01-01", "2026-01-01")}
        cd.flush(again, live.db)                                         # the next pass pays it
    finally:
        again.close()
    assert _dates(live.db)[_ids(1)[0]] == ("2026-01-01", "2026-01-01")


@pytest.mark.parametrize("how, end", [("ends", SystemExit), ("raises", KeyError)])
def test_dates_that_no_connection_can_book_fail_the_pass_and_are_named(live, monkeypatch, capsys, how, end):
    def no(*a):
        raise sqlite3.OperationalError("disk full")
    monkeypatch.setattr(StateStore, "book_coverage", no)
    with pytest.raises(end):
        _pass_that_ends_with_a_dead_state(live, how)()
    said = capsys.readouterr().out
    assert f"LOST {_ids(1)[0]}" in said and "disk full" in said and "repair_catalogue_dates.py" in said
    assert cd._store is None and cd._noted == {}


@pytest.mark.parametrize("fault, code", [
    (None, 0), (TransientError("503"), 0), (DefinitiveError("0 rows"), 0), (KeyError("x"), 0), ("dates lost", 1)])
def test_a_source_that_fails_ends_the_updater_with_0_and_lost_dates_with_1(live, monkeypatch, fault, code):
    """The daily mail says ATTENTION for a code that is not 0 (updater/desktop_passes.py EXIT_MEANS): a source that fails
    has its own line and must not make that line red each day. The real updater/run.py main and the real run_once."""
    from updater import run
    fails = isinstance(fault, Exception)

    class Planted(_Strategy):
        def run(self, unit, since=None):
            if fails:
                raise fault
            return super().run(unit, since)
    monkeypatch.setattr(orchestrate, "get_strategy", lambda name: Planted(
        "v2", Result(status="ok", obs=3, series_cursors={s.split(":", 1)[1]: "2026-01-01" for s in _ids(3)}), "v2"))
    if fault == "dates lost":
        def no(*a):
            raise sqlite3.OperationalError("disk full")
        monkeypatch.setattr(StateStore, "book_coverage", no)
    real, got = orchestrate.run_once, []

    def once(**kw):
        got.append(real(store=live.state, blob=live.blob, **kw))
        return got[-1]
    monkeypatch.setattr(orchestrate, "run_once", once)
    monkeypatch.setattr(sys, "argv", ["run.py", "--source", SRC])
    if code:
        with pytest.raises(SystemExit) as end:
            run.main()
        assert "RUN FAILURE" in str(end.value.code), "a text: Python prints it and ends with code 1"
    else:
        run.main()
        [[(_key, status)]] = got
        assert (status in ("ok", "no_change")) is (not fails), "the control: the source failed"


def test_a_real_pass_lets_its_store_go(live):
    """An earlier test closed the store of its pass; the next booking in this process met it (GitHub, PR 477)."""
    live.run()
    assert cd._store is None and orchestrate.run_once.__wrapped__


# ---- who keeps the dates: one test for each kind of caller -----------------------------------------------------

def test_a_caller_without_a_store_is_refused_before_the_first_put(live):
    """A tool that calls derive_and_put after T0 and binds nothing: book() said True and every date was lost."""
    with pytest.raises(RuntimeError, match="no state store is bound"):
        derive.derive_and_put(_ids(2), live.blob)
    assert live.blob.keys == [] and cd._noted == {}


def test_a_caller_with_a_closed_store_is_refused_before_the_first_put(live, tmp_path):
    old = StateStore(str(tmp_path / "earlier.db"))
    cd.bind(old)
    old.close()
    with pytest.raises(RuntimeError, match="cannot be used"):
        derive.derive_and_put(_ids(2), live.blob)
    assert live.blob.keys == []


def test_a_caller_that_says_not_kept_publishes_and_owes_nothing(live):
    cd.bind(cd.NOT_KEPT)
    assert derive.derive_and_put(_ids(2), live.blob)["put"] == 2 and len(live.blob.keys) == 2
    assert cd._noted == {} and cd.book() is True and live.state.coverage_owed() == {}
    cd._noted["zz:A"] = (*OLD, None)                               # noted before the caller said it
    assert cd.book() is True and cd._noted == {}


def test_before_t0_a_caller_needs_no_store(live, monkeypatch):
    monkeypatch.setattr(cd, "active", lambda: False)
    assert derive.derive_and_put(_ids(2), live.blob)["put"] == 2 and cd._noted == {}


def test_book_answers_false_and_keeps_the_dates_when_no_store_can_take_them(live, tmp_path, capsys):
    """A caller that uses note() and book() itself, as the usda batch does: it asks book() before it goes on."""
    a = _ids(1)[0]
    assert cd.book() is True, "nothing waits"
    cd.note(a, b"obs_date\n2026-01-01\n")
    assert cd.book(2) is True, "fewer than at_least wait: nothing to do yet"
    assert cd.book() is False and "NOT booked" in capsys.readouterr().out and set(cd._noted) == {a}
    old = StateStore(str(tmp_path / "earlier.db"))
    cd.bind(old)
    old.close()
    assert cd.book() is False and set(cd._noted) == {a}
    cd.bind(live.state)
    assert cd.book() is True and cd._noted == {} and set(live.state.coverage_owed()) == {a}


def _pass_that_ends_with_a_dead_state(live, how):
    """The last booking of the pass fails, so the date is only in memory when the pass ends."""
    @cd.of_a_pass
    def run():
        cd.bind(live.state)
        cd.note(_ids(1)[0], b"obs_date\n2026-01-01\n")
        live.state.close()                                               # the planted fault
        cd.flush(live.state, live.db)
        assert _ids(1)[0] in cd._noted, "the control: it is in memory only"
        if how == "raises":
            raise KeyError("of the pass")
        return "result"
    return run


@pytest.mark.parametrize("how", ["ends", "raises"])
def test_a_closed_state_at_the_last_booking_loses_no_date(live, capsys, how):
    run = _pass_that_ends_with_a_dead_state(live, how)
    if how == "raises":
        with pytest.raises(KeyError):
            run()
    else:
        assert run() == "result"
    assert "booked with a new connection" in capsys.readouterr().out and cd._store is None and cd._noted == {}
    again = StateStore(live.state.path)
    try:
        assert again.coverage_owed() == {_ids(1)[0]: ("2026-01-01", "2026-01-01")}
        cd.flush(again, live.db)                                         # the next pass pays it
    finally:
        again.close()
    assert _dates(live.db)[_ids(1)[0]] == ("2026-01-01", "2026-01-01")


@pytest.mark.parametrize("how, end", [("ends", SystemExit), ("raises", KeyError)])
def test_dates_that_no_connection_can_book_fail_the_pass_and_are_named(live, monkeypatch, capsys, how, end):
    def no(*a):
        raise sqlite3.OperationalError("disk full")
    monkeypatch.setattr(StateStore, "book_coverage", no)
    with pytest.raises(end):
        _pass_that_ends_with_a_dead_state(live, how)()
    said = capsys.readouterr().out
    assert f"LOST {_ids(1)[0]}" in said and "disk full" in said and "repair_catalogue_dates.py" in said
    assert cd._store is None and cd._noted == {}


def test_a_real_pass_lets_its_store_go(live):
    """An earlier test closed the store of its pass; the next booking in this process met it (GitHub, PR 477)."""
    live.run()
    assert cd._store is None and orchestrate.run_once.__wrapped__


def test_a_newer_csv_wins_over_an_owed_date(live):
    a = _ids(1)[0]
    live.state.book_coverage({a: ("2000-01-01", "2025-06-30")}, {})
    cd.note(a, b"obs_date\n2000-01-01\n2026-06-30\n")
    cd.flush(live.state, live.db)
    assert _dates(live.db)[a] == ("2000-01-01", "2026-06-30") and live.state.coverage_owed() == {}


def test_a_refused_id_is_kept_counted_and_released(live, capsys):
    """K2: a refusal has a reader (health, the mail) and ends when a later CSV is accepted."""
    from updater import health
    from updater import send_digest as sd
    a, b, c = _ids(3)
    live.state.book_coverage({b: ("2000-01-01", "2025-06-30")}, {})
    cd.note(a, b"obs_date\n2000-01-01\n2070-01-01\n")
    cd.note(b, b"x\n1\n")                                          # the newest CSV of b has no date: nothing is owed
    cd.note(c, b"obs_date\n2000-01-01\n2023-12-31\n")
    cd.flush(live.state, live.db)
    assert "(1 with an EARLIER end)" in capsys.readouterr().out
    assert _dates(live.db) == {a: OLD, b: OLD, c: ("2000-01-01", "2023-12-31")}
    assert live.state.coverage_refused_counts() == {SRC: {cd.FAR: 1, cd.NO_COLUMN: 1}}
    assert live.state.coverage_owed() == {}
    text = "2 series keep their old dates in the catalogue: "
    lines = sd.coverage_lines(live.state.path)
    assert lines[0] == "  catalogue dates: 0 owed, 2 refused in 1 source(s)" and SRC in lines[1] and text in lines[1]
    row = next(r for r in health.assess(live.state)["sources"] if r["source"] == SRC)
    assert any(text in n for n in row["attention"])
    for s in (a, b):
        cd.note(s, b"obs_date\n2000-01-01\n2026-06-30\n")
    cd.flush(live.state, live.db)
    assert live.state.coverage_refused_counts() == {} and _dates(live.db)[a][1] == "2026-06-30"


def test_dates_owed_for_more_than_two_nights_are_attention_with_their_age(live):
    from updater import send_digest as sd
    now = dt.datetime.now(dt.timezone.utc)

    def first(at):
        return sd.coverage_lines(live.state.path, at)[0]
    a, b, _c = _ids(3)
    assert "ATTENTION" not in first(now + dt.timedelta(days=99)), "nothing is owed"
    live.state.book_coverage({a: OLD}, {})
    assert "1 owed" in first(now + dt.timedelta(hours=47)) and "ATTENTION" not in first(now + dt.timedelta(hours=47))
    late = first(now + dt.timedelta(days=5))
    assert "(ATTENTION) 1 of the owed wait longer than 2 nights, the oldest 5.0 days" in late
    live.state.db.execute("UPDATE coverage_owed SET noted_utc=?", ((now - dt.timedelta(days=3)).isoformat(),))
    live.state.db.commit()
    live.state.book_coverage({a: ("2000-01-01", "2026-01-01"), b: OLD}, {})       # the next night books it again
    assert live.state.coverage_owed()[a] == ("2000-01-01", "2026-01-01"), "the newest dates"
    assert "2 owed" in first(now) and "(ATTENTION) 1 of the owed" in first(now) and "oldest 3.0 days" in first(now)
    live.state.db.execute("UPDATE coverage_owed SET noted_utc=NULL")
    live.state.db.commit()
    assert "(ATTENTION) 2 of the owed" in first(now) and "for an unknown time" in first(now)


# ---- what is not written ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("old,new,refused", [
    (OLD, ("2000-01-01", "2026-12-31"), False),
    (OLD, ("2000-01-01", "9999-12-31"), True),
    (("2000-01-01", "2100-12-31"), ("2000-01-01", "2101-12-31"), False),       # a projection stays a projection
    (OLD, ("0001-01-01", "2026-12-31"), True),
    (("0001-01-01", "2018-12-31"), ("0001-01-01", "2022-12-31"), False),       # an old history is not frozen
    (OLD, ("2000", "2026"), True),
    (("2000-01-01", "2150-12-31"), ("2000-01-01", "9999-12-31"), True),        # but not without a limit
    (("2000-01-01", "9999-12-31"), ("2001-01-01", "9999-12-31"), False),       # an end that is already stored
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


CBS = ("37117", "37129", "37137emi", "37169ewl", "03722GLD", "37282", "37450", "60046ned", "60046eng", "80004ned",
       "81976NED", "37488", "37488eng", "37448")


def test_a_named_id_is_refused_inside_all_limits_and_its_neighbour_is_not(tmp_path):
    """L2: 37448's next publish gives 2027-07-31, which is less than 400 days ahead, so only the name stops it."""
    a, b, new = "cbs_nl:37448", "cbs_nl:37449", ("1999-12-31", "2027-07-31")
    old = ("1999-12-31", "2025-09-01")
    assert cd.refusal(new, old, TODAY) is None
    db = _catalogue(tmp_path / "c.db", {a: old, b: old})
    r = cd.write({a: new, b: new}, db, TODAY)
    assert r["refused"] == [(a, old, new, cd.NAMED)] and _dates(db) == {a: old, b: new}
    assert cd.write({a: old}, db, TODAY)["refused"], "named and equal is still open"


def test_the_shared_list_holds_the_cbs_names_with_a_reason():
    named = cd.named_defects()
    assert {s for s in named if s.startswith("cbs_nl:")} >= {f"cbs_nl:{t}" for t in CBS} and all(named.values())
    assert not any(s.startswith("#") or "\t" in s for s in named)


def test_no_list_no_write(tmp_path, monkeypatch):
    monkeypatch.setattr(cd, "NAMED_FILE", str(tmp_path / "absent.txt"))
    db = _catalogue(tmp_path / "c.db", {"zz:A": OLD})
    with pytest.raises(FileNotFoundError):
        cd.write({"zz:A": ("2000-01-01", "2026-06-30")}, db, TODAY)
    assert _dates(db)["zz:A"] == OLD


# ---- the real T0 -----------------------------------------------------------------------------------------------

@pytest.fixture
def t0(tmp_path, monkeypatch, live_checkout):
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


def test_after_t0_a_checkout_that_is_not_the_live_one_writes_no_date(t0, monkeypatch):
    from updater import config
    (t0 / "CUTOVER").write_text("")
    monkeypatch.setattr(config, "DATA_ROOT", str(t0 / "other" / "clean_full"))
    with pytest.raises(cutover.NotLiveCheckout, match="config.DATA_ROOT"):
        cd.write({"zz:A": ("2000-01-01", "2026-11-30")}, cp.BUILD_PATH, TODAY)
    assert cp._held is None and _dates(cp.BUILD_PATH)["zz:A"] == OLD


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
