"""A run that changes a large part of the old values of a source gives a line in the daily mail, and never stops or changes a
run. No network; everything is in tmp_path."""
from __future__ import annotations

import datetime as dt
import math
import random
import sqlite3
import statistics
import types

import pyarrow as pa
import pytest

from tests.test_value_check_wiring import NOW, mail, put, result, world  # noqa: F401 - world is a fixture
from updater import merge, revisions as rv
from updater.state import StateStore

UNIT = types.SimpleNamespace(source_id="zz_one", unit_id="_all", key="zz_one/_all")


def table(rows):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def old(series=20, years=30):
    rnd = random.Random(7)
    return [(f"S{s:03d}", dt.date(1990 + y, 12, 31), round(rnd.uniform(1, 90), 4)) for s in range(series) for y in range(years)]


def revision(rows, share=0.84):
    rnd = random.Random(3)
    return [(k, d, v * (1 + rnd.uniform(0.001, 0.03)) if rnd.random() < share else v) for k, d, v in rows]


def shifted(rows):                                       # each value comes from the next series: a moved column
    at = {(k, d): v for k, d, v in rows}
    n = len({r[0] for r in rows})
    return [(k, d, at[(f"S{(int(k[1:]) + 1) % n:03d}", d)]) for k, d, _v in rows]


def times(rows, f):
    return [(k, d, v * f) for k, d, v in rows]


def run(tmp_path, stored, new, form="memory", **kw):
    p = tmp_path / "clean_full" / "zz_one" / "a.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    merge.merge_and_write(str(p), table(stored), mode="overwrite")
    merge.begin_change_report()
    if form == "memory":
        merge.merge_and_write(str(p), table(new), **kw)
    else:
        merge.merge_and_write_bounded(str(p), table(new), in_memory_max_bytes=0, **kw)
    return merge.change_report()["values"]


@pytest.mark.parametrize("form", ["memory", "bounded"])
def test_a_revision_of_most_values_is_red_and_has_no_factor(tmp_path, form):
    a, b = old(), revision(old())
    c = run(tmp_path, a, b, form)
    n = sum(x[2] != y[2] for x, y in zip(a, b))
    assert (c.stored, c.compared, c.changed, c.not_counted) == (600, 600, n, 0) and rv.judge(c) == "red" and not c.factor()
    true = statistics.median(abs(y[2] / x[2] - 1) for x, y in zip(a, b) if x[2] != y[2])
    assert c.median() == pytest.approx(true, rel=0.13)
    assert len({e[0] for e in c.examples}) == 3 and all((k, dt.date.fromisoformat(d), v) in a and (
        k, dt.date.fromisoformat(d), w) in b for k, d, v, w in c.examples)
    out = "\n".join(rv.text("zz_one", "2026-12-24", c, "red"))
    assert out.startswith("RED zz_one") and out.count("e.g.") == 3 and "FACTOR" not in out


@pytest.mark.parametrize("years", [30, 2])
def test_a_shifted_column_is_red_also_in_a_short_window(tmp_path, years):
    a = old(series=30)
    new = [r for r in shifted(a) if r[1].year >= 2020 - years]
    c = run(tmp_path, a, new)
    assert (c.stored, c.compared) == (900, 30 * years) and c.median() >= rv.MEDIAN_LARGE and rv.judge(c) == "red"
    assert c.factor() is None


def test_a_normal_revision_of_the_last_months_is_no_line(tmp_path):
    a = old(series=30, years=60)
    new = revision([r for r in a if r[1].year >= 2048], share=1.0)
    c = run(tmp_path, a, new)
    assert (c.compared, c.changed) == (60, 60) and c.changed / c.stored < rv.LINE_SHARE and rv.judge(c) == ""


@pytest.mark.parametrize("f, word", [(1000.0, "another UNIT"), (0.01, "another UNIT"), (1.17, "base year"), (-1.0, "sign")])
def test_one_factor_for_all_gets_its_own_words(tmp_path, f, word):
    a = old()
    c = run(tmp_path, a, times(a, f))
    x, n = c.factor()
    assert x == pytest.approx(f, rel=1e-3) and n == 600
    assert word in "\n".join(rv.text("zz_one", "2026-12-24", c, "red"))


def test_a_factor_is_said_when_it_touches_a_small_part_only(tmp_path):
    a = old(series=60)
    c = run(tmp_path, a, times(a[:30], 1000.0) + a[30:])
    assert (c.changed, c.compared, c.stored) == (30, 1800, 1800) and rv.judge(c) == "line"


def test_a_source_without_a_change_says_nothing(tmp_path):
    a = old()
    for new in (a, [(k, d, v * (1 + 1e-9)) for k, d, v in a], [("NEW", dt.date(2020, 1, 1), 1.0)]):
        c = run(tmp_path, a, new)
        assert (c.stored, c.changed) == (600, 0) and rv.judge(c) == "" and c.median() is None


def test_few_changes_give_no_line(tmp_path):
    a = old(series=1, years=19)
    assert rv.judge(run(tmp_path, a, times(a, 1000.0))) == ""
    a = old(series=1, years=20)
    assert rv.judge(run(tmp_path, a, times(a, 1000.0))) == "red"


def test_an_old_zero_has_no_percent(tmp_path):
    a = [(k, d, 0.0) for k, d, _v in old(series=2)]
    c = run(tmp_path, a, [(k, d, 5.0) for k, d, _v in a])
    assert c.from_zero == 60 and math.isinf(c.median()) and rv.judge(c) == "red"
    assert "were 0 before" in "\n".join(rv.text("s", "d", c, "red"))


def test_a_value_that_becomes_empty_is_not_a_change():
    np = pytest.importorskip("numpy")
    c = rv.Count()
    c.add(np.array([1.0, np.nan, 2.0]), np.array([np.nan, 3.0, 2.0]), lambda i: ("a", "b"))
    assert (c.compared, c.changed) == (1, 0)


def test_the_count_is_the_same_in_steps(tmp_path, monkeypatch):
    a, b = old(), revision(old())
    whole = run(tmp_path, a, b)
    monkeypatch.setattr(merge, "CHANGED_STEP_ROWS", 7)
    steps = run(tmp_path, a, b)
    assert (steps.stored, steps.compared, steps.changed, steps.sizes, steps.factors, steps.largest) == (
        whole.stored, whole.compared, whole.changed, whole.sizes, whole.factors, whole.largest)


def test_a_refused_merge_counts_nothing(tmp_path):
    a = old()
    with pytest.raises(Exception, match="refus"):
        run(tmp_path, a, [(k, d, None) for k, d, _v in a])
    assert merge.change_report()["values"].compared == 0


def test_what_cannot_be_compared_is_not_counted(tmp_path, monkeypatch):
    a = old()
    assert run(tmp_path, a, a, mode="overwrite").not_counted == 1
    monkeypatch.setattr(rv.Count, "add", lambda *x: 1 / 0)
    c = run(tmp_path, a, times(a, 2.0))
    assert c.not_counted and merge.change_report()["merges"] == 1                      # the merge itself went through


# ---------------------------------------------------------------------- state.db and the mail
def test_an_old_state_file_gets_the_table_and_a_fault_never_reaches_the_unit(tmp_path, world, capsys):  # noqa: F811
    sd, store = world
    store.db.execute("DROP TABLE value_changes")
    store.db.commit()
    con = sqlite3.connect(sd / "state.db")
    assert rv.mail_lines(con, NOW) == (False, ["CHANGED OLD VALUES: not counted yet."])
    run(tmp_path, old(), revision(old()))
    rv.record(store, UNIT, [])                                                        # no table: said, not raised
    assert "was not booked" in capsys.readouterr().out
    StateStore(str(sd / "state.db")).close()
    assert rv.mail_lines(con, NOW)[1][0].startswith("CHANGED OLD VALUES, last 2 days: 0 source(s)")


def test_a_unit_books_its_own_count_once(tmp_path, world):  # noqa: F811
    _sd, store = world
    run(tmp_path, old(), revision(old()))
    rv.record(store, UNIT, [("zz_one/_all", "transient_fail")])                        # written merges of a failed unit count
    other = types.SimpleNamespace(source_id="zz_two", unit_id="_all", key="zz_two/_all")
    rv.record(store, other, [("zz_one/_all", "ok")])                                  # it did not run
    rows = store.db.execute("SELECT source_id, stored, not_counted FROM value_changes").fetchall()
    assert [tuple(r) for r in rows] == [("zz_one", 600, 0)]
    rv.record(store, other, [("zz_two/_all", "ok")])                                  # ok, and no merge was seen
    assert store.db.execute("SELECT not_counted FROM value_changes WHERE source_id='zz_two'").fetchone()[0] == 1


@pytest.mark.parametrize("ends, dry", [("ok", False), ("raises", False), ("fault in the count", False), ("ok", True)])
def test_run_once_books_the_count(tmp_path, world, monkeypatch, ends, dry):  # noqa: F811
    from updater import orchestrate
    from updater.errors import TransientError
    from updater.strategies import base

    class Fake(base.Strategy):
        name = "fake"

        def detect_change(self, unit, state):
            return "v2"

        def run(self, unit, since=None):
            run(tmp_path, old(), times(old(), 1000.0))
            if ends == "raises":
                raise TransientError("the publisher went away")
            return base.Result(status="ok", obs=600, new_vintage="v2", changed_keys={})
    _sd, store = world
    monkeypatch.setattr(orchestrate.config, "EXPECTED_SOURCE_COUNT", 2)
    monkeypatch.setattr(orchestrate, "_has_adapter", lambda *_a: True)
    monkeypatch.setattr(orchestrate, "get_strategy", lambda *_a, **_k: Fake())
    if ends == "fault in the count":
        monkeypatch.setattr(rv.Count, "to_json", lambda self: 1 / 0)
    got = orchestrate.run_once(sources=["zz_one"], force=True, dry=dry, store=store, blob=object())
    rows = store.db.execute("SELECT source_id, unit_id, stored, changed FROM value_changes").fetchall()
    if dry or ends == "fault in the count":
        assert not rows and (dry or got == [("zz_one/_all", "ok")])
    else:
        assert [tuple(r) for r in rows] == [("zz_one", "_all", 600, 600)]
        assert got == [("zz_one/_all", "ok" if ends == "ok" else "transient_fail")]


def test_units_are_added_and_a_second_run_does_not_dilute(tmp_path):
    a = old()
    big, same = run(tmp_path, a, times(a, 1000.0)), run(tmp_path, a, a)
    day = "2026-12-24T0%d:00:00+00:00"

    def row(unit, h, c):
        return ("zz", unit, day % h, c.stored, c.compared, c.changed, c.not_counted, c.to_json())
    [(s, d, c)] = rv.by_source([row("u1", 1, big), row("u1", 5, same), row("u2", 1, same)])
    assert (s, d, c.stored, c.changed) == ("zz", "2026-12-24", 1200, 600) and c.factor() == (1000.0, 600)
    assert c.examples == big.examples


def test_both_bodies_of_the_mail_carry_it(tmp_path, world, monkeypatch, capsys):  # noqa: F811
    sd, store = world
    put(sd, result())
    run(tmp_path, old(), old())
    rv.record(store, UNIT, [])
    text, page = mail(monkeypatch, tmp_path, sd, capsys)
    assert "1 source(s) looked at, 0 with a large part changed" in text and "All systems normal" in page
    run(tmp_path, old(), times(old(), 1000.0))
    rv.record(store, UNIT, [])
    hidden = types.SimpleNamespace(source_id="zz_hidden", unit_id="_all", key="zz_hidden/_all")
    run(tmp_path, old(), times(old(), 1000.0))
    rv.record(store, hidden, [])
    for first, word, normal in ((None, "LOOK", True), (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=8), "RED", False)):
        if first:
            start(store, first)
        text, page = mail(monkeypatch, tmp_path, sd, capsys)
        assert ("All systems normal" in page) is normal and ("does not change the verdict" in text) is normal
        assert f"{word} zz_one" in text and f"{word} zz_one" in page and ("RED zz_one" in text) is not normal
    for body in (text, page):
        assert "RED zz_one" in body and "SAME FACTOR: 600 of the 600" in body and body.count("e.g. S") == 3
        assert "zz_hidden" not in body and "All systems normal" not in body


def start(store, first, red=None):
    store.db.execute("UPDATE value_changes_start SET first_utc = ?, red_utc = ?",
                     (first.isoformat(), (red or first + dt.timedelta(days=7)).isoformat()))
    store.db.commit()


def booked(tmp_path, store, factor=1000.0):
    run(tmp_path, old(), times(old(), factor))
    rv.record(store, UNIT, [])
    return [tuple(r) for r in store.db.execute("SELECT * FROM value_changes_start")]


def at(store, first, days):
    """The mail `days` after the first count, with one large count an hour before it."""
    now = first + dt.timedelta(days=days)
    store.db.execute("UPDATE value_changes SET noted_utc = ?", ((now - dt.timedelta(hours=1)).isoformat(),))
    store.db.commit()
    return rv.mail_lines(store.db, now)


def test_the_first_count_writes_the_first_day_once(tmp_path, world, monkeypatch):  # noqa: F811
    from updater import state
    _sd, store = world
    assert rv.mail_lines(store.db, NOW)[0] is False
    monkeypatch.setattr(state, "now_utc", lambda: "2027-02-03T04:05:06+00:00")
    assert booked(tmp_path, store) == [("2027-02-03T04:05:06+00:00", "2027-02-10T04:05:06+00:00")]
    monkeypatch.setattr(state, "now_utc", lambda: "2027-02-05T04:05:06+00:00")
    assert booked(tmp_path, store) == [("2027-02-03T04:05:06+00:00", "2027-02-10T04:05:06+00:00")]


def test_the_first_week_is_not_red(tmp_path, world):  # noqa: F811
    _sd, store = world
    assert rv.FIRST_WEEK == dt.timedelta(days=7) and rv.KEPT_DAYS >= 14
    first = dt.datetime.fromisoformat(booked(tmp_path, store)[0][0])
    for days, red in ((1, False), (6.99, False), (7, True), (8, True)):
        got, lines = at(store, first, days)
        assert got is red and ("RED" in lines[0]) is red and ("LOOK" in lines[0]) is not red
        assert "600 old values changed" in lines[1]                                       # the number is there in both
        assert (f"counted since {first:%Y-%m-%d %H:%M}Z" in lines[-1]) is not red


@pytest.mark.parametrize("clock", ["2026-12-24T14:00:00+00:00", "2027-01-04T00:00:00+00:00", "2027-02-28T23:30:00+00:00"])
def test_the_rules_are_the_same_on_each_day_that_it_starts(tmp_path, world, monkeypatch, clock):  # noqa: F811
    from updater import state
    _sd, store = world
    monkeypatch.setattr(state, "now_utc", lambda: clock)
    first = dt.datetime.fromisoformat(clock)
    assert booked(tmp_path, store) == [(clock, (first + dt.timedelta(days=7)).isoformat())]
    c = run(tmp_path, old(), times(old(), 1000.0))
    store.db.execute("DELETE FROM value_changes")                       # the booking drops rows that are old by the real clock
    store.db.execute("INSERT INTO value_changes VALUES('zz_one','_all',?,?,?,?,?,?)",
                     (clock, c.stored, c.compared, c.changed, 0, c.to_json()))
    for days, red in ((1, False), (6.99, False), (7, True), (30, True)):
        got, lines = at(store, first, days)
        assert got is red and ("RED" in lines[0]) is red and ("LOOK" in lines[0]) is not red


@pytest.mark.parametrize("how, word", [("row lost", "it is empty"), ("two rows", "cannot be read"), ("no date", "cannot be read"),
                                       ("no zone", "cannot be read"), ("red moved", "do not fit"), ("both later", "but a count of"),
                                       ("future", "in the future"), ("other columns", "cannot be read")])
def test_a_lost_or_changed_first_day_is_red_and_stays(tmp_path, world, how, word):  # noqa: F811
    _sd, store = world
    booked(tmp_path, store, 1.0)                                                          # nothing changed: only the record is wrong
    now = dt.datetime.now(dt.timezone.utc)
    day = dt.timedelta(days=1)
    if how == "row lost":
        store.db.execute("DELETE FROM value_changes_start")
    elif how == "two rows":
        store.db.execute("INSERT INTO value_changes_start SELECT * FROM value_changes_start")
    elif how == "no date":
        store.db.execute("UPDATE value_changes_start SET first_utc = 'x'")
    elif how == "other columns":
        store.db.execute("ALTER TABLE value_changes_start RENAME COLUMN red_utc TO x")
    elif how == "no zone":
        start(store, (now - day).replace(tzinfo=None))
    elif how == "red moved":
        start(store, now - day, now + 30 * day)
    elif how == "both later":
        store.db.execute("UPDATE value_changes SET noted_utc = ?", ((now - 5 * day).isoformat(),))
        start(store, now - day)
    else:
        start(store, now + 30 * day)
    store.db.commit()
    was = [tuple(r) for r in store.db.execute("SELECT * FROM value_changes_start")]
    red, lines = rv.mail_lines(store.db, now)
    assert red is True and "NOT RIGHT" in lines[-1] and word in lines[-1]
    assert booked(tmp_path, store) == was                                                 # the next run does not repair it
    red, lines = rv.mail_lines(store.db, now + dt.timedelta(minutes=5))
    assert red is True and "RED: look at" in lines[0] and "NOT RIGHT" in lines[-1]


def test_without_the_table_the_oldest_count_is_the_start(tmp_path, world, capsys):  # noqa: F811
    """Counts that are older than the table, or a dropped table: said, and never a second first week."""
    _sd, store = world
    booked(tmp_path, store)
    now = dt.datetime.now(dt.timezone.utc)
    for days, red in ((3, False), (9, True)):
        store.db.execute("DROP TABLE value_changes_start")
        store.db.execute("DELETE FROM value_changes")
        first = (now - dt.timedelta(days=days)).isoformat()
        c = run(tmp_path, old(), times(old(), 1000.0))
        for t in (first, now.isoformat()):
            store.db.execute("INSERT INTO value_changes VALUES('zz_one','_all',?,?,?,?,?,?)",
                             (t, c.stored, c.compared, c.changed, 0, c.to_json()))
        store.db.commit()
        got, lines = rv.mail_lines(store.db, now)
        assert got is red and any("No record of the first day is there" in x for x in lines)
        capsys.readouterr()
        assert booked(tmp_path, store)[0][0] == first and "no record of its first day" in capsys.readouterr().out
        assert rv.mail_lines(store.db, now + dt.timedelta(minutes=5))[0] is red


@pytest.mark.parametrize("noted", ["x", "2026-12-24T01:02:03"])
def test_without_the_table_a_count_without_a_date_is_red(tmp_path, world, noted, capsys):  # noqa: F811
    _sd, store = world
    booked(tmp_path, store, 1.0)
    store.db.execute("DROP TABLE value_changes_start")
    store.db.execute("UPDATE value_changes SET noted_utc = ?", (noted,))
    store.db.commit()
    red, lines = rv.mail_lines(store.db, dt.datetime(2026, 12, 24, 2, tzinfo=dt.timezone.utc))
    assert red is True and "no date that can be read" in lines[-1]


def test_a_locked_state_says_nothing_about_the_record():
    class Locked:
        def execute(self, sql):
            if "start" in sql:
                raise sqlite3.OperationalError("database is locked")
            return types.SimpleNamespace(fetchone=lambda: (None,))
    with pytest.raises(sqlite3.OperationalError):
        rv.first_day(Locked(), NOW)


@pytest.mark.parametrize("word", ["CREATE TABLE value_changes_start", "INSERT INTO value_changes_start",
                                  "INSERT OR REPLACE INTO value_changes(", "DELETE FROM value_changes "])
def test_a_fault_in_the_middle_writes_nothing_and_loses_nothing(tmp_path, world, monkeypatch, word):  # noqa: F811
    """The fault comes in one statement; what another writer left waiting stays; the next count starts the week."""
    _sd, store = world
    real = store.db

    class Fails:
        def execute(self, sql, *a):
            if sql.startswith(word):
                raise sqlite3.OperationalError("planted")
            return real.execute(sql, *a)

        def __getattr__(self, n):
            return getattr(real, n)
    run(tmp_path, old(), old())
    real.execute("INSERT INTO build_receipt VALUES('zz_one','_all','waits','x')")
    monkeypatch.setattr(store, "db", Fails())
    rv.record(store, UNIT, [])
    monkeypatch.setattr(store, "db", real)
    real.commit()                                                                         # the next booking of the pass
    assert not real.execute("SELECT 1 FROM sqlite_master WHERE name = 'value_changes_start'").fetchone()
    assert real.execute("SELECT COUNT(*) FROM value_changes").fetchone()[0] == 0
    assert real.execute("SELECT receipt FROM build_receipt").fetchone()[0] == "waits"
    assert len(booked(tmp_path, store)) == 1 and rv.mail_lines(real, dt.datetime.now(dt.timezone.utc))[0] is False


def test_a_fault_in_the_first_count_starts_nothing(tmp_path, world, monkeypatch):  # noqa: F811
    _sd, store = world
    monkeypatch.setattr(rv.Count, "to_json", lambda self: 1 / 0)
    run(tmp_path, old(), old())
    rv.record(store, UNIT, [])
    assert not store.db.execute("SELECT 1 FROM sqlite_master WHERE name = 'value_changes_start'").fetchone()


def test_a_dry_run_does_not_book(tmp_path, world, monkeypatch):  # noqa: F811
    from updater import orchestrate
    _sd, store = world
    asked = []
    monkeypatch.setattr(orchestrate.config, "EXPECTED_SOURCE_COUNT", 2)
    monkeypatch.setattr(orchestrate, "_has_adapter", lambda *_a: True)
    monkeypatch.setattr(orchestrate, "get_strategy", lambda *_a, **_k: types.SimpleNamespace(
        detect_change=lambda *_x: "v2", run=lambda *_x, **_y: 1 / 0))
    monkeypatch.setattr(orchestrate.revisions, "record", lambda _s, unit, _r: asked.append(unit.key))
    for dry in (True, False):
        orchestrate.run_once(sources=["zz_one"], force=True, dry=dry, store=store, blob=object())
        assert asked == ([] if dry else ["zz_one/_all"])


def test_a_small_equal_change_is_no_factor(tmp_path):
    a = old()
    c = run(tmp_path, a, times(a, 1.003))
    assert c.changed == 600 and c.factor() is None and rv.judge(c) == "red"
