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
    for red_from, word, normal in ((NOW + dt.timedelta(days=1), "LOOK", True), (NOW - dt.timedelta(days=1), "RED", False)):
        monkeypatch.setattr(rv, "RED_FROM", red_from)
        text, page = mail(monkeypatch, tmp_path, sd, capsys)
        assert ("All systems normal" in page) is normal and ("does not change the verdict" in text) is normal
        assert f"{word} zz_one" in text and f"{word} zz_one" in page and ("RED zz_one" in text) is not normal
    for body in (text, page):
        assert "RED zz_one" in body and "SAME FACTOR: 600 of the 600" in body and body.count("e.g. S") == 3
        assert "zz_hidden" not in body and "All systems normal" not in body


def test_the_first_week_is_not_red(tmp_path, world):  # noqa: F811
    """The day before RED_FROM and the day itself, with the dates that are in the module."""
    sd, store = world
    assert rv.RED_FROM - rv.COUNT_FROM == dt.timedelta(days=7) and rv.KEPT_DAYS >= 14
    run(tmp_path, old(), times(old(), 1000.0))
    rv.record(store, UNIT, [])
    con = sqlite3.connect(sd / "state.db")
    for days, red in ((-1, False), (0, True), (1, True)):
        now = rv.RED_FROM + dt.timedelta(days=days)
        con.execute("UPDATE value_changes SET noted_utc = ?", ((now - dt.timedelta(hours=1)).isoformat(),))
        got, lines = rv.mail_lines(con, now)
        assert got is red and ("RED" in lines[0]) is red and ("LOOK" in lines[0]) is not red
        assert "600 old values changed" in lines[1]                                       # the number is there in both
    con.close()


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
