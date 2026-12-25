"""rba: which value is kept when a key and day comes more than once, and files that are read together."""
import datetime as dt

import pyarrow.parquet as pq
import pytest

from updater import config
from updater.strategies.fetchers import rba as m

HEAD = "T\nTitle,x\nDescription,x\nFrequency,x\nType,x\nUnits,x\n\n\nSource,x\nPublication date,x\nSeries ID,"


def _csv(ids, *rows):
    return (HEAD + ids + "\n" + "\n".join(rows) + "\n").encode()


@pytest.fixture
def run(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setattr(m, "RATE", 0)

    def go(files):
        monkeypatch.setattr(m, "_links", lambda sess: sorted(files))
        monkeypatch.setattr(m, "_get", lambda sess, url, lm: ("ok", files[url[len(m.BASE):]], "x"))
        r = m.update(None, None)
        t = pq.read_table(tmp_path / "rba" / "rba.parquet").to_pylist()
        return r, {(x["series_key"], x["obs_date"]): x["value"] for x in t}, capsys.readouterr().out
    return go


D = dt.date(2020, 3, 31)


def test_a_key_in_two_files_is_counted_and_the_last_is_kept(run):
    r, got, out = run({"/a1.csv": _csv("X,Y", "31/03/2020,1,5"), "/a2.csv": _csv("X,Z", "31/03/2020,2,6")})
    assert r.status == "ok"
    assert "1 days of 1 series have two or more values" in r.error and r.error.startswith("+")
    assert "(series: days): X: 1" in out
    assert got == {("X", D): 2.0, ("Y", D): 5.0, ("Z", D): 6.0}


def test_two_rows_for_a_day_are_counted(run):
    r, got, out = run({"/a1.csv": _csv("X", "31/03/2020,30", "31/03/2020,66", "30/06/2020,1")})
    assert r.status == "ok" and "1 days of 1 series" in r.error and got[("X", D)] == 66.0


def test_the_same_value_twice_is_not_counted(run):
    r, _, out = run({"/a1.csv": _csv("X", "31/03/2020,1"), "/a2.csv": _csv("X", "31/03/2020,1.0")})
    assert r.status == "ok" and "two or more" not in r.error + out


def test_three_values_count_as_one_day_and_nan_is_equal_to_nan():
    nan = float("nan")
    assert m._two_values(["X"] * 3 + ["N"] * 2, [D] * 5, [1.0, 2.0, 1.0, nan, nan]) == {"X": 1}


# ---- files that are read together ----

ONE, TWO = f"/statistics/tables/csv{m._FIRST}x.csv", f"/statistics/tables/csv{m._SECOND}x.csv"


@pytest.fixture
def pair(tmp_path, monkeypatch):
    """A store after a run that read both files; then a run with `answers` {link: _get's answer or an exception}."""
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    monkeypatch.setattr(m, "RATE", 0)
    monkeypatch.setattr(m, "_links", lambda sess: [ONE, TWO])

    def go(answers):
        asked = []

        def get(sess, url, lm):
            asked.append((url[len(m.BASE):], lm))
            a = answers[url[len(m.BASE):]]
            a = a(lm) if callable(a) else a
            if isinstance(a, Exception):
                raise a
            return a
        monkeypatch.setattr(m, "_get", get)
        r = m.update(None, None)
        t = pq.read_table(tmp_path / "rba" / "rba.parquet").to_pylist()
        return r, {(x["series_key"], x["obs_date"]): x["value"] for x in t}, asked, m._load_sidecar(str(tmp_path / "rba"))
    r, got, _, side = go({ONE: ("ok", _csv("X", "31/03/2020,1"), "a"), TWO: ("ok", _csv("X", "31/03/2020,2"), "b")})
    assert r.status == "ok" and got == {("X", D): 2.0} and side == {ONE: "a", TWO: "b"}
    return go


CHANGED = ("ok", _csv("X", "31/03/2020,1", "30/06/2020,3"), "a2")


def test_a_changed_first_file_brings_the_second_one(pair):
    r, got, asked, side = pair({ONE: CHANGED, TWO: lambda lm: ("not_modified", None, None) if lm else
                                ("ok", _csv("X", "31/03/2020,2", "30/06/2020,4"), "b")})
    assert asked == [(ONE, "a"), (TWO, None)]
    assert r.status == "ok" and got == {("X", D): 2.0, ("X", dt.date(2020, 6, 30)): 4.0} and side[ONE] == "a2"


@pytest.mark.parametrize("answer", [m.TransientError("x"), ("gone", None, "HTTP 404"), ("ok", b"", "b3")])
def test_without_the_second_file_the_first_is_held_back_by_name(pair, answer):
    r, got, _, side = pair({ONE: CHANGED, TWO: answer})
    assert got == {("X", D): 2.0} and side == {ONE: "a", TWO: "b"}
    assert r.status == "partial" and f"{ONE.split('/')[-1]} held back, {TWO.split('/')[-1]} not read" in r.error


def test_unchanged_files_ask_nothing_more(pair):
    same = ("not_modified", None, None)
    r, _, asked, _ = pair({ONE: same, TWO: same})
    assert asked == [(ONE, "a"), (TWO, "b")] and r.status == "no_change"
