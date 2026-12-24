"""The ISTAT crawler and periods that ISTAT did not give (jobs/ingest_istat_sliced.py: pull_flow, note_gaps, _main).

A flow used to be done when ONE window of time answered. A year that failed was in no record, and nobody asked for it
again: the updater asks only from the last stored year. No request is sent here: fetch_slice is replaced."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_istat_sliced as m  # noqa: E402

NOW = dt.datetime(2026, 12, 24, 12).timestamp()


@pytest.fixture
def crawl(tmp_path, monkeypatch):
    d = tmp_path / "istat"
    d.mkdir()
    for name, value in (("OUT_DIR", d), ("DONE_PATH", d / "_sliced_done.json"),
                        ("UNREC_PATH", d / "_sliced_unrecoverable.json")):
        monkeypatch.setattr(m, name, str(value))
    fail, asked, clock = {}, [], [NOW]

    def slices(fid, key_path="", start=None, end=None, max_size=0):
        """One value a year from 1990 to 2026. `fail`: {(start, end) or key: status}."""
        asked.append((start, end, key_path))
        st = fail.get(key_path) if key_path else fail.get((start, end))
        if st:
            return [], [], [], st, "h"
        years = [y for y in range(1990, 2027) if int(start or 1900) <= y <= int(end or 2100)]
        if not years:
            return [], [], [], "empty", "h"
        return ["K" + key_path] * len(years), [dt.date(y, 12, 31) for y in years], [float(y) for y in years], "ok", "h"

    class _Clock:
        @staticmethod
        def time():
            return clock[0]

        @staticmethod
        def sleep(s):
            pass

        @staticmethod
        def strftime(f):
            return ""
    monkeypatch.setattr(m, "fetch_slice", slices)
    monkeypatch.setattr(m, "time", _Clock)
    monkeypatch.setattr(m, "_preflight", lambda: True)
    monkeypatch.setattr(m, "get_dataflows", lambda: [{"id": "F1", "name": "one"}])
    monkeypatch.setattr(m, "get_dimensions", lambda flow: None)
    monkeypatch.setattr(m._pacer, "yield_to_turn", lambda *a, **k: None)
    monkeypatch.setattr(m._pacer, "describe", lambda: "pacer")
    monkeypatch.setattr(sys, "argv", ["ingest_istat_sliced.py"])

    def go(days=0):
        clock[0] += days * 86400
        asked.clear()
        m._main()
        return len(asked)
    go.dir, go.fail = d, fail
    # One try is behind this flow: a FIRST, short try with a window that timed out writes no file at all
    # (tests/test_istat_open_and_closed.py). Here we ask what a longer try does with its gaps.
    (d / m.TRIES_FILE).write_text('{"F1": {"n": 1}}', encoding="utf-8")
    return go


def _years(crawl):
    return sorted({d.year for d in pq.read_table(crawl.dir / "F1.parquet").column("obs_date").to_pylist()})


def _json(crawl, name):
    p = crawl.dir / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def _split(crawl, **years):
    """The whole flow and the decade 2000-2009 are too much for ISTAT; single years answer, but not those of `years`."""
    crawl.fail.update({(None, None): "http500", ("2000", "2009"): "http500"})
    crawl.fail.update({(y[1:], y[1:]): st for y, st in years.items()})


def test_a_year_that_failed_is_logged_and_the_flow_is_not_done(crawl, capsys):
    _split(crawl, y2003="timeout", y2005="http403")
    crawl()
    assert _years(crawl) == [y for y in range(1990, 2027) if y not in (2003, 2005)]
    assert _json(crawl, m.GAPS_FILE)["F1"]["windows"] == ["2003: timeout", "2005: http403"]
    assert "F1" not in _json(crawl, "_sliced_done.json")
    assert "2003: timeout; 2005: http403" in capsys.readouterr().out


def test_it_is_asked_again_after_the_wait_and_then_done(crawl):
    _split(crawl, y2003="timeout")
    crawl()
    assert crawl(days=6) == 0
    del crawl.fail[("2003", "2003")]
    assert crawl(days=1.1) > 0
    assert 2003 in _years(crawl) and _json(crawl, m.GAPS_FILE) == {} and _json(crawl, "_sliced_done.json") == ["F1"]
    assert crawl(days=60) == 0


def test_a_second_pull_with_another_gap_takes_no_rows_away(crawl):
    _split(crawl, y2003="timeout")
    crawl()
    del crawl.fail[("2003", "2003")]
    crawl.fail[("2007", "2007")] = "timeout"
    crawl(days=8)
    assert _years(crawl) == list(range(1990, 2027))
    assert _json(crawl, m.GAPS_FILE)["F1"]["windows"] == ["2007: timeout"] and _json(crawl, m.GAPS_FILE)["F1"]["tries"] == 2


def test_a_second_pull_takes_the_new_value_and_keeps_the_old_one_only_where_nothing_came(crawl, monkeypatch):
    _split(crawl, y2003="timeout")
    crawl()
    crawl.fail[("2007", "2007")] = "timeout"
    real = m.fetch_slice

    def revised(*a, **k):
        keys, dates, vals, st, host = real(*a, **k)
        return keys, dates, [v + 0.5 for v in vals], st, host
    monkeypatch.setattr(m, "fetch_slice", revised)
    crawl(days=8)
    t = pq.read_table(crawl.dir / "F1.parquet").to_pydict()
    got = {d.year: v for d, v in zip(t["obs_date"], t["value"])}
    assert (got[2005], got[2007]) == (2005.5, 2007.0) and 2003 not in got


def test_the_wait_grows_also_when_a_try_gives_nothing(crawl):
    _split(crawl, y2003="timeout")
    crawl()
    crawl.fail[(None, None)] = "http403"                       # the whole flow is refused now
    assert crawl(days=8) == 1
    assert crawl(days=8) == 0 and _json(crawl, m.GAPS_FILE)["F1"]["tries"] == 2
    assert crawl(days=7) == 1


def test_a_try_that_raises_counts_too(crawl, monkeypatch):
    _split(crawl, y2003="timeout")
    crawl()
    with monkeypatch.context() as mp:
        def _bad(*a, **k):
            raise ValueError("a body that will not parse")
        mp.setattr(m, "fetch_slice", _bad)
        crawl(days=8)
    assert crawl(days=8) == 0 and _json(crawl, m.GAPS_FILE)["F1"]["tries"] == 2
    assert _years(crawl)[0] == 1990


def test_a_window_with_no_records_is_an_answer(crawl):
    _split(crawl, y2003="norecords")
    crawl.fail[("1960", "1969")] = "norecords"
    crawl()
    assert not _json(crawl, m.GAPS_FILE) and _json(crawl, "_sliced_done.json") == ["F1"]


def test_a_decade_that_is_refused_and_the_years_that_are_not_asked_are_gaps(crawl):
    _split(crawl, y2000="http500", y2001="http500", y2002="http500")
    crawl.fail[("1990", "1999")] = "http403"
    crawl()
    assert _json(crawl, m.GAPS_FILE)["F1"]["windows"] == ["1990-1999: http403", "2000: http500", "2001: http500",
                                                          "2002: http500", "2003-2009: not asked"]


def test_a_code_that_failed_in_a_split_by_dimension_is_a_gap(crawl, monkeypatch):
    monkeypatch.setattr(m, "get_dimensions", lambda flow: [{"id": "GEO", "codelist": "C", "cl_agency": "I"}])
    monkeypatch.setattr(m, "get_codelist", lambda *a: ["IT", "FR", "DE"])
    _split(crawl, y2003="toobig")
    crawl.fail["FR"] = "http500"
    crawl()
    assert _json(crawl, m.GAPS_FILE)["F1"]["windows"] == ["2003 GEO=FR: http500"]


def test_a_code_that_cannot_be_split_again_is_a_gap_too(crawl, monkeypatch):
    """Two dimensions, and the second has one code only: there is nothing to split FR on."""
    monkeypatch.setattr(m, "get_dimensions", lambda flow: [{"id": "GEO", "codelist": "C"}, {"id": "UNIT", "codelist": "ONE"}])
    monkeypatch.setattr(m, "get_codelist", lambda name, *a: ["IT", "FR", "DE"] if name == "C" else ["N"])
    _split(crawl, y2003="toobig")
    crawl.fail["FR."] = "http500"
    crawl()
    assert _json(crawl, m.GAPS_FILE)["F1"]["windows"] == ["2003 GEO=FR: http500"]


def test_a_run_cut_before_the_file_leaves_the_gap_on_record(crawl, monkeypatch):
    class Cut(BaseException):
        pass

    def _cut(*a):
        raise Cut()
    _split(crawl, y2003="timeout")
    with monkeypatch.context() as mp:
        mp.setattr(m, "write_flow", _cut)
        with pytest.raises(Cut):
            crawl()
    assert "F1" in _json(crawl, m.GAPS_FILE) and not (crawl.dir / "F1.parquet").exists()
    assert crawl() > 0                                         # no file: it does not wait


def test_a_whole_answer_leaves_no_gap(crawl):
    assert crawl() == 1
    assert not _json(crawl, m.GAPS_FILE) and _json(crawl, "_sliced_done.json") == ["F1"]


@pytest.mark.parametrize("status, body, want", [
    (404, b"<Error>NoRecordsFound</Error>", "norecords"), (404, b"No Records Found", "norecords"),
    (404, b"Could not find Dataflow and/or DSD", "http404"), (404, b"", "http404"), (400, b"NoRecordsFound", "http400")])
def test_only_a_404_that_says_no_records_is_an_answer(monkeypatch, status, body, want):
    monkeypatch.setattr(m, "HOSTS", [("a", "https://a.invalid/")])
    monkeypatch.setattr(m, "http_get", lambda *a, **k: m.HttpResult(body, status, "http", 0.1))
    assert m.fetch_slice("F1", start="2003", end="2003")[3] == want
