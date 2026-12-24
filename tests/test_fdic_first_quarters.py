"""fdic: the quarters before the first stored one come once, all or none; a short answer is never a complete one."""
import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from jobs import ingest_fdic as ig
from updater import config
from updater.errors import TransientError
from updater.strategies.fetchers import fdic as m

OLD = [f"{y}{q}" for y in (1984, 1985) for q in ("0331", "0630", "0930", "1231")]


def _store(tmp_path, *rows):
    (tmp_path / "fdic").mkdir()
    k, d, v = zip(*rows)
    pq.write_table(pa.table({"series_key": pa.array(k), "obs_date": pa.array(d, pa.date32()),
                             "value": pa.array(v, pa.float64())}), tmp_path / "fdic" / m.PARQUET)


@pytest.fixture
def go(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "source_dir", lambda s: str(tmp_path / s))
    asked = []

    def run(answer):
        def pages(endpoint, fields, filters="", sort_by="", sort_order="ASC"):
            asked.append(filters)
            return [{"data": r} for r in answer(filters)]
        monkeypatch.setattr(ig, "fetch_all_pages", pages)
        r = m.update(None, None)
        t = pq.read_table(tmp_path / "fdic" / m.PARQUET).to_pylist()
        return r, {(x["series_key"], x["obs_date"].strftime("%Y%m%d")): x["value"] for x in t}
    run.asked, run.path = asked, tmp_path
    return run


def _bank(filters):
    if "TO" in filters:
        return [{"CERT": 7, "REPDTE": "19860630", "ASSET": 90, "DEP": None}]
    return [{"CERT": 7, "REPDTE": filters[-8:], "ASSET": int(filters[-8:]), "DEP": None}]


def test_the_missing_quarters_come_once(go):
    _store(go.path, ("CERT=7:ASSET", dt.date(1986, 3, 31), 80.0))
    r, got = go(_bank)
    assert [a[-8:] for a in go.asked[1:]] == OLD
    assert got == {("CERT=7:ASSET", q): float(q) for q in OLD} | {("CERT=7:ASSET", "19860331"): 80.0,
                                                                 ("CERT=7:ASSET", "19860630"): 90.0}
    assert r.status == "ok" and r.series_cursors == {"CERT=7:ASSET": "1986-06-30"}
    go.asked.clear()
    r, again = go(_bank)
    assert len(go.asked) == 1 and again == got


def test_one_failed_quarter_merges_none_and_is_asked_again(go):
    _store(go.path, ("CERT=7:ASSET", dt.date(1986, 3, 31), 80.0))

    def broken(f):
        if f.endswith("19850930"):
            raise RuntimeError("no answer")
        return _bank(f)
    r, got = go(broken)
    assert r.status == "partial" and "quarters before 1986-03-31" in r.error
    assert set(got) == {("CERT=7:ASSET", "19860331"), ("CERT=7:ASSET", "19860630")}
    assert len(go(_bank)[1]) == 10


def test_a_record_that_comes_twice_is_refused(go):
    _store(go.path, ("CERT=7:ASSET", dt.date(1984, 3, 31), 80.0))
    with pytest.raises(TransientError, match="twice"):
        go(lambda f: _bank(f) * 2)


@pytest.mark.parametrize("second", [None, {"meta": {"total": 3}, "data": []}])
def test_a_short_answer_raises(monkeypatch, second):
    pages = [{"meta": {"total": 3}, "data": [{}, {}]}, second]
    monkeypatch.setattr(ig, "api_get", lambda e, p: pages.pop(0))
    monkeypatch.setattr(ig.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError):
        ig.fetch_all_pages("financials", ["CERT"])


def test_an_empty_window_is_not_an_error(monkeypatch):
    monkeypatch.setattr(ig, "api_get", lambda e, p: {"meta": {"total": 0}, "data": []})
    assert ig.fetch_all_pages("financials", ["CERT"]) == []
