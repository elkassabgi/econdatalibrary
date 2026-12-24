"""fdic: the quarters before the first stored one come once, all or none; a short answer is never a complete one."""
import datetime as dt
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

from jobs import ingest_fdic as ig
from updater import config
from updater.errors import DefinitiveError, TransientError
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
        if not "19860401" <= filters[-9:-1] <= "19860630":
            return []
        return [{"CERT": 7, "REPDTE": "19860630", "ASSET": 90, "DEP": None}]
    return [{"CERT": 7, "REPDTE": filters[-8:], "ASSET": int(filters[-8:]), "DEP": None}]


def test_the_missing_quarters_come_once(go):
    _store(go.path, ("CERT=7:ASSET", dt.date(1986, 3, 31), 80.0))
    r, got = go(_bank)
    assert [a[-8:] for a in go.asked if "TO" not in a] == OLD
    assert got == {("CERT=7:ASSET", q): float(q) for q in OLD} | {("CERT=7:ASSET", "19860331"): 80.0,
                                                                 ("CERT=7:ASSET", "19860630"): 90.0}
    assert r.status == "ok" and r.series_cursors == {"CERT=7:ASSET": "1986-06-30"}
    go.asked.clear()
    r, again = go(_bank)
    assert not [a for a in go.asked if "TO" not in a] and again == got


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


def _web(monkeypatch, *answers):
    """requests.get gives these answers in turn (the last one for ever): a body, or a status with no JSON."""
    left, urls = list(answers), []

    def get(url, params=None, **kw):
        urls.append((url, params["filters"], params["offset"]))
        a = left.pop(0) if len(left) > 1 else left[0]
        if callable(a):
            a = a(params)
        if isinstance(a, Exception):
            raise a
        return types.SimpleNamespace(status_code=a if isinstance(a, int) else 200, json=lambda: a)
    monkeypatch.setattr(ig.requests, "get", get)
    monkeypatch.setattr(ig.time, "sleep", lambda s: None)
    return urls


def _page(total, *banks):
    return {"meta": {"total": total},
            "data": [{"data": {"CERT": b, "REPDTE": "19840630", "ASSET": 90}} for b in banks]}


@pytest.mark.parametrize("second,say", [
    (503, "none kept"), (404, "none kept"), (requests.ConnectionError("x"), "none kept"),
    ({"meta": {"total": 3}, "data": []}, "none kept"), (_page(4, 3), "total changed"),
    (_page(3, 2), "came twice"),                                       # bank 3 is missing, the count is right
    ({"data": [{"data": {"CERT": 3}}]}, "no meta.total")])
def test_a_page_set_that_breaks_in_the_middle_keeps_nothing_and_says_so(go, monkeypatch, second, say):
    _store(go.path, ("CERT=1:ASSET", dt.date(1984, 3, 31), 80.0))
    _web(monkeypatch, _page(3, 1, 2), second)
    before = (go.path / "fdic" / m.PARQUET).read_bytes()
    with pytest.raises(TransientError, match=say):
        m.update(None, None)
    assert (go.path / "fdic" / m.PARQUET).read_bytes() == before


@pytest.mark.parametrize("answer,error,say", [
    (404, DefinitiveError, "dead or moved.*HTTP 404"), (410, DefinitiveError, "dead or moved.*HTTP 410"),
    (500, TransientError, "HTTP 500"), (requests.Timeout("x"), TransientError, "Timeout"),
    (_page(0), DefinitiveError, "no values"),                           # a 200 that has nothing at all
    ({"home": "page"}, TransientError, "no meta.total")])
def test_a_pass_without_an_answer_is_an_error_not_no_change(go, monkeypatch, answer, error, say):
    _store(go.path, ("CERT=1:ASSET", dt.date(1984, 3, 31), 80.0))
    _web(monkeypatch, answer)
    with pytest.raises(error, match=say):
        m.update(None, None)


def test_a_quiet_pass_stays_no_change_and_asks_the_new_address(go, monkeypatch):
    _store(go.path, ("CERT=1:ASSET", dt.date(1984, 6, 30), 90.0), ("CERT=1:ASSET", dt.date(1984, 3, 31), 80.0),
           ("CERT=2:ASSET", dt.date(1984, 6, 30), 90.0))

    def fdic(p):                                                       # two pages in the one quarter that has data
        return _page(2, 1 + p["offset"]) if "[19840401 TO 19840630]" in p["filters"] else _page(0)
    urls = _web(monkeypatch, 503, fdic)                                 # one bad try, then good ones
    assert m.update(None, None).status == "no_change"
    assert {u for u, _, _ in urls} == {"https://api.fdic.gov/banks/financials"}
    assert [o for _, q, o in urls if "19840630]" in q] == [0, 1]


def test_the_window_is_asked_in_whole_quarters_without_a_gap():
    got = m._quarters_of(dt.date(2025, 11, 12), dt.date(2026, 4, 1))
    assert got == [(dt.date(2025, 11, 12), dt.date(2025, 12, 31)), (dt.date(2026, 1, 1), dt.date(2026, 3, 31)),
                   (dt.date(2026, 4, 1), dt.date(2026, 4, 1))]
