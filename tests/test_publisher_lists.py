"""A loader asks the publisher for its list of tables on every pass. A list that lies on the disk never replaces it.

ksh_stadat, statfin, stat_slovenia and ecb read `_catalog.json` and asked only when there was none. A cloud runner has
none. On a disk that stays, the first list would be the last one, and every pass would read as clean. The lists of
hagstofa, stat_estonia, stat_latvia, cso and ksh_stadat were written in place: a cut write stopped the source."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from core import atomic  # noqa: E402
from updater.errors import TransientError  # noqa: E402
from updater.strategies.fetchers import _common, ecb, ksh_stadat, stat_slovenia, statfin  # noqa: E402

UNIT = types.SimpleNamespace(source_id="x", key="x/_all", config={})


class Cut(BaseException):
    """The process is stopped: no `except Exception` sees it."""


@pytest.fixture(autouse=True)
def here(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr("time.sleep", lambda s: None)
    for m in (ecb, ksh_stadat, stat_slovenia, statfin):
        monkeypatch.setattr(m.config, "source_dir", lambda source: str(tmp_path))


def _store(path, key, **more):
    pq.write_table(pa.table({"series_key": [key], "obs_date": pa.array([dt.date(2020, 1, 1)], pa.date32()),
                             "value": [1.0], **more}), path)


class _Answer:
    status_code = 200

    def __init__(self, body):
        self.body = body

    def json(self):
        return self.body


# ------------------------------------------------------------------------------------------------ the four loaders
class _Statfin:
    old = json.dumps([{"path": "aaa/old.px", "id": "old.px", "text": ""}])

    def __init__(self, d, mp):
        _store(d / "aaa.parquet", "aaa:old.px:C=x")
        self.asked, self.tables = [], []

        def get(url, timeout=None):
            if self.tables is None:
                raise statfin.requests.ConnectionError("planted")
            here = url[len(statfin.BASE):].strip("/")
            return _Answer([{"id": t, "type": "t"} for t in self.tables] if here == "aaa" else
                           [{"id": "aaa", "type": "l"}])
        mp.setattr(statfin, "_session", lambda: types.SimpleNamespace(get=get))
        mp.setattr(statfin, "_query_table", lambda sess, path, since: self.asked.append(path) or (
            [(path.replace("/", ":") + ":C=x", dt.date(2020, 1, 1), 1.0)], "data"))

    def run(self, tables):
        self.asked.clear()
        self.tables = tables and [f"{t}.px" for t in tables]
        res = statfin.update(UNIT, None)
        return res, sorted({p.split("/")[1][:-3] for p in self.asked})


class _Slovenia:
    old = json.dumps([{"id": "old.px"}])

    def __init__(self, d, mp):
        _store(d / "old.parquet", "SI:old:C=x")
        self.asked, self.tables = [], []

        def get(url, timeout=None):
            if self.tables is None:
                raise stat_slovenia.requests.ConnectionError("planted")
            return _Answer([{"id": f"{t}.px", "type": "t"} for t in self.tables])
        mp.setattr(stat_slovenia, "_out_dir", lambda: str(d))
        mp.setattr(stat_slovenia, "_session", lambda: types.SimpleNamespace(get=get))
        mp.setattr(stat_slovenia, "_get_meta", lambda sess, tid: self.asked.append(tid[:-3]) or {
            "title": "t", "variables": [{"code": "C", "values": ["x"]}, {"code": "Tid", "values": ["2000"], "time": True}]})
        mp.setattr(stat_slovenia, "_post_query", lambda sess, tid, body: None)

    def run(self, tables):
        self.asked.clear()
        self.tables = tables
        res = stat_slovenia.update(UNIT, None)
        return res, sorted(set(self.asked))


class _Ecb:
    """The files say which flows are asked, so the new table is a held file whose flow the old list lacks."""
    old = json.dumps({"flows": [{"agency": "ECB", "id": "old", "version": "1.0", "dsd": "D", "dsd_agency": "ECB",
                                 "dsd_version": "1.0"}]})

    def __init__(self, d, mp):
        for t in ("old", "new"):
            _store(d / f"ECB__{t}__A.parquet", "A.B", freq=["A"])
        self.asked = []
        self.version = "1.0"

        def get(url, *a, **k):
            if self.tables is None:
                raise TransientError("planted")
            ns = ecb.NS["str"]
            flows = "".join(f'<s:Dataflow agencyID="ECB" id="{t}" version="{self.version}"><s:Structure><Ref id="D" '
                            f'agencyID="ECB" version="{self.version}"/></s:Structure></s:Dataflow>' for t in self.tables)
            return f'<x xmlns:s="{ns}">{flows}</x>'.encode()

        def plan(flow, decoded, keys):
            self.asked.append((flow["id"], flow["dsd_version"]))
            raise TransientError("stop here")
        mp.setattr(ecb, "_http_get", get)
        mp.setattr(ecb, "_build_path_key", plan)

    def run(self, tables):
        self.asked.clear()
        self.tables = tables
        res = ecb.update(UNIT, None)
        return res, sorted(t for t, _ in self.asked)


LOADERS = {"statfin": _Statfin, "stat_slovenia": _Slovenia, "ecb": _Ecb}


@pytest.mark.parametrize("name", LOADERS)
def test_a_new_table_is_found_although_an_old_list_lies_on_the_disk(name, tmp_path, monkeypatch):
    (tmp_path / "_catalog.json").write_text(LOADERS[name].old)
    x = LOADERS[name](tmp_path, monkeypatch)
    assert x.run(["old", "new"])[1] == ["new", "old"]
    assert (tmp_path / "_catalog.json").read_text() == LOADERS[name].old, "the catalogue tools keep titles in it"


@pytest.mark.parametrize("name", LOADERS)
def test_every_pass_asks_again(name, tmp_path, monkeypatch):
    x = LOADERS[name](tmp_path, monkeypatch)
    x.run(["old"])
    res, asked = x.run(["old", "new"])
    assert asked == ["new", "old"] and "list did not come" not in (res.error or "")


@pytest.mark.parametrize("name", LOADERS)
def test_after_a_failed_request_the_last_list_is_used_and_the_pass_is_partial(name, tmp_path, monkeypatch):
    x = LOADERS[name](tmp_path, monkeypatch)
    x.run(["old", "new"])
    res, asked = x.run(None)
    day = dt.datetime.now(dt.timezone.utc).strftime("%Y-")
    assert asked == ["new", "old"] and res.status == "partial"
    assert "the publisher's list did not come" in res.error and f"the list of {day}" in res.error, res.error


@pytest.mark.parametrize("name", LOADERS)
def test_a_list_without_a_date_is_not_used_after_a_failed_request(name, tmp_path, monkeypatch):
    (tmp_path / "_catalog.json").write_text(LOADERS[name].old)
    x = LOADERS[name](tmp_path, monkeypatch)
    with pytest.raises(TransientError, match="planted"):
        x.run(None)
    assert x.asked == []


CYCLES = ("statfin", "stat_slovenia")


@pytest.mark.parametrize("name", CYCLES)
def test_a_long_outage_of_the_list_never_ends_in_a_clean_pass_that_asked_nothing(name, tmp_path, monkeypatch):
    """Every pass of the outage asks the held tables and is partial; the pass that gets the list back asks each again."""
    x = LOADERS[name](tmp_path, monkeypatch)
    x.run(["old"])
    done = json.loads((tmp_path / "_cycle.json").read_text())["completed_utc"]
    monkeypatch.setattr(_common, "_utc_z", lambda: "2099-01-01T00:00:00Z")      # a close would be seen
    for _ in range(3):
        res, asked = x.run(None)
        assert (asked, res.status) == (["old"], "partial")
        cycle = json.loads((tmp_path / "_cycle.json").read_text())
        assert cycle["completed_utc"] == done and cycle["from_old_list"] == cycle["visited"] != []
    res, asked = x.run(["old", "new"])
    assert asked == ["new", "old"] and res.status in ("ok", "no_change"), res.error
    assert "from_old_list" not in json.loads((tmp_path / "_cycle.json").read_text())


def test_the_rule_for_what_is_owed_after_a_kept_list():
    owed = _common.owed_by_list
    # the list came: only what a kept list gave is owed again
    assert owed("abc", {"a", "b"}, ["b"], set(), False, False) == ({"a"}, set())
    # the list is away and work is left: go on
    assert owed("abc", {"a", "b"}, ["b"], set(), True, False) == ({"a", "b"}, {"b"})
    # the list is away and nothing is left, or only a unit that fails each time: begin again
    assert owed("abc", {"a", "b", "c"}, ["b"], set(), True, False) == (set(), set())
    assert owed("abc", {"a", "b"}, ["b"], {"c"}, True, False) == (set(), set())
    # a rest goes on: its end is a date
    assert owed("abc", {"a", "b"}, [], {"c"}, True, True) == ({"a", "b"}, set())


def test_a_pass_with_a_kept_list_begins_no_rest_over_a_unit_that_always_fails(tmp_path):
    def one(old_list, bad=True):
        tally = _common.Tally()
        tally.old_list = old_list
        if old_list:
            tally.transient_unit("the list")
        cycle, asked = _common.RotationCycle(str(tmp_path), ["a", "b"], sweep_days=25, old_list=old_list), []
        for u in "ab":
            if cycle.done(u):
                continue
            asked.append(u)
            cycle.begin(u)
            if u == "b" and bad:
                tally.transient_unit(u)
            cycle.visit(u, failed=u == "b" and bad)
        closed = cycle.close_if_complete(tally)
        return "".join(asked), closed, bool(tally.rest)
    assert one(True) == ("ab", False, False)
    assert one(True) == ("b", False, False)                  # b fails for the second time: quarantined
    assert one(True) == ("ab", False, False)                 # nothing else was owed: all again, and no rest
    assert one(False) == ("ab", True, True)                  # the list is back: a is asked again, then the rest
    assert one(True) == ("b", False, True)                   # a rest that runs goes on, also without the list


def test_ecb_takes_the_structure_version_of_now_and_counts_a_flow_that_left_the_list(tmp_path, monkeypatch):
    x = _Ecb(tmp_path, monkeypatch)
    x.run(["old", "new"])
    x.version = "2.0"
    res, asked = x.run(["new"])
    assert x.asked == [("new", "2.0")] and "1 held, not in the publisher's list" in res.error, res.error


@pytest.mark.parametrize("answer", [b"<html>", b"<x/>"])
def test_ecb_an_answer_without_flows_is_no_list(tmp_path, monkeypatch, answer):
    monkeypatch.setattr(ecb, "_http_get", lambda *a, **k: answer)
    with pytest.raises(TransientError, match="ecb dataflow list"):
        ecb._ask_flows()


# ------------------------------------------------------------------------------------------------ the helper
@pytest.mark.parametrize("text", ["{x", "[]", "null", '{"asked": "2026-01-01T00:00:00Z", "list": []}'])
def test_a_broken_kept_list_leaves_the_error(tmp_path, text):
    (tmp_path / _common.KEPT_LIST).write_text(text)

    def ask():
        raise TransientError("planted")
    with pytest.raises(TransientError, match="planted"):
        _common.publisher_list(str(tmp_path), ask, _common.Tally(), "x")


def test_a_store_read_that_fails_does_not_stop_a_pass_that_has_the_publishers_list(tmp_path, monkeypatch):
    from updater import blob

    def down(path):
        raise OSError("store down")

    def ask():
        raise TransientError("planted")
    monkeypatch.setattr(blob, "read_bytes", down)
    tally = _common.Tally()
    assert _common.publisher_list(str(tmp_path), lambda: ["a"], tally, "x") == ["a"] and not tally.old_list
    with pytest.raises(TransientError, match="planted"):
        _common.publisher_list(str(tmp_path), ask, tally, "x")


@pytest.mark.parametrize("call", ["read_bytes", "write_bytes_atomic"])
def test_the_hard_limit_of_the_unit_is_not_swallowed(tmp_path, monkeypatch, call):
    from updater import blob, orchestrate

    def limit(*a):
        raise orchestrate.UnitTimeout("limit")
    monkeypatch.setattr(blob, call, limit)
    with pytest.raises(orchestrate.UnitTimeout):
        _common.publisher_list(str(tmp_path), lambda: ["a"], _common.Tally(), "x")


def test_a_shorter_list_is_said(tmp_path, capsys):
    _common.publisher_list(str(tmp_path), lambda: ["a", "b"], _common.Tally(), "x")
    _common.publisher_list(str(tmp_path), lambda: ["a"], _common.Tally(), "x")
    assert "has 1 entries" in (out := capsys.readouterr().out) and "had 2)" in out


def test_ksh_a_run_of_the_job_leaves_the_snapshot(tmp_path, monkeypatch):
    ig = ksh_stadat.ig
    monkeypatch.setattr(ig, "OUT", str(tmp_path))
    monkeypatch.setattr(ig, "CATALOG_FILE", str(tmp_path / "_catalog.json"))
    (tmp_path / "_catalog.json").write_text('[{"id": "june"}]')
    _toc(monkeypatch, {"gdp0001": "2026-12-01T00:00:00Z"})
    assert [t["id"] for t in ig.load_catalog()] == ["gdp0001"]
    assert (tmp_path / "_catalog.json").read_text() == '[{"id": "june"}]'


def test_an_empty_answer_does_not_replace_the_kept_list(tmp_path):
    _common.publisher_list(str(tmp_path), lambda: ["a"], _common.Tally(), "x")
    before = (tmp_path / _common.KEPT_LIST).read_text()
    assert _common.publisher_list(str(tmp_path), lambda: [], _common.Tally(), "x") == []
    assert (tmp_path / _common.KEPT_LIST).read_text() == before


def test_a_list_that_cannot_be_kept_is_used_all_the_same(tmp_path, monkeypatch, capsys):
    from updater import blob
    monkeypatch.setattr(blob, "write_bytes_atomic", lambda p, d: (_ for _ in ()).throw(OSError("full")))
    assert _common.publisher_list(str(tmp_path), lambda: ["a"], _common.Tally(), "x") == ["a"]
    assert "was not written" in capsys.readouterr().out


# ------------------------------------------------------------------------------------------------ ksh_stadat
def _toc(monkeypatch, tables):
    ig = ksh_stadat.ig
    monkeypatch.setattr(ig, "get_bytes", lambda url: None if tables is None else json.dumps(
        {"tables": [{"id": t, "updatedAt": d} for t, d in tables.items()]}).encode())


def test_ksh_sees_a_new_table_and_a_new_date_although_an_old_list_lies_on_the_disk(tmp_path, monkeypatch):
    ig = ksh_stadat.ig
    monkeypatch.setattr(ig, "OUT", str(tmp_path))
    monkeypatch.setattr(ig, "CATALOG_FILE", str(tmp_path / "_catalog.json"))
    old = {"gdp0001": "2026-01-01T00:00:00Z"}
    snapshot = json.dumps([{"id": t, "updatedAt": d} for t, d in old.items()])
    (tmp_path / "_catalog.json").write_text(snapshot)
    _toc(monkeypatch, old)
    first = ksh_stadat.current_vintage(None)
    _toc(monkeypatch, {"gdp0001": "2026-12-01T00:00:00Z"})
    second = ksh_stadat.current_vintage(None)
    _toc(monkeypatch, {"gdp0001": "2026-12-01T00:00:00Z", "gdp0002": "2026-12-01T00:00:00Z"})
    assert len({first, second, ksh_stadat.current_vintage(None)}) == 3
    assert [t["id"] for t in ksh_stadat._catalog(raise_transient=True)] == ["gdp0001", "gdp0002"]
    assert (tmp_path / "_catalog.json").read_text() == snapshot, "the seed tool reads it as the backfill's snapshot"
    (tmp_path / "_catalog.json").unlink()
    ksh_stadat._catalog(raise_transient=True)
    assert not (tmp_path / "_catalog.json").exists(), "a list of today would be read as that snapshot"
    _toc(monkeypatch, None)
    assert ksh_stadat.current_vintage(None) is None
    with pytest.raises(TransientError):
        ksh_stadat._catalog(raise_transient=True)


# ------------------------------------------------------------------------------------------------ the lists of the jobs
def _hagstofa(mp):
    from jobs import ingest_hagstofa as m
    mp.setattr(m, "get_json", lambda url: [{"dbid": "A"}] if url == m.BASE else [{"id": "T.px", "type": "t"}])
    return m, m.crawl_catalog


def _estonia(mp):
    from jobs import ingest_stat_estonia as m
    mp.setattr(m, "get_json", lambda url: [{"id": "T.px", "type": "t"}])
    return m, m.crawl_catalog


def _latvia(mp):
    from jobs import ingest_stat_latvia as m
    mp.setattr(m, "get_json", lambda url: [{"id": "T.px", "type": "t"}])
    return m, m.crawl_catalog


def _cso(mp):
    from jobs import ingest_cso_ireland as m
    mp.setattr(m.cso_search, "by_subject", lambda headers: m.cso_search.Found(rows={"T": {"MtrCode": "T"}}, asked=1))
    return m, m.build_catalog


def _ksh(mp):
    _toc(mp, {"gdp0001": "2026-01-01T00:00:00Z"})
    return ksh_stadat.ig, ksh_stadat.ig.load_catalog


JOBS = {"hagstofa": _hagstofa, "stat_estonia": _estonia, "stat_latvia": _latvia, "cso": _cso, "ksh_stadat": _ksh}


@pytest.fixture(params=JOBS)
def job(request, tmp_path, monkeypatch):
    m, crawl = JOBS[request.param](monkeypatch)
    monkeypatch.setattr(m, "OUT", str(tmp_path))
    monkeypatch.setattr(m, "CATALOG_FILE", str(tmp_path / "_catalog.json"))
    return crawl, tmp_path / "_catalog.json"


def test_a_cut_write_leaves_no_part_of_a_list(job, monkeypatch):
    crawl, path = job

    def cut(tmp, dest, *a, **k):
        assert json.loads(open(tmp, encoding="utf-8").read()) and dest == str(path)
        raise Cut()
    with monkeypatch.context() as mp:
        mp.setattr(atomic, "atomic_replace", cut)
        with pytest.raises(Cut):
            crawl()
    assert os.listdir(path.parent) == []
    assert crawl() and json.loads(path.read_text(encoding="utf-8")) and os.listdir(path.parent) == [path.name]


@pytest.mark.parametrize("text", ['[{"id": "T', "", "[]"])
def test_a_broken_or_empty_list_is_made_again(job, text):
    crawl, path = job
    path.write_text(text)
    got = crawl()
    assert got and json.loads(path.read_text(encoding="utf-8")) == got


@pytest.mark.parametrize("name", ["hagstofa", "stat_estonia", "stat_latvia"])
def test_an_empty_crawl_is_not_kept(name, tmp_path, monkeypatch):
    m, crawl = JOBS[name](monkeypatch)
    monkeypatch.setattr(m, "OUT", str(tmp_path))
    monkeypatch.setattr(m, "CATALOG_FILE", str(tmp_path / "_catalog.json"))
    real = m.get_json
    monkeypatch.setattr(m, "get_json", lambda url: real(url) if url == getattr(m, "BASE") and name == "hagstofa" else None)
    assert crawl() == [] and os.listdir(tmp_path) == []
