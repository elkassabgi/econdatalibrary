"""The ISTAT crawler and a write that is cut (jobs/ingest_istat_sliced.py: write_flow, file_state, _main).

A file under the final name used to count as finished. A run that was cut while it wrote one left a broken file, and the
next start skipped the flow and marked it done. No request is sent here: the catalogue and pull_flow are replaced."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobs import ingest_istat_sliced as m  # noqa: E402

STORE = {("FREQ=A:GEO=IT", dt.date(y, 12, 31)): float(y) for y in range(2000, 2026)}


class Cut(BaseException):
    """The end of the process: no except clause of the crawler sees it."""


@pytest.fixture
def crawl(tmp_path, monkeypatch):
    d = tmp_path / "istat"
    d.mkdir()
    for name, value in (("OUT_DIR", d), ("DONE_PATH", d / "_sliced_done.json"),
                        ("UNREC_PATH", d / "_sliced_unrecoverable.json")):
        monkeypatch.setattr(m, name, str(value))
    pulled = []
    monkeypatch.setattr(m, "_preflight", lambda: True)
    monkeypatch.setattr(m, "get_dataflows", lambda: [{"id": "F1", "name": "one"}, {"id": "F2", "name": "two"}])
    monkeypatch.setattr(m, "pull_flow", lambda flow, max_size: pulled.append(flow["id"]) or (dict(STORE), "full", ""))
    monkeypatch.setattr(m._pacer, "yield_to_turn", lambda *a, **k: None)
    monkeypatch.setattr(m._pacer, "describe", lambda: "pacer")
    monkeypatch.setattr(m, "RATE", 0)
    monkeypatch.setattr(sys, "argv", ["ingest_istat_sliced.py"])

    def go():
        pulled.clear()
        m._main()
        return list(pulled)
    go.dir = d
    return go


def _done(crawl):
    return json.loads((crawl.dir / "_sliced_done.json").read_text(encoding="utf-8"))


def _rows(crawl):
    return m._load_json(str(crawl.dir / m.ROWS_FILE), {})


def _cut_write(monkeypatch, crawl):
    """The process ends when half of the bytes are written."""
    real = pq.write_table

    def half(tbl, path, **kw):
        real(tbl, path, **kw)
        data = open(path, "rb").read()
        with open(path, "wb") as fh:
            fh.write(data[:len(data) // 2])
        raise Cut()
    with monkeypatch.context() as mp:
        mp.setattr(m.pq, "write_table", half)
        mp.setattr(m.os, "remove", lambda p: None)            # a killed process does not tidy up
        with pytest.raises(Cut):
            crawl()


def test_a_cut_write_leaves_no_final_file_and_the_flow_is_taken_again(crawl, monkeypatch):
    _cut_write(monkeypatch, crawl)
    assert not (crawl.dir / "F1.parquet").exists()
    left = [n for n in os.listdir(crawl.dir) if n.endswith(m.TMP_SUFFIX)]
    assert len(left) == 1                                     # the cut really happened
    assert crawl() == ["F1", "F2"]
    assert pq.read_table(crawl.dir / "F1.parquet").num_rows == len(STORE) and _done(crawl) == ["F1", "F2"]


def test_an_old_leftover_is_removed_and_a_young_one_stays(crawl):
    old, young, other = (crawl.dir / n for n in ("F1.parquet.1" + m.TMP_SUFFIX, "F2.parquet.2" + m.TMP_SUFFIX,
                                                "F3.parquet.9.abc.tmp"))
    for p in (old, young, other):
        p.write_bytes(b"x")
    t = m.time.time() - m.TMP_OLD_S - 60
    os.utime(old, (t, t))
    os.utime(other, (t, t))                                   # the updater's temporary file is not ours
    crawl()
    assert not old.exists() and young.exists() and other.exists()


@pytest.mark.parametrize("body", [b"", b"PAR1 and then nothing", None])
def test_a_broken_file_with_a_done_mark_is_taken_again(crawl, body):
    crawl()
    p = crawl.dir / "F1.parquet"
    whole = p.read_bytes()
    p.write_bytes(whole[:len(whole) // 2] if body is None else body)
    assert crawl() == ["F1"]
    assert pq.read_table(p).num_rows == len(STORE)
    assert crawl() == []


def test_a_damaged_footer_is_broken_also_when_arrow_calls_it_an_os_error(crawl, monkeypatch):
    crawl()

    def _thrift(path):
        raise OSError("Couldn't deserialize thrift: TProtocolException: Invalid data")
    monkeypatch.setattr(m.pq, "read_metadata", _thrift)
    assert m.file_state("F1", {}) == "broken"


@pytest.mark.parametrize("error", [PermissionError(13, "in use"), m.pa.lib.ArrowMemoryError("no memory")])
def test_a_file_that_cannot_be_opened_now_is_left_alone(crawl, monkeypatch, error):
    crawl()

    def _busy(path):
        raise error
    monkeypatch.setattr(m.pq, "read_metadata", _busy)
    assert crawl() == []


def test_fewer_rows_than_were_written_is_broken_and_more_is_not(crawl):
    crawl()
    assert _rows(crawl) == {"F1": len(STORE), "F2": len(STORE)}
    p = crawl.dir / "F1.parquet"
    whole = pq.read_table(p)
    pq.write_table(whole.slice(0, 5), p)
    assert crawl() == ["F1"]
    pq.write_table(m.pa.concat_tables([whole, whole.slice(0, 1)]), p)       # the updater added a period
    assert crawl() == []


def test_a_file_without_a_record_counts_by_its_footer(crawl):
    crawl()
    os.remove(crawl.dir / m.ROWS_FILE)
    assert crawl() == []


def test_a_flow_that_istat_answered_with_nothing_stays_done(crawl, monkeypatch):
    monkeypatch.setattr(m, "pull_flow", lambda flow, max_size: ({}, "full", ""))
    crawl()
    monkeypatch.setattr(m, "pull_flow", lambda flow, max_size: pytest.fail("asked again"))
    crawl()
    assert _done(crawl) == ["F1", "F2"] and not (crawl.dir / "F1.parquet").exists()


def test_list_removes_nothing(crawl, monkeypatch):
    old = crawl.dir / ("F1.parquet.1" + m.TMP_SUFFIX)
    old.write_bytes(b"x")
    t = m.time.time() - m.TMP_OLD_S - 60
    os.utime(old, (t, t))
    monkeypatch.setattr(sys, "argv", ["ingest_istat_sliced.py", "--list"])
    assert crawl() == [] and old.exists()


@pytest.mark.parametrize("rows_now, record", [(5, True), (5, False), (40, True), (40, False)])
def test_a_whole_file_stays_whole_when_the_replace_was_cut(crawl, monkeypatch, rows_now, record):
    """--only writes a flow again with fewer or more rows and the run is cut before or after the replace. The files of
    before 2026-12-24 have no record."""
    crawl()
    if not record:
        os.remove(crawl.dir / m.ROWS_FILE)
    small = {("FREQ=A:GEO=IT", dt.date(1980 + i, 12, 31)): float(i) for i in range(rows_now)}
    real = os.replace
    for cut_first in (True, False):
        def _cut(a, b):
            if str(b).endswith("F1.parquet"):
                if not cut_first:
                    real(a, b)
                raise Cut()
            real(a, b)
        with monkeypatch.context() as mp:
            mp.setattr(m.os, "replace", _cut)
            with pytest.raises(Cut):
                m.write_flow("F1", small)
        assert m.file_state("F1", _rows(crawl)) == "whole"


def test_the_first_file_has_its_record_also_when_the_run_is_cut_after_the_replace(crawl, monkeypatch):
    real = os.replace

    def _cut(a, b):
        real(a, b)
        if str(b).endswith("F1.parquet"):
            raise Cut()
    with monkeypatch.context() as mp:
        mp.setattr(m.os, "replace", _cut)
        with pytest.raises(Cut):
            m.write_flow("F1", STORE)
    assert (crawl.dir / "F1.parquet").exists() and _rows(crawl)["F1"] == len(STORE)


def test_the_record_holds_the_rows_of_the_file_that_is_there_now(crawl):
    crawl()
    more = {("FREQ=A:GEO=IT", dt.date(1980 + i, 12, 31)): float(i) for i in range(len(STORE) + 9)}
    m.write_flow("F1", more)
    assert _rows(crawl)["F1"] == len(more)
    os.remove(crawl.dir / m.ROWS_FILE)
    m.write_flow("F1", more)
    assert _rows(crawl) == {"F1": len(more)}
