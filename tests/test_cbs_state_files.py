"""The state files of the cbs_nl crawler: one that is there and cannot be read is not an empty one. Read as {}, the next save wrote
the file with one table, and CBS's times of all the others, the refusals and the operator's yes were gone (2026-12-24)."""
import json
import os
import types

import pyarrow.parquet as pq
import pytest

from jobs import ingest_cbs_nl as m
from tests.test_cbs_crawl_resume import cbs_stands_still  # noqa: F401 - a fixture
from tests.test_cbs_one_frequency import STAMP, _half, plain  # noqa: F401 - plain is a fixture
from tests.test_cbs_x_codes import _crawl
from tools import publish_local_crawl as p

DAMAGED = [b"{cut", b"", b"null", b"[]", b"\xff\xfe{}", b"\0" * 40]
OTHERS = {"A": {"upstream_modified": "2020-01-01T00:00:00", "noted": "x"}, "B": {"upstream_modified": "y", "noted": "x"}}
YEARS = {"2020JJ00": "2020", "2021JJ00": "2021"}
MUST = [m.MODIFIED_FILE, m.BROKEN_FILE, m.DEFERRED_FILE, m.ZERO_FILE, m.REFUSED_FILE, m.ACCEPT_FILE, m.REPULL_REQUEST_FILE, m.BIG_DONE_FILE]
SAVES = [(m.MODIFIED_FILE, lambda d: m.record_modified(d, "T", STAMP)), (m.BROKEN_FILE, lambda d: m.mark_broken(d, "T", 500, "why")),
         (m.DEFERRED_FILE, lambda d: m.note_deferred_repull(d, "T", STAMP, 9)), (m.ZERO_FILE, lambda d: m._note_vintage(d, m.ZERO_FILE, "T", STAMP, {})),
         (m.REFUSED_FILE, lambda d: m._clear_vintage(d, m.REFUSED_FILE, "A")), (m.REFUSED_FILE, lambda d: m.record_accepts(d, ["A"])),
         (m.ACCEPT_FILE, lambda d: m.record_accepts(d, ["A"])), (m.ACCEPT_FILE, lambda d: m.drop_accept(d, "A", "why")),
         (m.REPULL_REQUEST_FILE, lambda d: m.record_repull_requests(d, ["T"], "why")),
         (m.REPULL_REQUEST_FILE, lambda d: m.close_repull_request(d, "A", "why"))]


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(m, "REPLACE_WAIT_S", 0)


def _taken(monkeypatch, path, times=10 ** 9, error=PermissionError):
    """Another program has this file open, or the disk gives an error, for so many tries."""
    left, tries = [times], []
    real_meta = pq.read_metadata

    def held(q, real):
        if os.path.basename(str(q)) == os.path.basename(str(path)):
            tries.append(q)
            if left[0]:
                left[0] -= 1
                raise error(13 if error is PermissionError else 5, "no", str(q))
        return real(q)
    monkeypatch.setattr(m, "open", lambda q, *a, **k: held(q, lambda _q: open(q, *a, **k)), raising=False)
    monkeypatch.setattr(m.pq, "read_metadata", lambda q: held(q, real_meta))
    return tries


def test_the_reader(tmp_path):
    f = tmp_path / "s.json"
    assert m.read_state(str(f)) == {}
    f.write_text('{"a": 1}')
    assert m.read_state(str(f)) == {"a": 1}
    for raw in DAMAGED:
        f.write_bytes(raw)
        with pytest.raises(SystemExit, match="is damaged - nothing is crawled"):
            m.read_state(str(f))
        assert m.read_state(str(f), damaged_is_empty=True) == {} and f.read_bytes() == raw


@pytest.mark.parametrize("name,save", SAVES)
def test_no_save_over_a_file_that_could_not_be_read(tmp_path, monkeypatch, name, save):
    d, f = str(tmp_path), tmp_path / name
    (tmp_path / "T.parquet").write_bytes(b"held")
    (tmp_path / m.REFUSED_FILE).write_text(json.dumps({"A": {"upstream_modified": "y", "repull_rows": 3, "served_rows": 9}}))
    for raw in DAMAGED:
        f.write_bytes(raw)
        with pytest.raises(SystemExit, match="is damaged"):
            save(d)
        assert f.read_bytes() == raw
    f.write_text(json.dumps(OTHERS))
    before = f.read_bytes()
    with monkeypatch.context() as mp:
        assert _taken(mp, f) == []
        with pytest.raises(SystemExit, match="cannot be opened"):
            save(d)
    assert f.read_bytes() == before and sorted(x.name for x in tmp_path.iterdir() if x.suffix == ".tmp") == []


def test_a_file_that_is_free_again_loses_nothing(tmp_path, monkeypatch):
    f = tmp_path / m.MODIFIED_FILE
    f.write_text(json.dumps({"A": "1", "B": "2"}))
    tries = _taken(monkeypatch, f, times=m.REPLACE_TRIES - 1)
    m.record_modified(str(tmp_path), "T", STAMP)
    assert json.loads(f.read_text()) == {"A": "1", "B": "2", "T": STAMP} and len(tries) == m.REPLACE_TRIES


@pytest.mark.parametrize("name", MUST)
def test_a_pass_stops_before_the_first_request(tmp_path, monkeypatch, name):
    asked = []
    monkeypatch.setattr(m, "OUT", str(tmp_path))
    monkeypatch.setattr(m.sys, "argv", ["x"])
    monkeypatch.setattr(m, "get_catalog", lambda: asked.append(1) or [])
    m.main()
    assert asked == [1], "control: a pass without the files asks"
    (tmp_path / name).write_bytes(b"{cut")
    with pytest.raises(SystemExit, match=f"{name} is damaged"):
        m.main()
    assert asked == [1]


@pytest.mark.parametrize("error", [PermissionError, OSError])
@pytest.mark.parametrize("name", ["T.ckpt.json", "T.part0.parquet", "T.repull.json"])
def test_a_half_finished_table_is_not_thrown_away_because_a_file_is_in_use(tmp_path, monkeypatch, name, error):
    if name == "T.repull.json":                                      # a held table, half way to its new version
        _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})
        m.record_modified(str(tmp_path), "T", "2025-01-01T00:00:00")
        m.begin_repull(str(tmp_path), "T", STAMP)
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    with monkeypatch.context() as mp:
        _taken(mp, name, error=error)
        with pytest.raises(SystemExit, match="cannot be opened"):
            _crawl(tmp_path, mp, "Perioden", "TimeDimension", YEARS)
    assert (tmp_path / "T.ckpt.json").exists() and (tmp_path / "T.part0.parquet").exists()
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    assert [r[2] for r in got] == [9.0, 1.0], "the next pass goes on from the checkpoint"


@pytest.mark.parametrize("name", ["T.ckpt.json", "T.repull.json", m.SCHEMA_FAIL_FILE])
def test_a_damaged_file_of_one_table_costs_only_that_table(tmp_path, monkeypatch, name):
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    (tmp_path / name).write_bytes(b"\0" * 40)
    got = _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    assert [r[2] for r in got] == ([0.0, 1.0] if name == "T.ckpt.json" else [9.0, 1.0])


@pytest.mark.parametrize("raw", [b"", b"PAR1" + b"\0" * 40, b"PAR1" + b"\xff" * 40 + (40).to_bytes(4, "little") + b"PAR1"])
def test_a_damaged_part_costs_only_that_table(tmp_path, monkeypatch, raw):
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    (tmp_path / "T.part0.parquet").write_bytes(raw)
    with pytest.raises(ValueError):
        m.parquet_meta(str(tmp_path / "T.part0.parquet"))
    assert [r[2] for r in _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)] == [0.0, 1.0]


def test_one_error_of_the_disk_is_not_a_damaged_part(tmp_path, monkeypatch):
    """The first look fails and the second one is good: pyarrow gives the same class for a damaged file."""
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    _taken(monkeypatch, "T.part0.parquet", times=1, error=OSError)
    assert [r[2] for r in _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)] == [9.0, 1.0]


@pytest.mark.parametrize("old,alive,gone", [(True, False, True), (False, False, False), (True, True, False)])
def test_a_marker_of_an_ended_process_does_not_stay_for_ever(tmp_path, monkeypatch, old, alive, gone):
    """Ended after the stamp and before the end of the marker. A marker that can still be somebody's work stays."""
    d = str(tmp_path)
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    m.begin_repull(d, "T", STAMP)
    if old:
        os.utime(tmp_path / "T.repull.json", (1, 1))
    monkeypatch.setattr(m, "marker_owner_alive", lambda *_a: alive)
    before = (tmp_path / "T.parquet").read_bytes()
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    assert (tmp_path / "T.repull.json").exists() is not gone and (tmp_path / "T.parquet").read_bytes() == before


@pytest.mark.parametrize("said", [STAMP, ""])
def test_an_unfinished_crawl_of_a_newer_version_stays(tmp_path, monkeypatch, said):
    """CBS's list has an older time for once, or none: the parts of the newer version are not thrown away."""
    d = str(tmp_path)
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    m.begin_repull(d, "T", "2026-02-01T00:00:00")
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    names = ["T.repull.json", "T.ckpt.json", "T.part0.parquet"]
    for n in names:
        os.utime(tmp_path / n, (1, 1))
    m.ingest_table("T", "t", d, said)
    assert all((tmp_path / n).exists() for n in names)


@pytest.mark.parametrize("held", [False, True])
def test_a_stop_between_the_table_and_its_stamp(tmp_path, monkeypatch, held):
    if held:
        _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", {"2020JJ00": "2020"})
    (tmp_path / m.MODIFIED_FILE).write_text(json.dumps({"A": "x", **({"T": "2020-01-01T00:00:00"} if held else {})}))
    with monkeypatch.context() as mp:
        real = m.record_modified
        mp.setattr(m, "record_modified", lambda *a: (_taken(mp, m.MODIFIED_FILE), real(*a)))
        with pytest.raises(SystemExit, match="cannot be opened"):
            _crawl(tmp_path, mp, "Perioden", "TimeDimension", YEARS)
    assert len(_crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)) == 2
    assert m.load_modified(str(tmp_path)) == {"A": "x", "T": STAMP} and not list(tmp_path.glob("T.*.json"))


@pytest.mark.parametrize("error", [PermissionError, OSError])
def test_a_held_file_in_use_does_not_change_the_keys_or_open_the_floor(tmp_path, monkeypatch, error):
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    held = str(tmp_path / "T.parquet")
    with monkeypatch.context() as mp:
        _taken(mp, held, error=error)
        with pytest.raises(SystemExit, match="cannot be opened"):
            m.held_plain_family(held)
    assert m.held_plain_family(held) == "JJ" and m.held_plain_family(held + "x") == ""
    m.record_repull_requests(str(tmp_path), ["T"], "test")
    real, seen = m.parquet_meta, []

    def second_time(q):                                              # good for the keys, in use at the replacement
        if q == held:
            seen.append(q)
            if len(seen) == 2:
                _taken(monkeypatch, held, error=error)
        return real(q)
    monkeypatch.setattr(m, "parquet_meta", second_time)
    before = (tmp_path / "T.parquet").read_bytes()
    with pytest.raises(SystemExit, match="cannot be opened"):
        _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    assert (tmp_path / "T.parquet").read_bytes() == before


def test_an_error_while_the_parts_are_joined_keeps_them(tmp_path, monkeypatch):
    _half(tmp_path, rule=m.DATE_RULE, plain="JJ")
    with monkeypatch.context() as mp:
        def broken(*_a, **_k):
            raise OSError(5, "no")
        mp.setattr(m.pq, "read_table", broken)
        with pytest.raises(OSError):
            _crawl(tmp_path, mp, "Perioden", "TimeDimension", YEARS)
    assert (tmp_path / "T.part0.parquet").exists() and (tmp_path / "T.ckpt.json").exists() and not (tmp_path / "T.parquet").exists()
    assert [r[2] for r in _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)] == [9.0, 1.0]


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses a second open")
def test_a_real_lock_of_windows(tmp_path, monkeypatch):
    import ctypes
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.restype = ctypes.c_void_p
    _crawl(tmp_path, monkeypatch, "Perioden", "TimeDimension", YEARS)
    for name, read in ((m.MODIFIED_FILE, m.read_state), ("T.parquet", m.held_plain_family)):
        f = str(tmp_path / name)
        h = k.CreateFileW(f, 0x80000000, 0, None, 3, 0, None)                            # shared with nobody
        assert h and h != ctypes.c_void_p(-1).value
        try:
            with pytest.raises(SystemExit, match="cannot be opened"):
                read(f)
        finally:
            k.CloseHandle(ctypes.c_void_p(h))
        assert read(f)


def test_the_publish_tool_does_not_take_unreadable_times_as_none(tmp_path):
    job = types.SimpleNamespace(stamps=None, folder=str(tmp_path))
    assert p.Publisher.publisher_stamp(job, "T") is None
    (tmp_path / m.MODIFIED_FILE).write_bytes(b"{cut")
    job.stamps = None
    with pytest.raises(SystemExit, match="is damaged"):
        p.Publisher.publisher_stamp(job, "T")
