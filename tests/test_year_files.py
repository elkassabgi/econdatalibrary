"""core/year_files.py and tools/year_files.py: the files by year of a table that is too large for one public file. Every list
that is made here is read by api/year_answers.py, the Python form of the worker's reader (one fixture binds the two)."""
import contextlib
import csv
import datetime as dt
import gzip
import io
import json
import os
import sqlite3
import sys
import types

import duckdb
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "api"), os.path.join(ROOT, "tools", "selfhost")]
import year_answers  # noqa: E402
from blobstore import BlobStore  # noqa: E402

from core import csv_proof, licence_targets as lt, year_files as yf  # noqa: E402
from tools import guard_heartbeat, year_files as tool  # noqa: E402
from updater import blob, send_digest  # noqa: E402

SID = "eurostat:some_table"
UTC = dt.timezone.utc
NOW = dt.datetime(2027, 1, 10, 12, tzinfo=UTC)


def _store_file(path, rows, date="DATE"):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t (series_id VARCHAR, obs_date {date}, value DOUBLE)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?)", rows)
    con.execute(f"COPY t TO '{str(path).replace(os.sep, '/')}' (FORMAT PARQUET)")
    con.close()


def _build(tmp_path, rows, limit=100, date="DATE", name="work"):
    src, work = tmp_path / f"{name}.parquet", tmp_path / name
    work.mkdir()
    _store_file(src, rows, date)
    con = duckdb.connect()
    try:
        return yf.build(con, yf._q(str(src)), "series_id", '"series_id" IS NOT NULL', str(work), limit=limit, say=lambda *a, **k: None)
    finally:
        con.close()


def _text(f):
    with gzip.open(f["path"], "rb") as fh:
        return fh.read().decode()


def _rows(files):
    return [r for f in files for r in list(csv.reader(io.StringIO(_text(f))))[1:]]


@pytest.fixture
def store(tmp_path, monkeypatch):
    """The store of the own server, before the switch, so that no lock is taken."""
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(csv_proof, "refuse_missing_for", lambda sid, bucket: [])
    BlobStore(str(tmp_path / "blobs"), create=True)
    return blob.SelfhostBlob(str(tmp_path / "blobs"))


class Served:
    """The store as api/year_answers.py reads it."""

    def __init__(self, store):
        self.of = year_answers.Store("")
        self.of.read = lambda key: (lambda b: gzip.decompress(b) if b and b[:2] == b"\x1f\x8b" else b)(store.get(key))

    def list(self):
        return self.of.year_list(SID)

    def ask(self, **qs):
        return year_answers.answer(self.of, SID, {k: [v] for k, v in qs.items()}, None, None)


YEARS = [("b", "2020-05-01", 2.0), ("a", "2020-01-01", 1.5), ("a", "2021-01-01", None), ("", "2021-01-01", 4.0), ("a", None, 7.0)]


# ── the build ──
def test_one_file_for_each_year_with_every_row(tmp_path):
    files = _build(tmp_path, YEARS)
    assert [(f["year"], f["rows"], f["first_date"], f["last_date"]) for f in files] == [
        ("2020", 2, "2020-01-01", "2020-05-01"), ("2021", 2, "2021-01-01", "2021-01-01"), ("none", 1, None, None)]
    assert _text(files[0]) == "series_id,obs_date,value\na,2020-01-01,1.5\nb,2020-05-01,2.0\n"
    assert _text(files[1]) == "series_id,obs_date,value\n,2021-01-01,4.0\na,2021-01-01,\n", "an empty key is an empty field"
    assert _text(files[2]) == "series_id,obs_date,value\na,,7.0\n"
    assert not os.path.exists(tmp_path / "work" / "parts")


def test_the_same_rows_in_another_order_give_the_same_text(tmp_path):
    rows = [("a", "2020-01-01", float(v)) for v in range(9)] + YEARS          # nine rows with one key and one date
    one, two = _build(tmp_path, rows, name="one"), _build(tmp_path, rows[::-1], name="two")
    assert [f["sha256"] for f in one] == [f["sha256"] for f in two]


def test_a_large_year_is_given_by_month_and_a_large_month_in_pieces_of_whole_series(tmp_path):
    rows = [(f"k{i}", f"2020-01-{d:02}", 1.0) for i in range(5) for d in range(1, 5)] + [("k0", "2020-02-01", 1.0), ("k0", "2019-01-01", 1.0)]
    files = _build(tmp_path, rows, limit=9)
    assert [(yf.file_name(f), f["rows"]) for f in files] == [
        ("2019.csv", 1), ("2020-01_p1.csv", 8), ("2020-01_p2.csv", 4), ("2020-01_p3.csv", 8), ("2020-02.csv", 1)]
    assert [(f["first_key"], f["last_key"]) for f in files if "piece" in f] == [("k0", "k1"), ("k2", "k2"), ("k3", "k4")]
    assert sorted(r[:2] for r in _rows(files)) == sorted([k, d] for k, d, _ in rows)


def test_a_large_year_of_a_yearly_table_is_given_in_pieces_and_a_series_is_never_cut(tmp_path):
    rows = [(f"k'{i}", "2020-01-01", 1.0) for i in range(5)]
    files = _build(tmp_path, rows, limit=2)
    assert [f["rows"] for f in files] == [2, 2, 1] and "month" not in files[0]
    with pytest.raises(yf.NotRight, match="a series is not cut"):
        _build(tmp_path, [("a", "2020-01-01", float(v)) for v in range(3)], limit=2, name="long")


@pytest.mark.parametrize("rows, date, words", [
    ([("a", "2020-01-01", None), ("b", "2020-01-01", None)], "DATE", "values are empty"),
    ([("a", "2020-01-01", 1.0), ("a", "2020Q2", 1.0)], "VARCHAR", "not year-month-day"),
    ([("a", "2020-13-01", 1.0)], "VARCHAR", "not year-month-day"),
])
def test_a_table_that_is_not_right_is_not_built(tmp_path, rows, date, words):
    with pytest.raises(yf.NotRight, match=words):
        _build(tmp_path, rows, date=date)


def test_a_split_that_loses_a_row_is_seen(tmp_path):
    """The same count with another row is seen too: the sum over the content differs."""
    _store_file(tmp_path / "s.parquet", YEARS)

    class Loses:
        def __init__(self, change):
            self.con, self.change = duckdb.connect(), change

        def execute(self, sql):
            if sql.startswith("COPY") and "PARTITION_BY" in sql:
                sql = sql.replace("SELECT k, obs_date, value, d,", self.change)
            return self.con.execute(sql)
    for i, change in enumerate(("SELECT DISTINCT ON (d) k, obs_date, value, d,", "SELECT k, obs_date, value + 1 AS value, d,")):
        (tmp_path / f"w{i}").mkdir()
        with pytest.raises(yf.NotRight, match="does not hold the rows"):
            yf.build(Loses(change), yf._q(str(tmp_path / "s.parquet")), "series_id", "true", str(tmp_path / f"w{i}"))


# ── the list ──
def _publish(store, tmp_path, rows, now, name, **kw):
    files = _build(tmp_path, rows, name=name)
    return yf.publish(store, SID, files, str(tmp_path / name), now, store_md5="m", say=lambda *a, **k: None, **kw)


def test_the_reader_accepts_the_list_and_gives_the_files(store, tmp_path):
    _publish(store, tmp_path, YEARS, NOW, "one", exception="Rows of the total are not here.")
    doc = Served(store).list()
    assert doc["rows"] == 5 and (doc["start_date"], doc["end_date"]) == ("2020-01-01", "2021-01-01")
    status, body, head = Served(store).ask(year="2020")
    assert status == 200 and body.decode().count("\n") == 3 and "2020" in head["Content-Disposition"]
    assert Served(store).ask(year="none")[0] == 200


def test_the_reader_accepts_a_list_with_months_and_pieces(store, tmp_path):
    rows = [(f"k{i}", f"2020-01-{d:02}", 1.0) for i in range(3) for d in (1, 2)] + [("k0", "2020-02-01", 1.0)]
    files = _build(tmp_path, rows, limit=4)
    yf.publish(store, SID, files, str(tmp_path / "work"), NOW, store_md5="m")
    assert Served(store).list() and Served(store).ask(year="2020", month="01", piece="2")[0] == 200


def test_planted_a_missing_store_file_stops_the_upload(store, tmp_path, monkeypatch):
    monkeypatch.setattr(csv_proof, "refuse_missing_for", lambda sid, bucket: (_ for _ in ()).throw(SystemExit(2)))
    with pytest.raises(SystemExit):
        _publish(store, tmp_path, YEARS, NOW, "one")
    assert store.list_keys("year_files/") == []


def test_a_file_keeps_its_address_while_its_text_is_the_same(store, tmp_path):
    old = _publish(store, tmp_path, YEARS, NOW, "one")
    put = []
    new = _publish(store, tmp_path, YEARS + [("c", "2021-01-01", 1.0)], NOW + dt.timedelta(days=1), "two",
                   put=lambda s, k, p: (put.append(k), s.put_gzip_file(k, p)))
    assert [f["version"] for f in new["files"]] == [old["version"], new["version"], old["version"]] and len(put) == 1
    kept = json.loads(store.get(f"{yf.folder(SID)}lists/{old['version']}.json"))
    assert kept["replaced"] == new["version"] and Served(store).ask(year="2021", v=old["version"])[0] == 200


@pytest.mark.parametrize("fault", ["put", "read back", "list"])
def test_a_fault_leaves_the_old_list_and_its_files(store, tmp_path, monkeypatch, fault):
    old = _publish(store, tmp_path, YEARS, NOW, "one")

    def put(s, k, p):
        if fault == "put":
            raise OSError("no")
        if fault == "read back":
            other = tmp_path / "other.gz"
            other.write_bytes(gzip.compress(b"series_id,obs_date,value\nx,2021-01-01,9\n"))
            p = str(other)
        s.put_gzip_file(k, p)
    if fault == "list":
        real = store.put_atomic
        monkeypatch.setattr(store, "put_atomic", lambda k, b: real(k, b) if not k.endswith("/list.json") else (_ for _ in ()).throw(OSError("no")))
    with pytest.raises((OSError, yf.NotRight)):
        _publish(store, tmp_path, YEARS + [("c", "2021-01-01", 1.0)], NOW + dt.timedelta(days=1), "two", put=put)
    assert Served(store).list()["version"] == old["version"]
    assert all(Served(store).ask(year=f["year"])[0] == 200 for f in old["files"])


def test_a_clock_that_runs_back_is_refused(store, tmp_path):
    _publish(store, tmp_path, YEARS, NOW, "one")
    with pytest.raises(yf.NotRight, match="clock"):
        _publish(store, tmp_path, YEARS, NOW, "two")


def test_what_nobody_can_ask_for_is_removed_after_seven_days(store, tmp_path):
    old = _publish(store, tmp_path, YEARS, NOW, "one")
    new = _publish(store, tmp_path, YEARS + [("c", "2021-01-01", 1.0)], NOW + dt.timedelta(days=1), "two")
    store.put_atomic(yf.folder(SID) + "notes.txt", b"not ours")
    left = f"{yf.folder(SID)}20270105T000000Z/2020.csv"                        # a build that stopped before its list
    store.put_atomic(left, b"x")
    assert yf.not_needed(store, SID, NOW + dt.timedelta(days=6)) == [left]
    gone = yf.not_needed(store, SID, NOW + dt.timedelta(days=9))
    assert gone == sorted([left, f"{yf.folder(SID)}{old['version']}/2021.csv", f"{yf.folder(SID)}lists/{old['version']}.json"])
    assert not {yf.file_key(SID, f) for f in new["files"]} & set(gone)


# ── the round ──
@pytest.fixture
def world(tmp_path, monkeypatch, store):
    cat, src = tmp_path / "catalog.db", tmp_path / "SOME.parquet"
    with contextlib.closing(sqlite3.connect(cat)) as c, c:
        c.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, metadata TEXT, start_date TEXT, end_date TEXT)")
        c.execute("INSERT INTO series VALUES (?, ?, 'x', 'y')", (SID, json.dumps({"title_note": "é"})))
    _store_file(src, YEARS)
    monkeypatch.setattr(tool, "source_of", lambda sid: ([str(src)], yf._q(str(src)), "series_id", '"series_id" IS NOT NULL'))
    monkeypatch.setattr(tool, "FREE_GB", 0)
    monkeypatch.setattr(tool.catalog_path, "connect_path", lambda p, write=False, timeout=0: sqlite3.connect(p))
    monkeypatch.setattr(tool.plc, "busy", lambda: "")
    asked = []                                                         # (id, bucket, what the store held when it was asked)
    monkeypatch.setattr(tool.csv_proof, "refuse_missing_for", lambda sid, bucket: asked.append((sid, bucket, store.list_keys("year_files/"))))
    clock = {"now": NOW}
    monkeypatch.setattr(tool.plc, "now_utc", lambda: clock["now"])
    work = tmp_path / "year"
    work.mkdir()

    def go(apply=True, exception=None, todo=None, gate=None):
        clock["now"] += dt.timedelta(minutes=1)
        a = types.SimpleNamespace(work=str(work), apply=apply)
        todo = todo or {SID: {"exception": exception} if exception else {}}
        rc = tool.one_round(a, store, gate or tool.plc.Gate(False), str(cat), todo, tool.time.time() + 100)
        return rc, (json.loads((work / "status.json").read_text("utf-8")) if apply else {"tables": {}})["tables"]

    def row():
        with contextlib.closing(sqlite3.connect(cat)) as c:
            return c.execute("SELECT metadata, start_date, end_date FROM series").fetchone()
    return types.SimpleNamespace(go=go, row=row, src=src, cat=cat, work=work, store=store, clock=clock, asked=asked)


def test_a_round_makes_the_files_the_list_and_the_mark(world, capsys):
    assert world.go(apply=False)[0] == 0 and world.store.list_keys("year_files/") == [] and "nothing was built" in capsys.readouterr().out
    rc, t = world.go()
    assert rc == 0 and t[SID]["state"] == "current" and t[SID]["rows"] == 5
    assert Served(world.store).list()["rows"] == 5
    assert (json.loads(world.row()[0]), *world.row()[1:]) == ({"title_note": "é", "year_files": True}, "2020-01-01", "2021-01-01")
    assert os.listdir(world.work) and not (world.work / "build").exists()


def test_the_check_of_the_store_files_comes_before_the_first_upload(world):
    world.go()
    assert world.asked == [(SID, "econ-data", [])] * 2, "before the build, and before the upload"


def test_planted_a_store_file_that_is_missing_here_sends_nothing(world, monkeypatch, tmp_path):
    """The real check, with one store file that is on R2 and not here."""
    from core import r2_util
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: None)
    gone = tmp_path / "GONE.parquet"
    monkeypatch.setattr(tool.csv_proof, "_on_r2", lambda *a: iter([("clean_full/eurostat/GONE.parquet", True, str(gone), "e")]))
    monkeypatch.setattr(tool.csv_proof, "refuse_missing_for",
                        lambda sid, bucket: tool.csv_proof.refuse_missing([sid.split(":")[0]], bucket, str(tmp_path)))
    before = world.row()
    rc, t = world.go()
    assert rc == 1 and t[SID]["state"] == "failed" and world.store.list_keys("year_files/") == [] and world.row() == before
    gone.write_bytes(b"")                                              # control: the same check, and the file is here
    assert world.go()[0] == 0 and world.store.list_keys("year_files/") != []


def test_a_round_with_no_change_takes_no_lock_and_a_change_is_sent(world):
    world.go()
    version = Served(world.store).list()["version"]

    class NoLock(tool.plc.Gate):
        def writing(self, need_s, by_a_person=False):
            raise AssertionError("no write was needed")
    assert world.go(gate=NoLock(False))[0] == 0 and Served(world.store).list()["version"] == version
    _store_file(world.src, YEARS + [("z", "2022-01-01", 1.0)])
    assert world.go()[0] == 0 and Served(world.store).list()["end_date"] == "2022-01-01" == world.row()[2]
    assert world.go(exception="Rows of the total are not here.")[0] == 0
    assert Served(world.store).list()["exception"] == "Rows of the total are not here."


def test_a_mark_that_another_writer_took_away_comes_back(world):
    world.go()
    with contextlib.closing(sqlite3.connect(world.cat)) as c, c:
        c.execute("UPDATE series SET metadata='{}', end_date='1999-01-01'")
    world.go()
    assert json.loads(world.row()[0]) == {"year_files": True} and world.row()[2] == "2021-01-01"


def test_a_table_that_was_taken_out_is_not_sent_again(world):
    with contextlib.closing(sqlite3.connect(world.cat)) as c, c:
        c.execute("DELETE FROM series")
    rc, t = world.go()
    assert rc == 1 and "not in the catalogue" in t[SID]["why"] and world.store.list_keys("year_files/") == []


def test_a_source_that_is_removed_during_the_build_is_not_sent(world, monkeypatch):
    real = yf.build

    def build(*a, **k):
        with contextlib.closing(sqlite3.connect(world.cat)) as c, c:
            c.execute("DELETE FROM series")
        return real(*a, **k)
    monkeypatch.setattr(yf, "build", build)
    rc, t = world.go()
    assert rc == 1 and "not in the catalogue" in t[SID]["why"] and world.store.list_keys("year_files/") == []


def test_the_first_time_stays_while_the_store_file_changes_each_day(world):
    closed = tool.plc.Gate(False)
    closed.writing = lambda need_s, by_a_person=False: (_ for _ in ()).throw(tool.plc.NotNow("closed", need_s))
    day, seen = 86400, []
    for i in range(4):
        os.utime(world.src, (NOW.timestamp() + i * day,) * 2)
        seen.append(world.go(gate=closed)[1][SID]["since"])
    assert set(seen) == {NOW.isoformat(timespec="seconds")}, seen
    assert world.go()[1][SID]["state"] == "current"
    _store_file(world.src, YEARS[:2])
    os.utime(world.src, (NOW.timestamp() + 9 * day,) * 2)
    assert world.go(gate=closed)[1][SID]["since"] == (NOW + dt.timedelta(days=9)).isoformat(timespec="seconds"), "a new wait"


def test_a_mark_that_cannot_be_set_is_said(world):
    world.go()
    with contextlib.closing(sqlite3.connect(world.cat)) as c, c:
        c.execute("UPDATE series SET metadata='{}'")
    closed = tool.plc.Gate(False)
    closed.writing = lambda need_s, by_a_person=False: (_ for _ in ()).throw(tool.plc.NotNow("closed", need_s))
    t = world.go(gate=closed)[1][SID]
    assert (t["state"], t["held"]) == ("not marked", "closed")


def test_the_catalogue_gets_the_dates_of_the_rows_with_a_value(world):
    """An empty future period stays in the files, and it is not the end of the data (core/coverage_dates.py)."""
    _store_file(world.src, [("a", "2019-01-01", None), ("a", "2020-01-01", 1.0), ("a", "2031-01-01", None)])
    world.go()
    listed = Served(world.store).list()
    assert (listed["start_date"], listed["end_date"]) == ("2019-01-01", "2031-01-01") and world.row()[1:] == ("2020-01-01", "2020-01-01")
    assert world.go()[1][SID]["state"] == "current"


def test_a_store_file_that_changes_during_the_build_is_not_sent(world, monkeypatch):
    real = yf.build

    def build(*a, **k):
        out = real(*a, **k)
        _store_file(world.src, YEARS[:2])
        return out
    monkeypatch.setattr(yf, "build", build)
    rc, t = world.go()
    assert rc == 1 and "changed during the build" in t[SID]["why"] and world.store.list_keys("year_files/") == []


def test_a_store_file_that_changes_while_the_round_waits_for_the_lock_is_not_sent(world):
    class Waits(tool.plc.Gate):
        @contextlib.contextmanager
        def writing(self, need_s, by_a_person=False):
            _store_file(world.src, YEARS[:2])                          # a pass wrote it before this round got the lock
            yield
    rc, t = world.go(gate=Waits(False))
    assert rc == 0 and t[SID]["state"] == "owed" and "changed after the build" in t[SID]["held"]
    assert world.store.list_keys("year_files/") == []
    assert world.go()[1][SID]["state"] == "current" and Served(world.store).list()["rows"] == 2


def test_a_table_that_fails_does_not_stop_the_next_one(world, monkeypatch):
    real = tool.source_of
    monkeypatch.setattr(tool, "source_of", lambda sid: real(sid) if sid == SID else (_ for _ in ()).throw(ValueError("no such file")))
    monkeypatch.setattr(tool, "refuse_unknown", lambda *a: None)
    rc, t = world.go(todo={"a:b": {}, SID: {}})
    assert rc == 1 and t["a:b"]["state"] == "failed" and t[SID]["state"] == "current"


def test_a_closed_gate_holds_the_table(world):
    class Closed(tool.plc.Gate):
        def writing(self, need_s, by_a_person=False):
            raise tool.plc.NotNow("the backup is in 5 min", need_s)
    rc, t = world.go(gate=Closed(False))
    assert rc == 0 and t[SID]["state"] == "owed" and "backup" in t[SID]["held"] and Served(world.store).list() is None


def test_before_the_switch_apply_does_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(tool.cutover, "is_cut_over", lambda: False)
    monkeypatch.setattr(tool, "one_round", lambda *a: pytest.fail("a round began"))
    assert tool.main(["--round", "--apply", "--work", str(tmp_path / "w")]) == 0
    assert "nothing to do" in capsys.readouterr().out and not (tmp_path / "w").exists()


def test_the_list_of_the_tables_can_be_read(tmp_path):
    assert "eurostat:migr_asyrescra" in yf.tables()
    bad = tmp_path / "bad.json"
    for entry in ('{"no_colon": {}}', '{"a:b": {"exeption": "x"}}', '{"a:b": {"exception": " "}}', '{"a:b": 1}'):
        bad.write_text('{"tables": ' + entry + '}')
        with pytest.raises(ValueError, match="not right"):
            yf.tables(str(bad))


# ── the pass, the mail, the removal ──
def test_the_pass_starts_the_round_only_on_the_own_server():
    with open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig") as fh:
        text = fh.read()
    at = text.index("'tools\\year_files.py'")
    assert text.rindex("if (-not $Only) {\n    if ($selfHosted) {\n", 0, at) > text.rindex("\n}\n", 0, at)


def _status(**t):
    return {"year_files": {"measured_utc": (NOW - dt.timedelta(hours=1)).isoformat(), "tables": {SID: t}}}


@pytest.mark.parametrize("beat, words, bad", [
    (_status(state="current"), "1 table(s), 0 wait(s)", False),
    (_status(state="owed", since=(NOW - dt.timedelta(hours=5)).isoformat()), "1 wait(s)", False),
    (_status(state="owed", since=(NOW - dt.timedelta(hours=50)).isoformat(), held="no time"), "no time", True),
    (_status(state="failed", why="NotRight: all values are empty"), "all values are empty", True),
    (_status(state="not marked", held="the backup runs"), "could not be done (the backup runs)", True),
    ({"year_files": {"measured_utc": (NOW - dt.timedelta(hours=60)).isoformat(), "tables": {}}}, "not checked for 60 h", True),
    ({"year_files": {"tables": {}}}, "another form", True),
    ({"year_files": {"unreadable": "x"}}, "could not be read", True),
    ({}, "could not be read", True),
])
def test_the_mail_says_what_waits(beat, words, bad):
    text = "\n".join(send_digest.year_files_lines(beat, NOW))
    assert words in text and ("ATTENTION" in text) is bad


def test_a_program_that_never_ran_is_a_fault_only_after_the_switch(monkeypatch, tmp_path):
    from core import cutover

    def lines(cut):
        monkeypatch.setattr(cutover, "is_cut_over", lambda: cut)       # on the server that makes the beat
        beat = {"year_files": guard_heartbeat._year_files_beat(str(tmp_path))}
        monkeypatch.setattr(cutover, "is_cut_over", lambda: not cut)   # the mail does not ask its own machine
        return send_digest.year_files_lines(beat, NOW)
    assert lines(False) == []
    assert "never ran" in lines(True)[0]


def test_a_removal_of_a_source_takes_its_files_by_year():
    assert lt.served_prefixes("eurostat") == ("series/eurostat%3A", "year_files/eurostat%3A")
    assert lt.served_prefixes("eurostat")[0] == lt.csv_prefix("eurostat")
    assert yf.list_key(SID).startswith(lt.served_prefixes("eurostat")[1])
    assert lt.owner_of(yf.list_key(SID)) == "eurostat"
    assert lt.owner_of("year_files/list.json") is None
