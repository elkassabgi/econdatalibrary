"""tools/selfhost/sweep_catalogue_dates.py: dates of all served CSVs from the local blob store; the second run opens only
what changed; the plan is the input of tools/repair_catalogue_dates.py."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.parse

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path as cp  # noqa: E402
from core import coverage_dates  # noqa: E402
from tools import repair_catalogue_dates as rd  # noqa: E402
from tools.selfhost import blobstore  # noqa: E402
from tools.selfhost import sweep_catalogue_dates as sw  # noqa: E402

OLD = ("2000-01-01", "2024-12-31")
IDS = ("zz:A B:\u00c1r", "zz:late", "zz:right", "zz:none", "cbs_nl:37448", "sec_edgar:X", "gg:secret",
       "cc:closed:AGO", "cc:closed")


def _csv(last: str) -> bytes:
    return f"series_id,obs_date,value\nx,2000-01-01,1\nx,{last},2\nx,2027-01-31,\n".encode()


def _put(store, sid, body, etag):
    store.put(f"series/{urllib.parse.quote(sid, safe='')}.csv", body, etag=etag)


@pytest.fixture
def rig(tmp_path, monkeypatch):
    db = tmp_path / "copy.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, start_date TEXT, end_date TEXT)")
    con.executemany("INSERT INTO series VALUES (?, ?, ?)", [(s, *OLD) for s in IDS])
    con.commit()
    con.close()
    store = blobstore.BlobStore(str(tmp_path / "blobs"), create=True)
    for sid, last in zip(IDS, ("2026-10-31", "2026-11-30", "2024-12-31", None, "2026-12-31", "2026-12-31", "2026-12-31",
                                "2026-12-31", "2026-12-31")):
        if last:
            _put(store, sid, gzip.compress(_csv(last), mtime=0) if sid == IDS[0] else _csv(last), f"e-{sid}")
    monkeypatch.setattr(sw.gen_denylist, "committed_gate", lambda: {"gg"})
    monkeypatch.setattr(sw.gen_denylist, "required_carveouts", lambda _src: {"cc": ["closed"]})
    monkeypatch.setattr(cp, "LIVE_STORE_ROOT", str(tmp_path))
    (tmp_path / "logs").mkdir()
    monkeypatch.setattr(sw, "PAGE", 2)                                   # the page border must lose nothing
    monkeypatch.setattr(sw, "BATCH", 1)
    opened = []
    real = sw._read
    monkeypatch.setattr(sw, "_read", lambda sid, sha: opened.append(sid) or real(sid, sha))
    out = tmp_path / "out"

    def run(what, *more):
        return sw.main([what, "--out", str(out), "--store", str(tmp_path / "blobs"), "--catalog", str(db), "--procs", "1",
                        *more])
    return run, store, out, opened, tmp_path


def test_read_then_plan(rig, capsys):
    run, _store, out, opened, _tmp = rig
    assert run("plan") == 1, "a plan before the read says that it is not complete"
    assert run("read") == 0
    assert sorted(opened) == sorted([*IDS[:3], IDS[4]]), "not the gated source, not sec_edgar, not the absent file"
    assert run("plan") == 0
    text = (out / "plan.tsv").read_text(encoding="utf-8")
    rows = {ln.split("\t")[0]: ln.split("\t")[1:] for ln in text.splitlines()[1:]}
    assert rows == {IDS[0]: [*OLD, "2000-01-01", "2026-10-31", "change"],
                    "zz:late": [*OLD, "2000-01-01", "2026-11-30", "change"],
                    "zz:none": [*OLD, "", "", sw.NO_CSV],
                    "cbs_nl:37448": [*OLD, "2000-01-01", "2026-12-31", coverage_dates.NAMED]}
    assert json.loads((out / "summary.json").read_text())["total"] == {
        "change": 2, "already right": 1, sw.NO_CSV: 1, coverage_dates.NAMED: 1}
    assert [p[0] for p in rd.read_plan(str(out / "plan.tsv"))] == [IDS[0], "zz:late"], "the repair tool reads this plan"
    s = json.loads((out / "summary.json").read_text())
    assert s["moves"] == {"zz": {"end later": 2}} and s["date_code_sha256"] == sw._code()
    said = text + capsys.readouterr().out + (out / "summary.json").read_text()
    assert "secret" not in said and "closed" not in said


def _left(out):
    s = json.loads((out / "summary.json").read_text(encoding="utf-8"))["left out"]
    return s["count"], s["sources"], s["in the list but no series of this plan"]


def test_the_ids_of_a_list_stay_out_of_the_plan(rig, capsys):
    run, _store, out, _opened, tmp = rig
    run("read")
    listed = tmp / "owed.txt"
    # the mark that PowerShell writes, both line ends, an id twice, one with no CSV, one that is already right
    listed.write_bytes("\ufeffzz:late\r\nzz:late\n\nzz:right\nzz:none\nzz:nowhere\ngg:secret\ncc:closed:AGO\n".encode())
    assert run("plan", "--leave-out", str(listed)) == 0
    said, text = capsys.readouterr().out, (out / "plan.tsv").read_text(encoding="utf-8")
    assert [p[0] for p in rd.read_plan(str(out / "plan.tsv"))] == [IDS[0]], "the repair writes no listed row"
    assert sorted(ln.split("\t")[0] for ln in text.splitlines() if ln.endswith("\t" + sw.LEFT_OUT)) == [
        "zz:late", "zz:none", "zz:right"]
    assert _left(out) == (3, {"zz": 3}, ["zz:nowhere"])
    assert f"{sw.LEFT_OUT}: 3 series {{'zz': 3}}" in said and "1 ids of the list are no series of this plan" in said
    assert "zz:nowhere" in said
    raw = (out / "summary.json").read_text(encoding="utf-8")
    assert hashlib.sha256(listed.read_bytes()).hexdigest() in raw
    assert "secret" not in said + text + raw and "closed" not in said + text + raw
    assert rd.left_out((out / "plan.tsv").read_bytes()) == {"zz": 3}, "the receipt of the repair counts the same rows"
    assert run("plan") == 0 and _left(out) == (0, {}, []), "later, without the list"
    assert [p[0] for p in rd.read_plan(str(out / "plan.tsv"))] == [IDS[0], "zz:late"]


def test_a_listed_id_of_a_source_that_was_not_asked_for_is_reported(rig):
    run, _store, out, _opened, tmp = rig
    run("read")
    (tmp / "owed.txt").write_text("cbs_nl:37448\nzz:late\n")
    assert run("plan", "--source", "cbs_nl", "--leave-out", str(tmp / "owed.txt")) == 0
    assert _left(out) == (1, {"cbs_nl": 1}, ["zz:late"])


@pytest.mark.parametrize("body, why", [(None, "cannot be read"), (b"", "is empty"), (b"\r\n\n", "is empty"),
                                       ("zz:late\n".encode("utf-16"), "cannot be read"), (b"zz:late\nlate\n", "line 2"),
                                       (b"zz:\n", "line 1"), (b":late\n", "line 1")])
def test_a_list_that_says_nothing_sure_is_refused(rig, body, why):
    run, _store, out, _opened, tmp = rig
    run("read")
    if body is not None:
        (tmp / "owed.txt").write_bytes(body)
    with pytest.raises(SystemExit, match=f"REFUSING.*{why}"):
        run("plan", "--leave-out", str(tmp / "owed.txt"))
    with pytest.raises(SystemExit, match="REFUSING"):
        run("plan", "--leave-out", "")
    assert not (out / "plan.tsv").exists()


@pytest.mark.parametrize("what", ["read", "fresh", "sample"])
def test_only_plan_takes_a_list(rig, what):
    run, _store, _out, opened, tmp = rig
    (tmp / "owed.txt").write_text("zz:late\n")
    with pytest.raises(SystemExit):
        run(what, "--leave-out", str(tmp / "owed.txt"))
    assert opened == []


def test_the_second_run_opens_only_the_changed_file(rig):
    run, store, out, opened, _tmp = rig
    run("read")
    opened.clear()
    assert run("read") == 0 and opened == []
    _put(store, "zz:right", _csv("2026-12-22"), "e-new")
    _put(store, "zz:none", _csv("2026-12-21"), "e-first")
    assert run("read") == 0 and sorted(opened) == ["zz:none", "zz:right"]
    run("plan")
    got = (out / "plan.tsv").read_text(encoding="utf-8")
    assert "2026-12-22\tchange" in got and "2026-12-21\tchange" in got


def test_it_stops_for_a_desktop_pass_and_goes_on(rig):
    run, _store, _out, opened, tmp = rig
    (tmp / "logs" / "local_heavy.lock").write_text("")
    assert run("read") == 3 and opened == []
    (tmp / "logs" / "local_heavy.lock").unlink()
    assert run("read") == 0 and len(opened) == 4


def test_fresh_finds_a_file_that_changed_after_the_read(rig, capsys):
    run, store, _out, opened, _tmp = rig
    assert run("fresh") == 1, "nothing was read yet"
    run("read")
    opened.clear()
    assert run("fresh") == 0 and "FRESH" in capsys.readouterr().out
    _put(store, "zz:late", _csv("2026-12-22"), "e-new")
    assert run("fresh") == 1 and "1 new, changed or gone since the read {'zz': 1}" in capsys.readouterr().out
    assert opened == [], "it opens no file"
    run("read")
    assert run("fresh") == 0
    store.delete("series/zz%3Alate.csv")
    assert run("fresh") == 1, "a file that is gone counts too"


def test_a_series_catalogued_after_the_first_run_is_counted_and_read(rig, capsys):
    run, store, out, opened, tmp = rig
    run("read", "--source", "cbs_nl")
    run("read")                                                          # goes on: the rest is not "new"
    assert "NEW since" not in capsys.readouterr().out
    con = sqlite3.connect(tmp / "copy.db")
    con.execute("INSERT INTO series VALUES ('zz:new', NULL, NULL)")
    con.commit()
    con.close()
    _put(store, "zz:new", _csv("2026-12-01"), "e-n")
    assert run("plan") == 1, "not read yet"
    opened.clear()
    run("read")
    assert opened == ["zz:new"] and "1 series {'zz': 1}" in capsys.readouterr().out
    assert run("plan") == 0 and "zz:new\t\t\t2000-01-01\t2026-12-01\tchange" in (out / "plan.tsv").read_text(encoding="utf-8")


def test_a_file_with_no_known_value_column_is_counted(rig, capsys):
    run, store, out, _opened, _tmp = rig
    _put(store, "zz:right", b"obs_date,amount\n2000-01-01,\n2024-12-31,5\n", "e-w")
    run("read")
    assert run("plan") == 0 and "(their dates count empty rows too): 1 {'zz': 1}" in capsys.readouterr().out
    s = json.loads((out / "summary.json").read_text())
    assert s["files with no known value column"] == {"zz": 1}
    assert (out / "no_value_column.txt").read_text(encoding="utf-8") == "zz:right\n"
    assert s["plan_sha256"] == hashlib.sha256((out / "plan.tsv").read_bytes()).hexdigest()


def test_a_change_of_the_date_code_throws_the_memory_away(rig, monkeypatch, capsys):
    run, _store, _out, opened, _tmp = rig
    run("read")
    opened.clear()
    monkeypatch.setattr(sw, "_code", lambda: "other code")
    for what in ("plan", "fresh"):
        with pytest.raises(SystemExit, match="changed after the read"):
            run(what)
    assert run("read") == 0 and len(opened) == 4
    assert run("plan") == 0
    assert "NEW since" not in capsys.readouterr().out, "the first read of the new memory has nothing to compare with"


def test_the_code_hash_is_that_of_the_file(monkeypatch, tmp_path):
    f = tmp_path / "c.py"
    monkeypatch.setattr(coverage_dates, "__file__", str(f))
    f.write_bytes(b"a = 1\n")
    one = sw._code()
    f.write_bytes(b"a = 1\r\n")
    assert sw._code() == one, "the line ends of a checkout are no change"
    f.write_bytes(b"a = 2\n")
    assert sw._code() != one


def test_a_file_that_could_not_be_read_is_opened_again(rig, monkeypatch, capsys):
    run, _store, out, opened, _tmp = rig
    real = coverage_dates.span

    def span(body, *a):
        if b"2026-11-30" in body:                                        # zz:late
            raise ValueError("bad")
        return real(body, *a)
    monkeypatch.setattr(coverage_dates, "span", span)
    assert run("read") == 0 and "1 files could not be read" in capsys.readouterr().out
    assert run("fresh") == 0, "the file did not change; the plan names it"
    assert run("plan") == 0 and f"{coverage_dates.UNREADABLE} (ValueError)" in (out / "plan.tsv").read_text(encoding="utf-8")
    monkeypatch.setattr(coverage_dates, "span", real)
    opened.clear()
    assert run("read") == 0 and opened == ["zz:late"]
    run("plan")
    assert "2026-11-30\tchange" in (out / "plan.tsv").read_text(encoding="utf-8")


def test_a_memory_error_stops_the_run_and_is_not_remembered(rig, monkeypatch):
    run, _store, _out, opened, _tmp = rig
    real = coverage_dates.span
    monkeypatch.setattr(coverage_dates, "span", lambda *a: (_ for _ in ()).throw(MemoryError()))
    with pytest.raises(MemoryError):
        run("read")
    monkeypatch.setattr(coverage_dates, "span", real)
    opened.clear()
    assert run("read") == 0 and len(opened) == 4


@pytest.mark.parametrize("what", ["read", "fresh"])
def test_a_store_that_is_written_during_the_run_is_an_error(rig, monkeypatch, capsys, what):
    run, store, _out, _opened, _tmp = rig
    if what == "fresh":
        run("read")
    real, done = sw._find, []

    def find(known):
        if not done:
            done.append(1)
            _put(store, "zz:other", _csv("2026-12-22"), "e-other")
        return real(known)
    monkeypatch.setattr(sw, "_find", find)
    assert run(what) == 1 and "NOT DONE" in capsys.readouterr().out
    assert run(what) == 0, "a store that stands still"


def test_the_bytes_in_memory_are_bounded():
    now, most, lock = [], [], threading.Lock()
    sw._w.update(share=100, held=0, cond=threading.Condition(), large=threading.Lock())

    def hold(size):
        with sw._room(size):
            with lock:
                now.append(size)
                most.append(list(now))
            time.sleep(0.1)
            with lock:
                now.remove(size)
    ts = [threading.Thread(target=hold, args=(s,), daemon=True) for s in [40] * 6 + [500] * 3]
    for t in ts:
        t.start()
    for t in ts:
        t.join(20)
    assert not any(t.is_alive() for t in ts) and len(most) == 9
    assert max(sum(s for s in m if s <= 100) for m in most) == 80, "two of 40, never three"
    assert max(m.count(500) for m in most) == 1, "large files one at a time"


def test_a_file_that_the_index_names_and_the_disk_lacks_stops_the_run(rig):
    run, store, _out, _opened, _tmp = rig
    os.remove(store.head("series/zz%3Alate.csv")["path"])
    with pytest.raises(FileNotFoundError):
        run("read")


def test_the_sample_gives_a_rate(rig, capsys):
    run, _store, _out, _opened, _tmp = rig
    assert run("sample", "--n", "9") == 0
    assert "SAMPLE: 5 series" in capsys.readouterr().out


def test_a_missing_store_is_refused(rig):
    run, _store, _out, _opened, tmp = rig
    with pytest.raises(SystemExit, match="no blob store"):
        run("read", "--store", str(tmp / "nowhere"))
