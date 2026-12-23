"""tools/selfhost/sweep_catalogue_dates.py: dates of all served CSVs from the local blob store; the second run opens only
what changed; the plan is the input of tools/repair_catalogue_dates.py."""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
import sys
import urllib.parse

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import coverage_dates  # noqa: E402
from tools import repair_catalogue_dates as rd  # noqa: E402
from tools.selfhost import blobstore  # noqa: E402
from tools.selfhost import sweep_catalogue_dates as sw  # noqa: E402

OLD = ("2000-01-01", "2024-12-31")
IDS = ("zz:A B:\u00c1r", "zz:late", "zz:right", "zz:none", "cbs_nl:37448", "sec_edgar:X", "gg:secret")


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
    for sid, last in zip(IDS, ("2026-10-31", "2026-11-30", "2024-12-31", None, "2026-12-31", "2026-12-31", "2026-12-31")):
        if last:
            _put(store, sid, gzip.compress(_csv(last), mtime=0) if sid == IDS[0] else _csv(last), f"e-{sid}")
    monkeypatch.setattr(sw, "committed_gate", lambda: {"gg"})
    monkeypatch.setattr(sw, "HEAVY", str(tmp_path / "local_heavy.lock"))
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
    assert "secret" not in text + capsys.readouterr().out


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
    (tmp / "local_heavy.lock").write_text("")
    assert run("read") == 3 and opened == []
    (tmp / "local_heavy.lock").unlink()
    assert run("read") == 0 and len(opened) == 4


def test_a_file_that_the_index_names_and_the_disk_lacks_stops_the_run(rig):
    run, store, _out, _opened, _tmp = rig
    os.remove(store.head("series/zz%3Alate.csv")["path"])
    with pytest.raises(FileNotFoundError):
        run("read")


def test_the_sample_gives_a_rate(rig, capsys):
    run, _store, _out, _opened, _tmp = rig
    assert run("sample", "--n", "7") == 0
    assert "SAMPLE: 5 series" in capsys.readouterr().out


def test_a_missing_store_is_refused(rig):
    run, _store, _out, _opened, tmp = rig
    with pytest.raises(SystemExit, match="no blob store"):
        run("read", "--store", str(tmp / "nowhere"))
