"""A crawler leaves the store's folder: core/crawl_out.py, tools/crawl_waiting.py and istat's part of it.

Planted folders only. The real tool, the real crawler functions, the real files."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import crawl_out as co, cutover  # noqa: E402
from jobs import gus_dbw_refresh as R, ingest_istat_sliced as m  # noqa: E402
from tools import crawl_waiting as t  # noqa: E402
from updater import writer_lock  # noqa: E402

OLD = 1_700_000_000


def parquet(path, n=3, value=1.0, mtime=OLD, year=2000):
    pq.write_table(pa.table({"series_key": ["k"] * n, "obs_date": [dt.date(year + i, 12, 31) for i in range(n)],
                             "value": [value] * n}), path)
    os.utime(path, (mtime, mtime))


def note(path, obj, mtime=OLD):
    path.write_text(json.dumps(obj), encoding="utf-8")
    os.utime(path, (mtime, mtime))


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k, v in (("STORE_ROOT", tmp_path / "clean_full"), ("WAITING_ROOT", tmp_path / "_waiting"), ("LOGS", tmp_path / "logs")):
        monkeypatch.setattr(co, k, str(v))
    (tmp_path / "logs").mkdir()
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(co, "_BEGUN", {})
    monkeypatch.setattr(t, "running", lambda s: False)
    monkeypatch.setattr(t, "asks_for_its_folder", lambda s: True)       # cbs_nl and gus_dbw get it on their own branches
    monkeypatch.setattr(writer_lock, "LOCAL_PUBLISH_WORK", str(tmp_path / "publish"))
    for job in co.JOBS.values():
        (tmp_path / "logs" / f"{job}.PAUSED").write_text("")
    for k in ("OUT_DIR", "DONE_PATH", "UNREC_PATH", "OTHER_DIR"):
        monkeypatch.setattr(m, k, getattr(m, k))

    class Rig:
        tmp, mp = tmp_path, monkeypatch

        def store(self, s):
            d = tmp_path / "clean_full" / s
            d.mkdir(parents=True, exist_ok=True)
            return d

        def waiting(self, s):
            return tmp_path / "_waiting" / s

        def flag(self):
            (tmp_path / "CUTOVER").write_text("")

        def lines(self, *names):
            p = tmp_path / "list.txt"
            p.write_text("\n".join(names) + "\n", encoding="utf-8")
            return str(p)

        def run(self, what, source, *a):
            return t.main([what, "--source", source, *a])
    return Rig()


def listing(d):
    return {p.relative_to(d).as_posix(): (p.stat().st_size, p.stat().st_mtime_ns) for p in d.rglob("*") if p.is_file()}


# ------------------------------------------------------------------ which folder

def test_with_no_mark_and_no_flag_nothing_changes(rig):
    assert co.begin("istat") == co.store_dir("istat") and co.may_send("istat")
    co.still("istat")


@pytest.mark.parametrize("how", ["flag", "cut prepare"])
def test_not_prepared_is_exit_4_a_mark_for_the_guard_and_no_write(rig, capsys, how):
    s = rig.store("cbs_nl")
    note(s / "_modified.json", {})
    before = listing(s)
    if how == "flag":
        rig.flag()
    else:
        rig.waiting("cbs_nl").mkdir(parents=True)
        note(rig.waiting("cbs_nl") / co.PREPARING, {})
    with pytest.raises(SystemExit) as e:
        co.begin("cbs_nl")
    assert e.value.code == 4 and listing(s) == before
    mark = rig.tmp / "logs" / "cbs_nl.NOT_PREPARED"
    assert "tools/crawl_waiting.py prepare --renew --source cbs_nl" in mark.read_text()
    assert "NOT PREPARED" in capsys.readouterr().out
    os.path.exists(rig.tmp / "CUTOVER") and os.remove(rig.tmp / "CUTOVER")
    rig.run("prepare", "cbs_nl", "--renew", "--apply")
    assert not mark.exists() and co.begin("cbs_nl") == co.waiting_dir("cbs_nl")


def test_a_mark_that_cannot_be_read_counts_as_there(rig):
    real = os.stat

    def stat(p, *a, **k):
        if str(p).endswith(co.PREPARED):
            raise PermissionError(13, "no")
        return real(p, *a, **k)
    rig.mp.setattr(os, "stat", stat)
    assert co.out_dir("istat") == co.waiting_dir("istat") and not co.may_send("istat")


def test_the_answer_changes_while_the_program_runs_and_the_replace_does_not_happen(rig):
    s = rig.store("istat")
    m.use_folder(co.begin("istat"))
    m.write_flow("1_1_A", {("k", dt.date(2020, 12, 31)): 1.0})
    before = listing(s)
    rig.run("prepare", "istat", "--apply")
    with pytest.raises(co.FolderChanged):
        m.write_flow("1_1_A", {("k", dt.date(2020, 12, 31)): 2.0, ("k", dt.date(2021, 12, 31)): 2.0})
    assert listing(s)["1_1_A.parquet"] == before["1_1_A.parquet"] and not [n for n in listing(s) if n.endswith(".tmp")]


def test_held_file(rig):
    s, w = rig.store("cbs_nl"), rig.waiting("cbs_nl")
    assert co.held_file("cbs_nl", "T.parquet") is None
    parquet(s / "T.parquet")
    assert co.held_file("cbs_nl", "T.parquet") == str(s / "T.parquet")
    w.mkdir(parents=True)
    parquet(w / "T.parquet", mtime=OLD + 5, value=2.0)
    assert co.held_file("cbs_nl", "T.parquet") == str(w / "T.parquet")
    os.utime(s / "T.parquet", (OLD + 9, OLD + 9))
    with pytest.raises(co.StoreIsNewer):
        co.held_file("cbs_nl", "T.parquet")
    parquet(s / "T.parquet", mtime=OLD + 9, value=2.0)                     # younger, but the same bytes: published from here
    assert co.held_file("cbs_nl", "T.parquet") == str(w / "T.parquet")
    parquet(s / "U.parquet"), os.remove(w / "T.parquet")
    assert co.held_files("cbs_nl", "T.parquet") == [str(s / "T.parquet")]


# ------------------------------------------------------------------ prepare

def cbs(rig):
    s = rig.store("cbs_nl")
    parquet(s / "T.parquet"), parquet(s / "BIG.part0.parquet"), parquet(s / "BIG.part1.parquet")
    for n in ("_modified.json", "BIG.ckpt.json", "BIG.repull.json", "_round.json", "_titles.json", "_strange.txt"):
        note(s / n, {n: 1})
    (s / "half.json.tmp").write_text("{")
    (s / "sub").mkdir()
    note(s / "sub" / "x.json", 1)
    return s


def test_a_dry_run_changes_nothing(rig, capsys):
    s = cbs(rig)
    before = listing(s)
    assert rig.run("prepare", "cbs_nl", "--move", rig.lines("T.parquet")) == 0
    assert listing(s) == before and not rig.waiting("cbs_nl").exists()
    assert "DRY RUN" in capsys.readouterr().out


def test_prepare_copies_all_but_finished_data_and_temporary_files_with_their_times(rig, capsys):
    s = cbs(rig)
    before = listing(s)
    rig.run("prepare", "cbs_nl", "--apply")
    out = capsys.readouterr().out
    got = listing(rig.waiting("cbs_nl"))
    assert set(got) - {co.PREPARED, "_moved.json"} == {"BIG.part0.parquet", "BIG.part1.parquet", "_modified.json", "BIG.ckpt.json",
                                                      "BIG.repull.json", "_round.json", "_titles.json", "_strange.txt", "sub/x.json"}
    assert {n: v for n, v in got.items() if n in before} == {n: before[n] for n in got if n in before}
    assert listing(s) == before
    assert "NOT KNOWN" in out and "_strange.txt" in out and "_round.json" not in out
    assert rig.run("check", "cbs_nl") == 0


@pytest.mark.parametrize("fault", ["changed", "new", "gone", "moved file lost"])
def test_check_finds_who_wrote_into_the_store_after_prepare(rig, capsys, fault):
    s = cbs(rig)
    rig.run("prepare", "cbs_nl", "--move", rig.lines("T.parquet"), "--apply")
    assert rig.run("check", "cbs_nl") == 0
    if fault == "changed":
        note(s / "_modified.json", {"_modified.json": 2})                  # the same size and time
    elif fault == "new":
        note(s / "_repull_zero.json", 1)
    elif fault == "gone":
        os.remove(s / "_round.json")
    else:
        os.remove(rig.waiting("cbs_nl") / "T.parquet")
    capsys.readouterr()
    assert rig.run("check", "cbs_nl") == 1 and "STOP, 1 difference" in capsys.readouterr().out


def test_a_second_prepare_is_refused_and_renew_keeps_the_waiting_data(rig):
    s = cbs(rig)
    rig.run("prepare", "cbs_nl", "--move", rig.lines("T.parquet"), "--apply")
    note(s / "_modified.json", {"new": 1})
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("prepare", "cbs_nl", "--apply")
    rig.run("prepare", "cbs_nl", "--renew", "--apply")
    w = rig.waiting("cbs_nl")
    assert json.loads((w / "_modified.json").read_text()) == {"new": 1} and (w / "T.parquet").exists()
    old = next(p for p in w.iterdir() if p.name.startswith("_old_"))
    assert json.loads((old / "_modified.json").read_text()) == {"_modified.json": 1}
    assert co.held_file("cbs_nl", "T.parquet") == str(w / "T.parquet") and rig.run("check", "cbs_nl") == 0


def worked(rig, source):
    """The crawler has started in the prepared folder and has changed its marks there."""
    co.begin(source)
    w = rig.waiting(source)
    if source == "istat":
        parquet(w / "5_5_GAP.parquet")
        note(w / "_sliced_gaps.json", {"5_5_GAP": {"windows": ["1990: timeout"], "tries": 1, "last": "2026-01-01T00:00:00"}})
    else:
        parquet(w / "area_1.parquet", n=4)
        (w / "_publish_owed.jsonl").write_text(json.dumps({"area": "1", "md5": "new"}) + "\n")
    return w


@pytest.mark.parametrize("source", ["istat", "gus_dbw"])
def test_a_lost_mark_is_written_again_and_the_newer_marks_stay(rig, source, capsys):
    parquet(rig.store(source) / ("1_1_A.parquet" if source == "istat" else "area_1.parquet"))
    note(rig.store(source) / ("_sliced_done.json" if source == "istat" else "_refresh_state.json"), [] if source == "istat" else {})
    rig.run("prepare", source, "--apply")
    for n in (t.MOVED, co.PREPARED):                                        # prepared on an earlier day
        os.utime(rig.waiting(source) / n, (1_780_000_000, 1_780_000_000))
    since = co.closed_since(source)
    assert since == "2026-05-28"
    w = worked(rig, source)
    os.remove(w / co.PREPARED)
    before = listing(w)
    with pytest.raises(SystemExit) as e:
        co.begin(source)
    said = (rig.tmp / "logs" / f"{co.JOBS[source]}.NOT_PREPARED").read_text()
    assert e.value.code == 4 and f"crawl_waiting.py restore-mark --source {source}" in said and "--renew" not in said
    for wrong in (["--renew", "--apply"], ["--apply"]):
        with pytest.raises(SystemExit, match="REFUSED"):
            rig.run("prepare", source, *wrong)
    assert "NEWER in the waiting folder" in capsys.readouterr().out and listing(w) == before
    rig.run("restore-mark", source)
    assert listing(w) == before, "a dry run"
    rig.run("restore-mark", source, "--apply")
    assert {n: v for n, v in listing(w).items() if n != co.PREPARED} == before
    assert co.begin(source) == str(w) and rig.run("check", source) == 0 and co.closed_since(source) == since
    if source == "istat":
        m.use_folder(str(w))
        assert m.is_incomplete("5_5_GAP", {"5_5_GAP"}, {}, json.loads((w / "_sliced_gaps.json").read_text()))
    else:
        assert set(R.owed_areas(str(w))[0]) == {"1"}
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("restore-mark", source, "--apply")
    for p in w.glob("*.parquet"):                                           # a data file alone is a reason to refuse;
        os.remove(p)                                                        # the marks alone must be one too
    now = listing(w)
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("prepare", source, "--renew", "--apply")
    assert listing(w) == now


def test_renew_after_the_crawler_worked_names_the_newer_marks_and_wants_a_second_switch(rig, capsys):
    rig.store("istat")
    rig.run("prepare", "istat", "--apply")
    rig.run("prepare", "istat", "--renew", "--apply")                       # nobody worked: allowed
    w = worked(rig, "istat")
    capsys.readouterr()
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("prepare", "istat", "--renew", "--apply")
    said = capsys.readouterr().out
    assert "_sliced_gaps.json" in said and "5_5_GAP.parquet" in said and (w / "_sliced_gaps.json").exists()
    rig.run("prepare", "istat", "--renew", "--put-newer-marks-away", "--apply")
    assert not (w / "_sliced_gaps.json").exists() and (w / "5_5_GAP.parquet").exists()
    assert [p for p in w.glob("_old_*/_sliced_gaps.json")]


def test_after_a_start_a_missing_mark_is_a_loss_and_not_a_cut_preparation(rig):
    rig.store("istat")
    rig.run("prepare", "istat", "--apply")
    w = rig.waiting("istat")
    note(w / co.PREPARING, {})                                              # cut between the last two steps
    assert co.state("istat") == "prepared"
    co.begin("istat")
    os.remove(w / co.PREPARED)
    assert co.state("istat") == "lost"


def test_a_renew_that_is_cut_does_not_look_prepared(rig):
    s = cbs(rig)
    rig.run("prepare", "cbs_nl", "--apply")
    note(s / "_modified.json", {"new": 1})
    real, n = os.rename, []

    def cut(a, b):
        real(a, b)
        n.append(a)
        raise KeyboardInterrupt()
    rig.mp.setattr(t.os, "rename", cut)
    with pytest.raises(KeyboardInterrupt):
        rig.run("prepare", "cbs_nl", "--renew", "--apply")
    rig.mp.setattr(t.os, "rename", real)
    assert co.state("cbs_nl") == "cut" and "prepare --renew" in co.not_ready("cbs_nl")[1]


def test_nothing_is_moved_out_of_the_store_after_the_switch(rig):
    s = cbs(rig)
    rig.flag()
    with pytest.raises(SystemExit, match="what users get"):
        rig.run("prepare", "cbs_nl", "--renew", "--move", rig.lines("T.parquet"), "--apply")
    assert (s / "T.parquet").exists() and not rig.waiting("cbs_nl").exists()
    rig.run("prepare", "cbs_nl", "--renew", "--apply")
    assert co.begin("cbs_nl") == str(rig.waiting("cbs_nl")) and (s / "T.parquet").exists()


def test_a_crawler_that_does_not_ask_for_its_folder_is_refused(rig):
    """The real programs of this checkout. A branch that teaches cbs_nl or gus_dbw the folder makes the answer True."""
    rig.mp.undo()
    for source, programs in t.PROGRAMS.items():
        texts = [open(os.path.join(m.ROOT, "jobs", p), encoding="utf-8").read() for p in programs]
        assert t.asks_for_its_folder(source) is ("crawl_out.begin(" in texts[0] and all("crawl_out." in x for x in texts))
    assert t.asks_for_its_folder("istat")


def test_prepare_refuses_it_and_changes_nothing(rig):
    cbs(rig)
    rig.mp.setattr(t, "asks_for_its_folder", lambda s: False)
    with pytest.raises(SystemExit, match="does not ask"):
        rig.run("prepare", "cbs_nl", "--apply")
    assert not rig.waiting("cbs_nl").exists()


@pytest.mark.parametrize("text, want", [("crawl_out.begin(SOURCE)\n", True), ("# crawl_out.begin(SOURCE)\n", False),
                                        ("from core import crawl_out\n", False)])
def test_a_comment_is_no_call(rig, text, want):
    rig.mp.undo()
    with pytest.MonkeyPatch.context() as mp:
        (rig.tmp / "jobs").mkdir()
        (rig.tmp / "jobs" / "ingest_istat_sliced.py").write_text(text)
        mp.setattr(t, "ROOT", str(rig.tmp))
        assert t.asks_for_its_folder("istat") is want


@pytest.mark.parametrize("how", ["none", "too old"])
def test_prepare_wants_the_pause_of_the_guard(rig, how):
    cbs(rig)
    p = rig.tmp / "logs" / "cbs_nl.PAUSED"
    if how == "none":
        os.remove(p)
    else:
        os.utime(p, (p.stat().st_mtime - 111 * 60,) * 2)
    assert rig.run("prepare", "cbs_nl") == 0, "the dry run needs none"
    with pytest.raises(SystemExit, match="PAUSED"):
        rig.run("prepare", "cbs_nl", "--apply")
    assert not rig.waiting("cbs_nl").exists()
    text = open(os.path.join(m.ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.workstation-copy"), encoding="utf-8").read()
    assert f"$PAUSE_MAX_MIN = {t.PAUSE_MAX_S / 60:.0f}" in text


def test_begin_takes_away_the_mark_of_an_older_stop(rig):
    rig.store("istat")
    (rig.tmp / "logs" / "istat_sliced.NOT_PREPARED").write_text("old")
    co.begin("istat")
    assert not (rig.tmp / "logs" / "istat_sliced.NOT_PREPARED").exists()


def test_the_first_preparation_of_cbs_makes_the_receipts_and_a_later_one_says_that_they_are_lost(rig, capsys):
    cbs(rig)
    r = rig.tmp / "publish" / "cbs_nl" / "receipts.jsonl"
    rig.run("prepare", "cbs_nl")
    assert not r.exists() and "receipts.jsonl" in capsys.readouterr().out
    rig.run("prepare", "cbs_nl", "--apply")
    assert r.read_bytes() == b""
    r.write_text('{"table": "T"}\n')
    rig.run("prepare", "cbs_nl", "--renew", "--apply")
    assert r.read_text() == '{"table": "T"}\n', "one that is there is not touched"
    os.remove(r)
    with pytest.raises(SystemExit, match="lost"):
        rig.run("prepare", "cbs_nl", "--renew", "--apply")
    assert not r.exists()
    rig.store("istat")
    rig.run("prepare", "istat", "--apply")
    assert not r.exists(), "only cbs_nl has it"


def test_what_is_refused(rig):
    cbs(rig)
    for move in ("T.parquet", "nothing.parquet", "_modified.json", "BIG.part0.parquet", "../T.parquet"):
        if move == "T.parquet":
            rig.mp.setattr(t, "running", lambda s: True)
        else:
            rig.mp.setattr(t, "running", lambda s: False)
        with pytest.raises(SystemExit, match="REFUSED"):
            rig.run("prepare", "cbs_nl", "--move", rig.lines(move), "--apply")
    rig.flag()
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("prepare", "cbs_nl", "--apply")
    assert not rig.waiting("cbs_nl").exists()


def test_a_running_crawler_is_seen_and_an_unreadable_process_list_is_not_no(rig):
    from tools import guard_heartbeat as g
    rig.mp.undo()
    with pytest.MonkeyPatch.context() as mp:
        for rows, source, want in (([{"name": "ingest_istat_sliced.py"}], "istat", True), ([{"name": "ingest_istat_sliced.py"}], "cbs_nl", False),
                                   ([], "gus_dbw", False)):
            mp.setattr(g, "_alive_jobs_detail", lambda rows=rows: rows)
            assert t.running(source) is want
        mp.setattr(g, "_alive_jobs_detail", lambda: None)
        with pytest.raises(SystemExit):
            t.running("istat")
    assert {f"ingest_{j}.py" for j in co.JOBS.values()} < set(g.TRACKED)


def test_a_cut_prepare_leaves_no_prepared_mark(rig):
    cbs(rig)
    real, n = t.shutil.copy2, []

    def cut(a, b):
        n.append(a)
        if len(n) == 3:
            raise KeyboardInterrupt()
        return real(a, b)
    rig.mp.setattr(t.shutil, "copy2", cut)
    with pytest.raises(KeyboardInterrupt):
        rig.run("prepare", "cbs_nl", "--apply")
    rig.mp.setattr(t.shutil, "copy2", real)
    assert co.state("cbs_nl") == "cut" and "prepare --renew" in co.not_ready("cbs_nl")[1]
    rig.run("prepare", "cbs_nl", "--renew", "--apply")
    assert co.not_ready("cbs_nl") is None and rig.run("check", "cbs_nl") == 0


# ------------------------------------------------------------------ istat

def test_istat_the_moved_flows_are_not_asked_again_and_the_ones_with_a_missing_window_have_no_done_mark(rig):
    s = rig.store("istat")
    for f in ("1_1_A", "1_1_B", "1_1_C", "1_1_D"):
        parquet(s / f"{f}.parquet")
    note(s / "_sliced_done.json", ["1_1_B", "9_9_EMPTY"])                   # 1_1_B is booked as done although a window is missing
    note(s / "_sliced_gaps.json", {"1_1_C": {"tries": 1, "last": "2026-12-20T00:00:00"}})
    note(s / "_rotation.json", {"key": "x"}), note(s / "_new_files_source.json", {})
    rig.run("prepare", "istat", "--move", rig.lines("1_1_A.parquet", "1_1_B.parquet", "1_1_C.parquet"),
            "--not-done", _second(rig, "1_1_B"), "--apply")
    w = rig.waiting("istat")
    assert not (w / "_rotation.json").exists() and not (w / "_new_files_source.json").exists(), "these are the updater's"
    assert json.loads((w / "_sliced_done.json").read_text()) == ["1_1_A", "9_9_EMPTY"]
    assert json.loads((s / "_sliced_done.json").read_text()) == ["1_1_B", "9_9_EMPTY"]
    note(s / "_rotation.json", {"key": "y"})
    assert rig.run("check", "istat") == 0
    m.use_folder(co.begin("istat"))
    done, gaps = set(json.loads((w / "_sliced_done.json").read_text())), json.loads((w / "_sliced_gaps.json").read_text())
    assert [f for f in ("1_1_A", "1_1_B", "1_1_D", "9_9_EMPTY", "7_7_NEW")
            if m.is_incomplete(f, done, {}, gaps)] == ["1_1_B", "7_7_NEW"], "1_1_B has a missing window: asked again now"
    assert gaps["1_1_C"]["tries"] == 1 and "1_1_B" not in json.loads((s / "_sliced_gaps.json").read_text())


def _second(rig, *names):
    p = rig.tmp / "not_done.txt"
    p.write_text("\n".join(names), encoding="utf-8")
    return str(p)


def test_before_prepare_the_waiting_folder_is_read_too(rig):
    """The mark of a lost file: without the second folder the crawler would ask for a flow that waits."""
    rig.store("istat")
    m.use_folder(co.store_dir("istat"))
    rig.waiting("istat").mkdir(parents=True)
    parquet(rig.waiting("istat") / "1_1_A.parquet")
    assert m.file_state("1_1_A", {}) == "whole"


def test_the_record_of_the_crawler_is_not_held_against_the_stores_file(rig):
    """G1. 35 rows in the waiting file and in the record; the store has 30 and gets one from the updater, so it is younger."""
    s = rig.store("istat")
    parquet(s / "1_1_A.parquet", n=30)
    rig.run("prepare", "istat", "--apply")
    m.use_folder(co.begin("istat"))
    m.write_flow("1_1_A", {("k", dt.date(1990 + i, 12, 31)): 5.0 for i in range(35)})
    rows = json.loads((rig.waiting("istat") / "_sliced_rows.json").read_text())
    assert rows == {"1_1_A": 35}
    parquet(s / "1_1_A.parquet", n=31, mtime=OLD + 10**9)
    assert m.file_state("1_1_A", rows) == "whole" and not m.is_incomplete("1_1_A", set(), rows, {})
    os.remove(rig.waiting("istat") / "1_1_A.parquet")
    assert m.is_incomplete("1_1_A", {"1_1_A"}, rows, {}), "an older file has the name; the marks are of the newer one"
    parquet(s / "1_1_A.parquet", n=36)
    assert not m.is_incomplete("1_1_A", set(), rows, {})
    os.remove(s / "1_1_A.parquet")
    assert m.is_incomplete("1_1_A", {"1_1_A"}, rows, {}), "a record of rows and no file is a loss, not an empty flow"
    assert not m.is_incomplete("9_9_EMPTY", {"9_9_EMPTY"}, rows, {})


def test_check_counts_the_istat_flows_that_are_asked_again_whole(rig, capsys):
    s = rig.store("istat")
    note(s / "_sliced_rows.json", {"SHORT": 35, "LIKE": 3, "LONGER": 2, "GONE": 5, "WAITS": 9})
    for f in ("SHORT", "LIKE", "LONGER", "WAITS"):
        parquet(s / f"{f}.parquet", n=3)
    rig.run("prepare", "istat", "--apply")
    parquet(rig.waiting("istat") / "WAITS.parquet", n=9)
    capsys.readouterr()
    assert rig.run("check", "istat") == 0, "it is no fault"
    assert "2 flow(s) have fewer rows" in (said := capsys.readouterr().out) and "GONE, SHORT" in said


def test_istat_a_preparation_while_the_file_is_written_stops_the_replace(rig):
    s = rig.store("istat")
    parquet(s / "1_1_A.parquet")
    old = (s / "1_1_A.parquet").read_bytes()
    m.use_folder(co.begin("istat"))
    real = pq.write_table

    def write(*a, **kw):
        real(*a, **kw)
        rig.run("prepare", "istat", "--apply")
    rig.mp.setattr(m.pq, "write_table", write)
    with pytest.raises(co.FolderChanged):
        m.write_flow("1_1_A", {("k", dt.date(2020, 12, 31)): 1.0})
    assert (s / "1_1_A.parquet").read_bytes() == old


def test_no_mark_of_istat_goes_into_the_store_after_a_preparation_in_its_run(rig):
    s = rig.store("istat")
    m.use_folder(co.begin("istat"))
    rig.run("prepare", "istat", "--apply")
    before = listing(s)
    with pytest.raises(co.FolderChanged):
        m.write_flow("1_1_A", {("k", dt.date(2020, 12, 31)): 1.0})
    with pytest.raises(co.FolderChanged):
        m.note_gaps("1_1_A", {}, ["2003: timeout"])
    assert listing(s) == before


def test_a_pull_with_gaps_keeps_the_rows_of_both_files_the_younger_first(rig):
    s = rig.store("istat")
    parquet(s / "1_1_A.parquet", n=3, value=1.0, year=2000)
    rig.run("prepare", "istat", "--apply")
    m.use_folder(co.begin("istat"))
    parquet(rig.waiting("istat") / "1_1_A.parquet", n=3, value=2.0, year=2001, mtime=OLD + 5)
    got = {("k", dt.date(2003, 12, 31)): 9.0}
    assert m.add_stored_rows("1_1_A", got, {}) == 3
    assert [got[("k", dt.date(y, 12, 31))] for y in (2000, 2001, 2002, 2003)] == [1.0, 2.0, 2.0, 9.0]
    os.utime(s / "1_1_A.parquet", (OLD + 9, OLD + 9))
    got = {}
    m.add_stored_rows("1_1_A", got, {})
    assert [got[("k", dt.date(y, 12, 31))] for y in (2000, 2001, 2002, 2003)] == [1.0, 1.0, 1.0, 2.0]
    parquet(s / "7_7_A.parquet", n=3)
    parquet(rig.waiting("istat") / "8_8_A.parquet", n=3)
    assert set(m.held_sizes()) == {"1_1", "7_7", "8_8", ""}, "the sizes of both folders order the list"


# ------------------------------------------------------------------ gus_dbw

def test_gus_an_area_whose_file_is_another_one_is_due_again_and_its_owed_line_is_closed(rig):
    s = rig.store("gus_dbw")
    now = dt.datetime.now().replace(microsecond=0)
    t0 = now.timestamp()
    state = {a: {"last_refresh": now.isoformat(), "rows_before": 1, "rows_after": 3} for a in ("1", "2", "3", "4")}
    parquet(s / "area_1.parquet", n=3, mtime=t0 - 60)                      # the file of the mark
    parquet(s / "area_2.parquet", n=2, mtime=t0 - 60)                      # another number of rows
    parquet(s / "area_3.parquet", n=3, mtime=t0 - 20 * 86400)              # the older file from R2
    note(s / "_refresh_state.json", state)
    (s / "_publish_owed.jsonl").write_text("".join(json.dumps({"area": a, "md5": "m" + a}) + "\n" for a in "13"))
    (s / "parts").mkdir()
    (s / "parts" / "x.parquet").write_bytes(b"x")
    rig.run("prepare", "gus_dbw", "--apply")
    w = str(rig.waiting("gus_dbw"))
    st = R.load_state(w)
    assert [a for a in "1234" if R.area_due(a, st)] == ["2", "3", "4"]
    assert not [a for a in "1234" if R.area_due(a, R.load_state(str(s)))]
    assert set(R.owed_areas(w)[0]) == {"1"} and set(R.owed_areas(str(s))[0]) == {"1", "3"}
    assert not (rig.waiting("gus_dbw") / "parts").exists()
    assert rig.run("check", "gus_dbw") == 0
    parquet(s / "area_1.parquet", n=3, mtime=t0 - 20 * 86400)              # R2's older file takes the name AFTER prepare
    assert rig.run("check", "gus_dbw") == 1
    parquet(rig.waiting("gus_dbw") / "area_1.parquet", n=3, mtime=t0)      # the file of the mark waits: right
    assert rig.run("check", "gus_dbw") == 0


def test_the_publishers_lists_go_along_with_their_age_and_the_lock_does_not(rig):
    """The crawler asks for a list again when its file is older than some days. A new time would hide a change for that long."""
    s = rig.store("gus_dbw")
    parquet(s / "area_1.parquet")
    (s / "_cache").mkdir()
    note(s / "_cache" / "meta_7.json", {"id": 7}, mtime=OLD)
    note(s / "_lists.json", {"areas": {}})
    note(s / "_pages_owed.json", {})
    for name in ("_gus_run.oslock", "area_1.parquet.new"):
        (s / name).write_bytes(b"")
    said = rig.run("prepare", "gus_dbw", "--apply")
    w = rig.waiting("gus_dbw")
    assert int((w / "_cache" / "meta_7.json").stat().st_mtime) == OLD
    assert (w / "_lists.json").exists() and (w / "_pages_owed.json").exists()
    assert not (w / "_gus_run.oslock").exists() and not (w / "area_1.parquet.new").exists()
    assert "NOT KNOWN" not in str(said)


@pytest.fixture
def office(rig):
    """The crawler of gus_dbw as its entry starts it, after the source was prepared. One area with the years 2023 to 2025 in the store."""
    from jobs import ingest_gus_dbw as G
    for k in ("OUT", "CACHE", "PARTS", "CKPT", "REFRESH_PARTS", "REFUSED_PARTS", "GUARD_SPILL"):
        rig.mp.setattr(G, k, getattr(G, k))
    said = []
    rig.mp.setattr(G, "log", said.append)
    s = rig.store("gus_dbw")
    parquet(s / "area_1.parquet", n=3, year=2023)
    rig.run("prepare", "gus_dbw", "--apply")
    G.use_folder(co.begin("gus_dbw"))
    d = os.path.join(G.REFRESH_PARTS, "area_1")
    os.makedirs(d)
    key = "GUSDBW:1:1:7:m1"
    pq.write_table(pa.table({"series_key": [key] * 3, "obs_date": [dt.date(y, 12, 31) for y in (2023, 2024, 2025)], "value": [1.0] * 3}), s / "area_1.parquet")

    def rebuild():
        sid = R.begin_sweep(d, 1)
        G.write_part(os.path.join(d, R.part_name(1, 1, 2025)), [(key, dt.date(2025, 12, 31), 2.0)], metadata=R.sweep_metadata(sid))
        R.record_sweep_year(d, sid, 1, 1, 2025, 1, R.part_name(1, 1, 2025))
        return G.finish_area(1, os.path.join(G.OUT, "area_1.parquet"), {}, 2025)
    rig.G, rig.said, rig.rebuild, rig.s, rig.w = G, said, rebuild, s, rig.waiting("gus_dbw")
    return rig


def values(path):
    return pq.read_table(path)["value"].to_pylist()


def test_gus_a_rebuild_reads_the_stores_file_and_writes_into_the_waiting_folder(office):
    assert office.G.OUT == str(office.w)
    before = (office.s / "area_1.parquet").read_bytes()
    assert office.rebuild(), office.said
    assert values(office.w / "area_1.parquet") == [1.0, 1.0, 2.0] and (office.s / "area_1.parquet").read_bytes() == before
    assert set(R.owed_areas(str(office.w))[0]) == {"1"} and R.owed_areas(str(office.s))[0] == {}


def test_gus_new_and_gone_areas_look_into_both_folders(office):
    areas = [{"id": 1}, {"id": 2}]
    assert R.new_areas(areas, [], str(office.w)) == [2] and R.gone_areas([{"id": 2}], str(office.w)) == [1]
    assert R.is_held(str(office.w), 1) and not R.is_held(str(office.w), 2)


def test_gus_a_younger_file_in_the_store_stops_that_area_only(office):
    assert office.rebuild()
    waiting = (office.w / "area_1.parquet").read_bytes()
    os.utime(office.w / "area_1.parquet", (OLD, OLD))
    assert office.rebuild() is False and "younger" in office.said[-1]
    assert (office.w / "area_1.parquet").read_bytes() == waiting


def test_gus_the_run_ends_when_its_folder_is_no_longer_the_right_one(office):
    os.remove(office.w / co.PREPARED)
    with pytest.raises(co.FolderChanged):
        office.rebuild()
    assert not (office.w / "area_1.parquet").exists() and not list(office.w.glob("*.cand"))


def test_gus_a_refreshed_area_is_due_again_when_the_store_holds_another_file(office):
    note(office.w / "_refresh_state.json", {"1": {"last_refresh": dt.datetime.now().isoformat(), "rows_after": 99}})
    assert R.marks_of_another_file(str(office.w)) == {"1"} and R.marks_of_another_file(str(office.s)) == set()
    assert office.rebuild()
    assert R.marks_of_another_file(str(office.w)) == set(), "its own file waits now"


# ------------------------------------------------------------------ sending

def test_sending_is_closed_from_prepare_to_the_flag_and_one_command_opens_it(rig):
    cbs(rig)
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("open-sending", "cbs_nl", "--reason", "x", "--apply")
    rig.run("prepare", "cbs_nl", "--apply")
    assert not co.may_send("cbs_nl") and co.may_send("gus_dbw")
    with pytest.raises(SystemExit, match="REFUSED"):
        rig.run("open-sending", "cbs_nl", "--apply")
    rig.run("open-sending", "cbs_nl", "--reason", "given up")
    assert not co.may_send("cbs_nl")
    rig.run("open-sending", "cbs_nl", "--reason", "given up", "--apply")
    assert co.may_send("cbs_nl")
    rig.run("close-sending", "cbs_nl", "--apply")
    assert not co.may_send("cbs_nl")
    rig.flag()
    assert co.may_send("cbs_nl")


# ------------------------------------------------------------------ the guard, the mail, the readers of the marks

@pytest.mark.parametrize("copy", ["workstation-copy", "post-t0-copy"])
def test_the_guard_does_not_start_a_crawler_that_is_not_prepared(copy):
    text = open(os.path.join(m.ROOT, "tools", "machine", f"RELAUNCH_GUARD.ps1.{copy}"), encoding="utf-8").read()
    loop = text[text.index("foreach ($j in $jobs) {"):text.index("foreach ($j in $longJobs)")]
    rule = 'if (Test-Path (Join-Path $logsDir ("{0}.NOT_PREPARED" -f $j.n))) { continue }'
    assert loop.index(rule) < loop.index("PAUSED") < loop.index("Start-Process $python")
    assert set(co.JOBS.values()) <= {x.split("'")[0] for x in text.split("@{ n = '")[1:]}


def test_the_mail_names_the_stopped_crawler_once_with_the_command(rig):
    from tools import guard_heartbeat as g
    from updater import send_digest as sd
    assert g._not_prepared_beat() == {} and sd.not_prepared_lines({"utc": "x"}) == [] and sd.not_prepared_lines(None) == []
    rig.waiting("istat").mkdir(parents=True)
    note(rig.waiting("istat") / co.PREPARING, {})
    for _ in range(3):
        with pytest.raises(SystemExit):
            co.begin("istat")
    beat = json.loads(json.dumps({"crawlers_not_prepared": g._not_prepared_beat()}))
    lines = sd.not_prepared_lines(beat)
    assert len(lines) == 1 and "istat_sliced: ATTENTION" in lines[0] and "crawl_waiting.py prepare --renew --source istat" in lines[0] and "--apply" in lines[0]


def test_the_mail_says_since_when_sending_is_closed_until_it_is_open_again(rig):
    from tools import guard_heartbeat as g
    from updater import send_digest as sd
    rig.store("istat")
    assert g._sending_closed_beat() == {}
    rig.run("prepare", "istat", "--apply")
    beat = json.loads(json.dumps({"sending_closed": g._sending_closed_beat()}))
    lines = sd.not_prepared_lines(beat)
    assert list(beat["sending_closed"]) == ["istat"] and len(lines) == 1
    assert f"istat since {co.closed_since('istat')}" in lines[0] and "open-sending" in lines[0] and "--apply" in lines[0]
    rig.run("open-sending", "istat", "--reason", "given up")
    assert g._sending_closed_beat() == beat["sending_closed"], "without --apply it is a dry run"
    rig.run("open-sending", "istat", "--reason", "given up", "--apply")
    assert g._sending_closed_beat() == {}


def test_the_ages_in_the_mail_and_the_emptiness_check_follow_the_crawler(rig):
    with pytest.MonkeyPatch.context() as mp:                               # it refuses to be imported without a store
        mp.setattr(os.path, "isdir", lambda p: True)
        from tools import audit_crawl_emptiness as a
    from tools import catalog_table_grain as g
    from updater import send_digest as sd
    s = cbs(rig)
    rig.mp.setattr(a, "DATA", co.STORE_ROOT), rig.mp.setattr(g, "STORE", co.STORE_ROOT)
    assert a.folder("cbs_nl") == str(s) and a.folder("statcan") == os.path.join(co.STORE_ROOT, "statcan")
    rig.run("prepare", "cbs_nl", "--apply")
    far = 4 * 10**9                                          # younger than every other file of the test
    note(rig.waiting("cbs_nl") / "only_waiting.json", {"now": 1}, mtime=far)
    assert sd.firstpass_ages(co.STORE_ROOT, ["cbs_nl"], far + 3600) == [("cbs_nl", 1.0, "only_waiting.json")]
    assert a.folder("cbs_nl") == str(rig.waiting("cbs_nl"))
    note(rig.waiting("cbs_nl") / "_titles.json", {"T": "from the waiting folder"})
    assert g.titles_of("cbs_nl")["T"] == "from the waiting folder"
    (rig.waiting("cbs_nl") / "_old_1").mkdir()
    parquet(rig.waiting("cbs_nl") / "_old_1" / "BIG.part0.parquet", n=0)
    assert not a.parquet_report("cbs_nl")["empty"], "marks that were put away are no work of the crawler"


def test_the_beat_goes_out_when_the_helper_cannot_be_imported(rig):
    from tools import guard_heartbeat as g
    rig.mp.setitem(sys.modules, "core.crawl_out", None)
    rig.mp.delattr("core.crawl_out")
    assert "?" in g._not_prepared_beat() and "?" in g._sending_closed_beat()


@pytest.mark.parametrize("tool", ["core.upload_r2", "core.derive_csv", "tools.derive_one"])
def test_the_other_tools_that_send_refuse_while_sending_is_closed(rig, tool):
    import importlib
    x = importlib.import_module(tool)
    parquet(rig.store("cbs_nl") / "T.parquet")
    rig.run("prepare", "cbs_nl", "--apply")
    argv = {"core.upload_r2": ["--bucket", "b", "--store", co.STORE_ROOT], "core.derive_csv": ["--bucket", "b"],
            "tools.derive_one": ["cbs_nl:T"]}[tool]
    if tool == "tools.derive_one":
        rig.mp.setattr(x, "_row_count", lambda sid: 3)
    rig.mp.setattr(sys, "argv", [tool, *argv])
    with pytest.raises(SystemExit) as e:
        x.main()
    assert "would send cbs_nl" in str(e.value)
    co.refuse_if_closed(["istat"], "x")


def test_the_istat_flow_tool_sends_nothing_while_sending_is_closed(rig, capsys):
    from tools import derive_istat_flows as d
    rig.store("istat")
    rig.run("prepare", "istat", "--apply")
    rig.mp.setattr(sys, "argv", ["x", "--bucket", "b"])
    with pytest.raises(SystemExit):
        d.main()
    assert "nothing of istat is sent" in capsys.readouterr().err
