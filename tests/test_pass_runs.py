"""updater/pass_runs.py: a code of an updater run stays in the mail when a later run ends with 0 (review round 112, S1)."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from updater import desktop_passes as dp  # noqa: E402
from updater import pass_runs as pr  # noqa: E402

NOW = dt.datetime(2027, 1, 5, 20, 5, tzinfo=dt.timezone.utc)


def at(hours_ago):
    return NOW - dt.timedelta(hours=hours_ago)


@pytest.fixture
def logs(tmp_path, monkeypatch):
    monkeypatch.setattr(pr, "LOGS", str(tmp_path))
    return tmp_path


def ran(which, start_h, end_h, rc=0):
    """One run of the updater, `*_h` hours before NOW; end_h None = it wrote no end."""
    r = pr.Run()
    r.begin(which, "2027-01-04", at(start_h))
    if end_h is not None:
        r.end(rc, at(end_h))


def record(start_h, end_h, **kw):
    return {"started": pr._iso(at(start_h)), "ended": None if end_h is None else pr._iso(at(end_h)), "rc": 0, "end": "done", **kw}


def test_a_code_1_of_the_first_part_is_not_hidden_by_a_later_0(logs):
    """The order of the coordinator: big pass part 1 ends with 1, the second daily turn with 0, part 2 of the big pass with 0.
    The launcher's records hold the last process only and are all good."""
    ran("big", 16, 12, 1)
    ran("second", 11.5, 11)
    ran("big", 10, 8)
    good = {**record(10.1, 8), "day": "2027-01-04", "good": True, "advanced": 3, "stopped": [], "not_reached": [], "later": [],
            "last_ok_ended": pr._iso(at(8))}
    for name in ("small", "big"):
        (logs / dp.PASSES[name][0]).write_text(json.dumps(good))
    (logs / dp.SECOND[0]).write_text(json.dumps(good))
    out = dp.section({}, [{"name": "health gate", "state": "ok"}], NOW, lambda ids: (list(ids), 0), logs=str(logs))
    assert not any("ATTENTION" in s for s in out[:3]), "the control: the lines of the passes are calm"
    head = "".join(s for s in out if "runs of the updater" in s)
    row = "".join(s for s in out if "exit 1" in s)
    assert "ATTENTION" in head and ": 3, 1 ended with an error" in head
    assert "ATTENTION 2027-01-05 04:05Z big pass of 2027-01-04, to 2027-01-05 08:05Z, exit 1: " in row and "RUN FAILURE" in row


def test_runs_that_end_with_0_are_one_calm_line(logs):
    ran("small", 5, 3)
    [s] = pr.lines({}, NOW)
    assert "ATTENTION" not in s and "14 days (no earlier report on record): 1" in s


def test_a_report_shows_what_ended_after_the_last_one_was_built(logs):
    ran("small", 30, 28, 1)
    ran("small", 27, 25, 2)
    pr.report_was_built(at(26), str(logs))
    out = pr.lines({}, NOW)
    assert "exit 2: the updater refused" in out[1] and len(out) == 2 and "since the last report (2027-01-04 18:05Z): 1," in out[0]


@pytest.mark.parametrize("rec, fault, words", [
    (None, True, "it wrote no end"),
    (record(3.1, None), False, "has not ended yet"),
    (record(3.1, 1, rc=124, end="clock"), False, "the clock of the pass stopped it"),
    (record(3.1, 1, rc=124, end="failed"), True, "it wrote no end"),
    (record(3.1, 1, rc=0, end="done"), True, "it wrote no end"),
    (record(30, 29, rc=124, end="clock"), True, "it wrote no end"),              # the record of an earlier process
])
def test_a_run_without_an_end_is_never_good(logs, rec, fault, words):
    ran("big", 3, None)
    head, row = pr.lines({"big": rec}, NOW)
    assert ("ATTENTION" in head, "ATTENTION" in row) == (fault, fault) and words in row


def test_a_first_part_that_crashed_is_not_excused_by_the_clock_of_the_second(logs):
    ran("big", 10, None)
    ran("big", 5, None)
    out = pr.lines({"big": record(5.1, 1, rc=124, end="clock")}, NOW)
    assert len(out) == 3 and "ATTENTION" in out[1] and "2027-01-05 10:05Z" in out[1]
    assert "ATTENTION" not in out[2] and "the clock of the pass" in out[2]


def test_an_open_run_is_over_when_a_later_one_started_and_after_a_day(logs):
    ran("big", 30, None)
    assert "ATTENTION" in pr.lines({"big": record(30.1, None)}, NOW)[1], "no pass takes a day"
    ran("small", 20, 19)
    pr.report_was_built(at(25), str(logs))                 # that report said "has not ended yet"
    out = pr.lines({"big": record(30.1, None)}, NOW)
    assert "ATTENTION" in out[1] and "NOT ENDED" in out[1]
    pr.report_was_built(at(18), str(logs))
    assert len(pr.lines({}, NOW)) == 1, "said once"


def test_no_list_and_a_torn_line_are_attention_and_the_next_line_is_read(logs):
    assert "ATTENTION" in pr.lines({}, NOW)[0]
    ran("small", 5, None)
    with open(logs / pr.RUNS_FILE, "ab") as fh:
        fh.write(b'\n{"run": "x", "pa')
    ran("small", 3, None)
    out = pr.lines({}, NOW)
    assert "ATTENTION" in out[0] and any("2027-01-05 17:05Z small" in s for s in out) and "ATTENTION 1 line(s)" in out[-1]


def test_a_line_that_cannot_be_written_does_not_end_the_pass(logs, monkeypatch, capsys):
    (logs / "file").write_text("")
    monkeypatch.setattr(pr, "LOGS", str(logs / "file"))
    ran("small", 5, 3)
    assert "could not write" in capsys.readouterr().out


def test_a_long_list_keeps_the_newest(logs):
    for i in range(20):
        ran("small", 40 - i, 39.5 - i, 1)
    out = pr.lines({}, NOW)
    assert len(out) == 2 + pr.MAX_LINES and "and 8 earlier" in out[1]


# ---- the launcher's log: what the updater cannot say about itself ----------------------------------------------------
def launched(logs, which, day, start_h, end_h, rc, why="it went through its list", done=True, pass_h=None):
    code = "UNKNOWN (125) - Windows gave no code; this pass does not count as good" if rc == 125 else rc
    (logs / f"local_heavy_{at(start_h):%Y%m%d-%H%M%S}.log").write_text(
        f"[{at(start_h):%H:%M:%S}] updater output -> x\n[{at(end_h):%H:%M:%S}] updater exit code: {code}\n"
        + (f"[{at(end_h if pass_h is None else pass_h):%H:%M:%S}] the {which} pass of {day}: {why}; "
           f"done for the day: {done}; good: True; units opened 1, advanced 1, peak memory 1 GB; not reached: \n" if which else ""), encoding="utf-8-sig")


def test_a_python_that_crashed_after_its_last_line_is_in_the_mail(logs):
    ran("big", 21, 10)                                    # over midnight, and a later part of the same pass is good
    launched(logs, "big", "2027-01-04", 21.1, 9.99, -1073741819)
    ran("big", 8, 7)
    launched(logs, "big", "2027-01-04", 8.1, 6.99, 0)
    out = pr.lines({}, NOW)
    assert len(out) == 2 and "ATTENTION" in out[0] and ": 2, 1 ended" in out[0]
    assert "ATTENTION 2027-01-04 22:59Z big pass of 2027-01-04, to 2027-01-05 10:05Z, its own last line says exit 0" in out[1]
    assert "exit -1073741819: Python crashed" in out[1]


def test_a_refused_command_line_is_in_the_mail_also_when_a_later_start_is_good(logs):
    launched(logs, "small", "2027-01-05", 8.1, 8.05, 2, "the updater stopped with code 2 before it opened a unit; again after 0.5 h")
    ran("small", 7, 5)
    launched(logs, "small", "2027-01-05", 7.1, 4.99, 0)
    launched(logs, None, None, 3, 2.9, 2)                 # a run by hand is no pass
    out = pr.lines({}, NOW)
    assert len(out) == 2 and ": 2, 1 ended" in out[0] and "exit 2 before its first line: the updater refused" in out[1]
    pr.report_was_built(at(6), str(logs))
    assert len(pr.lines({}, NOW)) == 1, "said once"


def test_a_crash_is_told_when_the_report_was_built_between_the_two_lines_of_the_launcher(logs):
    """After the exit line the launcher runs other programs for some minutes; the line of the pass comes after them."""
    ran("small", 5, 3)
    log = logs / f"local_heavy_{at(5.1):%Y%m%d-%H%M%S}.log"
    launched(logs, "small", "2027-01-05", 5.1, 2.99, -1073741819, pass_h=2.9)
    whole = log.read_text(encoding="utf-8-sig")
    log.write_text("".join(whole.splitlines(True)[:2]), encoding="utf-8-sig")
    assert len(pr.lines({}, at(2.95))) == 1, "that report could not know it"
    pr.report_was_built(at(2.95), str(logs))
    log.write_text(whole, encoding="utf-8-sig")
    assert "ATTENTION" in pr.lines({}, NOW)[1] and "exit -1073741819: Python crashed" in pr.lines({}, NOW)[1]
    pr.report_was_built(at(2.8), str(logs))
    assert len(pr.lines({}, NOW)) == 1, "said once"


def test_a_process_that_hung_after_its_work_did_not_crash(logs):
    ran("small", 5, 3)
    launched(logs, "small", "2027-01-05", 5.1, 1, 124, "stopped: no step")
    row = pr.lines({}, NOW)[1]
    assert "says exit 0" in row and "the launcher stopped it" in row and "crashed" not in row


@pytest.mark.parametrize("own, seen", [(1, 1), (0, 0), (None, -1073741819), (None, 125)])
def test_what_the_updater_said_itself_is_not_said_twice(logs, own, seen):
    r = pr.Run()
    r.begin("big", "2027-01-04", at(5))
    if own is not None:
        r.end(own, at(3))
    before = pr.lines({}, NOW)
    launched(logs, "big", "2027-01-04", 5.1, 2.99, seen)
    assert pr.lines({}, NOW) == before


@pytest.mark.parametrize("stops, fault", [("ccc", True), ("cc", False), ("c.c", False), ("ccc.", False), (".ccc", True),
                                          ("cccr", True), ("ccr", False)])
def test_three_clock_stops_in_a_row_are_attention(logs, stops, fault):
    ran("small", 2, 1.9)                                 # there is a list
    pr.report_was_built(at(0.5), str(logs))
    # c = the clock stopped it, . = it went through its list, r = the day still runs: only the part before turn 2 is over
    for i, s in enumerate(stops):
        h = 24 * (len(stops) - 1 - i)
        launched(logs, "big", f"2027-01-{4 - h // 24:02d}" if h < 96 else "2026-12-31", h + 15, h + 11, 0,
                 "turn 2 is due", done=False)
        if s != "r":
            launched(logs, "big", f"2027-01-{4 - h // 24:02d}" if h < 96 else "2026-12-31", h + 10, h + 6,
                     *((124, pr.HARD_END) if s == "c" else (0,)))
        launched(logs, "small", "2027-01-05", h + 5, h + 4, 0)
    out = pr.lines({}, NOW)
    row = [s for s in out if "does not get through its list" in s]
    assert len(row) == fault and ("ATTENTION" in out[0]) == fault
    if fault:
        days = "2027-01-01, 2027-01-02, 2027-01-03" if stops[-1] == "r" else "2027-01-02, 2027-01-03, 2027-01-04"
        assert f"the big pass on its last 3 finished days ({days})" in row[0]


def test_a_log_that_cannot_be_read_is_said(logs):
    ran("small", 5, 3)
    (logs / f"local_heavy_{at(5):%Y%m%d-%H%M%S}.log").mkdir()
    out = pr.lines({}, NOW)
    assert "ATTENTION" in out[0] and "1 log(s) of the launcher cannot be read" in out[-1]


LOST = "LOG: 3 line(s) before this one are missing here: another program held this file open"


@pytest.mark.parametrize("keep, lost, bad", [
    ("pass", False, 1), ("pass", True, 1), ("exit", True, 1), ("exit", False, 0), ("both", True, 0), ("none", False, 0)])
def test_a_log_that_lost_the_exit_line_or_the_line_of_the_pass_is_said_once(logs, keep, lost, bad):
    """An exit line alone is a run by hand, or the launcher is not at its end yet."""
    ran("small", 5, 3)
    log = logs / f"local_heavy_{at(5.1):%Y%m%d-%H%M%S}.log"
    launched(logs, "small", "2027-01-05", 5.1, 2.99, 0)
    first, exit_line, pass_line = log.read_text(encoding="utf-8-sig").splitlines()
    kept = [first] + [exit_line] * (keep in ("exit", "both")) + [f"[{at(2.98):%H:%M:%S}] {LOST}"] * lost
    log.write_text("\n".join(kept + [pass_line] * (keep in ("pass", "both"))) + "\n", encoding="utf-8-sig")
    said = pr.lines({}, NOW)
    assert len(said) == 1 + bad and ("ATTENTION" in said[0]) == bool(bad)
    assert not bad or "1 log(s) of the launcher cannot be read" in said[-1]
    pr.report_was_built(at(2.9), str(logs))
    assert len(pr.lines({}, NOW)) == 1, "said once"


def test_the_texts_are_those_of_the_launcher():
    def src(name):
        with open(os.path.join(ROOT, "tools", name), encoding="utf-8-sig") as fh:
            return fh.read().replace("\r\n", "\n")
    ps, plan = src("run_local_heavy.ps1"), src("desktop_pass_plan.ps1")
    for text in ('$stamp  = (Get-Date).ToUniversalTime().ToString(\'yyyyMMdd-HHmmss\')', '"local_heavy_$stamp.log"',
                 "'[' + (Get-Date).ToUniversalTime().ToString('HH:mm:ss') + '] '", '"updater exit code: UNKNOWN (125)',
                 'Say ("updater exit code: " + $rc)',
                 'Say ("the " + $passName + " pass of " + $passDay + ": " + $passRec.why + "; done for the day: "',
                 "'LOG: ' + $script:logLost + ' line(s) before this one are missing here: "):
        assert ps.count(text) == 1, text
    assert plan.count(f"$r.why = '{pr.HARD_END}'") == 1


# ---- the real updater/run.py main ----------------------------------------------------------------------------------
@pytest.mark.parametrize("fault, rc", [(None, 0), (SystemExit("RUN FAILURE"), 1), (SystemExit(2), 2), (KeyError("x"), 1)])
def test_the_updater_writes_both_lines_and_the_code_that_python_gives(logs, monkeypatch, fault, rc):
    from contextlib import nullcontext
    from core import catalog_path, cutover
    from updater import orchestrate, run
    during = []

    def once(**kw):
        during.extend(pr.read()[0])
        if fault:
            raise fault
        return []
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: True)
    monkeypatch.setattr(run, "_selfhost_preflight", lambda a: True)
    monkeypatch.setattr(run, "_count_catalogue", lambda p: None)
    monkeypatch.setattr(catalog_path, "waiting_writer_lock", nullcontext)
    monkeypatch.setattr(orchestrate, "run_once", once)
    from updater.strategies.fetchers import cepii_baci
    monkeypatch.setattr(cepii_baci, "write_owed_texts", lambda: None)
    monkeypatch.setenv("AQUEDUCT_LIVE_ONLY", "1")                   # else a paused source refuses the command
    monkeypatch.setattr(sys, "argv", ["run.py", "--scheduled","--desktop-pass", "big", "--pass-day", "2027-01-04"])
    if fault:
        with pytest.raises(type(fault)):
            run.main()
    else:
        run.main()
    assert [("rc" in r, r["pass"], r["day"]) for r in during] == [(False, "big", "2027-01-04")], "the start is written first"
    [r] = pr.read()[0]
    assert r["rc"] == rc and r["ended"]


def test_a_refused_start_after_t0_has_its_line_and_other_runs_have_none(logs, monkeypatch):
    from core import cutover
    from updater import run
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: True)
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    for argv, rcs in ((["--dry"], []), (["--desktop-pass", "small", "--dry"], []), (["--desktop-pass", "small"], [2])):
        monkeypatch.setattr(sys, "argv", ["run.py", *argv])
        with pytest.raises(SystemExit):
            run.main()
        assert [r["rc"] for r in pr.read()[0] or []] == rcs
