"""updater/backup_state.py: the nightly backup in the daily mail (T0 plan B43). Each test plants the fault that the row must
name. The backup tool is a stand-in that prints the form of `backup_restore.py status --json`."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
from updater import backup_state as bs  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2027, 1, 5, 20, 5, tzinfo=UTC)                      # 14:05 Chicago: the night of the 4th is due
SET = "2027-01-05T05:31:00+00:00"                                     # 23:31 Chicago on the 4th
PRIVATE = "Q:\\private_place\\sets"


def status(**kw):
    return {"ok": True, "newest_utc": SET, "good": 5, "damaged": 0, "last_run": {"utc": SET, "result": "OK"}, "alarms": [], **kw}


def alarm(*codes, **kw):
    return status(ok=False, alarms=list(codes), **kw)


def record(**kw):
    return {"night": "2027-01-04", "started": "2027-01-05T05:30:00Z", "ended": "2027-01-05T05:44:00Z", "exit": 0, "result": "OK",
            "last_good_utc": "2027-01-05T05:44:00Z", "seconds": 840, "bytes": 18 * (1 << 30), "reason": None, **kw}


@pytest.fixture
def look(tmp_path, monkeypatch):
    """look(status, record or None or raw text, now) -> (rows, line)"""
    def run(st, rec, now=NOW):
        path = tmp_path / bs.RECORD
        if rec is None:
            path.unlink(missing_ok=True)
        else:
            path.write_text(rec if isinstance(rec, str) else json.dumps(rec))
        monkeypatch.setattr(bs, "ask", lambda: st)
        return bs.check(now, str(tmp_path))
    return run


def red(result) -> str:
    """The detail of the one red row."""
    rows, line = result
    assert len(rows) == 1 and rows[0][:3] == (bs.NAME, "RED", None) and "ATTENTION" in line
    return rows[0][3]


def test_a_good_night_is_one_calm_line(look):
    rows, line = look(status(), record())
    assert rows == [] and "ATTENTION" not in line
    assert "1 night old" in line and "OK, 18.0 GB, 14 min" in line
    assert "checked when it was made; the files are there with their size" in line and "verified" not in line


def test_a_set_older_than_one_night_is_red_with_its_age_in_nights(look):
    old = "2027-01-02T05:31:00+00:00"                                 # the night of the 1st
    text = red(look(alarm("last_run_not_ok", "too_old", newest_utc=old),
                    record(result="SKIPPED", exit=3, reason="tool_skipped")))
    assert text.startswith("newest good set: 4 nights old (must be 1)")
    assert "SKIPPED, the lock, the clock or the disk" in text and len(text) <= 200, "the mail shows 200 characters"
    two = red(look(status(newest_utc="2027-01-04T05:31:00+00:00"), None))
    assert two.startswith("newest good set: 2 nights old"), "red by the nights, also when the tool's limit in hours is not reached"


def test_no_set_at_all(look):
    text = red(look(alarm("last_run_not_ok", "no_set", newest_utc=None, good=0, last_run=None), None))
    assert "there is no good set" in text and "too old" not in text


def test_a_folder_that_cannot_be_read_is_not_called_empty(look):
    text = red(look(alarm("folder_unreadable", newest_utc=None, good=None, damaged=None, last_run=None), record()))
    assert text == "newest good set: age not known; the backup folder cannot be read"
    text = red(look(alarm("not_configured", newest_utc=None, good=None, damaged=None, last_run=None), record()))
    assert "is not set" in text and "finds no good set" not in text
    gone = red(look(alarm("no_set", newest_utc=None, good=0), record()))
    assert "finds no good set of it" in gone, "the tool looked, and the set of the record is not there"


@pytest.mark.parametrize("code,word", [
    ("too_old", "too old"), ("damaged", "a set is damaged"), ("future", "in the future"), ("last_run_not_ok", "made no backup"),
    ("not_removed", "use the disk"), ("not_configured", "is not set"), ("folder_unreadable", "the backup folder cannot be read"),
    ("log_unreadable", "the last run is not known"), ("no_set", "there is no good set"),
    ("value_check_missing", "does not hold the record of the value check"),
    ("files_left_out", "was made, but some files are not in it: table lists, split maps, the parents of the defillama parts, "
                       "replaced editions or notes of passes that died; the manifest"),
])
def test_each_alarm_of_the_tool_is_red_and_has_words(look, code, word):
    assert word in red(look(alarm(code, newest_utc=None if code in ("not_configured", "folder_unreadable", "no_set") else SET), record()))


def test_a_backup_beside_the_gate_is_red_and_says_no_more_than_that(look):
    text = red(look(status(), record(beside_gate=True)))
    assert "ran beside it" in text and "do not agree" not in text and "1 night old" in text
    for calm in (False, "true", 1, None):
        assert look(status(), record(beside_gate=calm))[0] == []


def test_a_lasting_line_that_is_missing_is_said_also_beside_the_other_word(look):
    text = red(look(status(), record(runs_line=False)))
    assert text == "newest good set: 1 night old; the line of the night of 2027-01-04 is missing in nightly_runs.jsonl"
    both = red(look(status(), record(runs_line=False, beside_gate=True)))[:200]
    assert "nightly_runs.jsonl" in both and "did not wait longer for the value check" in both
    assert "nightly_runs" not in red(look(status(), record(runs_line=False, night="2027-01-02"))), "an old night has its own words"
    for calm in (True, None, "false", 0):                              # null: no run of the tool ended in this night
        assert look(status(), record(runs_line=calm))[0] == []


def test_every_code_of_the_tool_has_words():
    assert set(bs.CODES) == {"no_set", "too_old", "damaged", "future", "last_run_not_ok", "not_removed", "not_configured",
                             "folder_unreadable", "log_unreadable", "value_check_missing", "files_left_out"}


@pytest.mark.parametrize("code", sorted(bs.REASONS))
def test_every_reason_of_the_runner_has_words(look, code):
    assert f"FAILED, {bs.REASONS[code]}" in red(look(status(), record(result="FAILED", reason=code)))


def test_the_reasons_are_the_list_of_the_runner():
    assert set(bs.REASONS) == {"good", "by_hand", "busy", "gate_runs", "tool_skipped", "tool_failed", "tool_crashed", "not_started",
                               "old_sets_not_removed", "folder_not_set", "tool_refused", "time_limit", "cut"}


@pytest.mark.parametrize("result,reason", [("SKIPPED", "busy"), ("REFUSED", "folder_not_set"), ("ENDED", "cut")])
def test_tonight_is_judged_when_the_night_is_over(look, result, reason):
    """The runner writes these at once, and a later look in the same night can still start the run."""
    now = dt.datetime(2027, 1, 6, 5, 50, tzinfo=UTC)                  # 23:50 Chicago on the 5th
    tonight = record(night="2027-01-05", started=None, result=result, reason=reason)
    rows, line = look(status(), tonight, now)
    assert rows == [] and "The set of this night is not made yet" in line and "1 night old" in line
    assert result in red(look(status(), tonight, now + dt.timedelta(hours=10))), "the next day it is final"
    for unknown in ("Q:", ["SKIPPED"], 0):                           # only the known words wait for the end of the night
        assert "an unknown result" in red(look(status(), {**tonight, "result": unknown}, now))
    assert "2 nights old" in red(look(status(newest_utc="2027-01-04T05:31:00+00:00"), tonight, now)), "it hides no old set"


def test_an_unknown_code_is_red_and_is_not_printed(look):
    text = red(look(alarm(PRIVATE), record()))
    assert "does not know" in text and "private_place" not in text
    assert "does not know" in red(look(alarm({"a": 1}), record()))


@pytest.mark.parametrize("rec,word", [
    (record(night="2027-01-03"), "no run in the night of 2027-01-04; the last one was in the night of 2027-01-03"),
    (record(result="FAILED", exit=1, reason="tool_failed"), "FAILED, the backup tool failed"),
    (record(result="ENDED", exit=None, reason=None), "ENDED, no reason was written"),
    (record(result="SKIPPED", started=None, reason="busy"), "SKIPPED, an update pass or a swap was running"),
    (record(night="2027-01-06"), "a night in the future"),
    (record(result="weird"), "an unknown result"),
    (record(result=None, ended=None), "has no end"),
    (record(result=None, started=None), "has no end"),
    (record(night="2027-01-05"), "finds no good set of it"),
])
def test_a_good_answer_of_the_tool_and_another_record_do_not_agree(look, rec, word):
    text = red(look(status(), rec))
    assert word in text and "the two do not agree" in text


@pytest.mark.parametrize("rec,word", [("{broken", "cannot be read"), (record(night="yesterday"), "names no night")])
def test_a_record_that_cannot_be_used_is_red(look, rec, word):
    assert word in red(look(status(), rec))


def test_a_record_that_says_ok_does_not_hide_an_old_set(look):
    text = red(look(alarm("too_old", newest_utc="2027-01-04T05:31:00+00:00"), record()))
    assert "2 nights old" in text and "finds no good set of it" in text


def test_the_tool_does_not_answer(look):
    text = red(look({"unreadable": "no answer in 120 s"}, record()))
    assert "age not known" in text and "no answer in 120 s" in text
    assert "no record" in red(look({"unreadable": "x"}, None))


def test_without_a_record_only_a_set_of_the_same_day_is_calm(look):
    """Review round 16, M1: a first night that fails leaves no record, and the set made by hand is then 1 night old."""
    by_hand = status(newest_utc="2027-01-05T16:00:00+00:00")          # 10:00 Chicago on the 5th
    rows, line = look(by_hand, None)
    assert rows == [] and "0 nights old" in line and "First nightly backup: this night" in line
    # the plan (S13) quotes these two texts
    assert red(look(by_hand, None, NOW + dt.timedelta(days=1))) == \
        "newest good set: 1 night old; the nightly runner has written no record"
    late = alarm("too_old", newest_utc=by_hand["newest_utc"])         # 52 h old: over the tool's limit too
    assert red(look(late, None, NOW + dt.timedelta(days=2))) == \
        "newest good set: 2 nights old (must be 1); the nightly runner has written no record"
    assert "no record" in red(look(status(), None)), "good sets each night, and a runner that cannot write its record"


def test_the_tools_limit_is_never_shorter_than_one_night_by_the_calendar():
    """L3: a set made by hand early in the day is 1 night old until 03:00 two days later, whatever the clocks do."""
    t, longest = dt.datetime(2027, 1, 1, tzinfo=UTC), 0
    for _ in range(366 * 24):
        for h in range(1, 60):
            if (bs.due_night(t + dt.timedelta(hours=h)) - bs.night_of(t)).days + 1 <= bs.MAX_NIGHTS:
                longest = max(longest, h)
        t += dt.timedelta(hours=1)
    assert 47 <= longest <= bs.TOOL_MAX_H


def test_a_run_of_tonight_does_not_make_last_night_red(look):
    now = dt.datetime(2027, 1, 6, 5, 50, tzinfo=UTC)                  # 23:50 Chicago on the 5th
    running = record(night="2027-01-05", started="2027-01-06T05:30:00Z", ended=None, result=None)
    rows, line = look(status(), running, now)
    assert rows == [] and "A backup runs now" in line
    assert "has no end" in red(look(status(), running, now + dt.timedelta(hours=3)))


@pytest.mark.parametrize("utc,night", [
    ("2027-01-05T05:30:00", "2027-01-04"), ("2027-01-05T07:20:00", "2027-01-04"), ("2027-01-05T08:59:00", "2027-01-04"),
    ("2027-01-05T09:00:00", "2027-01-05"), ("2027-07-06T04:30:00", "2027-07-05"), ("2027-07-06T06:20:00", "2027-07-05"),
])
def test_a_night_has_the_date_of_its_evening_in_both_seasons(utc, night):
    assert str(bs.night_of(dt.datetime.fromisoformat(utc).replace(tzinfo=UTC))) == night


def test_the_clock_is_the_one_of_the_guard_beat():
    import guard_heartbeat as gh
    t = dt.datetime(2027, 1, 1, tzinfo=UTC)
    for _ in range(366 * 24):
        assert bs.chicago(t) == gh._chicago(t), t
        t += dt.timedelta(hours=1)


def test_no_folder_and_no_name_of_a_set_can_reach_the_mail(look):
    for bad in (PRIVATE, "Q:", "private_place", "see set-20270105T053100Z-nightly", bs.SETTING):
        out = str(look(alarm("damaged", bad), record(result="FAILED", exit=1, reason=bad)))
        assert "private_place" not in out and "set-2027" not in out and bs.SETTING not in out and "Q:" not in out
        assert "a reason that this mail does not know" in out
    assert "does not know" in red(look(status(), record(result="FAILED", reason=["Q:"])))


def test_a_fault_of_this_program_is_a_red_row(monkeypatch, tmp_path):
    monkeypatch.setattr(bs, "ask", lambda: 1 / 0)
    assert "ZeroDivisionError" in red(bs.check(NOW, str(tmp_path)))


# ------------------------------------------------------------------ the question to the tool
@pytest.fixture
def tool(tmp_path, monkeypatch):
    monkeypatch.setattr(bs, "_setting", lambda: PRIVATE)

    def run(body, limit_s=60):
        path = tmp_path / "tool.py"
        path.write_text("import json, os, sys, time\n" + body)
        return bs.ask(str(path), limit_s)
    return run


def test_the_answer_is_read_and_the_setting_is_handed_over(tool):
    doc = tool(f"assert sys.argv[1:] == ['status', '--json', '--max-age-hours', '49'] and os.environ['{bs.SETTING}'] == {PRIVATE!r}\n"
               f"print('a line before')\nprint(json.dumps({status()!r}))")
    assert doc == status()
    assert tool(f"print(json.dumps({alarm('damaged')!r}))\nsys.exit(1)")["alarms"] == ["damaged"]
    assert tool(f"print(json.dumps({alarm('not_configured')!r}))\nsys.exit(2)")["alarms"] == ["not_configured"]


@pytest.mark.parametrize("body,word", [
    ("raise RuntimeError(os.environ['ECON_BACKUP_ROOT'])", "no usable answer (exit 1)"),
    ("pass", "no usable answer (exit 0)"),
    ("print('ALARM: ' + os.environ['ECON_BACKUP_ROOT'])", "no usable answer"),
    ("print('[1]')", "another form"),
    ("print(json.dumps({'ok': 'yes', 'alarms': []}))", "another form"),
    ("print(json.dumps({'ok': True, 'alarms': []})); sys.exit(1)", "contradicts itself"),
    ("print(json.dumps({'ok': True, 'alarms': ['damaged']}))", "contradicts itself"),
    ("print(json.dumps({'ok': False, 'alarms': []})); sys.exit(1)", "contradicts itself"),
])
def test_an_answer_that_cannot_be_used_is_never_good(tool, body, word):
    out = tool(body)
    assert word in out["unreadable"] and "private_place" not in str(out)


def test_a_tool_that_hangs_is_ended(tool):
    assert "no answer in 2 s" in tool("time.sleep(60)", limit_s=2)["unreadable"]


def test_a_tool_that_is_not_there_is_said(tmp_path):
    assert "no usable answer" in bs.ask(str(tmp_path / "absent.py"))["unreadable"]
