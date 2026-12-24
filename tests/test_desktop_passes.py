"""updater/desktop_passes.py: what the daily mail says about this workstation's passes, the shown catalogue and the
checks (T0 plan B39, C10 and review round 6, D1 to D5; B42). Each test plants the fault that its line must name."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from updater import desktop_passes as dp  # noqa: E402
from updater import pass_runs  # noqa: E402

NOW = dt.datetime(2027, 1, 5, 20, 5, tzinfo=dt.timezone.utc)
GOOD = {"day": "2027-01-05", "started": "2027-01-05T12:00:00Z", "ended": "2027-01-05T15:00:00Z", "done": True,
        "end": "done", "good": True, "rc": 0, "advanced": 31, "stopped": [], "not_reached": [], "later": [],
        "last_ok_ended": "2027-01-05T15:00:00Z"}


def split(ids):
    """The stand-in of send_digest._split_withheld: ids that start with 'hid' may not be named."""
    ids = list(ids)
    return [i for i in ids if not i.startswith("hid")], len([i for i in ids if i.startswith("hid")])


def line(which="small", problem=None, **kw):
    return dp.pass_line(which, {**GOOD, **kw}, NOW, split, problem)


def test_a_good_pass_is_one_calm_line():
    s = line()
    assert "ATTENTION" not in s and "finished" in s and "31 unit(s)" in s and "\n" not in s


def test_D1_a_big_pass_with_nothing_due_is_good():
    s = line("big", end="nothing_due", advanced=0)
    assert "ATTENTION" not in s and "nothing was due" in s


def test_D3_the_writers_verdict_decides_and_not_the_exit_code():
    assert "ATTENTION" not in line(end="clock", rc=124, good=True), "stopped by the clock WITH progress is good"
    s = line(end="clock", rc=0, good=False)
    assert "ATTENTION" in s and "not a good pass" in s, "exit 0 does not make a pass good"
    rec = {k: v for k, v in GOOD.items() if k != "good"}
    assert "ATTENTION" in dp.pass_line("small", rec, NOW, split), "no verdict is not a good verdict"


@pytest.mark.parametrize("rc, end, words", [
    (1, "done", "dates of published CSVs are lost"), (1, "clock", "RUN FAILURE"), (1, "nothing_due", "RUN FAILURE"),
    (2, "failed", "asked no source"), (124, "failed", "the launcher stopped the updater"),
    (-1073741819, "failed", pass_runs.EXIT_OTHER)])
def test_a_code_that_is_not_0_is_said_with_its_meaning_also_on_a_good_pass(rc, end, words):
    for good in (True, False):
        s = line(end=end, rc=rc, good=good)
        assert "ATTENTION" in s and f"exit {rc}: " in s and words in s and "\n" not in s
        assert ("not a good pass" in s) is (not good), "the verdict stays the writer's"


def test_no_code_and_a_pass_that_has_not_ended_get_no_meaning():
    assert "exit" not in line(rc=None) and "exit" not in line(rc=1, ended=None)
    assert pass_runs.EXIT_OTHER not in line(rc="unknown", good=False)


def test_the_reason_is_printed_and_only_a_running_updater_needs_a_person():
    runs = "the updater could not be ended and still runs; a new process does the others; its end code is unknown"
    s = line(end="failed", good=False, rc="unknown", why=runs)
    assert "not a good pass (exit unknown): " + runs in s and "A PERSON MUST END THE UPDATER BY HAND" in s and "\n" not in s
    s = line(good=False, rc="unknown", why="it went through its list; its end code is unknown")
    assert "its end code is unknown" in s and "A PERSON" not in s, "a missing code alone needs nobody"
    assert "went through" not in line(why="it went through its list"), "a good pass stays calm"
    assert "not a good pass (exit 1)" in line(good=False, rc=1) and "None" not in line(good=False, rc=1), "a record without a reason"
    with open(os.path.join(ROOT, "tools", "desktop_pass_plan.ps1"), encoding="utf-8-sig") as fh:
        assert dp.STILL_RUNS in fh.read(), "the launcher writes these words"


def test_the_reason_never_names_a_source_that_may_not_be_named():
    why = "stopped: a unit made no step ({}, left out for the rest of the day); a new process does the others"
    s = line(end="failed", good=False, rc=124, stopped=["hidden_one"], why=why.format("hidden_one"))
    assert "hidden" not in s and "(not named, left out" in s
    assert "(boc, left out" in line(end="failed", good=False, rc=124, stopped=["boc"], why=why.format("boc"))


def test_the_problem_of_the_beat_never_names_a_source_that_may_not_be_named():
    """The text is the one that the beat makes from the record of the launcher."""
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import guard_heartbeat
    why = "stopped: a unit made no step ({}, left out for the rest of the day); a new process does the others"

    def problem(source):
        rec = {**GOOD, "good": False, "end": "failed", "why": why.format(source), "last_ok_ended": None}
        return guard_heartbeat._one_pass_problem("small", rec, NOW, NOW - dt.timedelta(days=9), 30)
    assert "hidden_one" in problem("hidden_one"), "the fault is planted"
    s = line(problem=problem("hidden_one"))
    assert "ATTENTION" in s and "hidden" not in s and "(not named, left out" in s
    assert "(boc, left out" in line(problem=problem("boc"))
    for n in range(60, 161):                              # the cut at 160 comes after the replacement
        assert "hid" not in line(problem="x" * n + " (hidden_one, left out for the rest of the day)")


def test_D4_the_second_turn_is_later_and_not_missing():
    s = line(later=["b", "a"])
    assert "later today: 2 (a, b)" in s and "ATTENTION" not in s
    assert "later today" not in line()


def test_a_stopped_source_a_problem_and_an_old_good_end_are_attention():
    assert "sources were stopped" in line(stopped=["x"]) and "ATTENTION" in line(stopped=["x"])
    assert "planted problem" in line(problem="planted problem") and "ATTENTION" in line(problem="p")
    old = (NOW - dt.timedelta(hours=31)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert "last good end 31 h ago" in line(last_ok_ended=old)
    assert "ATTENTION" not in line("big", last_ok_ended=old), "54 h for the big pass"
    assert "no good pass on record" in line(last_ok_ended=None)


def test_an_unknown_progress_is_attention_also_beside_a_young_good_end():
    """The progress check gave no answer (the launcher ended it after its limit): the writer never calls that good."""
    s = line(advanced=None, good=False)
    assert "ATTENTION" in s and "unknown number of unit(s) advanced" in s and "the progress check gave no answer" in s
    assert "ATTENTION" in line(advanced=None, good=True), "also when a record calls it good"
    assert "progress check" not in line(advanced=0) and "progress check" not in line(advanced=None, ended=None)


def test_a_stop_that_is_not_in_the_state_store_is_named_here():
    s = line(end="clock", unrecorded=["a", "hid_x"])
    assert "ATTENTION" in s and "a stop is not in the state store: 2 (a and 1 not named)" in s and "hid_x" not in s
    assert "ATTENTION" not in line(unrecorded=[])


def test_no_record_and_an_unreadable_record_are_said(tmp_path):
    assert "no record" in dp.pass_line("small", dp.read_record("small", str(tmp_path)), NOW, split)
    (tmp_path / dp.PASSES["small"][0]).write_text("{broken")
    s = dp.pass_line("small", dp.read_record("small", str(tmp_path)), NOW, split)
    assert "ATTENTION" in s and "unreadable" in s
    (tmp_path / dp.PASSES["small"][0]).write_text("[]")
    assert "unreadable" in dp.read_record("small", str(tmp_path))


def test_a_withheld_id_is_counted_and_not_named():
    s = line(not_reached=["hid_x", "a"])
    assert "hid_x" not in s and "2 (a and 1 not named)" in s
    nine = line(not_reached=[f"s{i}" for i in range(9)])
    assert "9 (" in nine and "and 1 more" in nine


# ------------------------------------------------------------------ the catalogue that users see (B42)
SHOWN = {"copied_utc": "2027-01-05T08:05:00Z", "waiting": 41}
OWN = {"last_good_utc": "2027-01-05T08:30:00Z", "hold": False, "red": False, "small_losses": [], "reason": None}


def swap(shown=None, **own):
    return dp.swap_lines({**SHOWN, **(shown or {})}, {**OWN, **own}, NOW, split)


def test_the_swap_line_is_always_there():
    assert swap() == ["  Catalogue shown to users: of 2027-01-05 08:05Z, 0.5 days old; 41 series wait for the next swap."]
    for shown in (None, {"unreadable": "ConnectionRefusedError"}, {}, {"copied_utc": "?"}):
        out = dp.swap_lines(shown, OWN, NOW, split)
        assert len(out) == 1 and "ATTENTION Catalogue shown to users: cannot tell" in out[0], shown


def test_a_dead_runner_is_said_from_its_last_good_swap():
    """It cannot write that it is late, so the reader works it out at mail time. The beat may still look young."""
    late = swap(last_good_utc="2027-01-02T20:05:00Z", reason="no lock in time")
    assert "ATTENTION SWAP MISSING SINCE 3.0 DAYS: no lock in time" in late[1] and "ATTENTION" in late[0]


def test_no_record_a_broken_one_and_one_without_a_good_swap_are_never_silent(tmp_path):
    def lines():
        return "\n".join(dp.swap_lines(SHOWN, dp.read_json(dp.SWAP_RECORD, str(tmp_path)), NOW, split))
    assert "ATTENTION NO GOOD SWAP IS RECORDED: the swap runner has written no record" in lines()
    for text, word in (("{broken", "SWAP RECORD IS UNREADABLE"), ("[]", "SWAP RECORD IS UNREADABLE"),
                       ('{"last_good_utc": null, "reason": "r"}', "NO GOOD SWAP IS RECORDED: r"),
                       ('{"last_good_utc": "soon"}', "NO GOOD SWAP IS RECORDED"), ("{}", "NO GOOD SWAP IS RECORDED")):
        (tmp_path / dp.SWAP_RECORD).write_text(text)
        assert "ATTENTION" in lines() and word in lines(), text


def test_the_swap_line_at_the_limit_and_when_it_is_held():
    at = NOW - dt.timedelta(hours=dp.SWAP_LATE_H)
    assert len(swap(last_good_utc=at.isoformat())) == 1
    assert "SWAP MISSING" in swap(last_good_utc=(at - dt.timedelta(minutes=1)).isoformat())[1]
    held = swap(hold=True, reason="a source lost rows")
    assert "ATTENTION" in held[0] and "SWAP ON HOLD, a person must look: a source lost rows" in held[1]
    assert "SWAP CHECK RED" in swap(red=True)[1]


def test_a_flip_back_to_an_older_copy_is_said():
    assert "OLDER THAN THE LAST GOOD SWAP" in swap(shown={"copied_utc": "2027-01-03T08:05:00Z"})[1]


def test_what_is_not_known_is_not_a_zero_and_losses_are_listed():
    assert "is not known" in swap(shown={"waiting": None})[0]
    assert "12 series fewer" in swap(shown={"waiting": -12})[0]
    out = swap(small_losses=[{"source": "a", "lost": 5}, {"source": "hid_x", "lost": 7}])[-1]
    assert "2 (a and 1 not named); 12 series in all" in out and "hid_x" not in out


# ------------------------------------------------------------------ the checks, and the whole section
def part(state, name="health gate"):
    return {"name": name, "state": state, "rc": 0, "minutes": 1, "limit_min": 25, "log": "x.log"}


def test_only_ok_is_calm():
    assert "ATTENTION" not in dp.part_lines([part("ok")])[0]
    for state, word in (("red", "RED"), ("hung", "HUNG"), ("unmeasured", "NOT MEASURED"), ("new word", "NOT MEASURED"),
                        (None, "NOT MEASURED")):
        s = dp.part_lines([part(state)])[0]
        assert "ATTENTION" in s and word in s and "health gate" in s
    assert "ATTENTION" in dp.part_lines([])[0]


def test_the_subjects_run_word():
    assert dp.overall([part("ok"), part("ok")]) == "success"
    assert dp.overall([part("ok"), part("red")]) == "red checks"
    assert dp.overall([part("red"), part("hung")]) == "not fully measured"
    assert dp.overall([]) == dp.overall(None) == "not measured"


def test_D5_the_beats_lists_are_named(tmp_path):
    beat = {dp.BEAT_STARVED: "two daily sources", dp.BEAT_UNFINISHED: ["big_a"], dp.BEAT_REFUSED: ["big_b"],
            dp.BEAT_PROBLEM.format("big"): "planted", dp.BEAT_PASSES: {"small": GOOD, "big": GOOD}}
    text = "\n".join(dp.section(beat, [part("ok")], NOW, split, logs=str(tmp_path)))
    for word in ("two daily sources", "not finished after 3 nights: 1 (big_a)", "not started for 3 nights: 1 (big_b)",
                 "planted"):
        assert word in text


def test_a_withheld_id_in_the_starved_text_is_not_named(tmp_path):
    text = "3 daily source(s) without a finished run on 2 days in a row: aa (no try), hid_x (it failed), zz (no try)"
    out = "\n".join(dp.section({dp.BEAT_STARVED: text}, [part("ok")], NOW, split, logs=str(tmp_path)))
    assert "aa (no try), (not named) (it failed), zz (no try)" in out and "3 daily source(s)" in out and "hid_x" not in out
    none = dp._starved_text(text, lambda ids: ([], len(ids)))                # the list of the withheld ids cannot be read
    assert "aa" not in none and "zz" not in none and none.count("(not named)") == 3, "closed: nothing is named"


def test_sources_that_never_finish_are_named_and_a_withheld_one_is_counted(tmp_path):
    def text(ids):
        return "\n".join(dp.section({dp.BEAT_NEVER_FINISH: ids}, [part("ok")], NOW, split, logs=str(tmp_path)))
    assert dp.BEAT_NEVER_FINISH == "desktop_pass_never_finish", "tools/guard_heartbeat.py writes this name"
    out = text(["bb", "hid_x", "aa"])
    assert "ATTENTION sources stopped before the end in 3 runs one after the other: 3 (aa, bb and 1 not named)" in out
    assert "hid_x" not in out
    assert "one after the other" not in text([])


def test_the_second_turn_has_a_line_only_when_it_is_on_record(tmp_path):
    def lines():
        return dp.section({}, [part("ok")], NOW, split, logs=str(tmp_path))
    assert "second turn" not in "\n".join(lines())
    path = tmp_path / dp.SECOND[0]
    path.write_text(json.dumps({**GOOD, "last_ok_ended": "2026-11-01T00:00:00Z"}))
    assert "second turn: day 2027-01-05" in lines()[1] and "ATTENTION" not in lines()[1], "it has no age limit"
    path.write_text(json.dumps({**GOOD, "good": False, "rc": 1, "end": "failed"}))
    assert "ATTENTION" in lines()[1] and "not a good pass" in lines()[1]
    path.write_text("{broken")
    assert "unreadable" in lines()[1] and "big pass" in lines()[2]


def test_the_file_of_this_machine_wins_over_the_beat(tmp_path):
    (tmp_path / dp.PASSES["small"][0]).write_text(json.dumps({**GOOD, "advanced": 99}))
    out = dp.section({dp.BEAT_PASSES: {"small": GOOD, "big": GOOD}}, [part("ok")], NOW, split, logs=str(tmp_path))
    assert "99 unit(s)" in out[0] and "31 unit(s)" in out[1]


def test_an_unreadable_beat_still_gives_every_line(tmp_path):
    out = dp.section({"unreadable": "x"}, [part("ok")], NOW, split, logs=str(tmp_path))
    assert "small pass" in out[0] and "big pass" in out[1]
    assert "runs of the updater: no list" in out[2] and "Catalogue shown to users" in out[3]


def test_the_runner_uses_the_names_of_this_table():
    with open(os.path.join(ROOT, "tools", "selfhost", "run_daily_gate.ps1"), encoding="ascii") as fh:
        src = fh.read()
    assert f"'{dp.PASSES['small'][0]}'" in src
    for field in ("day", "done"):
        assert f".{field}" in src


@pytest.mark.parametrize("word", ["done", "nothing_due", "clock", "failed"])
def test_every_end_has_words(word):
    assert dp.END_WORDS[word]
