"""A source that rests says so on every pass, the alarm does not call it dead, and the daily mail prints it.

During a rest (fetchers/_common.py, RotationCycle, "THE REST") a pass asks only what is lost. Its failure sentence is
then "1/1 sub-unit(s) transient-failed", and the row in the mail is cut before the note.
"""
import pytest

import updater.send_digest as sd
from updater import health
from updater.notes import FALLBACK_USED_NOTE, REST_NOTE
from updater.strategies.base import NON_FAILURE_NOTES

from test_digest_fallback_route import (MAIL_CASES, T1, T2, T3, _add_run, _gate, _html_block, _run, _send,
                                        _set_newest_cnb_note, _without_note_div, _write_state)
from test_stuck_alarm import at, rf

LOST = ("1/1 sub-unit(s) transient-failed; will retry [T/1: HTTP 404 at https://publisher.example/files/T1.xlsx, "
        "no workbook there, stored rows kept]")
REST = f"{REST_NOTE} 133 units not asked until 2027-01-17"
NOTE = f"{LOST}; {REST}"
CNB = {("cnb", "_all")}


def test_the_note_is_no_failure_and_does_not_excuse_one():
    assert REST_NOTE in NON_FAILURE_NOTES and "; " not in REST
    clean = "3 sub-unit(s) attempted, none failed; 2 deferred by budget, not reached in this pass [x, y]"
    assert health._is_clean_deferral_note(f"{clean}; {REST}")
    assert not health._is_clean_deferral_note(NOTE)
    assert not health._is_clean_deferral_note(f"{clean}; {REST}; csv_derive failed 3/10 series [x]")


def test_the_alarm_names_the_lost_table_and_not_a_dead_source():
    def lines(note):
        return rf([(at(12 - 2 * i), "idb", "_all", "partial", note) for i in range(6)])["stuck"]
    assert [l["grain"] for l in lines(LOST)] == ["UNIT"], "control: without the note it is a source that fails"
    got = lines(NOTE)
    assert [(l["grain"], l["tokens"]) for l in got] == [("SUBUNIT", ["T/1"])], got


def test_a_source_that_fails_as_a_whole_during_a_rest_is_still_a_dead_source():
    rows = [(at(12), "idb", "_all", "partial", NOTE)]
    rows += [(at(8 - 2 * i), "idb", "_all", "transient_fail", "catalogue: HTTP 503") for i in range(5)]
    assert "UNIT" in [l["grain"] for l in rf(rows)["stuck"]]


def _lines(runs, shown=CNB):
    return sd.rest_lines(runs, shown, REST_NOTE)


def test_the_line_has_the_time_of_its_pass():
    got = _lines([_run(T1, status="partial", note=NOTE), _run(T2, status="partial", note=NOTE)])
    assert got[0] == sd.REST_HEAD and got[-1] == "" and len(got) == 3
    assert got[1].split()[:3] == ["cnb", "recorded", T2]
    assert got[1].endswith("133 units not asked until 2027-01-17")


@pytest.mark.parametrize("status", ["locked", "window_stopped", "running", "transient_fail", "definitive_fail",
                                    "killed_external"])
def test_a_later_row_that_says_nothing_of_the_rest_leaves_the_line(status):
    got = _lines([_run(T2, status="partial", note=NOTE), _run(T3, status=status, note="x")])
    assert len(got) == 3 and T2 in got[1]


@pytest.mark.parametrize("later", [_run(T3, note="+3 new rows"), _run(T3, status="partial", note=LOST)])
def test_a_later_pass_without_the_note_takes_the_line_out(later):
    assert _lines([_run(T2, status="partial", note=NOTE), later]) == []
    assert _lines([_run(T2, status="partial", note=NOTE)], shown=set()) == []


@pytest.mark.parametrize("broken, said, other", [
    ("rest_lines", "resting sources: could not be read (RuntimeError)", sd.FALLBACK_ROUTE_HEAD),
    ("fallback_route_lines", "fallback routes: could not be read (RuntimeError)", sd.REST_HEAD)])
def test_a_fault_of_one_section_leaves_the_other_in_the_mail(tmp_path, monkeypatch, capsys, broken, said, other):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T3, "partial", f"{LOST}; {FALLBACK_USED_NOTE} for one file; {REST}")
    _gate(tmp_path, monkeypatch, capsys)

    def fault(*a):
        raise RuntimeError("x")
    monkeypatch.setattr(sd, broken, fault)
    sent = _send(tmp_path, monkeypatch, capsys)
    assert said in sent["body"] and said in sent["html"]
    assert other in sent["body"], "the other section stands"


def test_the_mail_prints_it_in_both_bodies_and_changes_nothing_else(tmp_path, monkeypatch, capsys):
    cases = [c for c in MAIL_CASES if c[0] != "cnb"] + [("cnb", "partial", 1, LOST, 1, None)]
    _write_state(tmp_path, cases)
    _add_run(tmp_path, T3, "partial", LOST)
    _gate(tmp_path, monkeypatch, capsys)
    plain = _send(tmp_path, monkeypatch, capsys)
    assert "resting - " not in plain["body"] + plain["html"]
    _set_newest_cnb_note(tmp_path, NOTE)
    _gate(tmp_path, monkeypatch, capsys)
    marked = _send(tmp_path, monkeypatch, capsys)
    section = _lines([_run(T3, status="partial", note=NOTE)])
    assert marked["subject"] == plain["subject"]
    assert marked["body"].replace("".join(l + "\n" for l in section), "") == plain["body"] != marked["body"]
    assert _without_note_div(marked["html"], _html_block(section)) == plain["html"]
