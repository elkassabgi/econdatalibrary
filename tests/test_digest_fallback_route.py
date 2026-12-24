"""The daily mail names a unit whose newest recorded run took its rows from a FALLBACK route.

THE DEFECT (review of the cnb API fallback, 2026-12-14). A unit that ends `ok` on a fallback route shows
in the mail as id, status and data-through date only: a message is printed for no row outside "Needs
attention" and "In progress". The fetcher's sentence ("api.cnb.cz fallback used - ...") reached the run
log and the state store and no mail, so the primary host could stay dead for months unseen (R344, R419).

THE RULES PINNED HERE:
  * a fetcher puts updater/notes.FALLBACK_USED_NOTE in the message of a pass that used its fallback; the
    mail lists each unit whose NEWEST `runs` row holds it, in both bodies, whatever the unit's status;
  * the line is ONE recorded run: its own time, its own status, its own note. A later pass without the
    words (the primary route, a probe match, a failure) takes the unit out of the section, so an old
    message never stands under a new time (R147, R23; orchestrate's probe-matched branch moves
    unit_state.last_attempt_utc and keeps last_error);
  * a later row that is no pass (`locked`, `window_stopped`, `running`) does NOT take the unit out: the
    line stays, with the time of the pass on the fallback;
  * nothing matches -> no heading, no line, in neither body;
  * the section changes nothing else: subject, counts, the gate's verdicts and every other byte of both
    bodies are the same with and without it;
  * a fault of the section is SAID and does not stop the mail.
"""
from __future__ import annotations

import html as H
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import updater.send_digest as sd  # noqa: E402
from updater import health, notes  # noqa: E402

from test_digest_in_progress import CASES, _gate, _send, _write_state  # noqa: E402

pytestmark = pytest.mark.usefixtures("healthy_values")

MARK = notes.FALLBACK_USED_NOTE
SENTENCE = f"api.cnb.cz {MARK} - www.cnb.cz did not answer"
USED = f"+30 new rows; {SENTENCE} - year 2026 - 30 row(s) after the stored max taken from the API"
QUIET = f"no new rows; {SENTENCE} - year 2026 - 0 row(s) after the stored max taken from the API"
T1, T2, T3 = "2026-12-12T06:10:00+00:00", "2026-12-13T06:10:00+00:00", "2026-12-14T06:10:00+00:00"
PROBE_MATCH = "vintage probe matched stored (etag-1)"            # the note orchestrate writes for a probe match
CNB = {("cnb", "_all")}                                          # the (source_id, unit_id) pairs of unit_state
SHOWN = CNB | {("bls", "_all"), ("other", "flow_a"), ("other", "flow_b")}


def _run(ts, sid="cnb", status="ok", note=USED, uid="_all", rid=None):
    return {"id": rid, "ts_utc": ts, "source_id": sid, "unit_id": uid, "status": status, "note": note}


def _lines(runs, shown=SHOWN, mark=MARK):
    return sd.fallback_route_lines(runs, shown, mark)


# ---------------------------------------------------------------- the rule itself
def test_a_unit_whose_newest_run_says_it_is_listed_with_that_runs_own_time():
    lines = _lines([_run(T1, note="+30 new rows"), _run(T2)])
    assert lines[0] == sd.FALLBACK_ROUTE_HEAD and lines[-1] == "" and len(lines) == 3
    assert lines[1].split()[:4] == ["cnb", "ok", "recorded", T2]
    assert lines[1].endswith(USED.split("; ")[1])                # the segment that holds the words, not "+30 new rows"
    # the heading cannot be read as "today's run": it says stored state, and how to tell
    assert "NEWEST RECORDED pass" in sd.FALLBACK_ROUTE_HEAD
    assert "only if that time is inside this run" in sd.FALLBACK_ROUTE_HEAD


@pytest.mark.parametrize("status, note", [("no_change", QUIET), ("partial", "1/2 sub-unit(s) transient-failed; "
                                          "will retry [2025: x]; " + USED), ("transient_fail", USED)])
def test_every_status_is_listed_with_its_own_status_word(status, note):
    lines = _lines([_run(T2, status=status, note=note)])
    assert len(lines) == 3 and lines[1].split()[:2] == ["cnb", status] and SENTENCE in lines[1]


@pytest.mark.parametrize("later, why", [
    (_run(T3, status="no_change", note=PROBE_MATCH), "a probe match after it: no fetch was made in that pass"),
    (_run(T3, note="+30 new rows"), "a later pass on the primary route"),
    (_run(T3, status="transient_fail", note="UNEXPECTED:RuntimeError('x')"), "a later failure"),
    (_run(T3, note=None), "a later run without a note"),
], ids=["probe match", "primary route", "failure", "no note"])
def test_an_older_run_on_the_fallback_is_not_shown_under_a_newer_run(later, why):
    """The probe-matched shape (review P1): the message is of T2, the unit's last attempt is T3. Nothing may
    present the T2 message as of T3 - and nothing is shown at all, because the newest run does not say it."""
    assert _lines([_run(T2), later]) == [], why
    assert _lines([later, _run(T2)]) != [], "control: the same two rows in the other order of time ARE listed"


@pytest.mark.parametrize("status, note", [
    ("locked", "locked: held by orch-1 until 2026-12-14T08:00:00+00:00"),
    ("window_stopped", "window stop, no durable progress, all work deferred (streak 1): x"),
    ("running", None),
])
def test_a_row_that_is_no_pass_does_not_take_the_unit_out_of_the_section(status, note):
    """Review N1: the cloud pass meets the workstation's lease and writes a `locked` row. No pass ran since the
    one on the fallback, so the line stays - with the time of the FALLBACK run (T2), never of the later row."""
    lines = _lines([_run(T2), _run(T3, status=status, note=note)])
    assert len(lines) == 3 and lines[1].split()[:4] == ["cnb", "ok", "recorded", T2] and T3 not in lines[1]
    # the pair: a later row that IS a pass, on the primary route, takes the unit out (also after such a row)
    assert _lines([_run(T2), _run(T3, status=status, note=note), _run(T3, note="+30 new rows")]) == []
    # and a no-pass row alone, or after a primary-route pass, lists nothing
    assert _lines([_run(T3, status=status, note=note)]) == []
    assert _lines([_run(T2, note="+30 new rows"), _run(T3, status=status, note=note)]) == []


def test_the_no_pass_statuses_are_the_ones_the_orchestrator_and_the_gate_use():
    assert set(health._STUCK_NEUTRAL_STATUSES) <= set(sd.FALLBACK_NOT_A_PASS)
    src = open(os.path.join(ROOT, "updater", "orchestrate.py"), encoding="utf-8").read()
    for status in ("locked", "window_stopped"):
        assert status in sd.FALLBACK_NOT_A_PASS and f'unit.unit_id, "{status}"' in src, status
    # every status that is a result of a pass is read
    for status in health._STUCK_SUCCESS_STATUSES + health._STUCK_FAIL_STATUSES:
        assert status not in sd.FALLBACK_NOT_A_PASS, status


def test_the_order_of_the_rows_decides_not_the_text_of_the_time():
    """health.read_runs orders by (ts_utc, id); the last row of a unit in that order is its newest."""
    lines = _lines([_run(T2, rid=1, note="+30 new rows"), _run(T2, rid=2)])
    assert len(lines) == 3 and T2 in lines[1]
    assert _lines([_run(T2, rid=1), _run(T2, rid=2, note="+30 new rows")]) == []


@pytest.mark.parametrize("runs, why", [
    ([_run(T2, note="+30 new rows")], "the primary route"),
    ([_run(T2, note=None)], "no note"),
    ([_run(T2, note="")], "an empty note"),
    ([_run(T2, status="partial", note="1/1 sub-unit(s) transient-failed; will retry [2026: www.cnb.cz did not "
           "answer and the api.cnb.cz fallback failed - no answer]")], "the fallback was tried, not used"),
    ([_run(T2, sid="left_the_registry")], "a source the mail does not report on"),
    ([_run(T2, uid="a_unit_cnb_no_longer_has")], "a unit that unit_state no longer has (review defect d)"),
    ([_run(T2, note=USED.replace("fallback used", "fallback  used"))], "not the words"),
    ([], "no runs at all"),
], ids=lambda v: v if isinstance(v, str) else "")
def test_nothing_is_listed_otherwise(runs, why):
    assert _lines(runs) == [], why


def test_no_marker_gives_nothing():
    assert _lines([_run(T2)], mark="") == [] and _lines([_run(T2)], mark=None) == []


def test_two_units_one_heading_and_a_named_unit_shows_its_unit_id():
    lines = _lines([_run(T1), _run(T2, sid="other", uid="flow_a", status="no_change", note=QUIET),
                    _run(T2, sid="other", uid="flow_b", note="+1 new rows")])
    assert len(lines) == 4 and lines.count(sd.FALLBACK_ROUTE_HEAD) == 1
    assert lines[1].split()[0] == "cnb" and lines[2].split()[:2] == ["other/flow_a", "no_change"]
    assert T1 in lines[1] and T2 in lines[2]


def test_a_long_segment_is_cut():
    line = _lines([_run(T2, note="x" * 500 + "; " + SENTENCE + " - " + "y" * 500)])[1]
    assert SENTENCE in line and "xxx" not in line and line.count("y") == 150 - len(SENTENCE) - 3


def test_the_marker_is_plain_words_no_reader_of_a_note_takes_for_something_else():
    assert MARK == "fallback used"
    for msg in (USED, QUIET):
        assert not health._is_clean_deferral_note(msg)
        assert not health._DEFERRAL_BASE.search(msg) and not health._STUCK_ALL_FAILED.search(msg)
    assert sd.kind_of(USED) == sd.kind_of("+30 new rows")        # the attention sort does not move on it


# ---------------------------------------------------------------- the whole mail, both bodies
MAIL_CASES = [c for c in CASES if c[0] in ("bls", "abs", "cso")] + [("cnb", "ok", 1, "+30 new rows", 1, None)]
CNB_OK_ROW = f"     {'cnb':20} {'ok':15} data through "         # the row of the current-sources list, as main writes it


def _db(tmp_path):
    return sqlite3.connect(str(tmp_path / "state.db"))


def _add_run(tmp_path, ts, status, note, sid="cnb"):
    con = _db(tmp_path)
    try:
        con.execute("INSERT INTO runs(ts_utc,source_id,unit_id,status,obs,dur_s,note) VALUES(?,?,?,?,?,?,?)",
                    (ts, sid, "_all", status, 0, 1.0, note))
        con.commit()
    finally:
        con.close()


def _set_newest_cnb_note(tmp_path, text):
    """Only the note of cnb's newest run row and the unit's stored message change; every time stays."""
    con = _db(tmp_path)
    try:
        rid = con.execute("SELECT max(id) FROM runs WHERE source_id='cnb'").fetchone()[0]
        assert con.execute("UPDATE runs SET note=? WHERE id=?", (text, rid)).rowcount == 1
        assert con.execute("UPDATE unit_state SET last_error=? WHERE source_id='cnb'", (text,)).rowcount == 1
        con.commit()
    finally:
        con.close()


def _html_block(section):
    return "<br>".join(H.escape(l.strip()) for l in section if l.strip())


def _without_note_div(html, inner):
    """`html` with the one note box that holds `inner` taken out."""
    assert html.count(inner) == 1
    start = html.index(inner)
    a = html.rindex("<div ", 0, start)
    b = html.index("</div>", start) + len("</div>")
    return html[:a] + html[b:]


def test_the_mail_lists_it_in_both_bodies_and_changes_nothing_else(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T1, "ok", USED)                           # an OLDER run on the fallback ...
    _add_run(tmp_path, T3, "ok", "+30 new rows")                 # ... and the newest run on the primary route
    gate_before = _gate(tmp_path, monkeypatch, capsys)
    plain = _send(tmp_path, monkeypatch, capsys)

    # ABSENT when the newest run does not say it: no heading, no line, in neither body
    for text in (plain["body"], plain["html"]):
        assert "fallback route" not in text and "NEWEST RECORDED" not in text and MARK not in text
    assert plain["body"].count(CNB_OK_ROW) == 1

    _set_newest_cnb_note(tmp_path, USED)                         # the same run row, now a run on the fallback
    gate_after = _gate(tmp_path, monkeypatch, capsys)
    marked = _send(tmp_path, monkeypatch, capsys)

    # no health verdict, no count and no subject moved
    assert gate_after == gate_before and "cnb" in gate_after
    assert marked["subject"] == plain["subject"]

    # the text body: the section, once, with the time of the run that says it (T3, not T1)
    section = sd.fallback_route_lines([_run(T3)], CNB, MARK)
    assert len(section) == 3 and T3 in section[1] and SENTENCE in section[1]
    block = "".join(l + "\n" for l in section)
    assert marked["body"].count(block) == 1 and T1 not in marked["body"]
    # ... and with the section taken out, the body is the body of the mail without it, byte for byte
    assert marked["body"].replace(block, "") == plain["body"]
    # it stands before the list of current sources, and the cnb row there is as it was
    assert marked["body"].index(block) < marked["body"].index(f"     {'bls':20} ok")
    assert marked["body"].count(CNB_OK_ROW) == 1

    # the HTML body (the mail people read): the same lines, once, and nothing else changed
    inner = _html_block(section)
    assert _without_note_div(marked["html"], inner) == plain["html"]
    assert marked["html"].index(inner) < marked["html"].index("Current sources (")


def test_a_partial_unit_on_the_fallback_is_listed_and_its_attention_row_and_the_counts_stay(tmp_path, monkeypatch, capsys):
    """The message of a `partial` row is cut before the sentence under Needs attention (72 / 110 characters)."""
    failed = "1/2 sub-unit(s) transient-failed; will retry [2025: www.cnb.cz did not answer and the api.cnb.cz " \
             "fallback failed - zero rows]"
    cases = [c for c in MAIL_CASES if c[0] != "cnb"] + [("cnb", "partial", 1, failed, 1, None)]
    _write_state(tmp_path, cases)
    _add_run(tmp_path, T3, "partial", failed)
    _gate(tmp_path, monkeypatch, capsys)
    plain = _send(tmp_path, monkeypatch, capsys)
    assert "!! cnb" in plain["body"] and "NEWEST RECORDED" not in plain["body"] + plain["html"]

    both = failed + "; " + SENTENCE + " - year 2026 - 30 row(s) after the stored max taken from the API"
    _set_newest_cnb_note(tmp_path, both)                         # the same run: one year failed, one used the fallback
    _gate(tmp_path, monkeypatch, capsys)
    marked = _send(tmp_path, monkeypatch, capsys)
    section = sd.fallback_route_lines([_run(T3, status="partial", note=both)], CNB, MARK)
    block = "".join(l + "\n" for l in section)
    assert marked["subject"] == plain["subject"]
    assert marked["body"].replace(block, "") == plain["body"], "the attention row and the counts are as they were"
    assert _without_note_div(marked["html"], _html_block(section)) == plain["html"]
    assert section[1].split()[:2] == ["cnb", "partial"]


def test_a_green_morning_stays_green_with_the_section(tmp_path, monkeypatch, capsys):
    """Review D09: every other mail test here sends a FAILED run, where `healthy` is False before and after.
    This one is a successful run with ok rows only: the main verdict must not move when the section has a line."""
    _write_state(tmp_path, [c for c in CASES if c[0] == "bls"] + [("cnb", "ok", 1, "+30 new rows", 1, None)])
    _add_run(tmp_path, T3, "ok", "+30 new rows")
    _gate(tmp_path, monkeypatch, capsys)
    plain = _send(tmp_path, monkeypatch, capsys, "success")
    _set_newest_cnb_note(tmp_path, USED)
    _gate(tmp_path, monkeypatch, capsys)
    marked = _send(tmp_path, monkeypatch, capsys, "success")
    assert sd.FALLBACK_ROUTE_HEAD in marked["body"] and sd.FALLBACK_ROUTE_HEAD not in plain["body"]
    assert plain["subject"] == "econdatalibrary daily: OK — 2 sources current" == marked["subject"]
    for sent in (plain, marked):
        assert "All systems normal" in sent["html"] and "Needs attention" not in sent["html"]
    section = sd.fallback_route_lines([_run(T3)], CNB, MARK)
    assert marked["body"].replace("".join(l + "\n" for l in section), "") == plain["body"]
    assert _without_note_div(marked["html"], _html_block(section)) == plain["html"]


def test_the_mail_drops_a_line_of_a_unit_that_unit_state_no_longer_has(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    con = _db(tmp_path)
    con.execute("INSERT INTO runs(ts_utc,source_id,unit_id,status,obs,dur_s,note) VALUES(?,?,?,?,?,?,?)",
                (T3, "cnb", "an_old_unit", "ok", 0, 1.0, USED))
    con.commit()
    con.close()
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys)
    assert "NEWEST RECORDED" not in sent["body"] + sent["html"] and "an_old_unit" not in sent["body"]


def test_the_mail_keeps_the_line_after_a_locked_row_with_the_time_of_the_fallback_run(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T1, "ok", USED)                           # the last PASS: on the fallback
    _add_run(tmp_path, T3, "locked", "locked: held by orch-1 until 2026-12-14T08:00:00+00:00")
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys)
    section = sd.fallback_route_lines([_run(T1)], CNB, MARK)
    assert "".join(l + "\n" for l in section) in sent["body"] and _html_block(section) in sent["html"]
    assert f"recorded {T3}" not in sent["body"] and f"recorded {T3}" not in sent["html"]


def test_a_note_with_html_characters_is_escaped_in_the_html_body(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T3, "ok", f"+1 new rows; <b>{MARK}</b> & <script>x</script>")
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys)
    assert f"<b>{MARK}</b> & <script>x</script>" in sent["body"]
    assert "<script>x" not in sent["html"] and f"&lt;b&gt;{MARK}&lt;/b&gt; &amp; &lt;script&gt;" in sent["html"]


def test_a_fault_of_the_section_is_said_and_the_mail_still_goes(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T3, "ok", USED)
    _gate(tmp_path, monkeypatch, capsys)
    good = _send(tmp_path, monkeypatch, capsys)

    def broken(runs, shown, mark):
        raise RuntimeError("x")

    monkeypatch.setattr(sd, "fallback_route_lines", broken)
    sent = _send(tmp_path, monkeypatch, capsys)
    said = "fallback routes: could not be read (RuntimeError)"
    assert said in sent["body"] and said in sent["html"] and "unknown this morning" in sent["body"]
    assert sent["subject"] == good["subject"] and "NEWEST RECORDED" not in sent["body"]


def test_no_runs_table_is_said_too(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, MAIL_CASES)
    _gate(tmp_path, monkeypatch, capsys)
    con = _db(tmp_path)
    con.execute("DROP TABLE runs")
    con.commit()
    con.close()
    sent = _send(tmp_path, monkeypatch, capsys)
    assert "fallback routes: could not be read (OperationalError)" in sent["body"]
    assert "fallback routes: could not be read (OperationalError)" in sent["html"]
