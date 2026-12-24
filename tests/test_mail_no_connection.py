"""The daily mail says since when a publisher takes no connection (send_digest.no_connection_lines).

dst, 2026-12-21: each morning showed one failed row, with no date and no difference to a fault that we can repair."""
import pytest

import updater.send_digest as sd

from test_digest_fallback_route import MAIL_CASES, T1, T2, T3, _add_run, _gate, _html_block, _run, _send, _write_state

NO = ("DST catalog: HTTPSConnectionPool(host='api.publisher.example', port=443): Max retries exceeded with url: /v1/tables"
      "?[query removed] (Caused by ConnectTimeoutError(<HTTPSConnection>, 'Connection timed out. (connect timeout=15)'))")
T4 = "2026-12-15T06:10:00+00:00"
CNB = {("cnb", "_all")}


def _down(ts, note=NO, status="transient_fail"):
    return _run(ts, status=status, note=note)


def _lines(*runs, shown=CNB):
    return sd.no_connection_lines(list(runs), shown)


def test_it_says_since_when_and_the_last_clean_pass():
    got = _lines(_run(T1, note="+3 new rows"), _down(T2), _down(T3))
    assert got[0] == sd.NO_CONNECTION_HEAD and got[-1] == "" and len(got) == 3
    assert got[1].split() == "cnb since 2026-12-13 (2 passes); last clean pass 2026-12-12".split()


def test_a_partial_pass_is_not_called_clean():
    got = _lines(_run(T1, status="partial", note="1/2 sub-unit(s) transient-failed"), _down(T2), _down(T3))
    assert "last clean pass not in the kept history" in got[1]


@pytest.mark.parametrize("answer", ["DST catalog HTTP 503", "DST catalog: bad json: x",
                                    "HTTPSConnectionPool(host='x', port=443): Read timed out. (read timeout=90)",
                                    "('Connection aborted.', RemoteDisconnected('Remote end closed connection'))", None,
                                    f"{NO}; host b: HTTP 503", f"503 Server Error: x; {NO}"])
def test_a_publisher_that_answers_is_not_named(answer):
    assert _lines(_run(T1), _down(T2, answer), _down(T3, answer)) == []
    assert _lines(_run(T1), _down(T2), _down(T3), _down(T4, answer)) == [], "the newest pass decides"
    got = _lines(_down(T1), _down(T2, answer), _down(T3), _down(T4))
    assert "since 2026-12-14 (2 passes)" in got[1], "an answer in between starts the count again"


def test_one_pass_a_good_pass_and_an_unknown_unit_give_no_line():
    assert _lines(_run(T1), _down(T2)) == []
    assert _lines(_down(T1), _down(T2), _run(T3)) == []
    assert _lines(_down(T1), _down(T2), shown=set()) == []
    assert _lines(_down(T1), _down(T2, status="partial")) == [], "a part of the source was reached"


@pytest.mark.parametrize("status", ["locked", "window_stopped", "running"])
def test_a_row_that_is_no_pass_changes_nothing(status):
    assert "(2 passes)" in _lines(_run(T1), _down(T2), _run(T3, status=status, note="x"), _down(T4))[1]


@pytest.mark.parametrize("text", [
    "Failed to establish a new connection: [Errno 113] No route to host", "NameResolutionError: Failed to resolve x",
    "[Errno 11001] getaddrinfo failed", "[WinError 10061] ... Connection refused"])
def test_the_other_forms_of_no_connection(text):
    assert len(_lines(_down(T1, text), _down(T2, text))) == 3


def test_the_mail_prints_it_in_both_bodies_and_no_more(tmp_path, monkeypatch, capsys):
    _write_state(tmp_path, [c for c in MAIL_CASES if c[0] != "cnb"] + [("cnb", "transient_fail", 1, NO, 1, None)])
    for ts in (T3, T4):
        _add_run(tmp_path, ts, "transient_fail", NO)
    _gate(tmp_path, monkeypatch, capsys)
    seen = []
    real = sd.no_connection_lines
    monkeypatch.setattr(sd, "no_connection_lines", lambda *a: seen.append(real(*a)) or seen[-1])
    sent = _send(tmp_path, monkeypatch, capsys)
    assert len(seen[0]) == 3 and "\n".join(seen[0]) in sent["body"] and _html_block(seen[0]) in sent["html"]
    monkeypatch.setattr(sd, "no_connection_lines", lambda *a: [])
    plain = _send(tmp_path, monkeypatch, capsys)
    assert sd.NO_CONNECTION_HEAD not in plain["body"] and plain["subject"] == sent["subject"]
    assert sent["body"].replace("".join(line + "\n" for line in seen[0]), "") == plain["body"]
    monkeypatch.setattr(sd, "no_connection_lines", lambda *a: 1 / 0)
    broken = _send(tmp_path, monkeypatch, capsys)
    assert "no connection to the publisher: could not be read (ZeroDivisionError)" in broken["body"]
