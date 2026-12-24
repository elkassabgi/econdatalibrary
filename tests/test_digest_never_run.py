"""send_digest: a live source without a state row is named in both bodies of the mail."""
import test_digest_in_progress as T
import pytest

from updater import send_digest as sd

HEAD = "live, but never run to an end ("


@pytest.fixture(autouse=True)
def _no_gate(monkeypatch):
    monkeypatch.setattr(sd, "_gated_ids", lambda: {"zz_gated"})


def _e(sid, **kw):
    return {"source_id": sid, "live": True, **kw}


def test_only_live_sources_without_a_row():
    entries = [_e("a"), _e("b"), _e("c", live=False), {"source_id": "d"}, _e("p"), _e("new")]
    assert sd.never_run_line(entries, {"a", "b"}, {"p"}) == HEAD + "1 source(s), no state row): new"
    assert sd.never_run_line(entries, {"a", "b", "new"}, {"p"}) == ""
    assert sd.never_run_line(entries, {"a", "b", "new"}).endswith(": p")
    assert sd.never_run_line(None, set()) == ""


def test_a_withheld_id_is_counted_and_not_named(monkeypatch):
    line = sd.never_run_line([_e("new"), _e("zz_gated")], set())
    assert line == HEAD + "2 source(s), no state row): new (+1 withheld)"
    monkeypatch.setattr(sd, "_gated_ids", lambda: None)                  # cannot tell: no name at all
    assert sd.never_run_line([_e("new")], set()) == HEAD + "1 source(s), no state row): 1 withheld"


def test_a_long_list_is_cut_and_says_so():
    line = sd.never_run_line([_e(f"s{i:03}") for i in range(43)], set())
    assert "(43 source(s)" in line and "s039 and 3 more" in line and "s040" not in line


def _mail(tmp_path, monkeypatch, capsys, extra):
    T._write_state(tmp_path, [c for c in T.CASES if c[0] == "bls"])
    entries = [T.REG["bls"], *extra]
    monkeypatch.setattr(T.registry, "load", lambda *a, **k: {"sources": entries})
    return T._send(tmp_path, monkeypatch, capsys, "success")


def test_both_bodies_name_it(tmp_path, monkeypatch, capsys):
    sent = _mail(tmp_path, monkeypatch, capsys, [_e("new_source", strategy="s", cadence="daily")])
    for body in (sent["body"], sent["html"]):
        assert body.count(HEAD + "1 source(s), no state row): new_source") == 1


def test_no_line_when_every_live_source_has_a_row(tmp_path, monkeypatch, capsys):
    sent = _mail(tmp_path, monkeypatch, capsys, [])
    assert HEAD not in sent["body"] and HEAD not in sent["html"]


def test_an_unreadable_state_file_names_nobody(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(T, "_write_state", lambda *a: None)              # no state.db
    sent = _mail(tmp_path, monkeypatch, capsys, [_e("new_source", strategy="s", cadence="daily")])
    assert HEAD not in sent["body"] and HEAD not in sent["html"]
