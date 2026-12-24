"""After T0: the daily mail, its checks and the beat fields that say whether they work (T0 plan B39, C10, C11, L3; B42).

No mail is sent: core.status_mail.send_status_mail is replaced in every test that reaches it."""
from __future__ import annotations

import datetime as dt
import io
import json
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
import check_served_counts as csc  # noqa: E402
import daily_mail  # noqa: E402
import guard_heartbeat as gh  # noqa: E402
import served_generation as sg  # noqa: E402
from core import cutover, r2_util, status_mail  # noqa: E402
from updater import blob, health  # noqa: E402
from updater import backup_state as bs  # noqa: E402
from updater import desktop_passes as dp  # noqa: E402
from updater import pass_plan  # noqa: E402
import updater.send_digest as sd  # noqa: E402
from updater.state import StateStore  # noqa: E402

UTC = dt.timezone.utc


@pytest.fixture
def flag(tmp_path, monkeypatch):
    """T0 has happened."""
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    (tmp_path / "CUTOVER").write_text("")
    return tmp_path


def _part(name, state="ok"):
    return {"name": name, "state": state, "rc": 0, "minutes": 1.0, "limit_min": 25, "log": "x.log"}


DOC = {"day": "2027-01-05", "started": "2027-01-05T20:00:00Z",
       "parts": [_part("health gate"), _part("csv freshness probe", "hung"), _part("source counts")]}


@pytest.fixture
def mail(flag, monkeypatch):
    """(run(how, *args) -> (exit code, result file or None), the mails that were handed over)"""
    sent = []
    parts, result = flag / "parts.json", flag / "result.json"
    parts.write_text(json.dumps(DOC))

    def run(how, *args):
        monkeypatch.setattr(status_mail, "send_status_mail",
                            lambda subject, text, html=None, **kw: sent.append((subject, text, html)) or how)
        rc = daily_mail.main(["--parts", str(parts), "--result", str(result), *args])
        return rc, json.loads(result.read_text()) if result.exists() else None
    return run, sent


# ------------------------------------------------------------------ daily_mail.py
def test_before_t0_nothing_is_sent(mail, flag):
    (flag / "CUTOVER").unlink()
    run, sent = mail
    assert run("cloudflare", "--plain", "hung") == (4, None) and not sent


def test_the_short_mail_names_the_part_that_hung(mail):
    run, sent = mail
    rc, res = run("cloudflare", "--plain", "hung")
    assert rc == 0 and res["sent"] is True and res["day"] == "2027-01-05" and res["path"] == "cloudflare"
    subject, text, _ = sent[0]
    assert "hung: csv freshness probe, report mail" in subject and "ATTENTION" in subject
    assert "csv freshness probe: hung" in text and "health gate: ok" in text


@pytest.mark.parametrize("how", ["failed", "skipped"])
def test_an_unconfirmed_send_is_never_written_as_sent(mail, how):
    run, _ = mail
    rc, res = run(how, "--plain", "crashed")
    assert rc == 3 and res["sent"] is False


def test_the_short_mail_does_not_load_the_report(mail, monkeypatch):
    """R1898: what broke the report must not break the mail that says so."""
    monkeypatch.setitem(sys.modules, "updater.send_digest", None)        # an import of it raises
    run, sent = mail
    assert run("resend", "--plain", "crashed")[0] == 0 and len(sent) == 1


def test_the_full_mail_hands_the_checks_to_the_report(mail, monkeypatch):
    got = []
    monkeypatch.setattr(sd, "main", lambda selfhost=None: got.append(selfhost) or "resend")
    run, _ = mail
    rc, res = run("unused")
    assert rc == 0 and got == [DOC] and res["path"] == "resend"
    monkeypatch.setattr(sd, "main", lambda selfhost=None: None)
    assert run("unused")[0] == 3, "a report that does not say how the mail went is not a confirmed mail"


def test_a_mark_that_cannot_be_written_does_not_undo_a_mail_that_is_out(mail, monkeypatch, capsys):
    """Without the result file the runner takes the report as crashed and sends a second mail."""
    from updater import pass_runs

    def full(*a):
        raise OSError("planted: disk full")
    monkeypatch.setattr(pass_runs, "report_was_built", full)
    monkeypatch.setattr(sd, "main", lambda selfhost=None: "resend")
    run, _ = mail
    rc, res = run("unused")
    assert rc == 0 and res and res["sent"] is True and "WARNING" in capsys.readouterr().out


def test_only_a_confirmed_full_report_moves_the_start_of_the_next_one(mail, monkeypatch, flag):
    """updater/pass_runs.py: the short mail has no line of a pass, so a code must still be in the next full report."""
    from updater import pass_runs
    run, _ = mail
    mark = flag / pass_runs.REPORT_FILE
    run("resend", "--plain", "hung")
    monkeypatch.setattr(sd, "main", lambda selfhost=None: "failed")
    run("unused")
    assert not mark.exists()
    before = dt.datetime.now(UTC).replace(microsecond=0)
    monkeypatch.setattr(sd, "main", lambda selfhost=None: "resend")
    run("unused")
    assert before <= pass_runs._last_report(str(flag)) <= dt.datetime.now(UTC)


# ------------------------------------------------------------------ the report after T0
def _report(tmp_path, monkeypatch, selfhost, beat, baci=None, backup=([], "  Nightly backup: calm"), switched=1):
    """`switched`: the switch was so many days ago (None = its date is not written)."""
    settings = pass_plan.load_settings(pass_plan.SETTINGS)
    day = pass_plan.day_of(dt.datetime.now(UTC), settings)
    settings["switch_date"] = None if switched is None else pass_plan.add_days(day, -switched)
    monkeypatch.setattr(pass_plan, "load_settings", lambda *a: settings)
    monkeypatch.setattr(bs, "check", lambda now, logs=None: backup)          # tests/test_backup_state.py tests the real one
    # this state has one source, so the line "never run to an end" would name each other live one
    monkeypatch.setattr(sd, "never_run_line", lambda *a: "")
    now = dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    store = StateStore(str(tmp_path / "state.db"))
    store.upsert_unit("ecb", "_all", strategy="x", status="ok", last_obs_date=now[:10], last_attempt_utc=now,
                      last_success_utc=now)
    store.close()
    monkeypatch.setattr(sd, "STATE", str(tmp_path / "state.db"))
    monkeypatch.setattr(sd, "read_guard_beat", lambda *a, **k: beat)
    monkeypatch.setattr(dp, "LOGS", str(tmp_path / "logs"))
    from updater.strategies.fetchers import cepii_baci
    monkeypatch.setattr(cepii_baci, "texts_problem", lambda: baci, raising=False)        # the real one reads the store
    monkeypatch.delenv("AQUEDUCT_DIGEST_HTML_OUT", raising=False)
    out = {}
    monkeypatch.setattr(status_mail, "send_status_mail",
                        lambda subject, text, html=None, **kw: out.update(s=subject, t=text, h=html) or "cloudflare")
    out["ret"] = sd.main(selfhost=selfhost) if selfhost else sd.main()
    return out


def test_after_t0_both_bodies_have_the_pass_lines_the_swap_line_and_the_checks(flag, monkeypatch):
    out = _report(flag, monkeypatch, DOC, {"utc": "x"})
    assert out["ret"] == "cloudflare", "the runner stamps the day from this word"
    for body in (out["t"], out["h"]):
        for word in ("small pass", "big pass", "Catalogue shown to users", "NO GOOD SWAP IS RECORDED",
                     "csv freshness probe: HUNG"):
            assert word in body, word
        assert "actions/runs" not in body, "after T0 there is no GitHub run to read"
    assert "All systems normal" not in out["h"]


# ------------------------------------------------------------------ a red health gate stands in the FIRST list
def _verdict(tmp_path, *rows, minutes=0):
    made = dt.datetime.now(UTC) - dt.timedelta(minutes=minutes)
    base = {"live": True, "run_location": "local", "last_success_age_d": 21.0, "newest_obs": "2026-11-01",
            "newest_obs_age_d": 65.0, "attention": []}
    (tmp_path / "health.json").write_text(json.dumps(
        {"generated_utc": made.isoformat(), "sources": [{**base, **r} for r in rows]}))


def _doc(state):
    started = (dt.datetime.now(UTC) - dt.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"day": "2027-01-05", "started": started, "parts": [_part("health gate", state)] if state else []}


def _good_beat(hours_old=0, bad=0):
    """A beat of a workstation whose store audit has just looked at each file."""
    now = dt.datetime.now(UTC)
    at = now.isoformat(timespec="seconds")
    look = {"good": at, "tried": at, "seen": 3, "read": 3, "held": 0, "minutes": 0.1, "error": ""}
    return {"utc": (now - dt.timedelta(hours=hours_old)).isoformat(),
            "store_audit": {"since": at, "looks": {"daily": look, "weekly": look}, "bad": bad, "strange": 0, "damaged": {}, "held": 0}}


def _first_lists(out):
    """The first list of each body: the text's !! rows, and the table under the HTML heading."""
    text = "\n".join(l for l in out["t"].splitlines() if l.startswith("  !! "))
    html = out["h"].split("Needs attention</h3>")[1].split("</table>")[0] if "Needs attention</h3>" in out["h"] else ""
    return text, html


def test_a_source_whose_runs_are_ok_and_that_fails_the_gate_is_in_the_first_list(flag, monkeypatch):
    """ecb's last run says ok, so without the gate's rows the first list is empty and nothing names it."""
    monkeypatch.setattr(sd, "_split_withheld", lambda ids: (ids, 0))
    _verdict(flag, {"source": "ecb", "health": "RED-DATA"}, {"source": "bis", "health": "OK"},
             {"source": "imf", "health": "RED-SLA", "live": False})
    out = _report(flag, monkeypatch, _doc("red"), {"utc": "x"})
    for body in _first_lists(out):
        assert "health gate" in body and "1 source(s) fail it" in body
        assert "ecb" in body and "RED-DATA" in body and "newest data 65 d old" in body
        assert "bis" not in body and "imf" not in body, "only what the gate's own rule fails"
    assert "1 need attention" in out["s"] and "red checks" in out["s"]


def test_a_gate_that_passed_gives_no_row(flag, monkeypatch):
    _verdict(flag, {"source": "ecb", "health": "OK"})
    assert _first_lists(_report(flag, monkeypatch, _doc("ok"), _good_beat())) == ("", "")


@pytest.mark.parametrize("state,word", [("hung", "hung"), ("unmeasured", "unmeasured"), (None, "no result")])
def test_a_gate_without_an_answer_is_in_the_first_list(flag, monkeypatch, state, word):
    _verdict(flag, {"source": "ecb", "health": "RED-DATA"}, minutes=60)            # an earlier run's file
    for body in _first_lists(_report(flag, monkeypatch, _doc(state), {"utc": "x"})):
        assert "NOT MEASURED" in body and word in body and "ecb" not in body


def test_the_gates_rows_in_the_cases_that_are_easy_to_lose(tmp_path, monkeypatch):
    path, now = str(tmp_path / "health.json"), dt.datetime.now(UTC)

    def rows(listed=()):
        return sd.gate_attention_rows(_doc("red"), path, now, set(listed))
    assert "not known" in rows()[0][3], "red, and no verdict file"
    _verdict(tmp_path, {"source": "ecb", "health": "RED-DATA"}, minutes=60)
    assert len(rows()) == 1 and "earlier run" in rows()[0][3]
    _verdict(tmp_path, {"source": "ecb", "health": "OK"})
    now = dt.datetime.now(UTC)
    assert "names no failing source" in rows()[0][3]
    _verdict(tmp_path, {"source": "ecb", "health": "ATTENTION"}, {"source": "hid", "health": "RED-SLA"})
    now = dt.datetime.now(UTC)
    monkeypatch.setattr(sd, "_split_withheld", lambda ids: ([i for i in ids if i != "hid"], 1))
    got = rows(listed=["ecb"])
    assert len(got) == 1 and "1 in this list by another row, 1 not named" in got[0][3], "no second row for ecb"
    assert "hid" not in str(got)
    monkeypatch.setattr(health, "gate_failures", lambda rep: 1 / 0)
    assert "ZeroDivisionError" in rows()[0][3], "a fault is said, never an empty list"
    assert sd.gate_attention_rows(None, path, now, set()) == [], "before T0 the red workflow says it"


@pytest.mark.parametrize("state, text, want", [
    ("ok", None, "names no failing source"), ("red", "VALUE CHECK: first run", "is not clean"), ("hung", None, "values NOT CHECKED"),
    ("ok", "VALUE CHECK: DID NOT RUN (no result was found).", "values NOT CHECKED")])
def test_the_gates_row_says_when_the_value_check_made_it_red(tmp_path, monkeypatch, state, text, want):
    monkeypatch.setattr(sd, "_split_withheld", lambda ids: (ids, 0))
    path, doc = tmp_path / "health.json", _doc("red")
    doc["parts"].insert(0, _part(dp.VALUE_PART, state))
    for row, first in (({"source": "ecb", "health": "OK"}, want), ({"source": "ecb", "health": "RED-DATA"}, "1 source(s) fail it")):
        _verdict(tmp_path, row)
        path.write_text(json.dumps({**json.loads(path.read_text()), "value_check": text}))
        got = sd.gate_attention_rows(doc, str(path), dt.datetime.now(UTC), set())
        assert first in got[0][3] and (want in got[0][3] or want == "names no failing source"), got[0]
        assert "first run" not in got[0][3], "the text of the check is not repeated: it can name sources"


@pytest.mark.parametrize("name", [dp.GATE_PART, dp.VALUE_PART])
def test_the_parts_have_the_runners_names(name):
    with open(os.path.join(ROOT, "tools", "selfhost", "run_daily_gate.ps1"), encoding="utf-8") as fh:
        assert f"@{{ name = '{name}';" in fh.read()


@pytest.mark.parametrize("state, checked", [("ok", True), ("red", True), ("hung", False), ("unmeasured", False), (None, False)])
def test_both_mails_say_when_the_values_were_not_checked(state, checked):
    parts = [_part(dp.VALUE_PART, state)] if state else []
    _subject, text = daily_mail.short_mail({"day": "2027-01-05", "parts": [*parts, _part("health gate")]}, "crashed")
    assert ("values NOT CHECKED" in text) is not checked
    if parts:
        assert ("values NOT CHECKED" in dp.part_lines(parts)[0]) is not checked


def test_the_baci_texts_are_in_the_first_list_of_both_bodies(flag, monkeypatch):
    out = _report(flag, monkeypatch, _doc("ok"), {"utc": "x"}, baci="cepii_baci: the texts for V1 are\nnot written yet")
    for body in _first_lists(out):
        assert "the texts for V1 are not written yet" in body
    assert "1 need attention" in out["s"] and "All systems normal" not in out["h"]


def test_the_backup_is_in_the_first_list_of_both_bodies_when_it_is_red(flag, monkeypatch):
    red = ([(bs.NAME, "RED", None, "newest good set: 3 nights old (must be 1)")],
           "  ATTENTION Nightly backup: red, see the first list")
    out = _report(flag, monkeypatch, _doc("ok"), {"utc": "x"}, backup=red)
    for body in _first_lists(out):
        assert "nightly backup" in body and "3 nights old" in body
    assert "1 need attention" in out["s"] and "All systems normal" not in out["h"]
    assert "red, see the first list" in out["t"] and "red, see the first list" in out["h"]


def test_a_good_backup_has_one_calm_line_and_no_row(flag, monkeypatch):
    out = _report(flag, monkeypatch, _doc("ok"), _good_beat())
    assert "Nightly backup: calm" in out["t"] and "Nightly backup: calm" in out["h"]
    assert _first_lists(out) == ("", "")


@pytest.mark.parametrize("switched, word", [(60, "TOO LATE: latest day"), (None, "latest day NOT KNOWN")])
def test_an_exception_past_its_latest_day_is_in_the_first_list_of_both_bodies(flag, monkeypatch, switched, word):
    out = _report(flag, monkeypatch, _doc("ok"), {"utc": "x"}, switched=switched)
    held = sorted(pass_plan.load_settings()["exceptions"])
    for body in _first_lists(out):
        for sid in held:
            assert sid in body, sid
        assert body.count(word) == len(held)
    assert f"{len(held)} need attention" in out["s"] and "All systems normal" not in out["h"]
    assert out["t"].count("GIANT SKIP (RED)") == len(held) and "GIANT SKIP (ATTENTION)" not in out["t"]


def test_a_source_with_a_row_for_its_latest_day_gets_no_second_one_from_the_gate(flag, monkeypatch):
    monkeypatch.setattr(sd, "_split_withheld", lambda ids: (ids, 0))
    sid = sorted(pass_plan.load_settings()["exceptions"])[0]
    _verdict(flag, {"source": sid, "health": "ATTENTION"})
    text, _html = _first_lists(_report(flag, monkeypatch, _doc("red"), {"utc": "x"}, switched=60))
    assert sum(sid in line for line in text.splitlines()) == 1 and "1 in this list by another row" in text


def test_a_backup_check_that_breaks_is_red_and_before_t0_it_is_not_asked(monkeypatch):
    monkeypatch.setattr(bs, "check", lambda now, logs=None: 1 / 0)
    rows, line = sd.backup_check(DOC, dt.datetime.now(UTC))
    assert rows[0][1] == "RED" and "ZeroDivisionError" in rows[0][3] and "ATTENTION" in line
    assert sd.backup_check(None, dt.datetime.now(UTC)) == ([], None)


def test_the_baci_row_is_empty_only_when_all_is_right(monkeypatch):
    from updater.strategies.fetchers import cepii_baci
    monkeypatch.setattr(cepii_baci, "texts_problem", lambda: None, raising=False)
    assert sd.baci_attention_rows(DOC) == []
    monkeypatch.setattr(cepii_baci, "texts_problem", lambda: 1 / 0)
    assert "cannot tell (ZeroDivisionError)" in sd.baci_attention_rows(DOC)[0][3]
    assert sd.baci_attention_rows(None) == [], "before T0 it is not asked"
    monkeypatch.delattr(cepii_baci, "texts_problem")
    assert "missing" in sd.baci_attention_rows(DOC)[0][3], "a missing function is said, not silent"


@pytest.mark.parametrize("what, word", [("calm", ""), ("audit", "OF OUR OWN STORE CANNOT BE READ"), ("no audit", "says nothing of the audit"),
                                        ("old", "3 h old"), ("own row", "the backup did not run")])
def test_the_store_audit_and_our_own_rows_each_make_the_mail_red_alone(flag, monkeypatch, healthy_values, what, word):
    beat = _good_beat(hours_old=3 * (what == "old"), bad=int(what == "audit"))
    if what == "no audit":
        del beat["store_audit"]
    monkeypatch.setattr(sd, "selfhost_lines", lambda *a: [])            # the passes, the checks and the swap have their own tests
    _verdict(flag, {"source": "ecb", "health": "OK"})
    row = [("nightly backup", "RED", None, "the backup did not run")] if what == "own row" else []
    out = _report(flag, monkeypatch, _doc("ok"), beat, backup=(row, "  Nightly backup: calm"))
    assert (": OK" in out["s"]) == (what == "calm") and ("ATTENTION" in out["s"]) == (what != "calm"), out["s"]
    for body in (out["t"], out["h"]):
        assert word in body


def test_before_t0_the_report_has_no_such_section_and_returns_none(tmp_path, monkeypatch):
    out = _report(tmp_path, monkeypatch, None, {"utc": "x"})
    assert out["ret"] is None and "small pass" not in out["t"] and "actions/runs" in out["t"]


def test_the_verdict_of_an_earlier_run_is_not_used(tmp_path):
    """After T0 the folder stays, so a gate that hung today leaves the file of an earlier run."""
    now = dt.datetime(2027, 1, 5, 20, 30, tzinfo=UTC)
    rows = [{"source": "a", "health": "ROTATING", "run_location": "local"}]
    path = tmp_path / "health.json"
    path.write_text(json.dumps({"generated_utc": "2027-01-05T20:10:00Z", "sources": rows}))
    start = dt.datetime(2027, 1, 5, 20, 0, tzinfo=UTC)
    assert sd.gate_rotating(str(path), now, judged_all=True, not_before=start)[0] == {"a"}
    assert sd.gate_rotating(str(path), now)[0] == set(), "before T0 a local source was not judged by the cloud gate"
    ids, _, why = sd.gate_rotating(str(path), now, judged_all=True, not_before=start + dt.timedelta(minutes=11))
    assert ids is None and "earlier run" in why


def test_H6_after_t0_the_beat_is_read_from_the_self_hosted_store(flag, monkeypatch):
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 used after T0"))

    class Store:
        raw = b'{"utc": "now"}'

        def get(self, key):
            assert key == gh.KEY
            return self.raw
    monkeypatch.setattr(blob, "SelfhostBlob", Store)
    assert sd.read_guard_beat() == {"utc": "now"}
    Store.raw = None
    assert "unreadable" in sd.read_guard_beat()


def test_a_section_that_cannot_be_built_is_said(monkeypatch):
    monkeypatch.setattr(dp, "section", lambda *a, **k: 1 / 0)
    assert "ATTENTION" in sd.selfhost_lines(DOC, {}, dt.datetime.now(UTC))[0]
    assert sd.selfhost_lines(None, {}, None) == []


def test_a_mail_address_in_a_services_answer_is_not_logged():
    out = status_mail._no_address('{"message": "cannot send to Some.One+x@example.org, or <a@b.co>"}')
    assert "@" not in out and out.count("(address)") == 2


# ------------------------------------------------------------------ the health gate, read-only
def test_the_read_only_store_reads_and_cannot_write(tmp_path):
    db = str(tmp_path / "state.db")
    store = StateStore(db)
    store.upsert_source("ecb", strategy="x", cadence="daily", status="ok")
    store.close()
    ro = StateStore.read_only(db)
    assert ro.db.execute("SELECT COUNT(*) FROM source_state").fetchone()[0] == 1
    with pytest.raises(sqlite3.OperationalError):
        ro.upsert_source("bis", strategy="x", cadence="daily", status="ok")
    ro.close()
    with pytest.raises(sqlite3.OperationalError):
        StateStore.read_only(str(tmp_path / "absent.db"))
    assert not (tmp_path / "absent.db").exists()


def test_after_t0_no_route_runs_elsewhere(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(health, "execution_location", lambda: "local")
    rep = {"sources": [{"source": "ecb", "run_location": "cloud", "live": True, "last_success_age_d": 11.0,
                        "health": "OK"}]}
    assert len(health.route_silence(rep)) == 1, "before T0 a silent cloud route is a fault"
    (tmp_path / "CUTOVER").write_text("")
    assert health.route_silence(rep) == []


# ------------------------------------------------------------------ the shown copy, and its counts
def _generation(work, name="gen-1", counts=(("a", 2), ("b", 1)), rows=("a:1", "a:2", "b:1"), dbs=2):
    d = work / name / os.path.join(*sg.SLOT_DIR)
    d.mkdir(parents=True)
    for i in range(dbs):
        con = sqlite3.connect(str(d / f"db{i}.sqlite"))
        con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY)")
        con.execute("CREATE TABLE source (source_id TEXT)")
        con.execute("CREATE TABLE source_counts (source_id TEXT, n INTEGER)")
        if i == 0:
            con.executemany("INSERT INTO series VALUES (?)", [(r,) for r in rows])
            con.executemany("INSERT INTO source_counts VALUES (?, ?)", counts)
            con.executemany("INSERT INTO source VALUES (?)", [(s,) for s in sorted({r.split(":")[0] for r in rows})])
        con.commit()
        con.close()
    con = sqlite3.connect(str(d / "metadata.sqlite"))                # miniflare's own file: ignored
    con.execute("CREATE TABLE other (x)")
    con.close()


def _instances(work, **over):
    rec = {"gen": str(work / "gen-1"), "started_utc": "20270105T080000Z", "copied_utc": "2027-01-05T08:05:00Z",
           "counts": {"primary": {"series": 2}, "climate": {"series": 1}}}
    rec.update(over)
    (work / "instances.json").write_text(json.dumps({"blue": rec, "green": {**rec, "gen": "older"}}))


def test_the_shown_copy_is_the_routers_and_its_age_is_the_time_of_the_read(tmp_path):
    _instances(tmp_path)
    act = sg.active(str(tmp_path), ask=lambda url: "blue")
    assert act["copied"] == dt.datetime(2027, 1, 5, 8, 5, tzinfo=UTC) and act["series"] == 3
    assert sg.active(str(tmp_path), ask=lambda url: "green")["gen"] == "older", "a flip back shows the older copy"
    _instances(tmp_path, copied_utc=None)
    assert sg.active(str(tmp_path), ask=lambda url: "blue")["copied"].minute == 0, "an older record: the swap's start"
    with pytest.raises(RuntimeError):
        sg.active(str(tmp_path), ask=lambda url: "red")


def test_the_status_path_is_the_routers():
    import router                                                    # tools/selfhost/router.py
    assert sg.STATUS_PATH == router.STATUS_PATH


@pytest.mark.parametrize("plant,rc,word", [
    ({}, 0, "0 wrong"),
    ({"counts": (("a", 3), ("b", 1))}, 1, "visitors see 3, the copy holds 2"),
    ({"counts": (("a", 2),)}, 1, "visitors see None, the copy holds 1"),
    ({"counts": (("a", 2), ("b", 1), ("gone", 4))}, 1, "visitors see 4, the copy holds 0"),
    ({"dbs": 1}, 2, "not 2"),
    ({"counts": (), "rows": ()}, 2, "no source"),
])
def test_a_wrong_count_is_1_and_could_not_look_is_2(tmp_path, monkeypatch, capsys, plant, rc, word):
    _generation(tmp_path, **plant)
    _instances(tmp_path)
    monkeypatch.setattr(sg, "_router_active", lambda url: "blue")
    assert csc.main(["--work", str(tmp_path)]) == rc
    assert word in capsys.readouterr().out


def test_no_router_is_could_not_look(tmp_path, monkeypatch, capsys):
    def down(url):
        raise ConnectionRefusedError("planted")
    monkeypatch.setattr(sg, "_router_active", down)
    assert csc.main(["--work", str(tmp_path)]) == 2 and "COULD NOT LOOK" in capsys.readouterr().out


# ------------------------------------------------------------------ the beat: the daily mail by Chicago day
@pytest.mark.parametrize("utc,want", [
    ("2027-01-05T05:59:00", "2027-01-04 23:59"), ("2027-07-05T04:59:00", "2027-07-04 23:59"),
    ("2027-03-14T07:59:00", "2027-03-14 01:59"), ("2027-03-14T08:00:00", "2027-03-14 03:00"),
    ("2027-11-07T06:59:00", "2027-11-07 01:59"), ("2027-11-07T07:00:00", "2027-11-07 01:00"),
])
def test_chicago_time_at_the_clock_changes(utc, want):
    assert gh._chicago(dt.datetime.fromisoformat(utc).replace(tzinfo=UTC)).strftime("%Y-%m-%d %H:%M") == want


def _rec(day, **kw):
    return {"day": day, "started": "s", "ended": "e", "last_sent_day": day, "gate": "ok", "mail": "cloudflare",
            "parts": [_part("health gate")], **kw}


@pytest.mark.parametrize("hour_utc,month", [(22, 1), (21, 7)])
def test_the_mail_of_today_is_due_from_16_chicago_in_both_seasons(flag, hour_utc, month):
    at = dt.datetime(2027, month, 5, hour_utc, 0, tzinfo=UTC)
    yesterday = _rec(f"2027-{month:02d}-04")
    assert gh._daily_gate_problem(yesterday, at - dt.timedelta(minutes=1)) is None
    assert f"2027-{month:02d}-05" in gh._daily_gate_problem(yesterday, at)
    assert gh._daily_gate_problem(_rec(f"2027-{month:02d}-05"), at) is None


def test_no_file_an_unreadable_file_and_a_silent_check_are_problems(flag, monkeypatch):
    now = dt.datetime(2027, 1, 5, 23, 0, tzinfo=UTC)
    monkeypatch.setattr(gh, "DAILY_GATE_STATUS_LOCAL", str(flag / "gate.json"))
    assert "never run" in gh._daily_gate_problem(gh._daily_gate_beat(), now)
    (flag / "gate.json").write_text("{broken")
    assert "unreadable" in gh._daily_gate_problem(gh._daily_gate_beat(), now)
    hung = _rec("2027-01-05", parts=[_part("health gate"), _part("source counts", "hung")])
    assert "no answer from: source counts" in gh._daily_gate_problem(hung, now)
    assert gh._daily_gate_problem(_rec("2027-01-05", last_sent_day=""), now), "a try without a confirmed mail"
    (flag / "CUTOVER").unlink()
    assert gh._daily_gate_problem(None, now) is None, "before T0 the workflow mails"


def test_a_red_health_gate_is_kept_apart_from_the_mail(flag):
    rec = _rec("2027-01-05", gate="red", parts=[_part("health gate", "red")])
    assert gh._daily_gate_problem(rec, dt.datetime(2027, 1, 5, 23, 0, tzinfo=UTC)) is None
    assert "ended red" in gh._health_gate_problem(rec) and "value fault" in gh._health_gate_problem(rec)
    assert gh._health_gate_problem(_rec("2027-01-05")) is None


# ------------------------------------------------------------------ the beat: the catalogue swap (B42)
def _swap_beat(flag, monkeypatch, record=None, count=None, age_h=5.0, active=None):
    monkeypatch.setattr(gh, "LOGS_LOCAL", str(flag))
    if record is not None:
        (flag / dp.SWAP_RECORD).write_text(record if isinstance(record, str) else json.dumps(record))
    if count is not None:
        (flag / dp.COUNT_RECORD).write_text(json.dumps(count))
    now = dt.datetime.now(UTC)
    act = active or (lambda: {"gen": os.path.join("x", "gen-blue-1"), "copied": now - dt.timedelta(hours=age_h),
                              "series": 100})
    rec = gh._catalogue_swap_beat(act)
    return rec, gh._catalogue_swap_problem(rec, now)


def test_a_good_swap(flag, monkeypatch):
    rec, bad = _swap_beat(flag, monkeypatch, {"night": "2027-01-04", "exit": 0, "hold": False, "red": False},
                          {"utc": "x", "series": 141})
    assert bad is None and rec["waiting"] == 41 and rec["generation"] == "gen-blue-1"


@pytest.mark.parametrize("kw,word", [
    ({"record": {"hold": True, "reason": "rows"}}, "HOLD: rows"),
    ({"record": {"red": True, "reason": "a new id"}}, "red check: a new id"),
    ({"record": "{broken"}, "unreadable"),
    ({"record": {"reason": "no lock"}, "age_h": 60}, "2.5 days old: no lock"),
    ({"age_h": 60}, "the swap runner has written no record"),
    ({"active": lambda: 1 / 0}, "cannot tell which copy"),
])
def test_each_fault_of_the_swap_is_a_problem(flag, monkeypatch, kw, word):
    assert word in _swap_beat(flag, monkeypatch, **kw)[1]


def test_the_swap_limit_and_an_unknown_count(flag, monkeypatch):
    rec, bad = _swap_beat(flag, monkeypatch, {"exit": 2}, age_h=53.9)
    assert bad is None, "red only at two missed nights; the mail says it after one"
    assert rec["waiting"] is None, "no count file is not zero"
    (flag / "CUTOVER").unlink()
    assert gh._catalogue_swap_beat(lambda: pytest.fail("asked before T0")) is None


# ------------------------------------------------------------------ selfhost-watch: required from T0 on (L3)
FULL = {"table_ok": True, "jobs_alive": 1, "jobs_tracked": 1, "emptiness_ran": True, "fetch_without_write": 0,
        "sec_edgar_local_ok": True, "statcan_lane_ok": True, "desktop_pass_ok": True, "daily_gate_ok": True,
        "health_gate_ok": True, "catalogue_swap_ok": True}
AFTER = ["--from-url", "https://x/v1/guard-heartbeat", "--after-t0", "2027-01-04T14:00:00Z"]
BEFORE = ["--from-url", "https://x/v1/guard-heartbeat", "--after-t0", ""]


def _watch(monkeypatch, argv, **over):
    import urllib.request
    body = {k: v for k, v in {"utc": dt.datetime.now(UTC).isoformat(), **FULL, **over}.items() if v != "absent"}
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=60: io.BytesIO(json.dumps(body).encode()))
    monkeypatch.setattr(sys, "argv", ["guard_heartbeat.py", "--check", *argv])
    return gh.main()


VERDICTS = ["sec_edgar_local_ok", "statcan_lane_ok", "desktop_pass_ok", "daily_gate_ok", "catalogue_swap_ok"]


@pytest.mark.parametrize("field", VERDICTS)
@pytest.mark.parametrize("value", ["absent", None])
def test_from_t0_on_a_missing_field_is_red(monkeypatch, field, value):
    assert _watch(monkeypatch, AFTER) == 0
    assert _watch(monkeypatch, AFTER, **{field: value}) == 1
    assert _watch(monkeypatch, BEFORE, **{field: value}) == 0, "before T0 a note"


@pytest.mark.parametrize("field", VERDICTS)
def test_a_false_field_is_red(monkeypatch, field):
    assert _watch(monkeypatch, AFTER, **{field: False}) == 1


def test_one_fault_does_not_hide_the_next(monkeypatch, capsys):
    assert _watch(monkeypatch, AFTER, fetch_without_write=2, sec_edgar_local_ok=False, statcan_lane_ok=None,
                  desktop_pass_ok=False, daily_gate_ok=False, catalogue_swap_ok="absent") == 1
    out = capsys.readouterr().out
    for words in ("CRAWL EMPTINESS DEFECT", "SEC_EDGAR LOCAL RUN NOT HEALTHY", "STATCAN LANE UNREPORTED",
                  "DESKTOP PASS NOT HEALTHY", "DAILY MAIL NOT HEALTHY", "CATALOGUE SWAP UNREPORTED", "6 fault(s)"):
        assert words in out, words
    assert "heartbeat OK" not in out


def test_a_dead_guard_loop_is_red_after_45_minutes(monkeypatch):
    """The loop starts the mail runner and the swap runner too."""
    def beat(minutes):
        return (dt.datetime.now(UTC) - dt.timedelta(minutes=minutes)).isoformat()
    assert _watch(monkeypatch, AFTER, utc=beat(40)) == 0
    assert _watch(monkeypatch, AFTER, utc=beat(50)) == 1


def test_a_red_health_gate_is_a_note_for_the_watch(monkeypatch, capsys):
    assert _watch(monkeypatch, AFTER, health_gate_ok=False) == 0
    assert "NOTE: the health gate is red" in capsys.readouterr().out


def test_an_empty_url_fails_and_never_reads_r2(monkeypatch):
    monkeypatch.setattr(gh, "check", lambda *a, **k: pytest.fail("fell through to R2"))
    assert _watch(monkeypatch, ["--from-url", "", "--after-t0", "2027-01-04T14:00:00Z"]) == 1


def test_the_mail_side_does_not_open_the_live_catalogue():
    """Review round 7, W5."""
    for rel in ("tools/selfhost/check_served_counts.py", "tools/selfhost/served_generation.py",
                "tools/selfhost/daily_mail.py", "updater/desktop_passes.py", "updater/pass_runs.py"):
        with open(os.path.join(ROOT, *rel.split("/")), encoding="utf-8") as fh:
            src = fh.read()
        assert "catalog_path" not in src and "catalog.db" not in src, rel
    # the CSV freshness probe opens it before T0 only (its own tests run it after T0 with a catalogue that cannot be opened)
    with open(os.path.join(ROOT, "tools", "probe_csv_freshness.py"), encoding="utf-8") as fh:
        src = fh.read()
    assert src.count("catalog_path.connect()") == 1
    assert "    else:\n        from core import catalog_path " in src.split("catalog_path.connect()")[0]
