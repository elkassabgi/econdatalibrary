"""The value check must reach the health gate and BOTH bodies of the daily mail, and must fail there when it did not run.
Each assertion goes red when its line is unwired (ledger R1858). No network; everything is in tmp_path."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest
import yaml

from updater import config, health, value_check
from updater.state import StateStore

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = dt.datetime.now(dt.timezone.utc)


def result(red=(), age_h=1.0):
    rows = {s: {"faults": [{"file": "a.parquet", "rule": "NO_VALUES", "text": "9 rows and not one real value",
                            "since": "2026-12-20"}] if s in red else [], "accepted": [], "not_read": 0,
                "registered": True}
            for s in ("zz_one", "zz_two", *red)}
    return {"generated_utc": (NOW - dt.timedelta(hours=age_h)).isoformat(timespec="seconds"), "sources": rows,
            "red": sorted(red), "not_measured": [], "files_changed": 2, "files_listed": 5, "files_not_read": 0,
            "run_id": value_check.this_run()}


@pytest.fixture
def world(tmp_path, monkeypatch):
    sd = tmp_path / "state"
    sd.mkdir()
    reg = tmp_path / "registry.yaml"
    reg.write_text(yaml.safe_dump({"sources": [
        {"source_id": s, "cadence": "monthly", "strategy": "bulk_snapshot_if_changed", "live": True}
        for s in ("zz_one", "zz_two")]}), encoding="utf-8")
    monkeypatch.setattr(config, "STATE_DIR", str(sd))
    monkeypatch.setattr(config, "STATE_DB", str(sd / "state.db"))
    monkeypatch.setattr(config, "REGISTRY", str(reg))
    monkeypatch.setattr(config, "BACKEND", "r2")
    store = StateStore(str(sd / "state.db"))
    ts = NOW.isoformat(timespec="seconds")
    for s in ("zz_one", "zz_two"):
        store.upsert_source(s, status="ok", last_success_utc=ts, last_attempt_utc=ts)
        store.upsert_unit(s, "_all", status="ok", last_success_utc=ts, last_attempt_utc=ts,
                          last_obs_date=(NOW.date() - dt.timedelta(days=20)).isoformat())
    return sd, store


def put(sd, r):
    (sd / value_check.LOCAL_NAME).write_text(json.dumps(r), encoding="utf-8")


def verdicts(store):
    rep = health.assess(store)
    return {r["source"]: r["health"] for r in rep["sources"]}, rep


def gate(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["health", "--fail-past-2x-sla"])
    with pytest.raises(SystemExit) as e:
        health.main()
    return e.value.code


def test_health_is_red_for_the_source_with_the_fault(world, monkeypatch, capsys):
    sd, store = world
    put(sd, result())
    v, rep = verdicts(store)
    assert v == {"zz_one": "OK", "zz_two": "OK"} and rep["value_check"] is None
    assert gate(monkeypatch) == 0
    put(sd, result(red=("zz_one",)))
    v, rep = verdicts(store)
    assert v == {"zz_one": "RED-VALUE", "zz_two": "OK"}
    assert "NO_VALUES" in next(r for r in rep["sources"] if r["source"] == "zz_one")["attention"][0]
    capsys.readouterr()
    assert gate(monkeypatch) == 1 and "RED-VALUE  zz_one" in capsys.readouterr().out


@pytest.mark.parametrize("case", ["absent", "old", "broken"])
def test_the_gate_fails_when_nobody_looked(world, monkeypatch, capsys, case):
    sd, _store = world
    if case == "old":
        put(sd, result(age_h=40))
    if case == "broken":
        (sd / value_check.LOCAL_NAME).write_text("{", encoding="utf-8")
    assert gate(monkeypatch) == 1
    out = capsys.readouterr().out
    assert "VALUE CHECK: DID NOT RUN" in out and "NO-VALUES-VERDICT" in out


def test_a_red_store_outside_the_registry_fails_and_its_name_is_not_printed(world, monkeypatch, capsys):
    sd, _store = world
    r = result(red=("zz_hidden",))
    r["sources"]["zz_hidden"]["registered"] = False
    r["sources"]["zz_hidden"]["faults"][0]["file"] = "zz_hidden.parquet"
    put(sd, r)
    assert gate(monkeypatch) == 1
    out = capsys.readouterr().out
    assert "RED without a health row: (a store outside the registry)" in out and "zz_hidden" not in out
    assert "zz_hidden" not in "\n".join(value_check.report_lines(r))


def mail(monkeypatch, tmp_path, sd, capsys):
    import updater.send_digest as sdg
    page = tmp_path / "mail.html"
    monkeypatch.setattr(sdg, "STATE", str(sd / "state.db"))
    monkeypatch.setattr(sdg, "read_guard_beat", lambda *a, **k: None)
    monkeypatch.setenv("AQUEDUCT_DIGEST_HTML_OUT", str(page))
    monkeypatch.setenv("RUN_STATUS", "success")
    for k in ("RESEND_API_KEY", "CLOUDFLARE_EMAIL_TOKEN", "CLOUDFLARE_ACCOUNT_ID"):
        monkeypatch.delenv(k, raising=False)
    import core.status_mail as sm
    monkeypatch.setattr(sm, "send_status_mail", lambda *a, **k: "stubbed")
    capsys.readouterr()
    sdg.main()
    text = capsys.readouterr().out.split("[digest] html written")[1].split("\n", 1)[1]
    return text, page.read_text(encoding="utf-8")


def test_not_measured_fails_the_gate_and_the_mail(world, monkeypatch, tmp_path, capsys):
    sd, _ = world
    put(sd, {**result(), "not_measured": ["zz_one"], "sources": {**result()["sources"], "zz_one": {
        **result()["sources"]["zz_one"], "blind": 1}}})
    assert gate(monkeypatch) == 1 and "1 source(s) NOT MEASURED: zz_one" in capsys.readouterr().out
    text, page = mail(monkeypatch, tmp_path, sd, capsys)
    assert "values: 1 NOT MEASURED" in text and "All systems normal" not in page


def test_after_the_move_the_gate_of_this_computer_fails_too(world, monkeypatch, capsys):
    from core import cutover
    monkeypatch.setattr(health, "execution_location", lambda: "local")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)            # today this computer does not judge the values
    gate(monkeypatch)
    assert "NO-VALUES-VERDICT" not in capsys.readouterr().out
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    assert gate(monkeypatch) == 1 and "NO-VALUES-VERDICT" in capsys.readouterr().out


def test_both_bodies_of_the_mail_carry_it(world, monkeypatch, tmp_path, capsys):
    sd, _ = world
    put(sd, result(red=("zz_one",)))
    for body in mail(monkeypatch, tmp_path, sd, capsys):
        assert "RED zz_one / a.parquet: NO_VALUES" in body
    os.remove(sd / value_check.LOCAL_NAME)
    text, page = mail(monkeypatch, tmp_path, sd, capsys)
    assert "VALUE CHECK: DID NOT RUN" in text and "VALUE CHECK: DID NOT RUN" in page
    assert "values NOT CHECKED" in text and "All systems normal" not in page
    put(sd, result())
    text, page = mail(monkeypatch, tmp_path, sd, capsys)
    assert "values" not in text.split("\n")[0] and "0 of 2 sources RED" in page


def test_the_daily_workflow_runs_it_before_the_gate_and_the_mail():
    with open(os.path.join(ROOT, ".github", "workflows", "updater-daily.yml"), encoding="utf-8") as f:
        steps = [s for j in yaml.safe_load(f)["jobs"].values() for s in j["steps"]]
    at = {k: next(i for i, s in enumerate(steps) if k in str(s.get("run", ""))) for k in
          ("updater.value_check --save", "updater.health --fail-past-2x-sla", "updater/send_digest.py")}
    assert list(at.values()) == sorted(at.values())
    step = steps[at["updater.value_check --save"]]
    assert "continue-on-error" not in step and "always()" in step["if"]
