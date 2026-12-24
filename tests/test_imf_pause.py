"""THE IMF PAUSE (owner's decision, 2026-12-24): no scheduled run asks an IMF host until the IMF answers on automatic
downloads. updater/registry.yaml, entry imf_commodity, holds the reason and the way back.

What must hold while it lasts:
  1. every registry source whose fetcher can reach an IMF host is paused - found by READING the fetchers, not by the
     id, so a new IMF source or a second source that asks the IMF is caught;
  2. none of the three schedulers names one: the cloud daily (live), the heavy matrix, the desktop pass's list;
  3. the count of registry entries, the served set and the store's location are untouched;
  4. the pause is SHOWN (health verdict PAUSED, a section of the daily report) and never red.

ENDING THE PAUSE: the registry entry imf_commodity says how; this file is deleted then. The rules for ANY paused
source are in tests/test_paused_sources.py, which stays.
"""
from __future__ import annotations

import datetime as dt
import html as H
import os
import re
import sqlite3
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

from updater import config, health, orchestrate, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402

FETCHERS = os.path.join(ROOT, "updater", "strategies", "fetchers")
SOURCES = registry.load()["sources"]
BY_ID = {e["source_id"]: e for e in SOURCES}
REASON = "updates are on hold by our decision"
IMF_IDS = {s for s in BY_ID if s.startswith("imf_")}
# Modules through which a fetcher reaches an IMF host without naming the host itself.
IMF_MODULES = re.compile(r"_imf_direct|ingest_imf|catalog_imf|imf_crosswalk")
IMF_HOST = re.compile(r"https?://[\w.-]*\bimf\.org", re.I)


def _asks_the_imf(source_text: str) -> bool:
    """A fetcher that names an IMF host in a URL, or imports a module that does. Comment lines are left out."""
    code = "\n".join(ln for ln in source_text.splitlines() if not ln.lstrip().startswith("#"))
    imports = "\n".join(ln for ln in code.splitlines() if re.match(r"\s*(from|import)\s", ln))
    return bool(IMF_HOST.search(code) or IMF_MODULES.search(imports))


def _fetchers_that_ask_the_imf() -> set:
    out = set()
    for name in os.listdir(FETCHERS):
        if name.endswith(".py") and not name.startswith("_"):
            with open(os.path.join(FETCHERS, name), encoding="utf-8") as fh:
                if _asks_the_imf(fh.read()):
                    out.add(name[:-3])
    return out


# ------------------------------------------------------------------ 1. every source that asks the IMF is paused

def test_the_reader_of_fetchers_can_fail():
    assert _asks_the_imf("from . import _imf_direct as _base\n")
    assert _asks_the_imf('BASE = "https://www.imf.org/external/datamapper/api/v1"\n')
    assert not _asks_the_imf("# see https://api.imf.org\nimport os\n")
    assert not _asks_the_imf('URL = "https://api.worldbank.org/v2"\n')


def test_every_registered_source_that_can_ask_the_imf_is_paused():
    asks = _fetchers_that_ask_the_imf() & set(BY_ID)
    assert len(IMF_IDS) == 50
    assert IMF_IDS <= asks, f"the reader misses {sorted(IMF_IDS - asks)}"
    not_paused = sorted(s for s in asks if BY_ID[s].get("paused") != REASON or BY_ID[s].get("live") is not False)
    assert not not_paused, not_paused


def test_the_entries_scripts_name_no_imf_job_outside_the_pause():
    bad = sorted(s for s, e in BY_ID.items() if s not in IMF_IDS
                 and any("imf" in str(p).lower() for p in (e.get("scripts") or [])))
    assert not bad, bad


# ------------------------------------------------------------------ 2. no scheduler names one

def _listed_by_the_desktop_pass() -> set:
    r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "_list_local_sources.py")],
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr
    return {s for s in r.stdout.strip().split(",") if s}


def test_no_scheduler_names_a_paused_source():
    paused = {s for s, e in BY_ID.items() if "paused" in e}
    assert IMF_IDS < paused
    live = {u.source_id for u in registry.all_units() if orchestrate._is_live(u)}
    local = _listed_by_the_desktop_pass()
    matrix = set().union(*registry._paused_run_members(None).values())
    assert live and "census" in local and "un_wpp" in matrix, "controls: all three lists were read"
    for name, ids in (("cloud daily", live), ("desktop pass", local), ("heavy matrix / sec-edgar-daily", matrix)):
        assert not ids & paused, (name, sorted(ids & paused))


def test_the_cloud_daily_runs_the_live_tier_only():
    with open(os.path.join(ROOT, ".github", "workflows", "updater-daily.yml"), encoding="utf-8") as fh:
        assert re.search(r"^\s+AQUEDUCT_LIVE_ONLY: '1'\s*$", fh.read(), re.M)


def test_the_coverage_audit_and_the_replay_leave_paused_local_sources_out():
    import audit_schedule_coverage as cov
    import measure_ci_lag as m
    sched, _why = cov.scheduled_sources()
    assert not IMF_IDS & set(sched) and not IMF_IDS & set(cov.scheduled_sources.stranded)
    assert "imf_imts_direct" not in m.local_units_from_registry() and "census" in m.local_units_from_registry()


# ------------------------------------------------------------------ 3. what the pause does not touch

def test_the_registry_still_validates_with_the_same_number_of_entries():
    assert config.EXPECTED_SOURCE_COUNT == len(SOURCES)
    assert registry.validate(registry.load(), expected_count=config.EXPECTED_SOURCE_COUNT) == []


def test_every_paused_imf_source_is_still_in_the_workers_list():
    from tools.audit_schedule_coverage import supported_sources
    sup = supported_sources()
    assert IMF_IDS <= sup, sorted(IMF_IDS - sup)


def test_imts_keeps_the_location_of_its_store():
    """`run_location: local` also tells tools/mirror_sync.py that R2 may be BEHIND this store. Without it a mirror
    pull could roll the store back, and the T0 catalogue reconcile would class its cells differently."""
    import mirror_sync
    assert BY_ID["imf_imts_direct"].get("run_location") == "local"
    ok, why = mirror_sync.r2_authoritative("imf_imts_direct")
    assert ok is False and ("run_location: local" in why or "after T0" in why), why


def test_the_site_says_paused_with_the_reason():
    sys.path.insert(0, os.path.join(ROOT, "catalog"))
    import gen_site as G
    assert {s for s in G.PAUSED if s.startswith("imf_")} == IMF_IDS
    for sid in ("imf_commodity", "imf_imts_direct", "imf_gfssoo_direct"):
        rows = dict(G.refresh_rows(sid, "monthly"))
        assert rows["Automated refresh"].startswith("<strong>paused</strong> &mdash; " + REASON + "."), rows
    assert not REASON.endswith("."), "the site adds the final period"


def test_the_committed_pages_say_paused_and_up_to_which_date():
    """2026-12-24: 49 of the 50 pages still said "live - this database is on the daily update run"."""
    site = os.path.join(ROOT, "catalog", "site")
    for sid in sorted(IMF_IDS):
        with open(os.path.join(site, sid + ".html"), encoding="utf-8") as fh:
            page = fh.read()
        end = re.search(r'Temporal coverage</div><div class="mval">[\d-]+ – ([\d-]{10})</div>', page).group(1)
        row = re.search(r"<dt>Automated refresh</dt><dd>(.*?)</dd>", page).group(1)
        assert row.startswith(f"<strong>paused</strong> &mdash; {REASON}. The data here goes up to {end}"), (sid, row)
        assert "daily update run" not in page, sid


# ------------------------------------------------------------------ 4. shown, and never red

def _seed(tmp_path):
    store = StateStore(str(tmp_path / "state.db"))
    old = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=400)).isoformat(timespec="seconds")
    for s, status, err in (("imf_commodity", "ok", None), ("imf_cpi_direct", "partial", "boom: HTTP 500"),
                           ("cnb", "ok", None)):
        store.upsert_unit(s, "_all", strategy="overwrite_if_changed", cadence="monthly", status=status,
                          last_success_utc=old, last_attempt_utc=old, last_error=err)
        store.upsert_source(s, strategy="overwrite_if_changed", status="ok", last_success_utc=old)
    return store


def test_health_reads_paused_and_never_red_after_400_days(tmp_path):
    report = health.assess(_seed(tmp_path))
    rows = {r["source"]: r for r in report["sources"]}
    assert {rows[s]["health"] for s in IMF_IDS} == {"PAUSED"}
    assert rows["cnb"]["health"].startswith("RED"), "control: the same age is red on a source that runs"
    assert rows["imf_commodity"]["attention"][0] == f"paused on purpose (registry paused): {REASON}"
    assert rows["imf_commodity"]["attention"][1].startswith("without the pause this row reads RED")
    assert report["summary"]["PAUSED"] == 51                               # the 50 and insee_melodi
    fails = health.gate_failures(report)
    assert any("cnb" in f for f in fails) and not any("imf_" in f for f in fails), fails
    assert not any("imf_" in line for line in health.route_silence(report))


@pytest.mark.parametrize("entry,want", [
    ({"paused": " on hold ", "live": False}, "on hold"), ({"paused": "on hold"}, "on hold"),
    ({"paused": "on hold", "live": True}, None), ({"live": False}, None), ({"paused": ""}, None),
    ({"paused": 3}, None)])
def test_a_live_source_is_never_silenced_by_paused(entry, want):
    assert health.paused_reason(entry) == want


def test_both_report_bodies_name_the_pause_and_no_count_holds_a_paused_source(tmp_path, monkeypatch, capsys, healthy_values):
    from updater import send_digest as sd
    import core.status_mail as sm
    db = tmp_path / "state.db"
    con = sqlite3.connect(str(db))
    con.execute("CREATE TABLE unit_state (source_id TEXT, status TEXT, last_obs_date TEXT, "
                "last_success_utc TEXT, last_error TEXT, last_attempt_utc TEXT)")
    t = "2026-12-20T00:00:00+00:00"
    con.executemany("INSERT INTO unit_state VALUES (?,?,?,?,?,?)", [
        ("imf_commodity", "ok", "2026-11-01", t, None, t),                 # an old ok: not "current"
        ("imf_cpi_direct", "transient_fail", "2026-11-01", t, "HTTP 500", t),   # an old error: asks for nothing
        ("cnb", "ok", "2026-12-19", t, None, t)])
    con.commit()
    con.close()
    monkeypatch.setattr(sd, "STATE", str(db))
    sent = {}
    monkeypatch.setattr(sm, "send_status_mail", lambda subject, body, html_doc, **kw: sent.update(
        subject=subject, body=body, html=html_doc) or "sent")
    monkeypatch.setenv("RUN_STATUS", "success")
    monkeypatch.setenv("GITHUB_RUN_ID", "123")
    monkeypatch.delenv("AQUEDUCT_DIGEST_HTML_OUT", raising=False)
    sd.main()
    capsys.readouterr()
    assert "1 sources current" in sent["subject"], sent["subject"]
    for name, text in (("text", sent["body"]), ("html", H.unescape(sent["html"]))):
        assert "paused on purpose (51 source(s))" in text, name
        assert f"50 source(s): {REASON}" in text, name
        assert "imf_commodity, imf_cofer_direct" not in text, "sorted by id"
        assert "imf_cofer_direct, imf_commodity" in text, name
    assert not re.search(r"^\s+(!!|\.\.)?\s*imf_\w+\s+(ok|transient_fail)", sent["body"], re.M), sent["body"]
    assert re.search(r"^\s+cnb\s+ok", sent["body"], re.M), "control: a source that runs is listed"


def test_no_section_when_nothing_is_paused():
    from updater.send_digest import paused_lines
    assert paused_lines([{"source_id": "a", "live": True}], health.paused_reason) == []
    assert paused_lines(None, health.paused_reason) == []


def test_the_worker_classes_say_paused():
    from core import freshness_vocab as fv
    cls = fv.classes()
    assert {s for s in cls["paused"] if s.startswith("imf_")} == IMF_IDS and not IMF_IDS & set(cls["run_by"])
    now = dt.datetime(2027, 6, 1, tzinfo=dt.timezone.utc)
    src = {"status": "ok", "last_success_utc": "2026-10-01T00:00:00Z", "cadence": "monthly"}
    for sid in IMF_IDS:
        assert fv.source_label(sid, src, [], now, cls) == "paused", sid
