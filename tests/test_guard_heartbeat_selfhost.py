"""tools/guard_heartbeat.py after T0 (plan: MOVE + A NEW READER, review R1210): the beat is published to the
self-hosted store - a status key, so the live checkout is required but not the updater's writer lock - and an
off-machine check reads it through the public /v1/guard-heartbeat route, which serves only a timestamp and
counts. Before T0 publish and check are as they were (R2)."""
import datetime as dt
import io
import json
import os
import subprocess
import sys

import pytest

from core import catalog_path, cutover
from updater import blob
from updater import config as updater_config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
import guard_heartbeat as gh  # noqa: E402
from blobstore import BlobStore  # noqa: E402


@pytest.fixture
def t0(tmp_path, monkeypatch):
    BlobStore(str(tmp_path / "blobs"), create=True)
    monkeypatch.setattr(blob, "SELFHOST_BLOB_ROOT", str(tmp_path / "blobs"))
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", ROOT)
    monkeypatch.setattr(catalog_path, "LOCK_PATH", str(tmp_path / "lock" / "writer.lock"))
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(tmp_path / "no_build" / "catalog.db"))
    monkeypatch.setattr(updater_config, "ROOT", ROOT)
    monkeypatch.setattr(updater_config, "DATA_ROOT", os.path.join(ROOT, "data", "clean_full"))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    monkeypatch.setattr(gh, "_alive_jobs_detail", lambda: [])
    monkeypatch.setattr(gh, "_emptiness_verdict", lambda: {"ran": True, "fetch_without_write": 0, "unreadable": 0})
    monkeypatch.setattr(gh.r2_util, "client", lambda *a, **k: pytest.fail("R2 used after T0"))
    monkeypatch.setattr(gh, "_catalogue_swap_beat", lambda: None)      # never this machine's real router
    monkeypatch.setattr(gh, "DAILY_GATE_STATUS_LOCAL", str(tmp_path / "daily_gate.last.json"))
    (tmp_path / "CUTOVER").write_text("")
    yield tmp_path
    if blob._process_session is not None:
        blob._process_session.__exit__(None, None, None)
        blob._process_session = None


_HOLDER = """
import sys
sys.path.insert(0, sys.argv[1])
from core import catalog_path
fh = open(sys.argv[2], "a+b")
catalog_path._lock(fh)
print("held", flush=True)
sys.stdin.readline()
"""


def test_after_t0_the_beat_lands_in_the_self_hosted_store_while_the_updater_holds_the_lock(t0):
    """The updater holds the writer lock for hours; a beat refused for that long would read as a dead
    watchdog. The beat key is exempt from the lock - and takes none."""
    os.makedirs(os.path.dirname(catalog_path.LOCK_PATH), exist_ok=True)
    p = subprocess.Popen([sys.executable, "-c", _HOLDER, ROOT, catalog_path.LOCK_PATH],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "held"
        assert gh.publish() == 0
    finally:
        p.stdin.write("\n")
        p.stdin.flush()
        p.wait(timeout=30)
    body = json.loads(blob.SelfhostBlob().get(gh.KEY))
    assert "utc" in body and catalog_path._held is None, "published, and no lock was taken"


def test_after_t0_a_beat_from_another_checkout_is_refused(t0, monkeypatch):
    monkeypatch.setattr(blob, "_code_root", lambda: str(t0 / "a_worktree"))
    with pytest.raises(cutover.CutoverRefused, match="R1203"):
        gh.publish()
    assert blob.SelfhostBlob().get(gh.KEY) is None


def test_the_lock_exemption_is_this_key_only(t0):
    """Any other _aqueduct key still needs the lock (the exemption is not a prefix)."""
    sb = blob.SelfhostBlob()
    sb.put_atomic("_aqueduct/stats.json", b"{}")
    assert catalog_path._held is not None


def _serve(monkeypatch, body=None, error=None):
    def fake_urlopen(req, timeout=60):
        if error:
            raise error
        return io.BytesIO(json.dumps(body).encode())
    import urllib.request
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)


def _now(minutes_ago=0.0):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes_ago)).isoformat()


def test_the_off_machine_check_passes_a_fresh_beat(monkeypatch, capsys):
    _serve(monkeypatch, {"utc": _now(3), "table_ok": True, "jobs_alive": 2, "jobs_tracked": 3,
                         "emptiness_ran": True, "fetch_without_write": 0})
    assert gh.check_url("https://edge.example/v1/guard-heartbeat", 45) == 0
    assert "jobs_alive=2/3" in capsys.readouterr().out


def test_an_unreadable_process_table_is_reported_as_unknown(monkeypatch, capsys):
    """R1226: a check_url that ignored table_ok survived."""
    _serve(monkeypatch, {"utc": _now(3), "table_ok": False, "jobs_alive": 0, "jobs_tracked": 3,
                         "emptiness_ran": True, "fetch_without_write": 0})
    assert gh.check_url("https://edge.example/v1/guard-heartbeat", 45) == 0
    assert "UNKNOWN" in capsys.readouterr().out


def test_main_routes_from_url_and_local(monkeypatch):
    """R1226: a main() that ignored --from-url survived; --local was named in a message and did not exist."""
    seen = []
    monkeypatch.setattr(gh, "check_url", lambda url, age, **kw: seen.append(("url", url)) or 0)
    monkeypatch.setattr(gh, "check", lambda age, local=False: seen.append(("check", local)) or 0)
    for argv in (["--check", "--from-url", "https://x/v1/guard-heartbeat"], ["--check", "--local"], ["--check"]):
        monkeypatch.setattr(sys, "argv", ["guard_heartbeat.py", *argv])
        assert gh.main() == 0
    assert seen == [("url", "https://x/v1/guard-heartbeat"), ("check", True), ("check", False)]


def test_the_local_check_reads_the_full_beat_from_the_self_hosted_store(t0, capsys, monkeypatch):
    # the statcan lane's own judgement is not this test's subject (see the test below and
    # tests/test_statcan_lane.py); a checkout where the lane never ran has no beat to judge
    monkeypatch.setattr(gh, "_lane_problem", lambda beat, now: None)
    # nor the crawlers (tests/test_crawler_stop_is_red.py): this checkout can be without a logs/ folder, and that is a fault for them
    monkeypatch.setattr(gh, "_crawler_stops", lambda: [])
    # nor is the sec_edgar local run's (tests/test_sec_edgar_local_task.py): this checkout never ran it
    monkeypatch.setattr(gh, "_sec_edgar_problem", lambda rec, now: None)
    # nor is the desktop pass (its own tests are at the end of this file)
    monkeypatch.setattr(gh, "_desktop_pass_problem", lambda body, now: None)
    # nor the daily mail and the catalogue swap (tests/test_selfhost_daily_mail.py)
    monkeypatch.setattr(gh, "_daily_gate_problem", lambda rec, now: None)
    monkeypatch.setattr(gh, "_catalogue_swap_problem", lambda rec, now: None)
    assert gh.publish() == 0
    assert gh.check(45, local=True) == 0
    assert "guard heartbeat OK" in capsys.readouterr().out


def test_after_t0_a_failed_sec_edgar_local_run_fails_the_local_check(t0, capsys, monkeypatch):
    """AR-210: the runner's status file had no reader. A run that exited 1 is a red check, through publish()."""
    st = t0 / "sec_edgar_local.last.json"
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    st.write_text(json.dumps({"started": now, "ended": now, "rc": 1, "pid": 1, "last_ok_started": now}))
    monkeypatch.setattr(gh, "SEC_EDGAR_STATUS_LOCAL", str(st))
    monkeypatch.setattr(gh, "_lane_problem", lambda beat, now: None)
    assert gh.publish() == 0
    assert gh.check(45, local=True) == 1
    assert "SEC_EDGAR LOCAL RUN: the last run" in capsys.readouterr().out


def test_after_t0_a_missing_lane_beat_fails_and_names_the_post_t0_lane(t0, capsys, monkeypatch):
    """After T0 statcan is served by the registry's lane_post_t0 (T0 item B3). With no progress file the local check
    must say that lane never ran - not pass, and not name the pre-T0 lane."""
    monkeypatch.setattr(gh, "LANE_PROGRESS_LOCAL", str(t0 / "no_lane.progress.json"))
    monkeypatch.setattr(gh, "_lane_expected", lambda: True)
    assert gh.publish() == 0
    assert gh.check(45, local=True) == 1
    out = capsys.readouterr().out
    assert "jobs/statcan_selfhost_lane.py has never run there since T0" in out, out
    assert "ONLY by jobs/statcan_selfhost_lane.py" in out, out


def test_after_t0_a_stale_pre_t0_lane_beat_is_named_as_the_pre_t0_lanes(t0, capsys, monkeypatch):
    """The real case (port review, defect 2; R1279 rule (b)): the pre-T0 lane wrote its progress file before T0, so
    the file EXISTS and carries no post-T0 marker. Judging it would say "dead or wedged, check the guard"; it is named
    for what it is instead."""
    beat = t0 / "lane.progress.json"
    beat.write_text(json.dumps({"state": "idle", "utc": "2026-09-01T00:00:00+00:00", "counters": {}}))
    monkeypatch.setattr(gh, "LANE_PROGRESS_LOCAL", str(beat))
    monkeypatch.setattr(gh, "_lane_expected", lambda: True)
    assert gh.publish() == 0
    assert gh.check(45, local=True) == 1
    out = capsys.readouterr().out
    assert "the pre-T0 lane's last beat" in out and "DEAD" not in out.upper().split("STATCAN LANE:")[-1][:40], out
    body = json.loads(blob.SelfhostBlob().get(gh.KEY))
    assert body["statcan_lane_problem"] and "pre-T0 lane's last beat" in body["statcan_lane_problem"]


@pytest.mark.parametrize("case", ["stale", "unreachable", "unreadable", "emptiness"])
def test_the_off_machine_check_fails_what_is_not_a_fresh_clean_beat(monkeypatch, case):
    import urllib.error
    body = {"utc": _now(3), "table_ok": True, "jobs_alive": 3, "jobs_tracked": 3, "emptiness_ran": True,
            "fetch_without_write": 0}
    if case == "stale":
        body["utc"] = _now(90)
    elif case == "unreadable":
        body = {"error": "heartbeat_absent"}
    elif case == "emptiness":
        body["fetch_without_write"] = 2
    _serve(monkeypatch, body, urllib.error.URLError("503") if case == "unreachable" else None)
    assert gh.check_url("https://edge.example/v1/guard-heartbeat", 45) == 1


# --- the desktop pass (T0 plan B36, review round 4, M2) ---
NOW = dt.datetime(2027, 1, 20, 12, 0, tzinfo=dt.timezone.utc)


def _ago(h):
    return (NOW - dt.timedelta(hours=h)).isoformat()


def _rec(**kw):
    return {"running": False, "lock_utc": None, "step_utc": None, **kw}


@pytest.mark.parametrize("rec, extra, word", [
    (_rec(), {}, None),
    (_rec(running=True, lock_utc=_ago(9), step_utc=_ago(7.9)), {}, None),
    (_rec(running=True, lock_utc=_ago(9), step_utc=_ago(8.1)), {}, "LONG STEP"),
    (_rec(running=True, lock_utc=_ago(9)), {}, "LONG STEP"),
    (_rec(running=True, lock_utc=_ago(7)), {}, None),
    (_rec(), {"desktop_pass_small_problem": "S"}, "S"),
    (_rec(), {"desktop_pass_big_problem": "B"}, "B"),
    (_rec(), {"desktop_pass_starved_problem": "D"}, "D"),
    (_rec(), {"desktop_pass_never_finish": ["x"]}, "1 source(s) stopped before the end"),
    ({"unreadable": "PermissionError: x"}, {}, "cannot be read"),
    (None, {}, "cannot be read"),
])
def test_the_desktop_pass_verdict(monkeypatch, rec, extra, word):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    got = gh._desktop_pass_problem({"desktop_pass": rec, **extra}, NOW)
    assert (got is None) if word is None else (got and word in got), got
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    assert gh._desktop_pass_problem({"desktop_pass": rec, **extra}, NOW) is None, "nothing to judge before T0"


# --- T0 plan B39: the small and the big pass have a red limit each, and no daily source may starve (C4, C7, D1, D3, D5) ---
def _good(h, **kw):
    return {"day": "2027-01-19", "last_ok_ended": _ago(h), "end": "done", "why": "it went through its list", **kw}


OLD = {"since": "2026-12-28", "daily": ["ecb", "eia"], "days": {}}


@pytest.mark.parametrize("name, rec, units, word", [
    ("small", _good(29.9), OLD, None),
    ("small", _good(30.1), OLD, "the last good small pass ended 30 h ago (allowed: 30 h)"),
    ("big", _good(53.9), OLD, None),
    ("big", _good(54.1), OLD, "the last good big pass ended 54 h ago (allowed: 54 h)"),
    ("small", None, OLD, "no good small pass"),
    ("small", None, {"daily": [], "days": {}}, "no good small pass"),
    ("small", None, {"since": "2027-01-20", "daily": [], "days": {}}, None),        # the first day after T0
    ("big", {"unreadable": "x"}, OLD, "cannot be read"),
    ("small", _good(31, day="2027-01-20", end="failed", why="WHY"), OLD, "failed, WHY"),
    # an unknown progress is red at once, although the last good end is young; a pass that runs has no answer yet
    ("small", _good(1, ended=_ago(0.1), advanced=None), OLD, "the progress of the last small pass is unknown"),
    ("big", _good(1, ended=_ago(0.1), advanced=None), OLD, "the progress of the last big pass is unknown"),
    ("small", _good(1, ended=None, advanced=None), OLD, None),
    ("small", _good(1, ended=_ago(0.1), advanced=0), OLD, None),
])
def test_each_pass_has_its_own_limit(monkeypatch, name, rec, units, word):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    records = {"small": _good(1), "second": None, "big": _good(1), name: rec}
    out = gh._desktop_verdicts(records, NOW, units={**units, "daily": []})
    got = out[f"desktop_pass_{name}_problem"]
    assert (got is None) if word is None else (got and word in got), got
    other = "big" if name == "small" else "small"
    assert out[f"desktop_pass_{other}_problem"] is None, "the other pass keeps its own count"
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    assert not any(gh._desktop_verdicts(records, NOW, units=units).values())


def test_an_unknown_progress_of_turn_2_is_red_too(monkeypatch):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    records = {"small": _good(1), "second": {"day": "2027-01-19", "ended": _ago(1), "advanced": None}, "big": _good(1)}
    out = gh._desktop_verdicts(records, NOW, units={**OLD, "daily": []})
    assert "turn 2" in out["desktop_pass_small_problem"] and "unknown" in gh._desktop_pass_problem({"desktop_pass": _rec(), **out}, NOW)


def test_a_starved_daily_source_makes_the_beat_red_by_name(monkeypatch):
    """C4: starve one. eia is due on both days and never opened, ecb is opened and killed on both (D5), bcrp is fine."""
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    day = {"small": {"due": ["bcrp", "ecb", "eia"], "attempted": ["bcrp", "ecb"], "ended": ["bcrp"], "finished": ["bcrp"]}}
    units = {"since": "2027-01-10", "daily": ["bcrp", "ecb", "eia"], "days": {"2027-01-18": day, "2027-01-19": day}}
    records = {"small": _good(1), "second": None, "big": _good(1)}
    out = gh._desktop_verdicts(records, NOW, units=units)
    assert out["desktop_pass_starved_problem"] == ("2 daily source(s) without a finished run on 2 days in a row: "
                                                   "ecb (no finished run), eia (not tried)")
    assert "eia (not tried)" in gh._desktop_pass_problem({"desktop_pass": _rec(), **out}, NOW)
    units["days"]["2027-01-19"] = {**day, "second": {"attempted": ["ecb", "eia"], "ended": ["ecb", "eia"]}}
    assert gh._desktop_verdicts(records, NOW, units=units)["desktop_pass_starved_problem"] is None, "turn 2 took them"
    out = gh._desktop_verdicts(records, NOW, units={"daily": [], "days": {}, "damaged": True})
    assert "cannot be read" in out["desktop_pass_starved_problem"]


def test_a_refused_settings_file_is_said_at_once_with_its_reason(monkeypatch, tmp_path):
    """A measured backup time that leaves no room for the backup: the launcher starts no pass, and the mail prints why."""
    from updater import pass_plan
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    s = json.loads(open(pass_plan.SETTINGS, encoding="ascii").read())
    s["backup"]["minutes"] = 5
    (tmp_path / "s.json").write_text(json.dumps(s), encoding="ascii")
    real = pass_plan.load_settings
    monkeypatch.setattr(pass_plan, "load_settings", lambda: real(str(tmp_path / "s.json")))
    out = gh._desktop_verdicts({"small": _good(1), "second": None, "big": _good(1)}, NOW, units=OLD)
    for name in ("small", "big"):
        why = out[f"desktop_pass_{name}_problem"]
        assert why.startswith("no pass starts: ") and why.endswith("no backup would start") and len(why) <= 160, why
    assert gh._desktop_pass_problem({"desktop_pass": _rec(), **out}, NOW).count("no pass starts") == 1


def test_the_desktop_pass_record_is_read_from_the_pass_s_own_files(monkeypatch, tmp_path):
    from updater import writer_lock
    files = {k: str(tmp_path / k) for k in ("lock", "step")}
    monkeypatch.setattr(gh, "DESKTOP_PASS_FILES", files)

    def put(k, text):
        (tmp_path / k).write_bytes(text.encode("ascii"))
    assert gh._desktop_pass_beat(NOW) == {"running": False, "lock_utc": None, "step_utc": None}
    start = 1_800_000_000.0
    ticks = str(int((start + 62_135_596_800) * 10_000_000))
    put("lock", f"77,{ticks}\r\n")
    put("step", f"77,{ticks},2027-01-20T11:30:00.0000000Z\r\n")
    monkeypatch.setattr(writer_lock, "_start_time", lambda pid: start)
    got = gh._desktop_pass_beat(NOW)
    assert got["running"] is True and got["step_utc"].startswith("2027-01-20T11:30") and got["lock_utc"]
    put("step", "77,1,2027-01-20T11:30:00.0000000Z\r\n")
    assert gh._desktop_pass_beat(NOW)["step_utc"] is None, "another pass's step"
    monkeypatch.setattr(writer_lock, "_start_time", lambda pid: start + 60)
    assert gh._desktop_pass_beat(NOW)["running"] is False, "a pid used again"
    monkeypatch.setattr(writer_lock, "_start_time", lambda pid: None)
    assert gh._desktop_pass_beat(NOW)["running"] is False

    def denied(pid):
        raise PermissionError(pid)
    monkeypatch.setattr(writer_lock, "_start_time", denied)
    assert gh._desktop_pass_beat(NOW)["running"] is None
    os.mkdir(tmp_path / "d")
    monkeypatch.setattr(gh, "DESKTOP_PASS_FILES", {**files, "lock": str(tmp_path / "d")})
    assert "unreadable" in gh._desktop_pass_beat(NOW)


def test_the_beat_and_the_off_machine_reader_carry_the_desktop_pass(t0, monkeypatch, capsys):
    import urllib.request
    monkeypatch.setattr(gh, "DESKTOP_PASS_FILES", {k: str(t0 / k) for k in ("lock", "step")})
    monkeypatch.setattr(gh, "DESKTOP_PASS_RECORDS", {k: str(t0 / f"{k}.json") for k in ("small", "second", "big")})
    monkeypatch.setattr(gh, "DESKTOP_PASS_UNITS", str(t0 / "units.json"))
    (t0 / "big.json").write_text('{"day": "2020-01-01", "last_ok_ended": "2020-01-01T10:00:00Z"}', encoding="ascii")
    (t0 / "second.json").write_text("{", encoding="ascii")
    assert gh.publish() == 0
    body = json.loads(blob.SelfhostBlob().get(gh.KEY))
    assert "no good small pass" in body["desktop_pass_small_problem"] and "last good big pass" in body["desktop_pass_big_problem"]
    assert "no good small pass" in body["desktop_pass_problem"] and "last good big pass" in body["desktop_pass_problem"]
    assert body["desktop_passes"]["small"] is None and body["desktop_passes"]["big"]["day"] == "2020-01-01"
    assert "unreadable" in body["desktop_passes"]["second"] and body["desktop_pass_big_refused"] == []
    fresh = dt.datetime.now(dt.timezone.utc).isoformat()

    def answer(**extra):
        b = {"utc": fresh, "table_ok": True, "jobs_alive": 1, "jobs_tracked": 1, "sec_edgar_local_ok": True,
             "statcan_lane_ok": True, **extra}
        monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=60: io.BytesIO(json.dumps(b).encode()))
    url = "https://e.example/v1/guard-heartbeat"
    answer(desktop_pass_ok=False)
    assert gh.check_url(url, 45) == 1 and "DESKTOP PASS NOT HEALTHY" in capsys.readouterr().out
    answer(desktop_pass_ok=True)
    assert gh.check_url(url, 45, require_desktop_pass=True) == 0
    answer()
    assert gh.check_url(url, 45) == 0 and "UNMONITORED" in capsys.readouterr().out
    assert gh.check_url(url, 45, require_desktop_pass=True) == 1, "t0_ready: red"
