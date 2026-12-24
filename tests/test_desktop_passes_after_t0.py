"""The update passes of the self-hosted computer after T0 (T0 plan item B39): updater/pass_plan.py, and run_once with a pass.

The launcher's half is PowerShell and has its own tests: tools/test_desktop_pass_plan.ps1 (with planted faults in
tools/test_desktop_pass_plan.mutants.js) and tools/test_launcher_passes.ps1 (the real launcher, a stand-in for Python).
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from test_admit_window_stop_turns import Sim  # noqa: E402
from updater import orchestrate, pass_plan as P, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402

S = P.load_settings()


def at(text):
    """"2026-12-28 13:00" as Chicago wall time -> the UTC instant."""
    day, hhmm = text.split()
    return P.clock(day, hhmm, S)


def st(ok=None, tried=None):
    return {"last_success_utc": at(ok).isoformat() if ok else None, "last_attempt_utc": at(tried or ok).isoformat() if tried or ok else None}


# ---- C2: due by the Chicago day, for the day the pass STARTED --------------------------------------------------------
@pytest.mark.parametrize("state, pass_name, sid, want", [
    (None, "small", "eia", True),
    (st("2026-12-27 13:59"), "small", "eia", True),                        # a late end yesterday does not cost today
    (st("2026-12-27 23:59"), "small", "eia", True),
    (st("2026-12-28 00:10"), "small", "eia", False),
    (st("2026-12-27 08:00", "2026-12-28 08:00"), "small", "eia", False),    # tried and failed today: turn 2 has it
    (st("2026-12-27 08:00", "2026-12-28 08:00"), "second", "eia", True),
    (st("2026-12-27 08:00", "2026-12-28 18:05"), "second", "eia", False),   # tried in this turn: a new process goes on
    (st("2026-12-28 08:00"), "second", "eia", False),
    (st("2026-12-28 08:00"), "second", "ecb", True),                        # D4: a late publisher, its morning is too early
    (st("2026-12-28 15:59"), "second", "ecb", True),
    (st("2026-12-28 16:01"), "second", "ecb", False),
])
def test_a_daily_source_is_due_by_the_day(state, pass_name, sid, want):
    assert "ecb" in S["second"]["publish_later"] and "eia" not in S["second"]["publish_later"]
    assert P.due_by_day(sid, True, state, pass_name, "2026-12-28", S, lambda: pytest.fail("not asked for a daily source")) is want


def test_a_source_that_is_not_daily_keeps_its_cadence():
    for answer in (True, False):
        assert P.due_by_day("x", False, None, "small", "2026-12-28", S, lambda: answer) is answer
    assert P.due_by_day("x", False, st("2026-12-28 06:30"), "small", "2026-12-28", S, lambda: True) is False, "one try a day"
    assert P.due_by_day("x", False, None, "second", "2026-12-28", S, lambda: True) is False, "turn 2 is for daily sources"


@pytest.mark.parametrize("day, offset, hours", [("2027-03-14", -6, 23), ("2027-11-07", -5, 25), ("2027-01-10", -6, 24)])
def test_the_day_follows_both_clock_changes(day, offset, hours):
    start, end = P.clock(day, "00:00", S), P.clock(P.add_days(day, 1), "00:00", S)
    assert start.hour == -offset and (end - start).total_seconds() == hours * 3600
    for t, want in ((start - dt.timedelta(seconds=1), True), (start, False), (end - dt.timedelta(seconds=1), False)):
        state = {"last_success_utc": t.isoformat(), "last_attempt_utc": t.isoformat()}
        assert P.due_by_day("eia", True, state, "small", day, S, None) is want, (day, t)
    assert P.day_of(end - dt.timedelta(seconds=1), S) == day


def test_the_lock_is_back_before_the_last_start_of_the_backup():
    """After the hard end of the big pass every program that the launcher waits for has a limit, and the sum leaves the
    guard one tick (5 min) before backup.last_start, also for the latest end that the settings allow (15 min before it)."""
    src = open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig").read().replace("\r\n", "\n")
    # the publish round starts after the lock is given back, so it is not in the sum
    tail = src[src.index("while (-not $proc.HasExited) {"):src.index("# PUBLISH WHAT THE LOCAL CRAWLERS FINISHED")]
    assert "\nRelease-LocalHeavyLock\n" in tail
    limits = [int(x) for x in re.findall(r"Invoke-PassChild -LimitSec (\d+) -File", tail)]
    assert limits == [20, 60, 300], limits                     # taskkill, the recorder, the progress check
    waits = [ln.strip() for ln in tail.splitlines() if ln.strip().startswith(("& ", "$recOut = & ", "$diffRaw = ( & "))]
    assert waits == ["& $pythonExe -m updater.run --push-state"], "without a limit only the push, which T0 ends"
    ends = 25 + 2 * 30                                         # ending taskkill itself; ending the two others
    # one look, the memory look, the pause, the look if the updater has ended, two stamps, the record, the lock, the log
    rest = 15 + 10 + 5 + 10 + 4 + 10 + 5 + 10
    assert sum(limits) - 20 + ends + rest <= (15 - 5) * 60


# ---- C1: the order ---------------------------------------------------------------------------------------------------
def test_daily_first_then_the_missed_ones_then_the_order_of_today():
    units = [types.SimpleNamespace(source_id=s, cadence=c) for s, c in
             (("a", "monthly"), ("d1", "daily"), ("b", "weekly"), ("m", "monthly"), ("d2", "Daily"), ("c", None))]
    got = [u.source_id for u in P.order_for_pass(units, ["m", "d2", "gone"])]
    assert got == ["d1", "d2", "m", "a", "b", "c"]
    assert [u.source_id for u in P.order_for_pass(units)] == ["d1", "d2", "a", "b", "m", "c"]


def test_the_missed_ones_come_from_the_last_pass_of_the_same_kind():
    days = {"2026-12-26": {"small": {"due": ["a", "b"], "attempted": []}},
            "2026-12-27": {"small": {"due": ["a", "b"], "attempted": ["a"]}, "big": {"due": ["x"], "attempted": []}},
            "2026-12-28": {"small": {"due": ["c"], "attempted": []}}}
    assert P.missed_last_time({"days": days}, "small", "2026-12-28") == ["b"]
    assert P.missed_last_time({"days": days}, "big", "2026-12-28") == ["x"]
    assert P.missed_last_time({"days": {}}, "small", "2026-12-28") == []


# ---- C6, D2: the limit of a unit without a step ----------------------------------------------------------------------
@pytest.mark.parametrize("worst_min, here, want", [
    (None, False, 180), (1, False, 90), (42, False, 90), (43, False, 180), (45, True, 90), (100, True, 200), (100, False, 200),
    (406.7, False, 813.4), (None, True, 90)])
def test_the_limit_of_a_unit(worst_min, here, want):
    assert P.step_limit_min(None if worst_min is None else worst_min * 60, here, S) == pytest.approx(want)


def test_a_killed_run_does_not_double_the_limit(tmp_path):
    store = StateStore(str(tmp_path / "state.db"))
    store.log_run("a", "_all", "ok", dur_s=600.0)
    store.log_run("a", "_all", "killed_external", dur_s=5400.0)
    assert store.worst_finished_run() == {"a": 600.0} and store.run_cost_estimate()["a"] == 5400.0


# ---- C4, D5, C13: who starves, who is late ---------------------------------------------------------------------------
def _days(small, second=None, big=None, days=("2026-12-26", "2026-12-27", "2026-12-28")):
    return {"since": "2026-12-20", "daily": ["d1", "d2"],
            "days": {d: {"small": small, "second": second or {}, "big": big or {}} for d in days}}


def test_starve_one_daily_source():
    fine = {"due": ["d1", "d2"], "attempted": ["d1", "d2"], "ended": ["d1", "d2"]}
    noon = at("2026-12-29 12:00")
    assert P.starved(_days(fine), noon, S) == {}
    assert P.starved(_days({**fine, "attempted": ["d1"], "ended": ["d1"]}), noon, S) == {"d2": "not tried"}
    assert P.starved(_days({**fine, "ended": ["d1"]}), noon, S) == {"d2": "no finished run"}, "started and killed each day (D5)"
    assert P.starved(_days({"ended": ["d1"]}, second={"ended": ["d2"]}), noon, S) == {}, "turn 2 counts"
    one = _days({"ended": ["d1"], "attempted": ["d1"]})
    one["days"]["2026-12-27"]["small"] = fine
    assert P.starved(one, noon, S) == {}, "one day is not two"
    # the day of 12-28 counts from the end of its big pass, not before
    assert P.starved(one, at("2026-12-28 23:00"), S) == {} and P.starved(one, at("2026-12-28 23:31"), S) == {}
    young = {**_days({"ended": []}), "since": "2026-12-28"}
    assert P.starved(young, noon, S) == {}, "not two days old yet"
    gone = _days(fine, days=("2026-12-26",))
    assert P.starved(gone, noon, S) == {"d1": "not tried", "d2": "not tried"}, "no pass at all is starving too"


def test_a_big_source_that_is_late_or_refused_is_named():
    noon = at("2026-12-29 12:00")
    big = {"due": ["x", "y", "z"], "attempted": ["x", "z"], "finished": ["z"], "refused": ["y"]}
    assert P.big_late(_days({}, big=big), noon, S) == {"unfinished": ["x", "y"], "refused": ["y"]}
    two = _days({}, big=big)
    two["days"]["2026-12-27"]["big"] = {**big, "finished": ["x", "y", "z"]}
    assert P.big_late(two, noon, S) == {"unfinished": [], "refused": []}
    assert P.big_late({"days": {}, "since": None}, noon, S) == {"unfinished": [], "refused": []}


def test_a_source_that_is_stopped_three_times_is_named_daily_or_not():
    def runs(*rows, **last):
        days = {f"2026-12-{20 + i}": {"small": {"attempted": ["m", "z"], "ended": ["z"] + (["m"] if ok else []), "complete": True}}
                for i, ok in enumerate(rows)}
        days[max(days)]["small"].update(last)
        return {"since": "2026-12-20", "daily": ["z"], "days": days}
    later, same_day = at("2026-12-29 12:00"), at("2026-12-22 09:00")
    assert P.never_finish(runs(True, False, False, False), later, S) == ["m"]
    assert P.never_finish(runs(False, False), later, S) == [], "two are not three"
    assert P.never_finish(runs(False, False, True), later, S) == [], "the last one ended"
    assert P.never_finish(runs(False, True, False, False), later, S) == [], "not one after the other"
    gap = runs(False, False, False)
    gap["days"]["2026-12-28"] = {"small": {"due": ["m"], "attempted": ["z"], "ended": ["z"], "complete": True}}
    assert P.never_finish(gap, later, S) == ["m"], "a pass that did not open it says nothing"
    open_now = runs(False, False, False, attempted=["z", "m"], complete=False)
    assert P.never_finish(open_now, same_day, S) == [], "it may be open now"
    assert P.never_finish(open_now, later, S) == ["m"], "the hard end cut it"
    assert P.never_finish(runs(False, False, False, complete=False), same_day, S) == ["m"], "another unit was opened after it"
    assert P.never_finish({"days": {}}, later, S) == []


# ---- who is in which pass --------------------------------------------------------------------------------------------
def test_every_entry_of_the_registry_is_in_one_pass_or_has_a_reason():
    entries = registry.load()["sources"]
    small, big, second = (set(P.ids_of(entries, n)) for n in ("small", "big", "second"))
    assert (len(small), len(big), len(second)) == (199, 14, 15) and not small & big and second <= small
    paused = {e["source_id"] for e in entries if "paused" in e}
    assert any("desktop_pass" in e for e in entries if "paused" in e) and "imf_imts_direct" in paused, "controls: a key, and a local store"
    assert not paused & set(P.ids_of(entries, "any")) and not paused & (small | big), "a paused source is in no pass"
    exceptions = P.exceptions(S)
    assert set(exceptions) == {"unctad_tradefoodprocbycat", "unctad_tradefoodcatbyproc", "unctad_biotrademerch", "usda"}
    assert all(exceptions.values()), "each with a reason, who and a date"
    live = {e["source_id"] for e in entries if e.get("live") is True and e.get("served_by") != "lane"}
    assert live - small - big == set(exceptions)
    assert set(P.ids_of(entries, "any")) >= small | big | set(exceptions), "the supervised first run may name them"
    with pytest.raises(ValueError):
        P.ids_of(entries, "smal")


def test_a_written_exception_without_who_or_date_does_not_count():
    for x in ({"reason": "r", "who": "w"}, {"reason": "r", "date": "2026-12-28"}, {"reason": "r", "who": "w", "date": "soon"}, None,
              {"reason": "r", "who": "w", "date": "2026-12-28"}):                # the last: no latest day
        assert P.exceptions({"exceptions": {"a": x}}) == {"a": ""}


@pytest.mark.parametrize("entry, word", [
    ({"desktop_pass": "bigg"}, "desktop_pass must be one of"), ({"desktop_pass": "big", "cadence": "daily"}, "on a daily source"),
    ({"desktop_pass": "small", "desktop_lane": "skip"}, "that no pass takes"), ({"desktop_pass": "big", "cadence": "monthly"}, None)])
def test_the_registry_refuses_a_wrong_key(entry, word):
    reg = registry.load()
    first = next(e for e in reg["sources"] if e.get("live") is True and "desktop_pass" not in e and "desktop_lane" not in e
                 and not e.get("served_by"))
    sources = [{**e, **entry} if e is first else e for e in reg["sources"]]
    new = set(registry.validate({**reg, "sources": sources})) - set(registry.validate(reg))
    assert any(word in p for p in new) if word else not any("desktop_pass" in p for p in new), new


def test_the_lister_without_an_argument_is_the_one_from_before_t0():
    def ask(*args):
        r = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "tools", "_list_local_sources.py"), *args], capture_output=True, text=True)
        assert r.returncode == 0, r.stderr
        return r.stdout.strip().split(",")
    entries = registry.load()["sources"]
    assert ask() == sorted(e["source_id"] for e in entries if e.get("run_location") == "local" and "paused" not in e)
    assert ask("--pass", "big") == P.ids_of(entries, "big")


# ---- run_once with a pass, the real loop -----------------------------------------------------------------------------
@pytest.fixture
def units_file(tmp_path, monkeypatch):
    f = tmp_path / "units.json"
    monkeypatch.setattr(P, "UNITS_FILE", str(f))
    return f


def _sim(tmp_path, monkeypatch, start, specs, **settings):
    sim = Sim(tmp_path / "sim", monkeypatch, specs)
    sim.pass_no = 1
    sim.clock.t = at(start).timestamp()
    monkeypatch.setattr(orchestrate, "now_utc",
                        lambda: dt.datetime.fromtimestamp(sim.clock.t, dt.timezone.utc).isoformat(timespec="seconds"))
    return sim


def _go(sim, monkeypatch, budget, **kw):
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", str(budget))
    orchestrate.run_once(store=sim.store, sources=sorted(sim.specs), scheduled=True, **kw)


BLIND = dict(kind="blind", est_s=300, run_min=5)


def test_the_small_pass_daily_first_and_its_book(tmp_path, monkeypatch, capsys, units_file):
    units_file.write_text(json.dumps({"since": "2026-12-20", "daily": [], "days": {
        "2026-12-27": {"small": {"due": ["m_missed", "m_new"], "attempted": ["m_new"]}}}}), encoding="ascii")
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {
        "m_new": BLIND, "m_missed": BLIND, "d_ran": dict(BLIND, cadence="daily"),
        "d_slow": dict(BLIND, cadence="daily", est_s=20_000)})
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-28")
    out = capsys.readouterr().out
    order = re.findall(r">>> (\w+)/_all", out)
    assert set(order[:2]) == {"d_ran", "d_slow"} and order[2:] == ["m_missed", "m_new"], order
    for sid in order:                                      # the watchdog's limit stands before each unit is opened
        assert re.search(rf"STEP LIMIT {sid}/_all \d+\n.*>>> {sid}/_all", out), sid
    rec = json.loads(units_file.read_text())["days"]["2026-12-28"]["small"]
    assert sorted(rec["due"]) == sorted(rec["finished"]) == sorted(order) and rec["complete"] and not rec["held"]
    assert P.parse_utc(rec["written"]) is not None, "the launcher compares it with the start of the process (review Q1)"


@pytest.mark.parametrize("bad", [None, "text", {"reason": "r", "who": "w", "date": "2026-12-24"}])
def test_one_bad_exception_does_not_stop_the_pass_and_an_unreadable_file_does(tmp_path, monkeypatch, capsys, units_file, bad):
    path = tmp_path / "settings.json"
    s = json.loads(open(P.SETTINGS, encoding="ascii").read())
    entries = registry.load()["sources"]
    held = next(e["source_id"] for e in entries if e.get("desktop_lane") == "skip")      # one that is held today, not a name
    s["exceptions"][held] = bad
    path.write_text(json.dumps(s), encoding="ascii")
    monkeypatch.setattr(P.load_settings, "__defaults__", (str(path),))
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"m_a": BLIND, "m_b": BLIND})
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-28")
    assert sorted(re.findall(r">>> (\w+)/_all", capsys.readouterr().out)) == ["m_a", "m_b"]
    assert not any(held in P.ids_of(entries, n) for n in P.PASSES), "its source stays out of every pass"
    path.write_text("{ not json", encoding="ascii")
    with pytest.raises(ValueError):
        _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-29")
    path.unlink()
    with pytest.raises(OSError):
        _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-29")
    assert ">>>" not in capsys.readouterr().out


def test_a_new_process_of_the_same_day_does_not_repeat(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"a": dict(BLIND, cadence="daily"), "b": dict(BLIND, cadence="daily")})
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-28")
    assert len(sim.ran) == 2
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-28")
    assert len(sim.ran) == 2, "both had their try today"
    sim.clock.t = at("2026-12-29 06:00").timestamp()
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-29")
    assert len(sim.ran) == 4, "and again the next day, whatever the hours in between"


def test_the_big_pass_opens_nothing_new_from_18(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 17:00", {"x": dict(kind="blind", est_s=5000, run_min=100, success_d=60),
                                                           "y": dict(kind="blind", est_s=5000, run_min=100, success_d=40)})
    _go(sim, monkeypatch, 380, desktop_pass="big", pass_day="2026-12-28")
    out = capsys.readouterr().out
    assert len(sim.ran) == 1 and out.count("HELD FOR TURN 2") == 1, out[-1500:]
    rec = json.loads(units_file.read_text())["days"]["2026-12-28"]["big"]
    assert rec["held"] and rec["complete"] and len(rec["due"]) == 2 and len(rec["attempted"]) == 1
    _go(sim, monkeypatch, 280, desktop_pass="big", pass_day="2026-12-28")          # 18:40, after turn 2
    assert len(sim.ran) == 2 and not json.loads(units_file.read_text())["days"]["2026-12-28"]["big"]["held"]


def test_a_refused_big_unit_is_written_down(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 19:00", {"x": dict(kind="blind", est_s=20_000, run_min=300)})
    _go(sim, monkeypatch, 60, desktop_pass="big", pass_day="2026-12-28")
    rec = json.loads(units_file.read_text())["days"]["2026-12-28"]["big"]
    assert rec["refused"] == ["x"] and rec["attempted"] == [] and rec["due"] == ["x"] and sim.ran == []
    assert "BUDGET SKIP x/_all (due)" in capsys.readouterr().out


# ---- small.not_before: values that come after the start of the small pass -----------------------------------------------
@pytest.mark.parametrize("day, utc", [("2027-03-13", "14:20"), ("2027-03-14", "13:20"), ("2027-11-06", "13:20"), ("2027-11-07", "14:20")])
def test_the_hour_of_a_late_source_is_local_on_both_sides_of_a_clock_change(day, utc):
    assert f"{P.waits('small', day, S)['nyfed']:%Y-%m-%d %H:%M}" == f"{day} {utc}"
    assert P.waits("second", day, S) == P.waits("big", day, S) == {}


def test_each_late_source_is_daily_in_the_small_pass_and_has_turn_2():
    late, entries = S["small"]["not_before"], registry.load()["sources"]
    assert set(late) <= set(S["second"]["publish_later"]) & set(P.daily_ids(entries)), "else nobody opens it on a short day"
    assert all(S["small"]["start"] < t < S["small"]["end"] for t in late.values())


def test_a_late_source_is_opened_once_when_its_hour_is_there(tmp_path, monkeypatch, capsys, units_file):
    long = dict(kind="blind", est_s=5000, run_min=80)                       # 07:20, 08:40, 10:00
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"nyfed": dict(BLIND, cadence="daily"), "a": long, "b": long, "c": long})
    _go(sim, monkeypatch, 480, desktop_pass="small", pass_day="2026-12-28")
    out = capsys.readouterr().out
    order = re.findall(r">>> (\w+)/_all", out)
    assert order.index("nyfed") == 2 and len(order) == 4 and out.count("WAITS nyfed/_all") == 1, order
    assert "nyfed" in json.loads(units_file.read_text())["days"]["2026-12-28"]["small"]["finished"]


def test_a_late_source_leaves_the_queue_when_it_comes():
    """In a pass the due rule would hide a second turn, so the queue is looked at alone."""
    unit = lambda s: types.SimpleNamespace(source_id=s, key=s)                                          # noqa: E731
    hours = iter([at("2026-12-28 06:00")] + [at("2026-12-28 09:00")] * 6)
    assert [u.key for u in P.in_turn([unit(s) for s in ("late", "a", "b", "c")], {"late": at("2026-12-28 08:20")}, lambda: next(hours))] == ["late", "a", "b", "c"]


def test_a_late_source_comes_last_when_its_hour_falls_in_the_last_unit(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"nyfed": dict(BLIND, cadence="daily"),
                                                           "a": dict(kind="blind", est_s=9000, run_min=150)})
    _go(sim, monkeypatch, 480, desktop_pass="small", pass_day="2026-12-28")
    assert re.findall(r">>> (\w+)/_all", capsys.readouterr().out) == ["a", "nyfed"]


def test_a_pass_that_is_over_before_the_hour_leaves_the_source_to_turn_2(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"nyfed": dict(BLIND, cadence="daily"), "d": dict(BLIND, cadence="daily")})
    _go(sim, monkeypatch, 480, desktop_pass="small", pass_day="2026-12-28")
    out = capsys.readouterr().out
    rec = json.loads(units_file.read_text())["days"]["2026-12-28"]["small"]
    assert re.findall(r">>> (\w+)/_all", out) == ["d"] and "LEFT FOR TURN 2 nyfed/_all" in out
    assert "nyfed" in rec["due"] and "nyfed" not in rec["attempted"] and rec["complete"], "the launcher then says: later today"
    sim.clock.t = at("2026-12-28 18:00").timestamp()
    _go(sim, monkeypatch, 300, desktop_pass="second", pass_day="2026-12-28")
    assert re.findall(r">>> (\w+)/_all", capsys.readouterr().out) == ["nyfed"]
    units = json.loads(units_file.read_text())
    assert "nyfed" not in P.starved({**units, "since": "2026-12-20"}, at("2026-12-28 23:45"), dict(S, starved_days=1))


def test_a_lease_of_a_dead_updater_goes_and_another_owner_s_stays(tmp_path, monkeypatch, capsys, units_file):
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 06:00", {"a": BLIND})
    sim.store.claim_lease("a/_all", "orch-1", ttl_s=99_999)
    sim.store.claim_lease("other", "lane-1", ttl_s=99_999)
    _go(sim, monkeypatch, 400, desktop_pass="small", pass_day="2026-12-28")
    assert len(sim.ran) == 1 and [x["key"] for x in sim.store.held_leases()] == ["other"]


def test_without_a_pass_nothing_changes(tmp_path, monkeypatch, capsys, units_file):
    """The cloud, every run before T0, a manual run: no book, no STEP LIMIT line, no lease touched, today's due rule."""
    sim = _sim(tmp_path, monkeypatch, "2026-12-28 17:00", {"a": BLIND, "b": BLIND})
    sim.store.claim_lease("other", "orch-1", ttl_s=99_999)
    monkeypatch.setattr(P, "due_by_day", lambda *a: pytest.fail("not after T0"))
    _go(sim, monkeypatch, 400)
    out = capsys.readouterr().out
    assert len(sim.ran) == 2 and not units_file.exists() and len(sim.store.held_leases()) == 1
    assert "STEP LIMIT" not in out and "CLOSED" not in out and "desktop pass" not in out


@pytest.mark.parametrize("minutes,fault", [(None, ""), (5, "no backup would start"), (10, "no backup would start"), (25, ""),
                                           (30, ""), (31, "after backup.end_by"), (40, "after backup.end_by"),
                                           (26.5, "whole number"), (0, "whole number"), (481, "whole number"),
                                           ("26", "whole number"), (True, "whole number")])
def test_a_measured_backup_time_leaves_room_for_the_backup(tmp_path, minutes, fault):
    """The big pass ends at 02:00 - T - 30 min and the runner starts nothing from 01:20 on: a short T would mean no backup."""
    s = json.loads(open(P.SETTINGS, encoding="ascii").read())
    s["backup"]["minutes"] = minutes
    path = tmp_path / "s.json"
    path.write_text(json.dumps(s), encoding="ascii")
    if not fault:
        assert P.load_settings(str(path))["backup"]["minutes"] == minutes
    else:
        with pytest.raises(ValueError, match=fault):
            P.load_settings(str(path))


# ---- planted faults: each must change an answer above ----------------------------------------------------------------
FAULTS = {
    "the UTC day": ('return now.astimezone(zone(settings)).date().isoformat()', 'return now.date().isoformat()',
                    lambda M: M.day_of(at("2026-12-28 20:00"), S) == "2026-12-28"),
    "20 hours, not a day": ('if last is not None and last >= midnight:', 'if last is not None and last >= midnight - dt.timedelta(hours=12):',
                            lambda M: M.due_by_day("eia", True, st("2026-12-27 20:00"), "small", "2026-12-28", S, None)),
    "daily sources are not first": ('            return 0\n', '            return 2\n',
                                    lambda M: [u.source_id for u in M.order_for_pass([types.SimpleNamespace(source_id=s, cadence=c) for s, c in (("a", "x"), ("d", "daily"))])] == ["d", "a"]),
    "the missed ones are forgotten": ('return 1 if u.source_id in missed else 2', 'return 2',
                                      lambda M: [u.source_id for u in M.order_for_pass([types.SimpleNamespace(source_id=s, cadence="x") for s in "ab"], ["b"])] == ["b", "a"]),
    "a late publisher is done in the morning": ('if source_id in settings["second"]["publish_later"]:', 'if False:',
                                                lambda M: M.due_by_day("ecb", True, st("2026-12-28 08:00"), "second", "2026-12-28", S, None)),
    "tried counts as finished": ('if any(s in (p.get("ended") or []) for p in recs):', 'if any(s in (p.get("attempted") or []) for p in recs):',
                                 lambda M: M.starved(_days({"attempted": ["d1", "d2"], "ended": ["d1"]}), at("2026-12-29 12:00"), S) != {}),
    "the cloud's cut is a run time": ('if not measured_here and (worst_s is None or', 'if False and (worst_s is None or',
                                      lambda M: M.step_limit_min(45 * 60, False, S) == 180),
    "the big pass goes on over turn 2": ('return at if started < at else None', 'return None',
                                         lambda M: M.opens_until("big", at("2026-12-28 15:00"), "2026-12-28", S) == at("2026-12-28 18:00")),
    "an end does not break the row": ('runs.setdefault(s, []).append(True)', 'pass',
                                      lambda M: M.never_finish({"days": {f"2026-12-2{i}": {"small": {"attempted": ["m"], "ended": ["m"] * (i == 2), "complete": True}}
                                                                         for i in range(4)}}, at("2026-12-29 12:00"), S) == []),
    "a refused source is not named": ('all(s in (r.get("refused") or [])', 'all(False and s in (r.get("refused") or [])',
                                      lambda M: M.big_late(_days({}, big={"due": ["y"], "refused": ["y"]}), at("2026-12-29 12:00"), S)["refused"] == ["y"]),
}


@pytest.mark.parametrize("name", sorted(FAULTS))
def test_a_planted_fault_is_seen(name):
    old, new, good = FAULTS[name]
    src = open(P.__file__, encoding="utf-8").read()
    assert src.count(old) == 1, f"the text of this fault is there {src.count(old)} times"
    assert good(P), "the real module answers right"
    broken = types.ModuleType("broken_pass_plan")
    broken.__file__ = P.__file__
    exec(compile(src.replace(old, new), "broken_pass_plan", "exec"), broken.__dict__)
    assert not good(broken), f"not seen: {name}"
