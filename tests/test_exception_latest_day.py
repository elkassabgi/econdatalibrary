"""Each source that no pass takes has a latest day (T0 plan, step S15): CI refuses an exception without one, at run time
only its own source is red, and the daily mail shows the day and is red after it. The days are counted from `switch_date`; after T0 no date there is red."""
from __future__ import annotations

import copy
import datetime as dt
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import cutover  # noqa: E402
from updater import health, pass_plan as P, registry, release_watch as rw, send_digest as sd  # noqa: E402
from updater.state import StateStore, now_utc  # noqa: E402

UTC = dt.timezone.utc
X = {"reason": "it needs a run", "who": "w", "date": "2026-12-24", "latest_days_after_switch": 45,
     "good_run_days_after_switch": 14, "days_after_new_release": 7}
S = {"timezone": "America/Chicago", "switch_date": "2027-01-01", "exceptions": {"a": X, "u": {**{k: X[k] for k in (
    "reason", "who", "date")}, "latest_days_after_switch": 3}}}
GOOD = "2027-01-02T00:00:00+00:00"


def _noon(day):
    return dt.datetime.fromisoformat(day + "T18:00:00+00:00")


def _v(day, sid="a", settings=S, cut=True, good=GOOD, released=None):
    return P.exception_verdict(settings, sid, _noon(day), cut, good, released)


# ---- the day itself --------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("sid, day, red", [("u", "2027-01-03", False), ("u", "2027-01-04", False), ("u", "2027-01-05", True),
                                           ("a", "2027-02-14", False), ("a", "2027-02-15", False), ("a", "2027-02-16", True)])
def test_before_on_and_after_the_latest_day(sid, day, red):
    got, text = _v(day, sid)
    assert got is red and text.startswith("TOO LATE: ") is red, text
    assert f"latest day {'2027-01-04' if sid == 'u' else '2027-02-15'}" in text and "reason: it needs a run" in text


def test_the_day_ends_at_midnight_in_the_zone_of_the_passes():
    for utc, red in (("2027-01-05T05:59:00+00:00", False), ("2027-01-05T06:00:00+00:00", True)):
        assert P.exception_verdict(S, "u", dt.datetime.fromisoformat(utc), True)[0] is red, utc


@pytest.mark.parametrize("value", [None, "", "soon", "2027-13-01", 20270101, "2027-01-04"])
def test_after_t0_a_switch_date_that_is_missing_or_cannot_be_right_is_red(value):
    s = {**S, "switch_date": value}
    red, text = _v("2027-01-03", settings=s)
    assert red and "latest day NOT KNOWN" in text and "switch_date" in text and "45 days after it" in text
    assert _v("2027-01-03", settings={k: v for k, v in S.items() if k != "switch_date"})[0]


@pytest.mark.parametrize("value", [None, "2020-01-01"])
def test_before_t0_nothing_is_red_and_the_number_of_days_is_shown(value):
    red, text = _v("2026-12-28", settings={**S, "switch_date": value}, cut=False)
    assert not red and "45 days after the switch (not made yet)" in text


def test_a_source_without_a_written_exception_is_red_after_t0_only():
    assert _v("2027-01-02", "nobody")[0] is True and _v("2027-01-02", "nobody", cut=False)[0] is False


# ---- the good run and the new release --------------------------------------------------------------------------------
@pytest.mark.parametrize("good, day, red", [(None, "2027-01-15", False), (None, "2027-01-16", True), (GOOD, "2027-01-16", False),
                                            ("2026-11-28T00:00:00+00:00", "2027-01-16", True), ("junk", "2027-01-16", True)])
def test_a_good_run_since_the_decision_is_needed_by_its_own_day(good, day, red):
    got, text = _v(day, good=good)
    assert got is red and ("a good run is needed by 2027-01-15" in text) is (good != GOOD), text


@pytest.mark.parametrize("released, day, red", [("2027-01-10", "2027-01-17", False), ("2027-01-10", "2027-01-18", True),
                                                ("?", "2027-01-02", True), (None, "2027-01-18", False)])
def test_a_new_release_moves_the_limit_only_when_the_watch_saw_it(released, day, red):
    got, text = _v(day, released=released)
    assert got is red and ("new release" in text) is (released is not None), text


def test_a_source_that_no_program_asks_the_publisher_for_has_no_word_about_a_release():
    assert "release" not in _v("2027-01-03", "u", released="2026-12-23")[1]


# ---- a source that waits for a release --------------------------------------------------------------------------------
W = {**S, "exceptions": {"a": {**X, "waits_for_release": True}}}
LATER = "2027-06-01"                                                   # far past the 45 days


def _w(day, good=GOOD, released=None, ok_runs=(), held="day", settings=W):
    held = day if held == "day" else held
    return P.exception_verdict(settings, "a", _noon(day), True, good, released, None if ok_runs is None else list(ok_runs), held)


def test_waiting_for_a_release_alone_is_never_red_and_is_said():
    red, text = _w(LATER)
    assert not red and "waits for the next release" in text and "TOO LATE" not in text and "latest day 2027" not in text
    assert _v(LATER)[0] is True, "without the key the 45 days hold"


def test_before_its_first_good_run_the_old_limits_hold():
    for day, red in (("2027-01-15", False), ("2027-01-16", True)):
        assert _w(day, good=None)[0] is red
    assert "a good run is needed by 2027-01-15" in _w("2027-01-16", good=None)[1]


def test_a_no_change_run_starts_no_clock_and_the_first_merge_does():
    assert _w("2027-01-17")[0] is False and "removes the skip" not in _w("2027-01-17")[1], "GOOD is a no_change run, 15 days old"
    runs = ["2027-03-01T10:00:00+00:00", "2027-03-20T10:00:00+00:00"]
    for day, red in (("2027-03-15", False), ("2027-03-16", True)):
        got, text = _w(day, good=runs[1], ok_runs=runs)
        assert got is red and "first merge was good on 2027-03-01" in text and "by 2027-03-15" in text, text
    old = _w(LATER, ok_runs=["2026-11-28T00:00:00+00:00"])
    assert old[0] is False and "waits for the next release" in old[1], "a merge before the decision does not count"


@pytest.mark.parametrize("day, red", [("2027-06-08", False), ("2027-06-09", True)])
def test_a_new_release_ends_the_waiting_with_its_own_limit(day, red):
    got, text = _w(day, released="2027-06-01", held=None)
    assert got is red and "new release seen" in text and "waits for the next release" not in text, text


def test_a_watch_that_does_not_answer_is_no_proof_that_it_only_waits():
    for day, red in (("2027-06-08", False), ("2027-06-09", True)):
        assert _w(day, held="2027-06-01")[0] is red, day
    for kw in ({"held": None}, {"held": "?"}, {"ok_runs": None}):
        red, text = _w(LATER, **kw)
        assert red and "NOT KNOWN if it only waits" in text, kw


@pytest.mark.parametrize("change", [{"waits_for_release": False}, {"waits_for_release": 1}, {"good_run_days_after_switch": None},
                                    {"days_after_new_release": None}])
def test_waits_for_release_is_true_with_both_numbers_or_it_is_refused(change):
    x = {**W["exceptions"]["a"], **change}
    assert "waits_for_release" in P.exception_fault(x) and P.exception_fault(W["exceptions"]["a"]) == ""
    assert _w("2027-01-02", settings={**W, "exceptions": {"a": x}})[0] is True


def test_the_runs_of_the_state_tell_a_merge_from_a_no_change(tmp_path, monkeypatch):
    path = str(tmp_path / "state.db")
    store = StateStore(path)
    store.log_run("a", "_all", "no_change", obs=0)
    assert sd.ok_run_times(path) == {} and sd.ok_run_times(str(tmp_path / "absent.db")) is None
    store.log_run("a", "_all", "ok", obs=5)
    assert list(sd.ok_run_times(path)) == ["a"] and len(sd.ok_run_times(path)["a"]) == 1
    monkeypatch.setattr(P, "load_settings", lambda: W)
    now, rows, held = _noon(LATER), [("a", "ok", None, GOOD)], {("a", "_all"): LATER}
    for runs, word in (({}, "waits for the next release"), ({"a": ["2027-05-30T00:00:00+00:00"]}, "first merge was good"), (None, "NOT KNOWN")):
        assert word in sd.exception_verdicts(ENTRIES[:1], rows, now, health.giant_skip_held, True, {}, runs, held)["a"][1], runs


# ---- the file --------------------------------------------------------------------------------------------------------
def test_the_real_file_has_a_day_for_each_source_that_no_pass_takes():
    s = P.load_settings()
    skip = {e["source_id"] for e in registry.load()["sources"] if health.giant_skip_held(e)}
    assert set(s["exceptions"]) == skip and "switch_date" in s
    assert {k: P.exception_fault(x) for k, x in s["exceptions"].items()} == dict.fromkeys(skip, ""), "CI refuses a bad entry"
    assert s["switch_date"] is None or P._date(s["switch_date"]), "null, or a date"
    accepted = {"unctad_tradefoodprocbycat": 45, "unctad_tradefoodcatbyproc": 45, "unctad_biotrademerch": 45, "usda": 3}
    for k, x in s["exceptions"].items():                                       # a source may leave; a day may not grow
        assert x["latest_days_after_switch"] <= accepted[k], k
    watched = {sid for sid, _uid in rw.PHASE1_UNITS}
    assert {k for k, x in s["exceptions"].items() if "days_after_new_release" in x} <= watched, "only what a program asks"
    waiting = [x for x in s["exceptions"].values() if "waits_for_release" in x]
    assert {k for k, x in s["exceptions"].items() if "waits_for_release" in x} == watched and waiting.count(waiting[0]) == 3, "one rule"


@pytest.mark.parametrize("key, value", [("reason", None), ("reason", " "), ("reason", 5), ("who", ""), ("date", "soon"),
                                        ("latest_days_after_switch", None), ("latest_days_after_switch", 0),
                                        ("latest_days_after_switch", 91), ("latest_days_after_switch", "45"),
                                        ("latest_days_after_switch", True), ("good_run_days_after_switch", "x"),
                                        ("days_after_new_release", 0)])
def test_an_entry_that_lacks_something_is_red_alone_and_the_file_still_loads(tmp_path, key, value):
    s = json.loads(open(P.SETTINGS, encoding="ascii").read())
    s["switch_date"], s["exceptions"], sid = "2027-01-01", copy.deepcopy(S["exceptions"]), "a"
    bad = copy.deepcopy(s)
    bad["exceptions"][sid][key] = value
    path = tmp_path / "s.json"
    path.write_text(json.dumps(bad), encoding="ascii")
    got = P.load_settings(str(path))
    for other in s["exceptions"]:
        red, text = _v("2027-01-02", other, settings=got)
        assert red is (other == sid), text
    assert f"has no good {key}" in _v("2027-01-02", sid, settings=got)[1]
    assert _v("2027-01-02", sid, settings=got, cut=False)[0] is False, "before T0 the mail is not red"
    assert P.exceptions(got)[sid] == "" and P.exceptions(s)[sid], "t0_ready refuses the bad one"


@pytest.mark.parametrize("value", ["text", None, ["a"]])
def test_an_entry_of_another_shape_is_red_with_its_fault(value):
    red, text = _v("2027-01-02", settings={**S, "exceptions": {"a": value, "u": S["exceptions"]["u"]}})
    assert red and "is not an object" in text


def test_a_file_that_cannot_be_used_at_all_is_refused(tmp_path):
    path = tmp_path / "s.json"
    path.write_text(json.dumps({**json.loads(open(P.SETTINGS, encoding="ascii").read()), "exceptions": ["a"]}), encoding="ascii")
    with pytest.raises(ValueError, match="exceptions is not an object"):
        P.load_settings(str(path))
    path.write_text("{ not json", encoding="ascii")
    with pytest.raises(ValueError):
        P.load_settings(str(path))
    with pytest.raises(OSError):
        P.load_settings(str(tmp_path / "absent.json"))


# ---- the mail's parts ------------------------------------------------------------------------------------------------
ENTRIES = [{"source_id": "a", "desktop_lane": "skip", "cadence": "weekly"}, {"source_id": "u", "desktop_lane": "skip"},
           {"source_id": "z"}]
ROWS = [("a", "ok", None, "2026-11-01T00:00:00+00:00"), ("a", "ok", None, GOOD), ("u", "ok", None, None)]


def test_the_lines_and_the_rows_say_the_same(monkeypatch):
    monkeypatch.setattr(P, "load_settings", lambda: S)
    now = _noon("2027-01-10")
    got = sd.exception_verdicts(ENTRIES, ROWS, now, health.giant_skip_held, True, {("a", "_all"): "2027-01-09", ("a", "b"): "2027-01-08"})
    assert set(got) == {"a", "u"} and got["u"][0] and not got["a"][0]
    assert "since 2027-01-08" in got["a"][1] and "good run" not in got["a"][1], "the first day, and the newest success"
    lines = "\n".join(sd.giant_lane_lines(ENTRIES, ROWS, now, health.giant_skip_held, got))
    assert "GIANT SKIP (ATTENTION) a " in lines and "latest day 2027-02-15" in lines
    assert "GIANT SKIP (RED)" in lines and "TOO LATE: latest day 2027-01-04" in lines
    rows = sd.exception_rows({"day": "x"}, got)
    assert [r[:2] for r in rows] == [("u", "RED")] and "TOO LATE" in rows[0][3]
    assert sd.exception_rows(None, got) == [], "before T0 the first list has no such row"


def test_settings_that_cannot_be_used_are_red_after_t0(monkeypatch):
    monkeypatch.setattr(P, "load_settings", lambda: (_ for _ in ()).throw(ValueError("exceptions is not an object")))
    for cut in (True, False):
        got = sd.exception_verdicts(ENTRIES, ROWS, _noon("2027-01-10"), health.giant_skip_held, cut)
        assert {r for r, _t in got.values()} == {cut} and "is not an object" in got["a"][1]


def test_the_release_watch_gives_the_day_of_a_move_and_nothing_for_one_that_stands_still():
    now, (sid, uid), other = _noon("2027-01-10"), rw.PHASE1_UNITS[0], rw.PHASE1_UNITS[1]
    p0, p1 = "10003|2025-03-18T13:57:58", "10003|2027-01-08T10:00:00"
    first = {"to": p0, "from": None, "since_utc": "2026-12-01T00:00:00Z", "initial": True}
    base = {"last_probe_ok": True, "last_probe_utc": rw.iso(now), "last_ok_probe_utc": rw.iso(now), "cnc_days": 0}
    units = {rw.unit_key(sid, uid): {**base, "last_p": p1, "first_seen_utc": "2027-01-08T12:00:00Z", "events": [
                 first, {"from": p0, "to": p1, "since_utc": "2027-01-08T12:00:00Z"}]},
             rw.unit_key(*other): {**base, "last_p": p0, "first_seen_utc": "2026-12-01T00:00:00Z", "events": [first]}}
    beat = {"utc": rw.iso(now), "release_watch": {"units": units, "pending": {}, "run": {"rc": 0, "last_ok_started_utc": rw.iso(now)}}}
    assert rw.digest_view(beat, [], None, set(), now, 2.0, 30.0)["moved"] == {(sid, uid): "2027-01-08"}
    stamped = [(sid, uid, "10002|2024-01-01T00:00:00"), (*other, p0)]
    assert rw.digest_view(beat, stamped, None, set(), now, 2.0, 30.0)["moved"] == {(sid, uid): "2027-01-08"}
    assert rw.digest_view(beat, [(sid, uid, p1)], None, set(), now, 2.0, 30.0)["moved"] == {}
    assert rw.digest_view({"unreadable": "x"}, [], None, set(), now, 2.0, 30.0)["moved"] == {}
    # held: the store has the newest release that the watch saw. No token of the store, or no beat = nothing is said
    assert rw.digest_view(beat, stamped, None, set(), now, 2.0, 30.0)["held"] == {other: "2027-01-10"}
    assert rw.digest_view(beat, [(sid, uid, p1)], None, set(), now, 2.0, 30.0)["held"] == {(sid, uid): "2027-01-10"}
    assert rw.digest_view(beat, OSError("x"), None, set(), now, 2.0, 30.0)["held"] == {}
    assert rw.digest_view({"unreadable": "x"}, [], None, set(), now, 2.0, 30.0)["held"] == {}


# ---- the sentence that was false after T0 ----------------------------------------------------------------------------
def test_after_t0_health_does_not_say_that_no_route_can_finish(tmp_path, monkeypatch):
    store = StateStore(str(tmp_path / "state.db"))
    skip = {e["source_id"]: e["desktop_lane_exit"] for e in registry.load()["sources"] if health.giant_skip_held(e)}
    assert skip, "control"
    for sid in skip:
        store.upsert_unit(sid, "_all", strategy="x", cadence="weekly", status="ok", last_success_utc=now_utc(),
                          last_attempt_utc=now_utc())
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))

    def texts():
        got = {r["source"]: r["attention"][0] for r in health.assess(store)["sources"] if r["source"] in skip}
        assert set(got) == set(skip)
        return got
    for sid, before in texts().items():
        assert "no current route can finish a turn" in before, sid
    (tmp_path / "CUTOVER").write_text("")
    for sid, after in texts().items():                                         # with the source's own exit text
        assert after.startswith("GIANT SKIP (registry desktop_lane: skip)") and f"Exit: {skip[sid]}" in after, sid
        assert "no current route" not in after and "clamped" not in after and "giant units section" in after, sid
