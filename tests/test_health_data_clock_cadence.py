"""The data clock's closed-day rule follows the DATA clock - dst on calendar days, defillama seven days a week.

Two defects owed after PR #339 (its review, findings 6 and 7), both in the age the data clock judges:

1. dst is `cadence: daily` (we poll daily) but `data_cadence: monthly` (DST publishes monthly), so its data
   clock is the monthly 28 x 3 = 84 days (health.data_clock_days reads `data_cadence or cadence`). The
   business-day switch read `cadence`, so that 84-day CALENDAR clock was compared with a BUSINESS-day age:
   dst went RED-DATA at ~116-118 calendar days. Now health.data_clock_age keys on calendars.daily_data_clock
   (`data_cadence or cadence` is daily) - one predicate, also read for the calendar shown and by validate.
2. DeFiLlama dates a point for every calendar day; its 3-day daily clock deducted Saturday and Sunday, so
   Thursday's point read 2.4 business days on a Monday gate (OK) at 4.4 calendar days. Now defillama declares
   `business_calendar: every_day` (updater/calendars.py), under which no day is deducted.

Pinned here: both cases through assess() at frozen instants, each with a negative control (the code as it was at
d6b52d0f7, frozen below, gives the old OK); the whole registry compared with that frozen code over a grid of
instants and ages, where exactly dst, treasury and defillama differ (positive controls in the same loop); the registry
rules in both directions; the table mark.

treasury joined on 2026-12-24: `cadence: daily` with `data_cadence: weekly` is the shape of dst. The frozen code would
count business days for it; today's code counts calendar days, as it did when treasury was `cadence: weekly`.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from datetime import date, timedelta

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import calendars, config, health, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402

REGISTRY = os.path.join(ROOT, "updater", "registry.yaml")
UTC = dt.timezone.utc
FED = calendars.US_FEDERAL_RESERVE
EVERY = calendars.EVERY_DAY


def at(s):
    """A UTC instant from 'YYYY-MM-DD HH:MM'."""
    return dt.datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


def _reg():
    return {e["source_id"]: e for e in registry.load().get("sources", [])}


# ---- the code as it was at d6b52d0f7 (PR #339 head), frozen: the "before" of every comparison here ----

def _d6b52_business_age_days(iso, now, calendar=None):
    """health._business_age_days at d6b52d0f7, verbatim apart from names; its holiday_test knew one name only."""
    cal = health._age_days(iso, now)
    if cal is None:
        return None
    s = str(iso)
    if len(s) == 10:
        s += "T00:00:00+00:00"
    try:
        obs = dt.datetime.fromisoformat(s)
    except Exception:
        return cal
    is_holiday = ((lambda d: d in calendars.us_federal_reserve(d.year))
                  if isinstance(calendar, str) and calendar == FED else None)

    def _closed(day):
        return day.weekday() >= 5 or (is_holiday is not None and is_holiday(day))

    weekend = 0.0
    d = obs.date()
    while d < now.date():
        if _closed(d):
            weekend += 1.0
        d += timedelta(days=1)
    if _closed(now.date()):
        weekend += (now - dt.datetime.combine(now.date(), dt.time(0), tzinfo=now.tzinfo)).total_seconds() / 86400.0
    return round(max(0.0, cal - weekend), 6)


def _d6b52_data_clock_age(e, iso, now):
    """assess()'s eff_obs_age at d6b52d0f7: business days when `cadence` (NOT the lateness cadence) is daily."""
    if e.get("cadence", "monthly") == "daily":
        return _d6b52_business_age_days(iso, now, e.get("business_calendar"))
    return health._age_days(iso, now)


# ---- assess() helpers (the pattern of tests/test_health_business_calendar.py) ----

def _freeze(monkeypatch, now):
    class _Now(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return now if tz is not None else now.replace(tzinfo=None)
    monkeypatch.setattr(health, "datetime", _Now)


def _assess(monkeypatch, held, now):
    """assess() at the frozen instant `now`; each {sid: newest} in `held` succeeded at `now` holding `newest`."""
    _freeze(monkeypatch, now)
    st = StateStore(path=":memory:")
    for sid, newest in held.items():
        st.upsert_source(sid, status="ok", last_success_utc=now.isoformat(), last_attempt_utc=now.isoformat())
        st.upsert_unit(sid, "_all", status="ok", last_obs_date=newest, last_attempt_utc=now.isoformat())
    return health.assess(store=st)


def _report(monkeypatch, held, now):
    """_assess()'s rows by source id."""
    return {r["source"]: r for r in _assess(monkeypatch, held, now)["sources"]}


def _row(monkeypatch, sid, newest, now):
    return _report(monkeypatch, {sid: newest}, now)[sid]


def _frozen_clock(monkeypatch):
    """assess() with its data-clock age computed by the d6b52d0f7 code (the negative control)."""
    monkeypatch.setattr(health, "data_clock_age", _d6b52_data_clock_age)


def _without_declaration(monkeypatch, sid, expected):
    reg = yaml.safe_load(open(REGISTRY, encoding="utf-8"))
    for e in reg.get("sources"):
        if e.get("source_id") == sid:
            assert e.pop("business_calendar", None) == expected, f"{sid} must declare {expected}"
    monkeypatch.setattr(yaml, "safe_load", lambda *a, **k: reg)


def _ago(now, days):
    return (now.date() - timedelta(days=days)).isoformat()


# ---- the one predicate ----

def test_daily_data_clock_reads_the_lateness_cadence():
    reg = _reg()
    assert reg["dst"]["cadence"] == "daily" and reg["dst"]["data_cadence"] == "monthly"
    assert calendars.daily_data_clock(reg["dst"]) is False
    for sid in ("cnb", "ofr", "defillama", "ecb"):
        assert calendars.daily_data_clock(reg[sid]) is True, sid
    assert calendars.daily_data_clock(reg["fhfa"]) is False
    assert calendars.daily_data_clock({"cadence": "weekly", "data_cadence": "daily"}) is True
    assert calendars.daily_data_clock({"cadence": "daily", "data_cadence": "monthly"}) is False
    assert calendars.daily_data_clock({}) is False      # health's default cadence is monthly
    assert health.data_clock_days(reg["dst"]) == 84.0   # the clock itself is unchanged


# ---- 1. dst: the monthly clock is calendar days ----

FRI_1127 = at("2026-11-27 09:30")


@pytest.mark.parametrize("days, verdict", [(60, "OK"), (83, "OK"), (84, "RED-DATA"), (85, "RED-DATA"),
                                           (100, "RED-DATA"), (117, "RED-DATA"), (130, "RED-DATA")])
def test_dst_turns_red_past_84_calendar_days(monkeypatch, days, verdict):
    """At the 09:30Z gate an obs `days` back is days + 0.4 calendar days old: 83.4 OK, 84.4 past the clock."""
    row = _row(monkeypatch, "dst", _ago(FRI_1127, days), FRI_1127)
    assert row["health"] == verdict, row
    assert row["data_clock_age_d"] == round(days + 0.395833, 2)       # the CALENDAR age is what was judged
    assert row["business_calendar"] is None


@pytest.mark.parametrize("days", [85, 100, 115])     # 117 back (a Sunday) is 84.4 business days: old RED too
def test_negative_control_the_old_code_reads_dst_ok_there(monkeypatch, days):
    _frozen_clock(monkeypatch)
    row = _row(monkeypatch, "dst", _ago(FRI_1127, days), FRI_1127)
    assert row["health"] == "OK", row
    assert row["data_clock_age_d"] <= 84.0


def test_the_old_code_first_reads_dst_red_near_118_calendar_days():
    """The magnitude the #339 review measured (118.4 d for obs 2026-08-01): the frozen code's first RED-DATA instant
    at the 09:30Z gate, against the 84 days of the clock - computed with the system's own function, not a model."""
    e = _reg()["dst"]
    first_old = first_new = None
    for k in range(60, 140):
        now = at("2026-08-01 09:30") + timedelta(days=k)
        if first_old is None and _d6b52_data_clock_age(e, "2026-08-01", now) > 84.0:
            first_old = k
        if first_new is None and health.data_clock_age(e, "2026-08-01", now) > 84.0:
            first_new = k
    assert first_new == 84                   # 84.4 calendar days at 09:30Z on day 84
    assert 116 <= first_old <= 118, first_old


def test_a_calendar_on_a_monthly_clock_is_neither_applied_nor_shown(monkeypatch):
    """registry.validate refuses it; if one got past (assess does not validate), the monthly clock still counts
    calendar days and the row does not claim a calendar was applied."""
    reg = yaml.safe_load(open(REGISTRY, encoding="utf-8"))
    for e in reg.get("sources"):
        if e.get("source_id") == "dst":
            e["business_calendar"] = FED
    monkeypatch.setattr(yaml, "safe_load", lambda *a, **k: reg)
    row = _row(monkeypatch, "dst", _ago(FRI_1127, 85), FRI_1127)
    assert (row["health"], row["business_calendar"], row["data_clock_age_d"]) == ("RED-DATA", None, 85.4)


def test_a_daily_look_at_treasury_leaves_its_weekly_data_clock_as_it_was(monkeypatch):
    """Asking every day must not make late data look on time: the entry of today and the one before (weekly, without
    data_cadence) have the same clock and the same age at every point of the grid, and 21 calendar days is the limit."""
    e = _reg()["treasury"]
    assert (e["cadence"], e["data_cadence"]) == ("daily", "weekly")
    before = {k: v for k, v in e.items() if k != "data_cadence"} | {"cadence": "weekly"}
    assert health.data_clock_days(e) == health.data_clock_days(before) == 21.0
    for now in GRID_NOW:
        for days in GRID_DAYS:
            iso = _ago(now, days)
            assert health.data_clock_age(e, iso, now) == health.data_clock_age(before, iso, now) == health._age_days(iso, now)
    assert _row(monkeypatch, "treasury", _ago(FRI_1127, 20), FRI_1127)["health"] == "OK"
    assert _row(monkeypatch, "treasury", _ago(FRI_1127, 21), FRI_1127)["health"] == "RED-DATA"
    _frozen_clock(monkeypatch)
    assert _row(monkeypatch, "treasury", _ago(FRI_1127, 21), FRI_1127)["health"] == "OK", "the old code would hide it"


# ---- 2. defillama: seven days a week ----

MON_1130 = at("2026-11-30 09:30")
SUN_1129 = at("2026-11-29 09:30")


@pytest.mark.parametrize("now, newest, age, verdict, old_age", [
    (MON_1130, "2026-11-26", 4.395833, "RED-DATA", 2.395833),   # Thursday's point on Monday: was OK
    (MON_1130, "2026-11-27", 3.395833, "RED-DATA", 1.395833),   # Friday's on Monday: Sat + Sun missing
    (MON_1130, "2026-11-28", 2.395833, "OK", 0.395833),          # Saturday's on Monday: within 3 days
    (SUN_1129, "2026-11-26", 3.395833, "RED-DATA", 2.0),         # Thursday's on Sunday: was OK
    (SUN_1129, "2026-11-28", 1.395833, "OK", 0.0),
    (FRI_1127, "2026-11-24", 3.395833, "RED-DATA", 3.395833),    # a weekday: the same as before
    (FRI_1127, "2026-11-25", 2.395833, "OK", 2.395833),
])
def test_defillama_is_aged_in_calendar_days(monkeypatch, now, newest, age, verdict, old_age):
    e = _reg()["defillama"]
    assert e.get("business_calendar") == EVERY
    assert health.data_clock_age(e, newest, now) == age
    assert _d6b52_data_clock_age(e, newest, now) == old_age
    row = _row(monkeypatch, "defillama", newest, now)
    assert (row["health"], row["data_clock_age_d"], row["business_calendar"]) == (verdict, round(age, 2), EVERY)


@pytest.mark.parametrize("now, newest", [(MON_1130, "2026-11-26"), (MON_1130, "2026-11-27"),
                                         (SUN_1129, "2026-11-26")])
def test_negative_control_without_every_day_the_weekend_buys_two_days(monkeypatch, now, newest):
    _without_declaration(monkeypatch, "defillama", EVERY)
    row = _row(monkeypatch, "defillama", newest, now)
    assert row["health"] == "OK" and row["business_calendar"] is None, row


def test_every_day_closes_no_day_and_the_others_are_unchanged():
    closed_every = calendars.closed_test(EVERY)
    closed_none = calendars.closed_test(None)
    closed_fed = calendars.closed_test(FED)
    for i in range(800):
        d = date(2026, 1, 1) + timedelta(days=i)
        assert closed_every(d) is False
        assert closed_none(d) is (d.weekday() >= 5)
        assert closed_fed(d) is (d.weekday() >= 5 or d in calendars.us_federal_reserve(d.year))
    assert calendars.weekends_open(EVERY) is True
    for name in (FED, None, "", "EVERY_DAY", "everyday", "every-day", True, ["every_day"], {"n": EVERY}):
        assert calendars.weekends_open(name) is False, name
        assert calendars.closed_test(name)(date(2026, 11, 28)) is True, name    # a Saturday


def test_every_day_age_is_the_calendar_age_over_a_grid():
    n = 0
    for o in (date(2026, 11, 1) + timedelta(days=i) for i in range(40)):
        for nd in (date(2026, 11, 1) + timedelta(days=i) for i in range(45)):
            for t in (dt.time(0, 0), dt.time(6, 0), dt.time(9, 30), dt.time(23, 59, 59)):
                now = dt.datetime.combine(nd, t, tzinfo=UTC)
                cal = health._age_days(o.isoformat(), now)
                assert health._business_age_days(o.isoformat(), now, EVERY) == round(cal, 6), (o, now)
                n += 1
    assert n == 40 * 45 * 4


# ---- 3. nothing else changes: the whole registry against the frozen code ----

GRID_NOW = [at("2026-11-27 09:30"), at("2026-11-28 06:00"), at("2026-11-29 09:30"), at("2026-11-30 09:30"),
            at("2026-12-02 09:30"), at("2026-12-28 09:30"), at("2027-01-04 09:30"), at("2026-11-26 09:30")]
GRID_DAYS = list(range(0, 11)) + [20, 30, 60, 83, 85, 100, 117, 119, 130, 400]


def test_only_dst_treasury_and_defillama_change_over_the_whole_registry():
    reg = _reg()
    assert len(reg) == config.EXPECTED_SOURCE_COUNT
    changed: dict = {}
    for now in GRID_NOW:
        for days in GRID_DAYS:
            for iso in (_ago(now, days), _ago(now, days) + "T00:00:00+00:00"):
                for sid, e in reg.items():
                    if health.data_clock_age(e, iso, now) != _d6b52_data_clock_age(e, iso, now):
                        changed.setdefault(sid, 0)
                        changed[sid] += 1
    # positive controls IN the same loop: all three must differ, and nothing else may
    assert set(changed) == {"dst", "treasury", "defillama"}, changed


@pytest.mark.parametrize("now, days, expect", [
    (MON_1130, 4, {"defillama"}),          # Thursday's point on Monday: defillama alone flips
    (FRI_1127, 99, {"dst"}),               # 99 calendar days: dst alone flips (defillama RED both ways)
    (FRI_1127, 2, set()),                  # a weekday, fresh: nobody flips
])
def test_every_verdict_of_the_registry_against_the_frozen_code(monkeypatch, now, days, expect):
    """assess() over ALL registry sources planted with the same newest obs, run twice - with the code and with the
    frozen d6b52d0f7 age - and compared row by row."""
    held = {sid: _ago(now, days) for sid in _reg()}
    new = _report(monkeypatch, held, now)
    monkeypatch.undo()
    _frozen_clock(monkeypatch)
    old = _report(monkeypatch, held, now)
    assert set(new) == set(old) and len(new) >= config.EXPECTED_SOURCE_COUNT
    flipped = {sid for sid in new if new[sid]["health"] != old[sid]["health"]}
    assert flipped == expect, (flipped, {s: (old[s]["health"], new[s]["health"]) for s in flipped})
    aged = {sid for sid in new if new[sid]["data_clock_age_d"] != old[sid]["data_clock_age_d"]}
    assert aged <= {"dst", "treasury", "defillama"}, aged


# ---- 4. the registry ----

def _one(**fields):
    e = {"source_id": "zz", "strategy": "extend_by_date", "cadence": "daily", "live": False}
    e.update(fields)
    return {"sources": [e]}


def _cal_problems(reg):
    return [p for p in registry.validate(reg) if "business_calendar" in p]


def test_validate_reads_the_lateness_cadence_in_both_directions():
    # the dst shape: polled daily, monthly data - a calendar there would be read by nothing
    assert _cal_problems(_one(business_calendar=FED, data_cadence="monthly"))
    assert _cal_problems(_one(business_calendar=EVERY, data_cadence="monthly"))
    # polled weekly, daily data: the clock is daily, so a calendar is read
    assert _cal_problems(_one(business_calendar=FED, cadence="weekly", data_cadence="daily")) == []
    assert _cal_problems(_one(business_calendar=EVERY, cadence="weekly", data_cadence="daily")) == []
    assert _cal_problems(_one(business_calendar=EVERY)) == []
    assert _cal_problems(_one(business_calendar=EVERY, cadence="monthly"))


@pytest.mark.parametrize("bad", ["EVERY_DAY", "everyday", "every-day", "Every_Day", " every_day"])
def test_validate_refuses_a_misspelt_every_day(bad):
    """A typo of every_day falls back to weekends only - the LENIENT side - so the refusal is the guard."""
    assert _cal_problems(_one(business_calendar=bad))
    assert calendars.weekends_open(bad) is False


def test_the_real_registry_still_validates_and_dst_declares_nothing():
    reg = _reg()
    assert "business_calendar" not in reg["dst"]
    probs = registry.validate(registry.load(), expected_count=config.EXPECTED_SOURCE_COUNT)
    assert [p for p in probs if "business_calendar" in p] == []


# ---- 5. the table says which unit the judged age is in ----

def test_the_table_marks_every_day_in_calendar_days(monkeypatch, capsys, tmp_path):
    """ofr: Thursday's point on Monday is 1.4 BUSINESS days (bd: Sat, Sun and Thanksgiving Thu 11-26 left out);
    defillama: Saturday's point is 2.4 CALENDAR days (cd)."""
    rep = _assess(monkeypatch, {"ofr": "2026-11-26", "defillama": "2026-11-28", "cnb": "2026-11-27"}, MON_1130)
    rows = {r["source"]: r for r in rep["sources"]}
    assert rows["defillama"]["business_calendar"] == EVERY and rows["cnb"]["business_calendar"] is None
    monkeypatch.setattr(health, "assess", lambda *a, **k: rep)
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["updater.health"])
    health.main()
    lines = capsys.readouterr().out.splitlines()
    marked = [ln for ln in lines if "bcal=" in ln]
    assert len(marked) == 2, marked
    assert any(" defillama " in ln and "bcal=every_day:2.4cd" in ln for ln in marked), marked
    assert any(" ofr " in ln and "bcal=us_federal_reserve:1.4bd" in ln for ln in marked), marked
    assert (tmp_path / "health.json").exists()
