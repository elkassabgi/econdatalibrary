"""base.cadence_due: a daily unit is due in every daily run, also when a run starts earlier in the day than the one before."""
import datetime as dt
import os
import re
import types

import pytest
import yaml

from updater import registry
from updater.strategies import base

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOWS = os.path.join(ROOT, ".github", "workflows")

# (cadence, last success, now, due)
CASES = [
    ("daily", "2026-12-23T13:19:26+00:00", "2026-12-24T06:02:00+00:00", True),     # late run, then a run on time: 16.7 h
    ("daily", "2026-12-23T16:19:24+00:00", "2026-12-24T06:02:00+00:00", True),     # the last daily unit of that run: 13.7 h
    ("daily", "2026-12-23T18:00:00+00:00", "2026-12-24T06:00:00+00:00", True),     # exactly 12 h
    ("daily", "2026-12-23T18:00:01+00:00", "2026-12-24T06:00:00+00:00", False),
    ("daily", "2026-12-23T06:00:00+00:00", "2026-12-23T19:00:00+00:00", False),    # the same slot day
    ("daily", "2026-12-23T06:05:00+00:00", "2026-12-24T03:05:00+00:00", False),    # the same slot day over midnight: 21 h
    ("daily", "2026-12-23T05:30:00+00:00", "2026-12-23T17:29:00+00:00", False),    # an earlier slot day, but too young
    ("daily", "2026-12-23T05:59:00+00:00", "2026-12-23T18:00:00+00:00", True),
    ("daily", "2026-12-23T04:00:00-03:00", "2026-12-23T19:30:00+00:00", False),    # 07:00Z: this slot day, whatever the zone
    ("daily", "2026-12-23T06:05:00+00:00", "2026-12-24T03:41:00+00:00", True),     # 21.6 h stay enough, as before
    ("daily", "2026-12-25T06:05:00+00:00", "2026-12-24T06:05:00+00:00", False),    # a stamp of the future
    ("daily", None, "2026-12-24T06:05:00+00:00", True),
    ("daily", "not a time", "2026-12-24T06:05:00+00:00", True),
    ("weekly", "2026-12-23T13:19:26+00:00", "2026-12-24T06:02:00+00:00", False),   # no other cadence changes
    ("irregular", "2026-12-23T13:19:26+00:00", "2026-12-24T06:02:00+00:00", False),
    ("weekly", "2026-12-17T14:00:00+00:00", "2026-12-23T20:00:00+00:00", False),
    ("weekly", "2026-12-17T14:00:00+00:00", "2026-12-23T21:12:00+00:00", True),
    ("monthly", "2026-11-29T00:00:00+00:00", "2026-12-24T04:47:00+00:00", False),
]


def _t(s):
    return dt.datetime.fromisoformat(s)


@pytest.mark.parametrize("cadence, last, now, due", CASES)
def test_the_rule(cadence, last, now, due):
    assert base.cadence_due(cadence, last, _t(now)) is due


def _check(mod):
    wrong = [c for c in CASES if mod.cadence_due(c[0], c[1], _t(c[2])) is not c[3]]
    assert not wrong, wrong
    for config, due in ((None, True), ({}, True), ({"slot_day": True}, True), ({"slot_day": False}, False)):
        for hours, want in ((17, due), (22, True)):
            unit = types.SimpleNamespace(cadence="daily", config=config)
            now = _t("2026-12-24T06:02:00+00:00")
            st = {"last_success_utc": (now - dt.timedelta(hours=hours)).isoformat(), "status": "ok"}
            assert mod.Strategy.is_due(None, unit, st, now) is want, (config, hours)


FAULTS = {
    "the old rule": ('return slot_day and cadence == "daily" and now - last >= DAILY_MIN_AGE and _slot_day(last) < _slot_day(now)', "return False"),
    "no least age": ("now - last >= DAILY_MIN_AGE and ", ""),
    "more than 12 h": ("now - last >= DAILY_MIN_AGE", "now - last > DAILY_MIN_AGE"),
    "no slot day": (" and _slot_day(last) < _slot_day(now)", ""),
    "same slot day too": ("_slot_day(last) < _slot_day(now)", "_slot_day(last) <= _slot_day(now)"),
    "every cadence": ('slot_day and cadence == "daily" and now', "slot_day and now"),
    "the setting is not read": ("return slot_day and cadence", "return cadence"),
    "the setting is not handed over": (', slot_day=(unit.config or {}).get("slot_day") is not False)', ")"),
    "the 21.6 h need the setting too": ("days * 86400 * 0.9:\n        return True", "days * 86400 * 0.9:\n        return slot_day"),
    "the calendar day": ("SLOT_DAY_START_HOUR = 6 ", "SLOT_DAY_START_HOUR = 0 "),
    "the wall clock of the stamp": ("(t.astimezone(timezone.utc) - ", "(t - "),
    "the 21.6 h are gone": ("days * 86400 * 0.9:\n        return True", "days * 86400 * 0.9 and cadence != 'daily':\n        return True"),
}


@pytest.mark.parametrize("name", [None, *FAULTS])
def test_each_planted_fault_is_found(name):
    with open(base.__file__, encoding="utf-8") as f:
        src = f.read()
    if name:
        old, new = FAULTS[name]
        assert src.count(old) == 1, "the planted text must be there once"
        src = src.replace(old, new)
    mod = types.ModuleType("updater.strategies._planted")
    mod.__package__ = "updater.strategies"
    import sys
    sys.modules[mod.__name__] = mod                          # dataclasses look their module up
    try:
        exec(compile(src, "planted_base.py", "exec"), mod.__dict__)
        if name is None:
            _check(mod)
        else:
            with pytest.raises(AssertionError):
                _check(mod)
    finally:
        del sys.modules[mod.__name__]


def _daily_crons():
    with open(os.path.join(WORKFLOWS, "updater-daily.yml"), encoding="utf-8") as f:
        w = yaml.safe_load(f)
    return [c["cron"] for c in w.get("on", w.get(True))["schedule"]]


def test_the_slot_day_starts_with_the_cron_of_the_daily_run():
    assert _daily_crons() == [f"0 {base.SLOT_DAY_START_HOUR} * * *"]


def test_a_partial_keeps_its_own_clock():
    unit = base.Unit(source_id="x", unit_id="_all", strategy="s", cadence="daily", out_paths=[], config={})
    st = {"last_success_utc": None, "status": "partial", "last_attempt_utc": "2026-12-23T13:19:26+00:00"}
    assert base.Strategy.is_due(None, unit, st, _t("2026-12-24T06:02:00+00:00")) is False
    assert base.Strategy.is_due(None, unit, {**st, "status": "transient_fail"}, _t("2026-12-23T14:00:00+00:00")) is True


def test_no_daily_unit_is_in_two_scheduled_runs():
    """The daily run and the desktop pass share no unit (run_location: local), and no daily unit is in the heavy matrix, so
    the new clause cannot make two of them read a unit in one slot day."""
    entries = registry.load()["sources"]
    daily = {e["source_id"]: e for e in entries if e.get("cadence") == "daily"}
    assert daily and "nyfed" in daily
    with open(os.path.join(WORKFLOWS, "updater-heavy.yml"), encoding="utf-8") as f:
        heavy = set(re.findall(r'"([a-z0-9_]+)"', re.search(r"ALL='(\[[^']*\])'", f.read()).group(1)))
    assert "un_wpp" in heavy and not heavy & set(daily)


def test_eia_keeps_the_old_clock_and_no_other_unit():
    """A new daily unit of the desktop pass must be decided too: this list then fails."""
    entries = registry.load()["sources"]
    assert [e["source_id"] for e in entries if "slot_day" in e] == ["eia"]
    assert [e["source_id"] for e in entries if e.get("cadence") == "daily" and e.get("run_location") == "local"] == ["eia"]
    units = {u.source_id: u for u in registry.all_units()}
    assert units["eia"].config["slot_day"] is False and units["ecb"].config["slot_day"] is True


@pytest.mark.parametrize("change, bad", [
    ({}, False), ({"slot_day": True}, True), ({"slot_day": "false"}, True), ({"slot_day": None}, True), ({"slot_day": 0}, True),
    ({"cadence": "weekly"}, True)])
def test_the_registry_refuses_another_value(change, bad):
    import copy
    reg = copy.deepcopy(registry.load())
    next(e for e in reg["sources"] if e["source_id"] == "eia").update(change)
    assert bool([p for p in registry.validate(reg) if "slot_day" in p]) is bad


def _runs(starts, offset_h):
    """The successes of a daily unit that each run reaches offset_h after its start."""
    last, out = None, []
    for s in starts:
        now = _t(s) + dt.timedelta(hours=offset_h)
        if base.cadence_due("daily", last, now):
            last = now.isoformat()
            out.append(s)
    return out


@pytest.mark.parametrize("offset_h", [0.0, 3.05])
def test_the_starts_of_december_lose_no_day(offset_h):
    """The real starts of updater-daily, then two on time. By 21.6 h alone the run of 12-24 read nothing."""
    starts = ["2026-12-19T11:37:15+00:00", "2026-12-20T11:45:15+00:00", "2026-12-21T14:30:20+00:00", "2026-12-22T13:38:34+00:00",
              "2026-12-23T13:16:09+00:00", "2026-12-24T06:01:00+00:00", "2026-12-25T06:01:00+00:00"]
    assert _runs(starts, offset_h) == starts
