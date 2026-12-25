"""A quiet unit is asked again before its regular date (updater/ask_again.py), 2026-12-24.

WHY. Seven sources had data at the publisher that we did not have, and none was due: their last pass had found nothing
new, and the updater then waited 0.9 x cadence, as after a pass with new data. The rule only ADDS passes, a held unit
is named with its reason, and the cap of a pass gives the turn to the longest wait. With a clock; no network."""
from __future__ import annotations

import datetime as dt
import os
import re
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import ask_again, config, orchestrate, registry  # noqa: E402
from updater.state import StateStore  # noqa: E402
from updater.strategies import overwrite_if_changed as S1  # noqa: E402
from updater.strategies.base import Unit  # noqa: E402
from updater.strategies.fetchers._common import Tally, finalize  # noqa: E402

T0 = dt.datetime(2026, 12, 24, 12, 0, tzinfo=dt.timezone.utc)
UTC = dt.timezone.utc


def _iso(days, now=T0):
    return (now - dt.timedelta(days=days)).isoformat()


def _look(cadence="annual", status="no_change", success=100, attempt=None, newest="2026-12-20", cost=20.0, n_units=1,
          statuses=(), question=False, sid="x", entry=None, config_=None, now=T0):
    us = {"status": status, "last_success_utc": _iso(success, now),
          "last_attempt_utc": _iso(success if attempt is None else attempt, now)}
    return ask_again.look(Unit(sid, "_all", "s", cadence=cadence, config=config_ or {}), us, entry or {}, n_units, cost,
                          list(statuses), newest, question, now)


# ---- when
@pytest.mark.parametrize("cadence,before,after", [("monthly", 2.6, 2.8), ("quarterly", 6.2, 6.4), ("annual", 26.9, 27.1)])
def test_after_a_pass_without_news_the_unit_is_asked_after_3_7_or_30_days(cadence, before, after):
    assert _look(cadence, success=before)["verdict"] == "wait"
    a = _look(cadence, success=after)
    assert a["verdict"] == "ask" and a["reason"] == "its last pass found nothing new"


@pytest.mark.parametrize("cadence,newest,quiet", [
    ("annual", "2026-01-01", False), ("annual", "2025-12-22", True), ("annual", "2023-12-31", True),
    ("quarterly", "2026-09-30", False), ("quarterly", "2026-06-30", True),
    ("monthly", "2026-12-01", False), ("monthly", "2026-11-01", True)])
def test_after_new_data_nothing_changes_until_a_period_has_passed(cadence, newest, quiet):
    a = _look(cadence, status="ok", success=40, newest=newest)
    assert (a is not None and a["verdict"] == "ask") == quiet


def test_the_period_is_the_one_of_the_data_not_of_our_visits():
    """worldbank_wdi: visited each quarter, annual numbers. Its newest date is not old after a quarter."""
    kw = dict(cadence="quarterly", status="ok", success=30, newest="2026-06-30")
    assert _look(**kw)["verdict"] == "ask" and _look(**kw, entry={"data_cadence": "annual"}) is None


@pytest.mark.parametrize("cadence", ["daily", "weekly", "irregular"])
def test_other_cadences_are_not_touched(cadence):
    assert _look(cadence) is None


def test_a_unit_that_never_succeeded_and_one_with_a_cheap_question_are_not_ours():
    assert _look(question=True) is None
    assert ask_again.look(Unit("x", "_all", "s", cadence="annual"), {}, {}, 1, 1.0, [], None, False, T0) is None


def test_a_failed_attempt_also_counts_as_a_look():
    assert _look(success=100, attempt=5)["verdict"] == "wait"


# ---- held, always with a reason
@pytest.mark.parametrize("kw,word", [
    (dict(cost=None), "not known"), (dict(cost=601.0), "10 min"), (dict(n_units=3), "3 units"),
    (dict(statuses=["ok", "partial"]), "did not finish"), (dict(statuses=["killed_external"]), "did not finish"),
    (dict(config_={"window_stop": True}), "window"), (dict(sid="imf_x"), "regular schedule only"),
    (dict(sid="adb"), "a person starts"), (dict(sid="ember"), "a person starts")])
def test_a_unit_that_may_not_be_asked_is_held_with_its_reason_and_its_regular_date(kw, word):
    a = _look(**kw)
    assert a["verdict"] == "held" and word in a["why_not"]
    assert a["next"] == T0 - dt.timedelta(days=100) + dt.timedelta(days=328.5)
    assert _look(status="ok", newest="2026-12-20", **kw) is None, "a unit that is not quiet is not in the list"


def test_adb_waits_for_its_step_by_its_cadence_too():
    """Its last success is of 2026-08-11. With `monthly` it is due at once, and the hold of this module is for units that are not due."""
    from updater import registry
    entry = next(e for e in registry.load()["sources"] if e["source_id"] == "adb")
    assert "adb" not in ask_again.NEEDS_STEP or entry["cadence"] == "annual"


def test_the_limit_itself_is_allowed():
    assert _look(cost=600.0)["verdict"] == "ask"


# ---- the choice
def _c(key, days, cost, verdict="ask"):
    return key, _iso(days), cost, {"verdict": verdict}


def test_the_longest_wait_goes_first_and_the_cap_is_three():
    row = [_c(f"u{d}", d, 1.0) for d in (30, 70, 40, 60, 50)] + [_c("w", 99, 1.0, "wait"), _c("h", 99, 1.0, "held")]
    assert ask_again.choose(row) == {"u70", "u60", "u50"}


def test_the_sum_of_the_costs_has_a_limit_and_a_cheap_unit_still_passes():
    row = [_c("a", 90, 600.0), _c("b", 80, 590.0), _c("c", 70, 30.0), _c("d", 60, 5.0)]
    assert ask_again.choose(row) == {"a", "b", "d"}


def test_what_an_earlier_process_of_the_pass_asked_counts_in_both_limits():
    row = [_c("a", 90, 500.0), _c("b", 80, 100.0), _c("c", 70, 1.0)]
    assert ask_again.choose(row, [1.0]) == {"a", "b"} and ask_again.choose(row, [1.0, 1.0, 1.0]) == set()
    assert ask_again.choose(row, [500.0, 300.0]) == {"b"}, "a does not fit in the sum"


# ---- a whole pass of the updater, with a clock
class Fake:
    def __init__(self):
        self.fetched = []
        self.new = False

    def current_vintage(self, unit):
        return None

    def update(self, unit, since):
        self.fetched.append(unit.source_id)
        t = Tally()
        t.added_unit(5, "x") if self.new else t.empty_unit("x")
        return finalize(t, 5, "2025-12-31", source=unit.source_id, series_cursors={"k": "2025-12-31"},
                        empty_window_floor=99)


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for k in ("AQUEDUCT_BACKEND", "AQUEDUCT_LIVE_ONLY", "GITHUB_ACTIONS", "AQUEDUCT_RUN_LOCATION",
              "AQUEDUCT_RUN_BUDGET_MIN", "AQUEDUCT_UNIT_TIMEOUT_MIN", "AQUEDUCT_DERIVE_BUDGET_MIN", "ECONDL_DATA"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(orchestrate, "_RUN_DEADLINE_TS", orchestrate._RUN_DEADLINE_TS)
    data = tmp_path / "data"
    monkeypatch.setattr(config, "DATA_ROOT", str(data / "clean_full"))
    monkeypatch.setattr(config, "STATE_DIR", str(data / "_aqueduct"))
    monkeypatch.setattr(config, "STATE_DB", str(data / "_aqueduct" / "state.db"))
    os.makedirs(data / "_aqueduct", exist_ok=True)
    st = StateStore(str(data / "_aqueduct" / "state.db"))
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", lambda unit, res, blob, store: ([], None, [], {}))
    fake, clock = Fake(), [T0]
    monkeypatch.setattr(orchestrate, "now_utc", lambda: clock[0].isoformat())
    monkeypatch.setattr(S1, "get_fetcher", lambda sid: fake)
    monkeypatch.setattr(orchestrate, "_has_question", lambda unit: False)
    monkeypatch.setattr(orchestrate, "_has_adapter", lambda unit: True)
    by = {}
    for u in registry.all_units():
        by.setdefault(u.source_id, []).append(u)
    names = sorted(s for s, us in by.items() if len(us) == 1 and us[0].cadence == "annual" and not s.startswith("imf_")
                   and us[0].strategy == "overwrite_if_changed" and not orchestrate._protected(us[0])
                   and not (us[0].config or {}).get("window_stop") and s not in ask_again.NEEDS_COPY)[:5]
    assert len(names) == 5

    class R:
        store, src, f, seeded = st, names, fake, []

        @staticmethod
        def seed(sid, days, status="no_change", cost=10.0):
            R.seeded.append(sid)
            st.upsert_unit(sid, "_all", strategy="overwrite_if_changed", status=status, last_success_utc=_iso(days, clock[0]),
                           last_attempt_utc=_iso(days, clock[0]), last_obs_date="2024-12-31")
            if cost is not None:
                st.log_run(sid, "_all", status, obs=0, dur_s=cost)

        @staticmethod
        def tick(day=0, **kw):
            clock[0] = T0 + dt.timedelta(days=day)
            fake.fetched.clear()
            orchestrate.run_once(sources=R.seeded, store=st, blob=None, **{"dry": False, **kw})
            return sorted(fake.fetched)

        @staticmethod
        def lines():
            return ask_again.ask_again_lines(st.db, clock[0])
    yield R
    st.close()


def test_a_quiet_unit_is_read_long_before_its_regular_date_and_then_every_30_days(rig, capsys):
    s = rig.src[0]
    rig.seed(s, 28)
    assert rig.tick() == [s]
    assert f"ASK AGAIN {s}/_all - not due by its cadence, but its last pass found nothing new" in capsys.readouterr().out
    assert rig.store.get_unit(s, "_all")["status"] == "no_change"
    assert [d for d in (1, 3, 13, 26, 27, 28, 30, 53, 54, 55) if rig.tick(d)] == [27, 54]


def test_five_quiet_units_all_get_their_turn_in_two_passes(rig):
    for i, s in enumerate(rig.src):
        rig.seed(s, 40 + i)
    assert rig.tick() == sorted(rig.src[2:])
    assert rig.tick(1) == sorted(rig.src[:2])


def test_a_held_unit_is_in_the_lines_until_it_is_read(rig):
    a, b = rig.src[:2]
    rig.seed(a, 100, cost=2493.0)
    rig.seed(b, 100, cost=None)
    assert rig.tick() == []
    text = "\n".join(rig.lines())
    assert "2 quiet unit(s)" in text and "a pass takes 42 min" in text and "the cost of a pass is not known" in text
    regular = (T0 - dt.timedelta(days=100) + dt.timedelta(days=328.5)).date().isoformat()
    assert f"{a} (not before {regular})" in text and f"{b} (not before {regular})" in text
    rig.f.new = True
    rig.tick(force=True)
    assert rig.tick(1) == [] and rig.lines() == [], "both have new data now"


@pytest.mark.parametrize("how", ["paused", "removed"])
def test_a_held_line_goes_away_when_its_unit_is_paused_or_removed(rig, monkeypatch, how):
    """Another source's pass sees it too: the paused unit itself is never looked at again. The held unit is one of the
    workstation (run_location local, not live), and the other pass is the cloud's: its line stays until it is paused."""
    a, b = rig.src[:2]
    reg = registry.load()
    reg["sources"] = [{**e, "live": False, "run_location": "local"} if e["source_id"] == a else e for e in reg["sources"]
                      if e["source_id"] in rig.src]
    monkeypatch.setattr(registry, "load", lambda *a, **k: reg)
    monkeypatch.setattr(registry, "validate", lambda *a, **k: [])
    rig.seed(a, 100, cost=2493.0)
    rig.tick()
    rig.seeded[:] = []
    rig.seed(b, 5, cost=1.0)
    rig.tick(1)
    assert a in "\n".join(rig.lines()), "a pass that does not look at it keeps its line"
    entry = next(e for e in reg["sources"] if e["source_id"] == a)
    if how == "paused":
        entry["paused"] = "updates are on hold"
    else:
        reg["sources"].remove(entry)
    rig.tick(2)
    assert rig.lines() == []


def test_a_dry_run_keeps_nothing(rig):
    rig.seed(rig.src[0], 100, cost=2493.0)
    assert rig.tick(dry=True) == [] and rig.lines() == []


def test_an_error_in_the_rule_leaves_the_regular_schedule(rig, monkeypatch, capsys):
    a, b = rig.src[:2]
    rig.seed(a, 400)
    rig.seed(b, 100)
    monkeypatch.setattr(ask_again, "choose", lambda *a: 1 / 0)
    assert rig.tick() == [a]
    assert "QUIET UNITS: error ZeroDivisionError; the regular schedule decides" in capsys.readouterr().out


def test_a_due_unit_is_never_held_or_counted(rig):
    rig.seed(rig.src[0], 400, cost=2493.0)
    assert rig.tick() == [rig.src[0]]
    assert rig.store.db.execute("SELECT COUNT(*) FROM ask_again_check").fetchone()[0] == 0


def test_the_report_and_the_mail_show_the_lines():
    for name in ("health.py", "send_digest.py"):
        with open(os.path.join(ROOT, "updater", name), encoding="utf-8") as f:
            assert "ask_again_lines(" in f.read(), name


# ---- after T0: only the big pass opens a unit that is not due (updater/pass_plan.py quiet_guests)
DAY, NEXT = "2027-01-12", "2027-01-13"


@pytest.fixture
def after_t0(rig, tmp_path, monkeypatch):
    """Four annual sources of the small pass and one of the big pass; go() is one pass as the launcher starts it."""
    from updater import pass_plan as P
    settings, *small, big = P.load_settings(), *rig.src
    reg = registry.load()
    keep = {e["source_id"]: {k: v for k, v in e.items() if k not in ("desktop_pass", "paused")} for e in reg["sources"]
            if e["source_id"] in rig.src}
    for e in keep.values():
        e.update(live=True)
    keep[big]["desktop_pass"] = "big"
    reg["sources"] = list(keep.values())
    monkeypatch.setattr(registry, "load", lambda *a, **k: reg)
    monkeypatch.setattr(registry, "validate", lambda *a, **k: [])
    monkeypatch.setattr(P, "UNITS_FILE", str(tmp_path / "units.json"))
    monkeypatch.setenv("AQUEDUCT_RUN_BUDGET_MIN", "600")
    now = [T0]
    monkeypatch.setattr(orchestrate, "now_utc", lambda: now[0].isoformat())
    plain = rig.f.update

    class A:
        s, b, minutes, store, asked = small, big, {}, rig.store, []

        @staticmethod
        def seed(sid, days, day=DAY):
            at = P.clock(day, "12:00", settings) - dt.timedelta(days=days)
            iso = at.isoformat(timespec="seconds")
            rig.store.upsert_unit(sid, "_all", strategy="overwrite_if_changed", status="no_change", last_success_utc=iso,
                                  last_attempt_utc=iso, last_obs_date="2024-12-31")
            rig.store.log_run(sid, "_all", "no_change", obs=0, dur_s=10.0)

        @staticmethod
        def go(name, hhmm, day=DAY, dry=False, **kw):
            now[0] = P.clock(day, hhmm, settings)
            rig.f.fetched.clear()
            orchestrate.run_once(sources=P.ids_of(reg["sources"], name), store=rig.store, blob=None, dry=dry, scheduled=True,
                                 desktop_pass=name, pass_day=day, **kw)
            return list(rig.f.fetched)

        @staticmethod
        def book(name="big", day=DAY):
            return P.read_units()["days"][day][name]

    def update(unit, since):
        now[0] += dt.timedelta(minutes=A.minutes.get(unit.source_id, 1))
        return plain(unit, since)
    monkeypatch.setattr(rig.f, "update", update)
    for s in rig.src:                                                    # nothing to do, until a test says otherwise
        A.seed(s, 5)
    return A


def test_the_big_pass_asks_a_quiet_unit_of_the_small_pass_and_the_book_says_why(after_t0, capsys):
    a = after_t0
    quiet, due, fresh = a.s[:3]
    a.seed(quiet, 40), a.seed(due, 400), a.seed(fresh, 5), a.seed(a.b, 400)
    assert a.go("small", "06:00") == [due], "the small pass opens only what is due"
    assert "extra" not in a.book("small") and quiet not in a.book("small")["due"]
    assert not re.search("ASK AGAIN|QUIET UNITS", capsys.readouterr().out), "the small pass does not even look"
    assert a.go("big", "14:00") == [a.b, quiet], "what is due comes first"
    rec, out = a.book(), capsys.readouterr().out
    assert rec["extra"] == {quiet: "asked again"} and sorted(rec["finished"]) == sorted([a.b, quiet])
    assert f"; {quiet} was not due: asked again" in out and "2 due, 2 opened, 0 not reached" in out
    assert fresh not in out, "a unit that nobody may open gives no line in the big pass"


def test_a_unit_that_is_due_stays_with_the_small_pass(after_t0):
    a = after_t0
    a.seed(a.s[0], 400), a.seed(a.b, 5)
    assert a.go("big", "14:00") == [] and a.book()["due"] == []
    assert a.go("small", "06:00", NEXT) == [a.s[0]]


@pytest.mark.parametrize("how", ["asked again", "release"])
def test_one_unit_is_not_opened_by_two_passes_on_one_day(after_t0, monkeypatch, how):
    """The small pass opened it today: once with its try in the state, once killed, so that only the book knows it."""
    a = after_t0
    if how == "release":
        monkeypatch.setattr(orchestrate, "_has_question", lambda unit: unit.source_id in a.s[:3])
        monkeypatch.setattr(orchestrate, "_release_check", lambda strat, unit, *x: a.asked.append(unit.source_id) or True)
    in_state, killed, free = a.s[:3]
    for s in (in_state, killed):
        a.seed(s, 400)
    a.seed(free, 40), a.seed(a.b, 5)
    assert a.go("small", "06:00") == [in_state, killed] and a.asked == [], "the small pass never asks for a release"
    a.seed(killed, 40)                                                   # its try of today is not in the state
    assert a.go("big", "14:00") == [free] and a.book()["extra"] == {free: how}
    assert a.go("big", "19:00") == [], "a second process of the same pass does not open it again"
    assert set(a.asked) <= {free}


@pytest.mark.parametrize("cost, first, both", [(10.0, 2, 3), (500.0, 1, 2)])
def test_the_limits_of_the_pass_hold_when_it_runs_in_two_processes(after_t0, monkeypatch, capsys, cost, first, both):
    """Turn 2 cuts the big pass after one or two asks. The process after it has only what is left: three asks, 1,200 s."""
    a = after_t0
    monkeypatch.setattr(a.store, "run_cost_estimate", lambda *x, **k: dict.fromkeys([*a.s, a.b], cost))
    for i, s in enumerate([*a.s, a.b]):
        a.seed(s, 90 - i)
        a.minutes[s] = 40 // first
    one = a.go("big", "17:25")
    assert len(one) == first and "HELD FOR TURN 2" in capsys.readouterr().out
    two = a.go("big", "19:00")
    assert len(one + two) == len({*one, *two}) == both and list(a.book()["extra"].values()) == ["asked again"] * both


def test_a_dry_run_of_a_pass_keeps_no_release_note(after_t0, monkeypatch):
    a, kept = after_t0, []
    entry = next(e for e in registry.load()["sources"] if e["source_id"] == a.b)
    entry["release_calendar"] = {"publisher": "planted"}
    monkeypatch.setattr(orchestrate.release_calendar, "verdict",
                        lambda *x: {"due": True, "problem": None, "release": "R", "released": T0})
    monkeypatch.setattr(orchestrate, "_keep_release_note", lambda *x: kept.append(1))
    a.seed(a.b, 5)
    assert a.go("big", "14:00", dry=True) == [] and kept == []
    assert a.go("big", "15:00") == [a.b] and kept, "control: the real pass keeps it"


def test_a_try_of_today_holds_one_unit_and_not_the_others_of_its_source(after_t0, monkeypatch):
    """The book knows sources only. For a source with more units the state of each unit decides."""
    a = after_t0
    monkeypatch.setattr(orchestrate, "_has_question", lambda unit: unit.source_id in a.s[:2])
    monkeypatch.setattr(orchestrate, "_release_check", lambda strat, unit, *x: True)
    units = registry.all_units()
    monkeypatch.setattr(registry, "all_units", lambda *x, **k: list(units))
    monkeypatch.setattr(registry, "to_units", lambda entry: ["one", "two"])
    a.seed(a.s[0], 400), a.seed(a.s[1], 400)
    assert a.go("small", "06:00") == a.s[:2]
    a.seed(a.s[1], 40)                                                   # as if another unit of the source had its try today
    assert a.go("big", "14:00") == [a.s[1]]


def test_a_quiet_unit_waits_for_turn_2_like_every_big_unit(after_t0, capsys):
    a = after_t0
    a.seed(a.b, 400), a.seed(a.s[0], 40)
    a.minutes[a.b] = 60
    assert a.go("big", "17:30") == [a.b] and "HELD FOR TURN 2" in capsys.readouterr().out
    assert a.book()["held"] and "extra" not in a.book()
    assert a.go("big", "19:00") == [a.s[0]] and not a.book()["held"]


def test_a_quiet_unit_that_another_job_holds_is_not_owed(after_t0):
    a = after_t0
    a.seed(a.s[0], 40), a.seed(a.b, 400)
    a.store.claim_lease(f"{a.s[0]}/_all", "lane-1", ttl_s=99_999)
    assert a.go("big", "14:00") == [a.b]
    assert a.book()["due"] == a.book()["attempted"] == [a.b] and a.book()["extra"] == {}


def test_the_limit_of_the_asks_is_for_the_pass_and_not_for_the_process(after_t0):
    a = after_t0
    a.seed(a.b, 5)
    for i, s in enumerate(a.s):
        a.seed(s, 40 + i)
    assert sorted(a.go("big", "14:00")) == sorted(a.s[1:]) and a.go("big", "19:00") == []
    assert a.go("big", "14:00", NEXT) == [a.s[0]]


def test_a_forced_big_pass_takes_no_source_of_the_small_pass(after_t0):
    a = after_t0
    a.seed(a.s[0], 40), a.seed(a.b, 5)
    assert a.go("big", "14:00", force=True) == [a.b] == a.book()["due"]


def test_who_can_be_asked_in_the_big_pass():
    from updater import pass_plan as P
    from updater.strategies import base
    assert set(ask_again.WAIT_DAYS) == set(base.RELEASE_CHECK_DAYS), "one list of cadences for both rules"
    entries = registry.load()["sources"]
    by, units = {e["source_id"]: e for e in entries}, registry.all_units()
    got = P.quiet_guests(units, by, ask_again.WAIT_DAYS)
    small = set(P.ids_of(entries, "small"))
    assert got and got <= small and small - got, "daily and weekly sources are not in it"
    assert not got & (set(P.ids_of(entries, "big")) | {e["source_id"] for e in entries if "paused" in e})
