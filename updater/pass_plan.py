"""The update passes of the self-hosted computer after T0 (T0 plan section (h), item B39): who is in which pass, what is
due in it, in which order, and what the passes did.

One set of pure functions, used by the lister (tools/_list_local_sources.py), the orchestrator, the heartbeat
(tools/guard_heartbeat.py), the replay (tools/measure_ci_lag.py) and the T0 check (tools/selfhost/t0_ready.py). Nothing
here runs before T0 or in the cloud: every caller asks for a pass by name. Hours and limits: configs/desktop_passes.json.

  small   every source that has no other way, daily sources first       once a day, 06:00 to 14:00 Chicago
  second  turn 2: the daily sources again                               from 18:00
  big     the registry entries with desktop_pass: big                   after the small pass, to 23:30

Standard library only, and no import of the updater: the lister and the heartbeat must start fast.
"""
from __future__ import annotations

import datetime as dt
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SETTINGS = os.path.join(ROOT, "configs", "desktop_passes.json")
UNITS_FILE = os.path.join(ROOT, "logs", "desktop_pass_units.json")
PASSES = ("small", "second", "big")
CLASSES = frozenset({"small", "big"})          # the values of the registry key desktop_pass
KEEP_DAYS = 14
UTC = dt.timezone.utc


# ---- settings and the clock -------------------------------------------------------------------------------------------

def load_settings(path: str = SETTINGS) -> dict:
    with open(path, encoding="ascii") as fh:
        s = json.load(fh)
    zone(s)
    for part, key in (("small", "start"), ("small", "end"), ("second", "start"), ("second", "publish_later_since"),
                      ("big", "start"), ("big", "end"), ("backup", "starts"), ("backup", "first_start"),
                      ("backup", "last_start"), ("backup", "end_by")):
        dt.datetime.strptime(s[part][key], "%H:%M")
    for hhmm in (s["small"].get("not_before") or {}).values():
        dt.datetime.strptime(hhmm, "%H:%M")
    why = backup_window_fault(s["backup"])
    if why:
        raise ValueError(f"configs/desktop_passes.json: {why}")
    # ONE BAD ENTRY IS NOT REFUSED HERE: it must not stop the updates of all other sources. Its source stays out of every
    # pass by the registry (class_of), exception_verdict makes it red in the daily mail with the fault, t0_ready
    # (post-t0-schedule) refuses it, and CI refuses it in the real file (tests/test_exception_latest_day.py).
    if not isinstance(s.get("exceptions") or {}, dict):
        raise ValueError("configs/desktop_passes.json: exceptions is not an object")
    return s


def backup_window_fault(b: dict) -> str:
    """Why the measured time of the backup does not fit its hours, or "". The same rule as Get-PassSettings
    (tools/desktop_pass_plan.ps1): the big pass ends 15 min or more before last_start, and a backup that starts at
    last_start is ready by end_by. Not measured (null): nothing to compare."""
    t = b.get("minutes")
    if t is None:
        return ""
    if type(t) is not int or not 1 <= t <= 480:                # type(): True is an int for isinstance
        return f"backup.minutes = {t!r} must be null or a whole number from 1 to 480"

    def after_midnight(key):
        h, m = map(int, b[key].split(":"))
        return h * 60 + m - (1440 if h >= 12 else 0)           # an hour of the evening
    if after_midnight("starts") - t - b["margin_minutes"] + 15 > after_midnight("last_start"):
        return (f"backup.minutes = {t}: the big pass would end less than 15 min before backup.last_start "
                f"({b['last_start']}), so no backup would start")
    if after_midnight("last_start") + t > after_midnight("end_by"):
        return (f"backup.minutes = {t}: a backup that starts at backup.last_start ({b['last_start']}) would end after "
                f"backup.end_by ({b['end_by']})")
    return ""


def zone(settings: dict):
    from zoneinfo import ZoneInfo                              # noqa: PLC0415
    return ZoneInfo(settings["timezone"])


def day_of(now: dt.datetime, settings: dict) -> str:
    """The local date of an instant, "YYYY-MM-DD"."""
    return now.astimezone(zone(settings)).date().isoformat()


def clock(day: str, hhmm: str, settings: dict) -> dt.datetime:
    """The UTC instant of HH:MM on a local date. An hour that comes twice is the first of the two (fold=0)."""
    h, m = map(int, hhmm.split(":"))
    d = dt.date.fromisoformat(day)
    return dt.datetime(d.year, d.month, d.day, h, m, tzinfo=zone(settings)).astimezone(UTC)


def add_days(day: str, n: int) -> str:
    return (dt.date.fromisoformat(day) + dt.timedelta(days=n)).isoformat()


def parse_utc(v):
    """An ISO time as an aware UTC datetime, or None."""
    try:
        d = dt.datetime.fromisoformat(str(v).strip().replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return (d if d.tzinfo else d.replace(tzinfo=UTC)).astimezone(UTC)


# ---- who is in which pass --------------------------------------------------------------------------------------------

def class_of(entry: dict) -> "str | None":
    """"small", "big" or None (no pass takes it) for one registry entry.

    small is the DEFAULT for every source that is live or that this computer updates already (run_location: local), so a
    new source is never without an updater. A source that is not live gets a pass only by the key desktop_pass, because
    most entries that are not live have no job today and need none. None: its own lane serves it (served_by: lane), or a
    scheduled pass leaves it out (desktop_lane: skip; a written exception in configs/desktop_passes.json), or it is
    paused on purpose: then its other keys stay for the day when the pause ends, and no pass takes it."""
    if "paused" in entry or entry.get("served_by") == "lane" or entry.get("desktop_lane") == "skip":
        return None
    if entry.get("desktop_pass") in CLASSES:
        return entry["desktop_pass"]
    if entry.get("live") is True or entry.get("run_location") == "local":
        return "small"
    return None


def is_daily(entry: dict) -> bool:
    return str(entry.get("cadence") or "").strip().lower() == "daily"


def ids_of(entries, name: str) -> list:
    """The source ids of a pass, sorted. "any" = every source that a manual -Only run may name; never a paused one."""
    if name == "any":
        return sorted({e["source_id"] for e in entries if class_of(e) or (e.get("run_location") == "local" and "paused" not in e)})
    if name not in PASSES:
        raise ValueError(f"no such pass: {name!r}")
    if name == "second":
        return sorted({e["source_id"] for e in entries if class_of(e) == "small" and is_daily(e)})
    return sorted({e["source_id"] for e in entries if class_of(e) == name})


def daily_ids(entries) -> list:
    return ids_of(entries, "second")


def quiet_guests(units, reg_by_id: dict, cadences) -> set:
    """The sources of the SMALL pass whose units the big pass may open for one reason only: updater/ask_again.py asks a quiet
    unit again, or the release check saw a release. They are never due in the big pass, so the lister does not name them.
    `cadences`: those that the two rules know. A source that is paused, skipped or served by a lane is in no pass, so not here."""
    return {u.source_id for u in units if u.cadence in cadences and class_of(reg_by_id.get(u.source_id) or {}) == "small"}


def tried_today(state: "dict | None", day: str, settings: dict) -> bool:
    """Did a pass open this unit since local midnight of `day`? The rule of due_by_day: one try a day."""
    st = state or {}
    return any(t is not None and t >= clock(day, "00:00", settings)
               for t in map(parse_utc, (st.get("last_success_utc"), st.get("last_attempt_utc"))))


# ---- due and order ---------------------------------------------------------------------------------------------------

def due_by_day(source_id: str, daily: bool, state: "dict | None", pass_name: str, day: str, settings: dict,
               regular) -> bool:
    """Is a unit due in this pass? `day` is the local date the pass started for; `regular()` is the cadence rule of today
    (Strategy.is_due with the data-clock re-check), asked only for a unit that is not daily.

    small, big: one try a day. A unit that was tried since local midnight of `day` is not due again, so a new process
      after a stopped unit does not repeat the others. Else a daily source is due, whatever the hours since its last
      success (a late end must not cost the next day), and any other source by its cadence.
    second: a daily source without a success since that midnight, and a source of the list publish_later that was not
      tried since publish_later_since of that day (its success of the morning was too early)."""
    st = state or {}
    ok, tried = parse_utc(st.get("last_success_utc")), parse_utc(st.get("last_attempt_utc"))
    last = max((t for t in (ok, tried) if t), default=None)
    midnight = clock(day, "00:00", settings)
    if pass_name == "second":
        if not daily:
            return False
        if source_id in settings["second"]["publish_later"]:
            return last is None or last < clock(day, settings["second"]["publish_later_since"], settings)
        if ok is not None and ok >= midnight:
            return False
        # tried in this turn already: a new process after a stopped unit does not repeat it
        return last is None or last < clock(day, settings["second"]["start"], settings)
    if last is not None and last >= midnight:
        return False
    return True if daily else bool(regular())


def order_for_pass(units, missed=()) -> list:
    """The order inside a desktop pass: daily sources, then the sources that the last pass did not reach, then the rest.
    `units` comes in the order of today (orchestrate.order_units), which stays inside each of the three groups."""
    missed = set(missed)

    def group(u):
        if str(u.cadence or "").strip().lower() == "daily":
            return 0
        return 1 if u.source_id in missed else 2
    return sorted(units, key=group)


def waits(pass_name: str, day: str, settings: dict) -> dict:
    """{source: the UTC instant before which this pass does not open it} (small.not_before). Only the small pass has them."""
    if pass_name != "small":
        return {}
    return {s: clock(day, hhmm, settings) for s, hhmm in (settings["small"].get("not_before") or {}).items()}


def in_turn(units, waiting: dict, now):
    """The units in their order. A unit of a source in `waiting` (waits) comes when its hour is there: before the next unit, or
    after the last one. When its hour is not there at the end, it does not come: it stays due and not attempted, and turn 2
    opens it. `now()` = the time of the pass, asked only while a source waits."""
    held = []
    for u in units:
        for w in [w for w in held if now() >= waiting[w.source_id]]:
            held.remove(w)
            yield w
        if u.source_id in waiting and now() < waiting[u.source_id]:
            print(f"[orchestrator] WAITS {u.key}: its values of the day come later; this pass opens it from "
                  f"{waiting[u.source_id]:%H:%M}Z", flush=True)
            held.append(u)
        else:
            yield u
    for w in held:
        if now() >= waiting[w.source_id]:
            yield w
        else:
            print(f"[orchestrator] LEFT FOR TURN 2 {w.key}: the pass is over before {waiting[w.source_id]:%H:%M}Z", flush=True)


def opens_until(pass_name: str, started: dt.datetime, day: str, settings: dict) -> "dt.datetime | None":
    """From this instant a big pass opens no new unit, so that turn 2 gets the lock when the open unit ends. None: no such
    limit (another pass, or a big pass that goes on after turn 2)."""
    if pass_name != "big":
        return None
    at = clock(day, settings["second"]["start"], settings)
    return at if started < at else None


def step_limit_min(worst_s: "float | None", measured_here: bool, settings: dict) -> float:
    """Minutes that a unit may take without a step before the watchdog stops it: no_step_minutes, or times_worst_run x its
    worst recorded run if that is longer (StateStore.worst_finished_run: a killed run is not a run time). A worst run of about
    45 min that this computer did not measure is the stop of the cloud and not a run time (D2), and a source without a record
    has no time at all: at least unmeasured_minutes."""
    s = settings["stop_unit"]
    limit = max(float(s["no_step_minutes"]), float(s["times_worst_run"]) * (worst_s or 0.0) / 60.0)
    if not measured_here and (worst_s is None or worst_s / 60.0 >= float(s["cloud_cut_minutes"])):
        limit = max(limit, float(s["unmeasured_minutes"]))
    return limit


# ---- what the passes did: logs/desktop_pass_units.json ---------------------------------------------------------------
# {"since": day, "daily": [ids], "days": {day: {pass: {"due", "attempted", "ended", "finished", "refused": [ids],
#  "complete": bool, "held": bool, "written": UTC time of the last write, "extra": {id: "asked again" or "release"}}}}}. Written by the updater only (it holds the writer lock), read by the launcher, the
# order of the next day and the heartbeat. attempted = the unit was opened; ended = the orchestrator got a result, good or
# bad; finished = ok or no_change; refused = the start gate said that the time left is too short.

def read_units(path: "str | None" = None) -> dict:
    """The file; an empty one when it is not there. A damaged file is an empty one too, with "damaged": true."""
    try:
        with open(path or UNITS_FILE, encoding="utf-8") as fh:
            d = json.load(fh)
        if isinstance(d, dict) and isinstance(d.get("days"), dict):
            return d
    except FileNotFoundError:
        return {"since": None, "daily": [], "days": {}}
    except (OSError, ValueError):
        pass
    return {"since": None, "daily": [], "days": {}, "damaged": True}


class PassBook:
    """The updater's side of that file, for one pass. A write that fails is said and never ends the pass."""

    LISTS = ("due", "attempted", "ended", "finished", "refused")

    def __init__(self, pass_name: str, day: str, daily, path: "str | None" = None):
        self.path = path or UNITS_FILE
        self.all = read_units(self.path)
        self.all.pop("damaged", None)
        self.all["since"] = self.all.get("since") or day
        self.all["daily"] = sorted(daily)
        days = self.all["days"]
        for old in sorted(days)[:-KEEP_DAYS]:
            del days[old]
        # a second process of the same pass adds to the first one's lists
        self.day, self.rec = day, days.setdefault(day, {}).setdefault(pass_name, {})
        for k in self.LISTS:
            self.rec[k] = list(self.rec.get(k) or [])
        self.rec["complete"] = self.rec["held"] = False
        self._seen = 0

    def _add(self, key: str, source_id: str) -> None:
        if source_id not in self.rec[key]:
            self.rec[key].append(source_id)

    def due(self, ids) -> None:
        for s in ids:
            self._add("due", s)
        self.save()

    def opened(self, source_id: str, why: "str | None" = None) -> None:
        """why: the reason of a unit that was not due (QUIET UNITS of the big pass)."""
        if why and source_id not in self.rec["due"]:
            self.rec.setdefault("extra", {})[source_id] = why
        self._add("due", source_id)
        self._add("attempted", source_id)
        self.save()

    def opened_today(self, source_id: str) -> bool:
        """Did any pass of this day open the source, this one too?"""
        return any(source_id in (p.get("attempted") or []) for p in self.all["days"][self.day].values())

    def refused(self, source_id: str) -> None:
        self._add("refused", source_id)
        self.save()

    def results(self, results) -> list:
        """Take over what run_once has added to its list [(unit key, status)] since the last call, and return that part."""
        new = results[self._seen:]
        self._seen = len(results)
        for key, status in new:
            sid = str(key).split("/", 1)[0]
            if status == "locked":                             # nobody asked the publisher
                if sid in self.rec["attempted"]:
                    self.rec["attempted"].remove(sid)
                if self.rec.get("extra", {}).pop(sid, None):   # it was never due: the pass does not owe it
                    self.rec["due"].remove(sid)
                continue
            self._add("ended", sid)
            if status in ("ok", "no_change"):
                self._add("finished", sid)
        if new:
            self.save()
        return new

    def close(self, held: bool = False) -> None:
        self.rec["complete"], self.rec["held"] = True, bool(held)
        self.save()

    def save(self) -> None:
        # the launcher believes complete and held only when they were written after it started this process
        self.rec["written"] = dt.datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        tmp = f"{self.path}.{os.getpid()}.tmp"
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(tmp, "w", encoding="ascii") as fh:
                json.dump(self.all, fh)
            os.replace(tmp, self.path)
        except OSError as e:
            print(f"[desktop pass] WARNING: could not write {self.path} ({type(e).__name__})", flush=True)


def missed_last_time(units: dict, pass_name: str, day: str) -> list:
    """The sources that were due in the last pass of this name before `day` and that it did not open."""
    before = sorted(d for d, p in (units.get("days") or {}).items() if d < day and pass_name in p)
    if not before:
        return []
    p = units["days"][before[-1]][pass_name]
    return sorted(set(p.get("due") or []) - set(p.get("attempted") or []))


def _days_over(units: dict, now: dt.datetime, settings: dict, n: int, end: str) -> list:
    """The last n local days whose pass time is over at `now`, the newest first. [] while the file is younger than that."""
    today = day_of(now, settings)
    last = today if now >= clock(today, end, settings) else add_days(today, -1)
    days = [add_days(last, -i) for i in range(n)]
    since = units.get("since")
    return days if since and since <= days[-1] else []


def starved(units: dict, now: dt.datetime, settings: dict, daily=None) -> dict:
    """{daily source: "not tried" or "no finished run"} for each daily source without a run that ended by itself on the last
    starved_days days (C4, D5). A day counts once its big pass is over: until then turn 2 may still take the source.

    A source that is started and killed each day is tried, and still nobody updates it, so it is here too. A run that
    ended with an error of the publisher is not: the health gate judges that one."""
    days = _days_over(units, now, settings, int(settings["starved_days"]), settings["big"]["end"])
    out = {}
    for s in sorted(units.get("daily") or [] if daily is None else daily):
        if not days:
            break
        recs = [p for d in days for p in (units["days"].get(d) or {}).values()]
        if any(s in (p.get("ended") or []) for p in recs):
            continue
        out[s] = "no finished run" if any(s in (p.get("attempted") or []) for p in recs) else "not tried"
    return out


def big_late(units: dict, now: dt.datetime, settings: dict) -> dict:
    """{"unfinished": [ids], "refused": [ids]}: big sources that were due on each of the last N nights and did not finish on
    any (C13), and those of them that the start gate refused each night (D5): they will never fit without a change."""
    days = _days_over(units, now, settings, int(settings["big"]["report_unfinished_after_nights"]), settings["big"]["end"])
    recs = [(units["days"].get(d) or {}).get("big") or {} for d in days]
    if not recs:
        return {"unfinished": [], "refused": []}
    late = set.intersection(*(set(r.get("due") or []) for r in recs)) - {s for r in recs for s in r.get("finished") or []}
    refused = {s for s in late if all(s in (r.get("refused") or []) and s not in (r.get("attempted") or []) for r in recs)}
    return {"unfinished": sorted(late), "refused": sorted(refused)}


def never_finish(units: dict, now: dt.datetime, settings: dict) -> list:
    """The sources, daily or not, whose last stopped_runs runs were all opened and cut before they ended: by the watchdog, by
    the hard end of the pass or by a crash. Such a source is tried again and again and never gets through.

    A run that ended by itself, good or bad, breaks the row. A run that the pass did not open does not count. The unit that
    was opened last in a pass of today is left out until that pass is complete: it may be open now."""
    n, today, runs = int(settings["stopped_runs"]), day_of(now, settings), {}
    for day in sorted(units.get("days") or {}):
        for name in PASSES:
            p = units["days"][day].get(name) or {}
            tried = p.get("attempted") or []
            for s in tried:
                if s in (p.get("ended") or []):
                    runs.setdefault(s, []).append(True)
                elif day != today or p.get("complete") or s != tried[-1]:
                    runs.setdefault(s, []).append(False)
    return sorted(s for s, r in runs.items() if len(r) >= n and not any(r[-n:]))


def measured_here(units: dict) -> set:
    """The sources with a finished run in this file, i.e. on this computer."""
    return {s for d in (units.get("days") or {}).values() for p in d.values() for s in p.get("finished") or []}


EXCEPTION_MAX_DAYS = 90


def exception_fault(x) -> str:
    """What a written exception lacks, or "": a reason, who, the date of the decision, and its latest day as a number of
    days after the switch. Without a latest day an exception could stand for ever."""
    if not isinstance(x, dict):
        return "is not an object"
    bad = [k for k in ("reason", "who") if not isinstance(x.get(k), str) or not x[k].strip()]
    if _date(x.get("date")) is None:
        bad.append("date")
    for key in ("latest_days_after_switch", "good_run_days_after_switch", "days_after_new_release"):
        n = x.get(key)
        if n is None and key != "latest_days_after_switch":
            continue
        if type(n) is not int or not 1 <= n <= EXCEPTION_MAX_DAYS:             # type(): True is an int for isinstance
            bad.append(f"{key} (a whole number from 1 to {EXCEPTION_MAX_DAYS})")
    if "waits_for_release" in x and (x["waits_for_release"] is not True or x.get("good_run_days_after_switch") is None
                                     or x.get("days_after_new_release") is None):
        bad.append("waits_for_release (true, with good_run_days_after_switch and days_after_new_release)")
    return "has no good " + ", ".join(bad) if bad else ""


def _date(v):
    try:
        return dt.date.fromisoformat(v)
    except (TypeError, ValueError):
        return None


def exceptions(settings: dict) -> dict:
    """{source: text} of the written exceptions "no scheduler after T0"; "" for one that exception_fault refuses."""
    return {sid: "" if exception_fault(x) else f"{x['reason'].strip()} ({x['who'].strip()}, {x['date']})"
            for sid, x in (settings.get("exceptions") or {}).items()}


def _waiting(x: dict, last_success, ok_runs, released, held, first_limits: list) -> list:
    """The limits [(day, text)] of an exception that waits for a NEW release (waits_for_release). The steps:
      no good run since the decision      its first limits (latest day, good run)
      a good run, no merge                no latest day while the release watch answers: a publisher can bring no release for a
                                          year, and nobody here can do anything. An answer older than days_after_new_release is
                                          no answer: a release could have been missed for that long
      the first merge since the decision  the skip is removed good_run_days_after_switch later
    A no_change run is a good run and never a merge, so it starts no clock. first_limits[0] is the latest day."""
    since = _date(x["date"])

    def day(v):
        t = parse_utc(v)
        return t.date() if t and t.date() >= since else None
    merged = min(filter(None, map(day, ok_runs or [])), default=None)
    if merged:
        due = merged + dt.timedelta(days=x["good_run_days_after_switch"])
        return [(due, f"the first merge was good on {merged}: a reviewed commit removes the skip by {due}")]
    if not day(last_success):
        return first_limits
    if released is not None:
        return []                                                     # its own limit is added by the caller
    seen = _date(held)
    if ok_runs is None or seen is None:
        what = "the runs in the state could not be read" if ok_runs is None else "the release watch gave no answer for it"
        return [(first_limits[0][0], f"NOT KNOWN if it only waits for a release: {what}; {first_limits[0][1]}")]
    due = seen + dt.timedelta(days=x["days_after_new_release"])
    return [(due, f"it waits for the next release of the publisher, so it has no latest day. The release watch saw none; its last "
                  f"answer is of {seen}, and the next one is needed by {due}")]


def exception_verdict(settings: dict, sid: str, now: dt.datetime, cut_over: bool, last_success=None, released=None,
                      ok_runs=None, held=None) -> tuple:
    """(is it red, text) of one source that no pass takes, for the daily mail. Before T0 never red.

    After T0 the days are counted from settings["switch_date"]. No date there, or one that cannot be right, is RED: a
    limit that nobody can compute is no limit. On the latest day it is not yet red; from the next local day on it is.
    `last_success`: the newest good run in the state. `released`: the UTC day (YYYY-MM-DD) since when the release watch has
    seen a release that the store does not hold, or None when it saw none or did not look; only then the text speaks of a
    new release. For waits_for_release only: `ok_runs` = the times of its runs that ended as ok (not no_change), None when they
    could not be read; `held` = the day of the last answer of the watch that the store holds the newest release."""
    written = settings.get("exceptions") or {}
    if sid not in written:
        return cut_over, "no written exception in configs/desktop_passes.json, so no latest day is decided"
    x = written[sid]
    fault = exception_fault(x)
    if fault:
        return cut_over, f"latest day NOT KNOWN: its exception in configs/desktop_passes.json {fault}"
    days, why = x["latest_days_after_switch"], "; reason: " + " ".join(x["reason"].split())
    if not cut_over:
        return False, f"latest day: {days} days after the switch (not made yet)" + why
    today, start = dt.date.fromisoformat(day_of(now, settings)), _date(settings.get("switch_date"))
    if start is None or start > today:
        fault = "is missing or is not a date" if start is None else f"({start}) is later than today"
        return True, (f"latest day NOT KNOWN: switch_date in configs/desktop_passes.json {fault}; the limit is {days} days "
                      f"after it" + why)

    def after(n):
        return start + dt.timedelta(days=n)
    limits = [(after(days), f"latest day {after(days)} ({days} days after the switch)")]
    n, good = x.get("good_run_days_after_switch"), parse_utc(last_success)
    if n is not None and (good is None or good.date() < _date(x["date"])):
        limits.append((after(n), f"a good run is needed by {after(n)}, none is recorded since {x['date']}"))
    if x.get("waits_for_release"):
        limits = _waiting(x, last_success, ok_runs, released, held, limits)
    n = x.get("days_after_new_release")
    if n is not None and released is not None:
        since = _date(released)
        due = since + dt.timedelta(days=n) if since else None          # a day that cannot be read is no reason to wait
        limits.append((due, f"new release seen by the release watch since {released}: it is needed by {due or 'now'}"))
    late = [t for due, t in limits if due is None or today > due]
    return bool(late), "; ".join([f"TOO LATE: {t}" for t in late] + [t for _d, t in limits if t not in late]) + why
