"""The publisher's own release calendar as a second reason for "due".

`cadence: monthly` counts 28 x 0.9 days from the last success. It does not know when the publisher releases, so a monthly
release can be read up to 25 days late. A registry entry can name a public calendar:

    release_calendar:
      publisher: bea
      releases:
        Personal Income and Outlays: monthly
        Services Supplied Through Affiliates: yearly

    after_switch: more releases in the same form, for data that is refreshed only on our own server. They count from the day on
    which the mark of the switch is on this computer (core/cutover.py). Before it they are not looked at: such a release would
    make the unit due, and every day again, for data that no pass reads yet.

THE RULE. A unit is due when the newest release time of the named releases, plus GRACE, is later than its last success. It
is asked only when the unit's own rule (Strategy.is_due) says no, so the cadence stays the second way.
A pass after the release that ends as no_change has not read it: BEA can be late. It is repeated once a day, for RETRY_DAYS,
like a pass that failed. (Else its success would move the regular pass up to 25 days away.) What this cannot see: a pass
that found other new rows, but not those of the release, ends as ok.
A fetcher that keeps a cycle over several passes must ask again what it read before the release: the orchestrator puts the
time into unit.config["release_ready_utc"], and bea.py gives it to RotationCycle.forget_if_started_before.
GRACE also covers a pass that read the publisher shortly before the release and ended after it: the state holds the END of
a pass. A pass that takes longer than GRACE is not covered.
After RETRY_DAYS the cadence decides.

A CALENDAR THAT CANNOT BE USED IS NEVER "NOTHING NEW". Not readable, another form, a release that it does not name, no date
to come for a release with a monthly or quarterly rhythm, no release in the recent past: the cadence decides (and the named
releases that have no problem; one name that BEA changed does not switch off the others), and the
problem goes to state.db (release_calendar_check). The health report and the daily mail print it (calendar_lines), and also a
release that is not read after LATE_DAYS, and a calendar at which nobody has looked for SILENT_DAYS.

A PUBLISHER WITH ONE FIXED TIME ON EVERY BUSINESS DAY has no calendar to read. Its entry names the time:

    business_calendar: us_federal_reserve
    release_calendar:
      daily_at: "09:00"
      timezone: America/New_York

The release is then that time on the newest day that the business_calendar does not close, and DAILY_GRACE replaces GRACE.
Such a unit is also due DAILY_AGAIN after a success, because a publisher can be late on a day, and a pass that failed is
repeated after DAILY_RETRY. Nothing is asked from the network and nothing is kept for the mail: there is no calendar that
can break, and the daily data clock of the health report says it when the values stay behind.

The standard library only: the mail reads the lines also when the install of the packages failed."""
from __future__ import annotations

import json
import re
import time
import urllib.request
from datetime import datetime, time as clock, timedelta, timezone
from zoneinfo import ZoneInfo

from core import cutover

from . import calendars

GRACE = timedelta(hours=2)
DAILY_GRACE = timedelta(minutes=15)
DAILY_AGAIN = timedelta(hours=12)
DAILY_RETRY = timedelta(hours=6)
DAILY_ZONES = ("America/New_York",)
RETRY_DAYS = 7
LATE_DAYS = 2
SILENT_DAYS = 4
# rhythm -> (the newest release may be this many days old, a date to come is expected). BEA's monthly releases were 70 days
# apart in the autumn of 2025.
RHYTHMS = {"monthly": (80, True), "quarterly": (200, True), "yearly": (800, False)}
MAX_BYTES = 5_000_000
READ_LIMIT_S = 60
UA = "Mozilla/5.0 (compatible; library-check/1.0)"


class CalendarProblem(Exception):
    """The calendar cannot be used; the text is for the mail."""


def _instant(s) -> datetime:
    d = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        raise ValueError("a time without a zone")
    return d.astimezone(timezone.utc)


def _get(url) -> bytes:
    end = time.monotonic() + READ_LIMIT_S
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=20) as r:
        out = b""
        while True:
            part = r.read1(65536)            # what is there now: read() would wait for all of it, past the limit
            if not part:
                return out
            out += part
            if len(out) > MAX_BYTES:
                raise CalendarProblem("the file is too large")
            if time.monotonic() > end:
                raise CalendarProblem("the answer took too long")


def _bea(raw: bytes) -> dict:
    """{release: [times]} of https://apps.bea.gov/API/signup/release_dates.json: {name: {"release_dates": [ISO time]}, ...,
    "file_last_updated": text}."""
    out = {}
    for name, v in json.loads(raw).items():
        if isinstance(v, dict) and isinstance(v.get("release_dates"), list):
            out[name] = sorted(_instant(x) for x in v["release_dates"])
    if not out:
        raise ValueError("no release in it")
    return out


# publisher -> (public address, reader). No key, one request for each run of the updater.
PUBLISHERS = {"bea": ("https://apps.bea.gov/API/signup/release_dates.json", _bea)}
_read: dict = {}                     # publisher -> the calendar, or the CalendarProblem, of this process


def calendar_of(publisher) -> dict:
    if publisher not in _read:
        url, reader = PUBLISHERS[publisher]
        try:
            _read[publisher] = reader(_get(url))
        except CalendarProblem as e:
            _read[publisher] = e
        except Exception as e:  # noqa: BLE001 - no fault of a calendar may stop a run; it is said in the mail
            _read[publisher] = CalendarProblem(f"it could not be read ({type(e).__name__})")
    got = _read[publisher]
    if isinstance(got, CalendarProblem):
        raise got
    return got


def problems(block) -> list:
    """What is wrong with a registry entry's release_calendar (for registry.validate)."""
    if isinstance(block, dict) and "daily_at" in block:
        out = [] if set(block) == {"daily_at", "timezone"} else ["release_calendar must have exactly daily_at and timezone"]
        if not isinstance(block["daily_at"], str) or not re.fullmatch(r"([01][0-9]|2[0-3]):[0-5][0-9]", block["daily_at"]):
            out.append('release_calendar.daily_at must be a text "HH:MM"')
        if block.get("timezone") not in DAILY_ZONES:
            out.append(f"release_calendar.timezone must be one of {list(DAILY_ZONES)}")
        return out
    if not isinstance(block, dict) or set(block) - {"after_switch"} != {"publisher", "releases"}:
        return ["release_calendar must have exactly publisher and releases, and it can have after_switch"]
    out = []
    if not isinstance(block["publisher"], str) or block["publisher"] not in PUBLISHERS:
        out.append(f"release_calendar.publisher must be one of {sorted(PUBLISHERS)}")
    for part in ("releases", "after_switch"):
        rel = block.get(part, {"none": "yearly"})
        if not isinstance(rel, dict) or not rel or any(not isinstance(v, str) or v not in RHYTHMS for v in rel.values()):
            out.append(f"release_calendar.{part} must be {{name: one of {sorted(RHYTHMS)}}}")
    return out


def releases_of(block) -> dict:
    """{name: rhythm} that counts on this computer today."""
    return {**block["releases"], **(block.get("after_switch") or {})} if cutover.mark_is_here() else block["releases"]


def newest_release(block, now) -> tuple:
    """(name, time, problem) of the newest release that is out (GRACE included), over the names that have no problem; name
    and time are None when no name is left. problem: the problems of the others, or None."""
    cal = calendar_of(block["publisher"])
    past, bad = [], []
    for name, rhythm in releases_of(block).items():
        max_age, needs_next = RHYTHMS[rhythm]
        # "A | B": one release that the publisher gives another name; the dates of both names are its dates
        times = sorted(t for n in name.split(" | ") for t in cal.get(n) or [])
        out = [t for t in times or [] if t + GRACE <= now]
        if not times:
            bad.append(f'it has no dates for "{name}"')
        elif not out or now - out[-1] > timedelta(days=max_age):
            bad.append(f'it has no release of "{name}" in the last {max_age} days')
        else:
            past.append((out[-1], name))             # its newest release is out: that counts, whatever comes next
            if needs_next and len(out) == len(times):
                bad.append(f'it has no date to come for "{name}"; the last one is {times[-1]:%Y-%m-%d}')
    at, name = max(past) if past else (None, None)
    return name, at, "; ".join(bad) or None


def newest_daily(block, business_calendar, now) -> datetime:
    """The newest publishing time that is out (DAILY_GRACE included)."""
    zone, closed = ZoneInfo(block["timezone"]), calendars.closed_test(business_calendar)
    day = now.astimezone(zone).date()
    for back in range(15):
        d = day - timedelta(days=back)
        at = datetime.combine(d, clock.fromisoformat(block["daily_at"]), zone).astimezone(timezone.utc)
        if not closed(d) and at + DAILY_GRACE <= now:
            return at
    raise ValueError("no publishing day in two weeks")


def _daily_verdict(entry, us, now) -> dict:
    at = newest_daily(entry["release_calendar"], entry.get("business_calendar"), now)
    ready, ok = at + DAILY_GRACE, _instant((us or {}).get("last_success_utc"))
    due = ok < ready or now - ok >= DAILY_AGAIN
    tried = (us or {}).get("last_attempt_utc")
    if due and tried and _instant(tried) > max(ok, ready):       # a pass ran after the release and did not succeed
        due = now - _instant(tried) >= DAILY_RETRY
    return {"due": due, "problem": None, "release": "daily values", "released": at}


def is_daily(entry) -> bool:
    return "daily_at" in ((entry or {}).get("release_calendar") or {})


def _read_by_an_ok_pass(db, source_id, ready) -> bool:
    """Did a pass that ended after `ready` end as ok? A later no_change (a pass by hand) then says nothing about the release;
    unit_state holds only the status of the last pass."""
    return db.execute("SELECT 1 FROM runs WHERE source_id=? AND status='ok' AND ts_utc>=? LIMIT 1",
                      (source_id, ready.isoformat())).fetchone() is not None


def verdict(entry, us, now, db=None) -> "dict | None":
    """None: the entry names no calendar. Else {"due", "problem", "release", "released"}. db: the state, for the passes before
    the last one."""
    block = (entry or {}).get("release_calendar")
    if block is None:
        return None
    if is_daily(entry):
        return _daily_verdict(entry, us, now)
    out = {"due": False, "problem": None, "release": None, "released": None}
    try:
        name, at, problem = newest_release(block, now)
    except CalendarProblem as e:
        return {**out, "problem": str(e)}
    out.update(release=name, released=at, problem=problem)
    if at is None:
        return out
    ready = at + GRACE
    if _instant((us or {}).get("last_success_utc") or "1970-01-01T00:00:00+00:00") >= ready and (
            us.get("status") != "no_change" or (db is not None and _read_by_an_ok_pass(db, entry["source_id"], ready))):
        return out
    tried = (us or {}).get("last_attempt_utc")
    tried = _instant(tried) if tried else None
    if tried is not None and tried >= ready:         # a pass ran after the release and did not read it
        out["due"] = now - tried >= timedelta(days=0.9) and now <= ready + timedelta(days=RETRY_DAYS)
    else:
        out["due"] = True
    return out


def note(db, source_id, v, now) -> None:
    """Keep the verdict for the report and the mail. `since`: the first check of an unbroken row of problems."""
    old = db.execute("SELECT problem, since FROM release_calendar_check WHERE source_id=?", (source_id,)).fetchone()
    stamp = now.isoformat(timespec="seconds")
    since = None
    if v["problem"]:
        since = old[1] if old and old[0] and old[1] else stamp
    db.execute("INSERT OR REPLACE INTO release_calendar_check(source_id,checked_utc,problem,since,release,released_utc) "
               "VALUES(?,?,?,?,?,?)", (source_id, stamp, v["problem"], since, v["release"],
                                       v["released"].isoformat() if v["released"] else None))
    db.commit()


def calendar_lines(db, now) -> list:
    """The lines of the health report and of the daily mail; [] when all is well. A state file without the table RAISES."""
    out = []
    for sid, checked, problem, since, name, released in db.execute(
            "SELECT source_id, checked_utc, problem, since, release, released_utc FROM release_calendar_check "
            "ORDER BY source_id").fetchall():
        if problem:
            what = ("The other releases that we name still count" if released else "Only the regular rhythm decides now")
            part = " in full" if released else ""
            out.append(f"  {sid}: the publisher's release calendar cannot be used{part} since {str(since)[:10]}: {problem}. "
                       f"{what}, so a new release can be read weeks late")
        if now - _instant(checked) > timedelta(days=SILENT_DAYS):
            out.append(f"  {sid}: nobody has looked at the publisher's release calendar since {str(checked)[:10]}")
        if released and now - _instant(released) > timedelta(days=LATE_DAYS):
            row = db.execute("SELECT min(coalesce(last_success_utc, '')), max(coalesce(status, '') = 'no_change') "
                             "FROM unit_state WHERE source_id=?", (sid,)).fetchone()
            if not (row and row[0]) or _instant(row[0]) < _instant(released) + GRACE:
                out.append(f'  {sid}: the release "{name}" of {str(released)[:10]} is NOT READ YET')
            elif row[1] and not _read_by_an_ok_pass(db, sid, _instant(released) + GRACE):
                out.append(f'  {sid}: we looked after the release "{name}" of {str(released)[:10]}, and nothing new was there')
    return out
