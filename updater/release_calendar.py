"""The publisher's own release calendar as a second reason for "due".

`cadence: monthly` counts 28 x 0.9 days from the last success. It does not know when the publisher releases, so a monthly
release can be read up to 25 days late. A registry entry can name a public calendar:

    release_calendar:
      publisher: bea
      releases:
        Personal Income and Outlays: monthly
        Services Supplied Through Affiliates: yearly

THE RULE. A unit is due when the newest release time of the named releases, plus GRACE, is later than its last success. It
is asked only when the unit's own rule (Strategy.is_due) says no, so the cadence stays the second way. Nothing here can make
a unit LESS due.
GRACE also covers a pass that read the publisher shortly before the release and ended after it: the state holds the END of
a pass. A pass that takes longer than GRACE is not covered.
A pass that ran after the release and did not succeed is repeated once a day, for RETRY_DAYS; after that the cadence decides.

A CALENDAR THAT CANNOT BE USED IS NEVER "NOTHING NEW". Not readable, another form, a release that it does not name, no date
to come for a release with a monthly or quarterly rhythm, no release in the recent past: the cadence decides alone, and the
problem goes to state.db (release_calendar_check). The health report and the daily mail print it (calendar_lines), and also a
release that is not read after LATE_DAYS, and a calendar at which nobody has looked for SILENT_DAYS.

The standard library only: the mail reads the lines also when the install of the packages failed."""
from __future__ import annotations

import json
import time
import urllib.request
from datetime import datetime, timedelta, timezone

GRACE = timedelta(hours=2)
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
            part = r.read(65536)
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
    if not isinstance(block, dict) or set(block) != {"publisher", "releases"}:
        return ["release_calendar must have exactly publisher and releases"]
    out = []
    if not isinstance(block["publisher"], str) or block["publisher"] not in PUBLISHERS:
        out.append(f"release_calendar.publisher must be one of {sorted(PUBLISHERS)}")
    rel = block["releases"]
    if not isinstance(rel, dict) or not rel or any(not isinstance(v, str) or v not in RHYTHMS for v in rel.values()):
        out.append(f"release_calendar.releases must be {{name: one of {sorted(RHYTHMS)}}}")
    return out


def newest_release(block, now) -> tuple:
    """(name, time) of the newest release that is out (GRACE included)."""
    cal = calendar_of(block["publisher"])
    past = []
    for name, rhythm in block["releases"].items():
        max_age, needs_next = RHYTHMS[rhythm]
        times = cal.get(name)
        if not times:
            raise CalendarProblem(f'it has no dates for "{name}"')
        out = [t for t in times if t + GRACE <= now]
        if needs_next and len(out) == len(times):
            raise CalendarProblem(f'it has no date to come for "{name}"; the last one is {times[-1]:%Y-%m-%d}')
        if not out or now - out[-1] > timedelta(days=max_age):
            raise CalendarProblem(f'it has no release of "{name}" in the last {max_age} days')
        past.append((out[-1], name))
    at, name = max(past)
    return name, at


def verdict(entry, us, now) -> "dict | None":
    """None: the entry names no calendar. Else {"due", "problem", "release", "released"}."""
    block = (entry or {}).get("release_calendar")
    if block is None:
        return None
    out = {"due": False, "problem": None, "release": None, "released": None}
    try:
        name, at = newest_release(block, now)
    except CalendarProblem as e:
        return {**out, "problem": str(e)}
    out.update(release=name, released=at)
    ready = at + GRACE
    if _instant((us or {}).get("last_success_utc")) >= ready:
        return out
    tried = (us or {}).get("last_attempt_utc")
    tried = _instant(tried) if tried else None
    if tried is not None and tried >= ready:         # a pass ran after the release and did not succeed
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
            out.append(f"  {sid}: the publisher's release calendar cannot be used since {str(since)[:10]}: {problem}. Only "
                       f"the regular rhythm decides now, so a new release can be read weeks late")
        if now - _instant(checked) > timedelta(days=SILENT_DAYS):
            out.append(f"  {sid}: nobody has looked at the publisher's release calendar since {str(checked)[:10]}")
        if released and now - _instant(released) > timedelta(days=LATE_DAYS):
            row = db.execute("SELECT min(coalesce(last_success_utc, '')) FROM unit_state WHERE source_id=?", (sid,)).fetchone()
            if not (row and row[0]) or _instant(row[0]) < _instant(released) + GRACE:
                out.append(f'  {sid}: the release "{name}" of {str(released)[:10]} is NOT READ YET')
    return out
