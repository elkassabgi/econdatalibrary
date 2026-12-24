"""The public bls CSVs that are owed after T0. tools/bls_publish.py sync makes them, many from one read of a survey.

Making each changed CSV alone reads its survey again for each id: ln has 67,803 single series, and the CSV step of the
updater stops after 45 minutes. So after T0 there is ONE payer. The fetcher (strategies/fetchers/bls.py) writes the names of
the changed public ids on the owed mark (_owed_mark.py) and hands none to the orchestrator; sync takes a name off when its CSV
is in the store. Before T0 nothing here acts: the orchestrator makes the CSVs, as it always did.

The mark keeps the time since when each name waits. Health and the mail read the mark itself, not a report of sync, so a sync
that did not run, failed or was killed is seen too."""
from __future__ import annotations

import datetime as dt
import os

SOURCE = "bls"


def on() -> bool:
    from core import cutover                                              # noqa: PLC0415
    return cutover.is_cut_over()


def owed_now(store_dir: str) -> tuple:
    """(names, mark content) of the mark, read without writing. names: a set, or None = every public id, also when there is no
    mark. A hand-over counts as done only when the orchestrator has recorded the pass after its CSV step (OwedMark.debt)."""
    from .strategies.fetchers import _owed_mark as om                     # noqa: PLC0415
    mark = om.OwedMark(store_dir, SOURCE)
    m = mark.load()
    if m is None:
        return None, {}
    if not m:
        return set(), {}
    keys, rest = m.get("keys"), m.get("rest", [])
    if m["form"] == om.HANDED:
        row = mark._unit_row()
        if isinstance(row, tuple) and m["token"] in (row[2] or "") and not om._lost(row[2]):
            keys = []
    elif m["form"] == om.MERGING:
        keys = None
    return (None if keys is None or rest is None else {*keys, *rest}), m


def times(names, m: dict, now: str) -> dict:
    """{name: since when it waits}. A name without a time gets the time of the mark: it waits at least since then. When the mark
    says "every key" it holds only the oldest time, and each name gets that one."""
    known = {k: t for t, ks in (m.get("since") or {}).items() for k in ks}
    first = min(m["since"]) if m.get("since") and m.get("keys") is None else m.get("utc") or now
    return {k: known.get(k, first) for k in names}


def queued(con) -> dict:
    """{name: since} of the bls ids that a pass before T0 left in the two queues of state.db. The first sync after T0 moves
    them to the mark; until then they are owed too."""
    out = {}
    for table, col in (("csv_retry_queue", "enqueued_utc"), ("csv_desktop_owed", "noted_utc")):
        for sid, t in con.execute(f"SELECT series_id, {col} FROM {table} WHERE source_id=?", (SOURCE,)):
            if str(sid).startswith(SOURCE + ":"):
                k = str(sid)[len(SOURCE) + 1:]
                out[k] = min(x for x in (t, out.get(k)) if x) if t or out.get(k) else None
    return out


def report(store_dir: str, con, now: "dt.datetime | None" = None) -> "dict | None":
    """{"ids" (None = every public one), "since", "text"}, or None when nothing is owed or before T0. Fail closed: a mark that
    cannot be read is a report too."""
    if not on():
        return None
    now = now or dt.datetime.now(dt.timezone.utc)
    try:
        names, m = owed_now(store_dir)
        wait = queued(con)
    except Exception as e:                                                # noqa: BLE001 - said, never "nothing is owed"
        return {"ids": None, "since": None, "text": f"PUBLIC CSVS OWED: UNKNOWN, the list could not be read ({type(e).__name__}: "
                                                    f"{str(e)[:200]})"}
    if names is None:
        since = [min(m["since"])] if m.get("since") else [m["utc"]] if m.get("utc") else []
    else:
        names = names - set(m.get("unread") or {})                # no stored row: CATALOGUED WITHOUT DATA names these
        since = list(times(names, m, "").values())
    since = [s for s in (*since, *wait.values()) if s]
    n = None if names is None else len(names | set(wait))
    if n == 0:
        return None
    old = min(since) if since else None
    try:
        days = f"{max(0, (now - dt.datetime.fromisoformat(old.replace('Z', '+00:00'))).days)} days" if old else "age unknown"
    except (ValueError, TypeError):
        days = "age unknown"
    return {"ids": n, "since": old,
            "text": f"PUBLIC CSVS OWED: {'every public CSV' if n is None else f'{n:,}'}, the oldest at least since "
                    f"{(old or '?')[:10]} ({days}) - tools/bls_publish.py sync makes them after the small pass; if the number "
                    f"does not fall, read logs/bls_publish_*.log"}


RESULTS = {"3": "NEEDS A PERSON (code 3)", "124": "WAS KILLED at its hard limit (code 124)"}
LATE = {"": "too little time was left in the small pass, or it had to go on; a later small pass does it",
        "alive": "the pass was killed at its hard stop, and a process of it still lived or the writer lock was not free - "
                 "look for it, and read logs/bls_sync.overdue.word.err",
        "unasked": "tools/bls_publish.py gave no usable answer about the oldest owed CSV - read logs/bls_sync.overdue.word.err",
        "hung": "a question to tools/bls_publish.py had no answer in 2 minutes and was killed - read the log of that pass"}
OLD_HOURS = 48


def _age(at: str, now: dt.datetime) -> dt.timedelta:
    return now - dt.datetime.fromisoformat(at.replace("Z", "+00:00"))


def overdue(store_dir: str, con, now: "dt.datetime | None" = None) -> bool:
    """True when the oldest owed CSV waits longer than OLD_HOURS: the launcher then starts sync also when the small pass has no
    time left, one time in 24 hours. A debt without a readable age counts as old, or it could wait for ever."""
    got = report(store_dir, con, now)
    if got is None:
        return False
    try:
        return _age(got["since"], now or dt.datetime.now(dt.timezone.utc)) > dt.timedelta(hours=OLD_HOURS)
    except (AttributeError, TypeError, ValueError):
        return True


def last_sync(now: "dt.datetime | None" = None) -> "str | None":
    """What a person must know about the last sync, from the files that the desktop launcher writes (tools/bls_sync_step.ps1).
    logs/bls_sync.last: "start,end,code,why"; logs/bls_sync.last.late: when a pass had no time for it. None: before T0, no sync
    yet, one that still runs, or code 0 or 5 (what 5 leaves is counted by report)."""
    from . import config                                                 # noqa: PLC0415
    if not on():
        return None
    p, said = os.path.join(config.ROOT, "logs", "bls_sync.last"), []
    now = now or dt.datetime.now(dt.timezone.utc)
    if os.path.isfile(p):
        try:
            with open(p, encoding="ascii") as fh:
                start, end, code, why = fh.read().strip().split(",")
            age = _age(start, now)
        except (OSError, ValueError, TypeError) as e:
            said.append(f"THE LAST CSV SYNC IS UNKNOWN: logs/bls_sync.last could not be read ({type(e).__name__})")
        else:
            if why == "overdue":
                said.append(f"THE CSV SYNC of {start} started with no time left in the small pass, because the oldest owed CSV was "
                            f"more than {OLD_HOURS} hours old; the pass after it started late once")
            bad = None
            if not end:
                bad = "DID NOT END: it was cut off" if age > dt.timedelta(hours=2) else None      # its hard limit is one hour
            elif code not in ("0", "5"):
                bad = RESULTS.get(code, f"FAILED (code {code})")
            if bad:
                said.append(f"THE CSV SYNC of {start} {bad} - read the newest logs/bls_publish_*.log")
    if os.path.isfile(p + ".late"):
        try:
            with open(p + ".late", encoding="ascii") as fh:
                at, _, why = fh.readline().strip().partition(",")
        except (OSError, ValueError):
            at, why = "an unknown time", ""
        said.append(f"THE CSV SYNC WAS NOT STARTED at {at[:20]}: " + LATE.get(why, LATE[""]))
    return "; ".join(said) or None


def owed_marks(m: dict, since: dict) -> dict:
    """The field `since` of the mark `m`: {time: names}; only the oldest time when `m` does not name its keys."""
    if not since:
        return {}
    if m.get("keys") is None or m.get("rest", []) is None:
        return {min(since.values()): []}
    named, out = {*m["keys"], *m.get("rest", [])}, {}
    for k in sorted(named & since.keys()):
        out.setdefault(since[k], []).append(k)
    return out

