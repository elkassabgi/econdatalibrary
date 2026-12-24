"""What we know about ISTAT's hosts, kept on disk so that a restart does not forget it (2026-12-24).

WHY. esploradati.istat.it takes our connections for some hours and then takes none for about 31.3 hours. In our own
request log (logs/istat_pacer/requests_202611.log and _202612.log, 2026-11-25 to 2026-12-24) there were 20 such times: 19
lasted 31.2 to 31.4 h from the last answer to the next open connection, one 15.1 h. The crawler kept that in two variables,
so each new process forgot it: in 24 hours of 2026-12-22/23 it was started 235 times and sent 940 requests for nothing.

WHAT IS NOT KNOWN: what starts a closed time, and if it is for our address only (ledger R512). What the log does show: 267
to 306 connects in each of the 19 did not make it longer. So the look below is one connect, and it is not repeated often
because it is useless, not because it was seen to do harm.

THE RULE (closed()). A look that finds the host closed:
  * the first CONFIRM_LOOKS times: look again after LOOK_EVERY_S. A short fault of the line must not cost a day;
  * then: silence until REOPEN_S after the last contact;
  * when that time is over, or the last contact is not known: one look every LOOK_EVERY_S.
The end of the silence is also given to the shared pacer (penalize), so that no participant sends before it, whatever it
does or does not read here; the pacer's limit is 48 h, and its rate (4 a minute) is not touched. NOT while sdmx.istat.it
may serve: the pacer's penalty is for every ISTAT host, and it would stop the one that works. Then only this file holds.

THE SECOND HOST. sdmx.istat.it has answered only 302 to itself since the summer. It is asked again SDMX_EVERY_S after it was
last found useless, by whichever program comes first, and at any time once it has given a real answer.

The file is state for speed and politeness, never for correctness: missing or broken, it means "nothing known", and the
pacer still bounds the rate. When it cannot be WRITTEN (disk full, folder rights), this process goes on with what it knows
in memory: without that, a closed host was looked at 983 times in 6 hours of a test.
"""
from __future__ import annotations

import datetime as _dt
import errno
import json
import os
import socket
import sys
import time

try:
    from jobs import _istat_pacer as _pacer
except ImportError:  # pragma: no cover - istat.py's by-path fallback has registered it
    _pacer = sys.modules["jobs._istat_pacer"]

NAME = "hosts.json"                    # in the pacer's folder, beside its request log
_OWN_LINE = {10050, 10051, 10065, errno.ENETDOWN, errno.ENETUNREACH, errno.EHOSTUNREACH}
LOOK_EVERY_S = 30 * 60.0
CONFIRM_LOOKS = 2
REOPEN_S = 31.5 * 3600.0               # measured 31.2 to 31.4 h from the last contact
SDMX_EVERY_S = 7 * 86400.0
_UNSAVED: dict = {}                    # path: the state that this process could not write
SAVE_EVERY_S = 60.0                    # a contact is written at most this often while the host is open


def _path() -> str:
    return os.path.join(_pacer._check_state_dir(), NAME)


def _key() -> str:
    try:
        return _path()
    except Exception:                                      # noqa: BLE001 - the pacer refuses the folder
        return "?"


def _keep(d: dict) -> None:
    """In memory first; the memory is given up only when the file has it."""
    _UNSAVED[_key()] = dict(d)
    if _save(d):
        _UNSAVED.pop(_key(), None)


def own_line_is_down(e: BaseException) -> bool:
    """A name that does not resolve or a network that is not reachable is a fault on our side of the line, not a closed
    host. ONE rule for the crawler and the updater."""
    text = f"{type(e).__name__} {e}"
    return isinstance(e, socket.gaierror) or getattr(e, "errno", None) in _OWN_LINE or any(w in text for w in (
        "NameResolutionError", "getaddrinfo failed", "WinError 10050", "WinError 10051", "WinError 10065",
        "Network is unreachable", "No route to host"))


def _num(v) -> "float | None":
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v else None


def load() -> dict:
    """The state; {} when the file is missing or cannot be read. Never raises."""
    if _key() in _UNSAVED:
        return dict(_UNSAVED[_key()])
    try:
        with open(_path(), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:                                      # noqa: BLE001 - nothing known
        return {}


def _save(d: dict) -> bool:
    tmp = None
    try:
        path = _path()
        tmp = f"{path}.{os.getpid()}.tmp"
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=1, sort_keys=True)
        os.replace(tmp, path)
        return True
    except Exception as e:                                 # noqa: BLE001
        print(f"[istat-state] not written ({type(e).__name__}); this process keeps it in memory", flush=True)
        try:
            if tmp:
                os.remove(tmp)
        except OSError:
            pass
        return False


def closed_until(clock=time) -> "float | None":
    """The end of the silence while it lasts, else None. A time further away than the pacer allows is not believed."""
    until = _num(load().get("closed_until"))
    now = clock.time()
    return until if until is not None and now < until <= now + _pacer.PENALTY_MAX_S else None


def contact(clock=time) -> None:
    """The host took a connection or answered in any way: it is not closed."""
    d, now = load(), clock.time()
    last = _num(d.get("last_contact"))
    was_closed = "closed_since" in d
    if not was_closed and last is not None and 0 <= now - last < SAVE_EVERY_S:
        return
    for k in ("closed_since", "closed_until", "looks"):
        d.pop(k, None)
    d["last_contact"] = now
    _keep(d)
    if was_closed:
        print(f"[istat-state] esploradati.istat.it takes connections again ({iso(now)})", flush=True)


def closed(participant: str, clock=time) -> float:
    """The host took no connection. Write down when to look again, tell the shared pacer, return that time."""
    d, now = load(), clock.time()
    looks = int(_num(d.get("looks")) or 0) + 1
    last = _num(d.get("last_contact"))
    until = now + LOOK_EVERY_S
    if looks > CONFIRM_LOOKS and last is not None and last <= now:
        until = max(until, last + REOPEN_S)
    d.update(looks=looks, closed_since=_num(d.get("closed_since")) or now, closed_until=until)
    _keep(d)
    if "sdmx_useless" in d:
        _pacer.penalize(until - now, participant, clock=clock)
    return until


def sdmx_due(clock=time) -> bool:
    asked = _num(load().get("sdmx_useless"))
    return asked is None or not 0 <= clock.time() - asked < SDMX_EVERY_S


def sdmx_seen(serves: bool, clock=time) -> None:
    """sdmx.istat.it gave data (True), or an answer without use or none (False)."""
    d = load()
    if serves and "sdmx_useless" not in d:
        return
    if serves:
        d.pop("sdmx_useless")
    else:
        d["sdmx_useless"] = clock.time()
    _keep(d)


def iso(t: float) -> str:
    return _dt.datetime.fromtimestamp(t, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def wait_line(until: float) -> str:
    """One fixed form, for people and tools that read a log. The guard needs no rule for it: it looks at a program only
    after 3 h without a line in its log, and a wait here writes one at least every 30 min."""
    return f"I WAIT UNTIL {iso(until)}"
