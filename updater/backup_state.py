"""After T0: is there a good backup of last night? The answer for the daily mail (T0 plan B43).

TWO SOURCES, AND THEY MUST AGREE:
  * the backup tool's own answer, `tools/selfhost/backup_restore.py status --json`, asked now, read-only. It decides how
    old the newest good set is and if a set is damaged;
  * the record of the nightly runner, logs/nightly_backup.last.json. It says how the last night went and why.
When one of them says good and the other does not, that is a fault.

THE FOLDER OF THE SETS IS PRIVATE. Its setting is read from the user's environment and handed to the tool; no text of the
tool goes into the mail (only its numbers, times and known codes), and a reason with a path or a set's name is withheld.

A NIGHT has the Chicago date of its evening: 23:30 on the 5th and 01:20 on the 6th are both the night of the 5th. The set
of last night is 1 night old. From 2 nights on the row is red. The age is worked out here, at mail time: a runner that is
dead cannot write that it is late.

"Good" means what the tool can say without reading each byte: checked when it was made; the files are there with their
size. Only a restore compares the sums. The mail must not say more.

Standard library only: this feeds a mail that must go out on a bad morning too (R1898).
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import sys

from updater.desktop_passes import read_json

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOL = os.path.join(ROOT, "tools", "selfhost", "backup_restore.py")
RECORD = "nightly_backup.last.json"      # tools/selfhost/run_nightly_backup.ps1: night, started, ended, exit, result,
#                                          last_good_utc, seconds, bytes, reason
SETTING = "ECON_BACKUP_ROOT"
NAME = "nightly backup"
ASK_S = 120                              # the report mail as a whole has 12 minutes (run_daily_gate.ps1)
MAX_NIGHTS = 1
RUN_MAX_H = 3.0                          # a run ends at 02:00 at the latest, so an open record this old was cut
RESULTS = ("OK", "SKIPPED", "FAILED", "REFUSED", "ENDED")
# the tool's alarm codes and the words of the mail. A code that is not here is said as unknown and is not printed.
CODES = {
    "too_old": "the newest set is too old",
    "damaged": "a set is damaged",
    "future": "the newest set has a time in the future, so its age is not known",
    "last_run_not_ok": "the last run made no backup",
    "not_removed": "old sets could not be removed and still use the disk",
    "not_configured": "the backup folder is not set on this computer",
    "unreadable": "the backup folder cannot be read",
}
MEANING = "checked when it was made; the files are there with their size"


def chicago(now: dt.datetime) -> dt.datetime:
    """Chicago wall time, naive: the rule of tools/guard_heartbeat.py _chicago (a test keeps them equal)."""
    u = now.astimezone(dt.timezone.utc).replace(tzinfo=None)
    mar, nov = dt.datetime(u.year, 3, 1, 8), dt.datetime(u.year, 11, 1, 7)
    start = mar + dt.timedelta(days=(6 - mar.weekday()) % 7 + 7)
    end = nov + dt.timedelta(days=(6 - nov.weekday()) % 7)
    return u - dt.timedelta(hours=5 if start <= u < end else 6)


def night_of(t: dt.datetime) -> dt.date:
    """The night that a run at `t` belongs to. The day changes at 03:00, after the last possible end of a run."""
    return (chicago(t) - dt.timedelta(hours=3)).date()


def due_night(now: dt.datetime) -> dt.date:
    """The newest night that must be over at `now`."""
    return night_of(now) - dt.timedelta(days=1)


def _utc(v) -> "dt.datetime | None":
    try:
        t = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def _setting() -> str:
    """The user's setting. The guard loop can be older than the setting, so its own environment is not enough."""
    if os.name == "nt":
        try:
            import winreg                                             # noqa: PLC0415
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
                return str(winreg.QueryValueEx(key, SETTING)[0])
        except OSError:
            pass
    return os.environ.get(SETTING, "")


def ask(tool: str = TOOL, limit_s: float = ASK_S) -> dict:
    """The tool's answer, or {"unreadable": why}. No text of the tool is in `why`. Never raises."""
    env, root = dict(os.environ), _setting()
    env.pop(SETTING, None)
    if root:
        env[SETTING] = root
    try:
        p = subprocess.run([sys.executable, "-I", "-B", tool, "status", "--json"], env=env, stdin=subprocess.DEVNULL,
                           capture_output=True, timeout=limit_s,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except subprocess.TimeoutExpired:
        return {"unreadable": f"no answer in {limit_s:.0f} s"}
    except Exception as e:                                            # noqa: BLE001
        return {"unreadable": f"it did not start ({type(e).__name__})"}
    lines = p.stdout.decode("utf-8", "replace").strip().splitlines()
    try:
        doc = json.loads(lines[-1])
    except (IndexError, ValueError):
        return {"unreadable": f"no usable answer (exit {p.returncode})"}
    if not isinstance(doc, dict) or not isinstance(doc.get("ok"), bool) or not isinstance(doc.get("alarms"), list):
        return {"unreadable": f"an answer in another form (exit {p.returncode})"}
    if doc["ok"] != (p.returncode == 0) or doc["ok"] == bool(doc["alarms"]):
        return {"unreadable": f"its answer contradicts itself (exit {p.returncode})"}
    return doc


def _reason(rec) -> str:
    """The runner's own short text. One that looks like a path or a set's name is not printed."""
    text = " ".join(str(rec.get("reason") or "no reason was written").split())
    return "(the reason is in the log)" if re.search(r"[\\/]|set-\d|" + SETTING, text) else text[:70]


def _faults(status: dict, rec, now: dt.datetime) -> tuple:
    """(age in nights or None, the faults, the most important first)."""
    due, out, nights, newest = due_night(now), [], None, None
    if "unreadable" in status:
        out.append(f"the state of the backup cannot be read: {status['unreadable']}")
    else:
        newest = _utc(status["newest_utc"]) if status.get("newest_utc") else None
        no_set = newest is None and "too_old" in status["alarms"]     # the tool's code for "there is no set at all"
        if newest is not None and newest <= now:
            nights = max(0, (due - night_of(newest)).days + 1)
        # `too_old` is said by the age in nights in front
        said = ("too_old",) if no_set or (nights is not None and nights > MAX_NIGHTS) else ()
        if no_set:
            out.append("there is no good set")
        out += [CODES.get(c, "an alarm that this mail does not know") if isinstance(c, str) else
                "an alarm that this mail does not know" for c in status["alarms"] if c not in said]
        if nights is None and not status["alarms"]:
            out.append("the time of the newest set is not known")

    if rec is None:
        # Right after the switch there is no record yet and the set was made by hand. The next night this set is 2 nights old.
        if out or nights is None or nights > MAX_NIGHTS:
            out.append("the nightly runner has written no record")
        return nights, out
    if "unreadable" in rec:
        return nights, out + [f"the runner's record cannot be read ({rec['unreadable']})"]
    try:
        night = dt.date.fromisoformat(str(rec.get("night")))
    except ValueError:
        return nights, out + ["the runner's record names no night"]
    started, result = _utc(rec.get("started")), rec.get("result")
    if night < due:
        out.append(f"no run in the night of {due}; the last one was in the night of {night}")
    elif result is None:
        if started is None or (now - started).total_seconds() > RUN_MAX_H * 3600:
            out.append(f"the run of the night of {night} has no end")
    elif result != "OK":
        word = result if result in RESULTS else "an unknown result"
        out.append(f"the run of the night of {night}: {word}, {_reason(rec)}")
    elif "unreadable" not in status and (newest is None or night_of(newest) < night):
        out.append(f"the runner says OK for the night of {night}, and the tool finds no good set of it")
    if status.get("ok") is True and out:
        out.append("the tool says good, the two do not agree")
    return nights, out


def check(now: dt.datetime, logs: "str | None" = None) -> tuple:
    """(rows for the FIRST list of the mail in the shape of send_digest.gate_attention_rows, the line of the section on this
    machine). Good = ([], a calm line). Never raises: a fault here is a red row."""
    try:
        status, rec = ask(), read_json(RECORD, logs)
        nights, faults = _faults(status, rec, now)
        age = "age not known" if nights is None else f"{nights} night{'' if nights == 1 else 's'} old"
        late = nights is not None and nights > MAX_NIGHTS
        if faults or late:
            head = f"newest good set: {age}" + (" (must be 1)" if late else "")
            return [(NAME, "RED", None, "; ".join([head] + faults))], "  ATTENTION Nightly backup: red, see the first list"
        line = f"  Nightly backup: the newest set is {age}; {MEANING}"
        if rec is None:
            return [], line + ". First nightly backup: this night"
        if rec.get("result") is None:
            return [], line + ". A backup runs now"
        size = f", {rec['bytes'] / (1 << 30):.1f} GB" if isinstance(rec.get("bytes"), (int, float)) else ""
        took = f", {rec['seconds'] / 60:.0f} min" if isinstance(rec.get("seconds"), (int, float)) else ""
        return [], f"{line}. The night of {rec['night']}: OK{size}{took}"
    except Exception as e:                                            # noqa: BLE001 - said, never an empty answer
        return ([(NAME, "RED", None, f"its state could not be worked out ({type(e).__name__})")],
                "  ATTENTION Nightly backup: red, see the first list")
