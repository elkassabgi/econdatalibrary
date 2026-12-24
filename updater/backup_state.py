"""After T0: is there a good backup of last night? The answer for the daily mail (T0 plan B43).

TWO SOURCES, AND THEY MUST AGREE:
  * the backup tool's own answer, `tools/selfhost/backup_restore.py status --json`, asked now, read-only. It decides how
    old the newest good set is and if a set is damaged;
  * the record of the nightly runner, logs/nightly_backup.last.json. It says how the last night went and why.
When one of them says good and the other does not, that is a fault.

THE FOLDER OF THE SETS IS PRIVATE. Its setting is read from the user's environment and handed to the tool; no text of the
tool goes into the mail (only its numbers, times and known codes), and the runner's reason is a code from a fixed list.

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
import subprocess
import sys

from updater.desktop_passes import read_json

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOL = os.path.join(ROOT, "tools", "selfhost", "backup_restore.py")
RECORD = "nightly_backup.last.json"      # tools/selfhost/run_nightly_backup.ps1: night, started, ended, exit, result,
#                                          last_good_utc, seconds, bytes, reason, beside_gate, runs_line
SETTING = "ECON_BACKUP_ROOT"
NAME = "nightly backup"
ASK_S = 120                              # the report mail as a whole has 12 minutes (run_daily_gate.ps1)
MAX_NIGHTS = 1
# The nights decide the age, not the tool's limit in hours. A set can be up to 49 h old and still be 1 night old (made just
# after 03:00, read just before 03:00 two days later, with the hour of a clock change).
TOOL_MAX_H = 49
RUN_MAX_H = 3.0                          # a run ends at 02:00 at the latest, so an open record this old was cut
RESULTS = ("OK", "SKIPPED", "FAILED", "REFUSED", "ENDED")
# the reason codes of the runner and the words of the mail. A code that is not here is not printed.
REASONS = {
    "good": "the set is good",
    "by_hand": "it was started by hand",
    "busy": "an update pass or a swap was running",
    "gate_runs": "the value check of the daily gate was running",
    "tool_skipped": "the lock, the clock or the disk did not allow it",
    "tool_failed": "the backup tool failed",
    "tool_crashed": "the backup tool ended in an unknown way",
    "not_started": "the backup tool could not be started",
    "old_sets_not_removed": "the set is good, but old sets could not be removed",
    "folder_not_set": "the backup folder is not set on this computer",
    "tool_refused": "the backup tool refused to start",
    "time_limit": "it was ended at 02:00",
    "cut": "it stopped without an end",
}
# the tool's alarm codes and the words of the mail. A code that is not here is said as unknown and is not printed.
CODES = {
    "no_set": "there is no good set",
    "too_old": "the newest set is too old",
    "damaged": "a set is damaged",
    "future": "the newest set has a time in the future, so its age is not known",
    "value_check_missing": "the newest set does not hold the record of the value check",
    "files_left_out": "the newest set was made, but some files are not in it: table lists, split maps, the parents of the "
                      "defillama parts, replaced editions or notes of passes that died; the manifest of the set names them",
    "last_run_not_ok": "the last run made no backup",
    "not_removed": "old sets could not be removed and still use the disk",
    "not_configured": "the backup folder is not set on this computer",
    "folder_unreadable": "the backup folder cannot be read",
    "log_unreadable": "the log of the backup cannot be read, so the last run is not known",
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
        p = subprocess.run([sys.executable, "-I", "-B", tool, "status", "--json", "--max-age-hours", str(TOOL_MAX_H)],
                           env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=limit_s,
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
    """The words for the runner's code. Nothing else that stands in the field is printed."""
    code = rec.get("reason")
    if not code:
        return "no reason was written"
    return REASONS.get(str(code), "a reason that this mail does not know")


def _faults(status: dict, rec, now: dt.datetime) -> tuple:
    """(age in nights or None, the faults, the most important first)."""
    due, out, nights, newest = due_night(now), [], None, None
    if "unreadable" in status:
        out.append(f"the state of the backup cannot be read: {status['unreadable']}")
    else:
        newest = _utc(status["newest_utc"]) if status.get("newest_utc") else None
        if newest is not None and newest <= now:
            nights = max(0, (due - night_of(newest)).days + 1)
        # `too_old` is said by the age in nights in front
        said = ("too_old",) if nights is not None and nights > MAX_NIGHTS else ()
        out += [CODES.get(c, "an alarm that this mail does not know") if isinstance(c, str) else
                "an alarm that this mail does not know" for c in status["alarms"] if c not in said]
        if nights is None and not status["alarms"]:
            out.append("the time of the newest set is not known")

    if rec is None:
        # Calm only before the first night: the switch and the set made by hand are of the same day (0 nights old). From 1 night
        # on a night has passed without a record, and the first night is the one that fails most easily.
        if out or nights != 0:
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
    elif night > due + dt.timedelta(days=1):
        out.append("the runner's record is of a night in the future")
    elif result is None:
        if started is None or (now - started).total_seconds() > RUN_MAX_H * 3600:
            out.append(f"the run of the night of {night} has no end")
    elif result in RESULTS and result != "OK" and night > due:
        pass                      # tonight, and the runner can still start: judged when the night is over; the set's age holds
    elif result != "OK":
        word = result if result in RESULTS else "an unknown result"
        out.append(f"the run of the night of {night}: {word}, {_reason(rec)}")
    elif "unreadable" in status or "folder_unreadable" in status["alarms"] or "not_configured" in status["alarms"]:
        pass                      # nobody looked at the sets: said above, and not the same as "no good set"
    elif newest is None or night_of(newest) < night:
        out.append(f"the runner says OK for the night of {night}, and the tool finds no good set of it")
    if status.get("ok") is True and out:
        out.append("the tool says good, the two do not agree")
    if rec.get("runs_line") is False and night >= due:                # first and short: the mail shows 200 characters
        out.append(f"the line of the night of {night} is missing in nightly_runs.jsonl")
    if rec.get("beside_gate") is True and night >= due:               # the set can be good; its value check record is doubtful
        out.append(f"the backup of the night of {night} did not wait longer for the value check of the daily gate "
                   f"and ran beside it: the record of that check in the set can be of two runs")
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
        if rec["result"] != "OK":
            return [], line + ". The set of this night is not made yet"
        size = f", {rec['bytes'] / (1 << 30):.1f} GB" if isinstance(rec.get("bytes"), (int, float)) else ""
        took = f", {rec['seconds'] / 60:.0f} min" if isinstance(rec.get("seconds"), (int, float)) else ""
        return [], f"{line}. The night of {rec['night']}: OK{size}{took}"
    except Exception as e:                                            # noqa: BLE001 - said, never an empty answer
        return ([(NAME, "RED", None, f"its state could not be worked out ({type(e).__name__})")],
                "  ATTENTION Nightly backup: red, see the first list")
