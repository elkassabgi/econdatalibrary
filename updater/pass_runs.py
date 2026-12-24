"""After T0: each run of the updater for a desktop pass keeps its own line, and the daily mail reads them.

The launcher's record of a pass holds the LAST process of that pass. A big pass goes on in a second process after turn 2 of
the daily sources, and a stopped one in a new process, so a code 1 of the first process was overwritten by a later 0.

logs/desktop_pass_runs.jsonl, two lines for each run, only ever added to:
  {"run", "pass", "day", "started"}                       before the first question to a publisher
  {"run", "pass", "day", "started", "ended", "rc"}        at the end; an updater that was killed or crashed writes none
A run without its second line HAS NOT ENDED, and it is never called good.

logs/local_heavy_<UTC start>.log, written by tools/run_local_heavy.ps1, one for each start of the updater. It has the code that
WINDOWS saw, and this list cannot have it in two cases: argparse refused the command (code 2, no line at all), and Python
crashed after its last line. It also says which passes the clock stopped.

logs/daily_report.last.json, {"built"}: when the last full report that a mail service confirmed was built. The short mail
does not write it: that mail has no line of a pass (tools/selfhost/daily_mail.py).

Standard library only, as updater/desktop_passes.py.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re

LOGS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")
RUNS_FILE = "desktop_pass_runs.jsonl"
REPORT_FILE = "daily_report.last.json"
KEEP_DAYS = 14          # a report that was never confirmed does not make the list endless
OPEN_MAX_H = 24.0       # no pass takes a day: an open run that is older is dead, whatever the launcher's record says
MAX_LINES = 12
CLOCK_DAYS = 3          # one clock stop is no fault (D3); so many days in a row are: the end of the list is never reached

# The launcher's log. tests/test_pass_runs.py holds these texts against tools/run_local_heavy.ps1 and desktop_pass_plan.ps1.
LAUNCHER_LOG = re.compile(r"local_heavy_(\d{8}-\d{6})\.log")
_EXIT_LINE = re.compile(r"^\[(\d\d):(\d\d):(\d\d)\] updater exit code: (?:UNKNOWN \()?(-?\d+)", re.M)
_PASS_LINE = re.compile(r"^\[(\d\d):(\d\d):(\d\d)\] the (small|second|big) pass of (\d{4}-\d\d-\d\d): (.*); "
                        r"done for the day: (True|False)", re.M)
_LOST_LINES = re.compile(r"^\[(\d\d):(\d\d):(\d\d)\] LOG: \d+ line\(s\) before this one are missing here", re.M)
HARD_END = "the hard end of the pass"

# What a code that is not 0 means, one sentence each. A source that fails gives 0: it has its own line in the mail.
EXIT_MEANS = {
    1: "the updater ended with an error (dates of published CSVs are lost, a crash of the csv retry drain is not on record, a "
       "live source has no adapter that runs, or it broke off): look for RUN FAILURE or Traceback in "
       "logs/local_heavy_updater_*.err.log",
    2: "the updater refused its command and asked no source",
    124: "the launcher stopped the updater",
}
EXIT_OTHER = "the process of the updater crashed, or another program ended it"


def meaning(rc) -> str:
    return EXIT_MEANS.get(rc, EXIT_OTHER)


def _iso(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _utc(v):
    try:
        t = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


class Run:
    """The two lines of one run. A line that cannot be written is printed; it never ends the pass."""

    def __init__(self):
        self.rec = None

    def begin(self, which: str, day, now=None) -> None:
        now = now or dt.datetime.now(dt.timezone.utc)
        self.rec = {"run": f"{now:%Y%m%dT%H%M%S.%f}Z-{os.getpid()}", "pass": which, "day": day, "started": _iso(now)}
        self._add(self.rec)

    def end(self, rc: int, now=None) -> None:
        if self.rec:
            self._add({**self.rec, "ended": _iso(now or dt.datetime.now(dt.timezone.utc)), "rc": rc})
            self.rec = None

    @staticmethod
    def _add(rec: dict) -> None:
        path = os.path.join(LOGS, RUNS_FILE)
        try:
            os.makedirs(LOGS, exist_ok=True)
            with open(path, "ab") as fh:              # a line that a power cut tore must not take the next one with it
                fh.write((("\n" if fh.tell() else "") + json.dumps(rec)).encode("ascii"))
        except OSError as e:
            print(f"[run] WARNING: could not write {path} ({type(e).__name__}): the mail does not have this line", flush=True)


def exit_code(e: SystemExit) -> int:
    """The code that Python gives for it: none = 0, a text = 1."""
    return e.code if isinstance(e.code, int) else 0 if e.code is None else 1


def report_was_built(built: dt.datetime, folder: str) -> None:
    path = os.path.join(folder, REPORT_FILE)
    with open(path + ".tmp", "w", encoding="ascii") as fh:
        json.dump({"built": _iso(built)}, fh)
    os.replace(path + ".tmp", path)


def read(logs=None) -> tuple:
    """([run], number of lines that cannot be read), oldest first; (None, 0) when there is no file."""
    try:
        with open(os.path.join(logs or LOGS, RUNS_FILE), "rb") as fh:
            lines = fh.read().split(b"\n")
    except FileNotFoundError:
        return None, 0
    runs, bad = {}, 0
    for ln in lines:
        if not ln.strip():
            continue
        try:
            rec = json.loads(ln)
            if _utc(rec["started"]) is None or ("rc" in rec and (_utc(rec["ended"]) is None or type(rec["rc"]) is not int)):
                raise ValueError("a field")
            runs[rec["run"]] = {**runs.get(rec["run"], {}), **rec}
        except (ValueError, KeyError, TypeError, AttributeError):
            bad += 1
    return sorted(runs.values(), key=lambda r: str(r["run"])), bad


def _moment(began, m) -> dt.datetime:
    """The time of a line of the log, which has no date. No start of the updater takes a day."""
    t = began.replace(hour=int(m[1]), minute=int(m[2]), second=int(m[3]))
    return t + dt.timedelta(days=1) if t < began else t


def launcher_ends(since, told, logs=None) -> tuple:
    """([{"began", "ended", "known", "pass", "day", "rc", "done", "clock"}], logs that cannot be read), oldest first: the starts
    of the updater for a pass in the launcher's logs of `since` or later. A run by hand has no line of a pass and is left out.
    `known` is the time of the line of the pass. It can come minutes after the exit line, and a report that was built in
    between could not tell this start. A log that lost one of the two lines counts as not readable until a report built after
    it (`told` is the time of the last one)."""
    out, bad = [], 0
    try:
        names = sorted(os.listdir(logs or LOGS))
    except OSError:
        return [], 1
    for name in names:
        m = LAUNCHER_LOG.fullmatch(name)
        try:
            if not m or (began := dt.datetime.strptime(m[1] + "Z", "%Y%m%d-%H%M%S%z")) < since:
                continue
            with open(os.path.join(logs or LOGS, name), encoding="utf-8-sig", errors="replace") as fh:
                text = fh.read()
        except (OSError, ValueError):
            bad += 1
            continue
        e, p = _EXIT_LINE.search(text), _PASS_LINE.search(text)
        if e and p:
            out.append({"began": began, "ended": _moment(began, e), "known": _moment(began, p), "pass": p[4], "day": p[5],
                        "rc": int(e[4]), "done": p[7] == "True", "clock": int(e[4]) == 124 and p[6] == HARD_END})
        elif lost := p or (e and _LOST_LINES.search(text)):
            bad += _moment(began, lost) > told
    return out, bad


def _never_through(ends) -> list:
    """A line for each pass that the clock stopped on its last CLOCK_DAYS finished days on record. The start that finished the
    day counts: a big pass has a part before turn 2 and one after it, and a day that still runs says nothing yet."""
    last = {}
    for e in ends:
        if e["done"]:
            last.setdefault(e["pass"], {})[e["day"]] = e["clock"]
    return [f"     ATTENTION the clock stopped the {which} pass on its last {CLOCK_DAYS} finished days ({', '.join(days)}): it does not "
            f"get through its list"
            for which, by_day in last.items()
            if len(days := sorted(by_day)[-CLOCK_DAYS:]) == CLOCK_DAYS and all(by_day[d] for d in days)]


def _last_report(logs=None):
    try:
        with open(os.path.join(logs or LOGS, REPORT_FILE), encoding="utf-8") as fh:
            return _utc(json.load(fh).get("built"))
    except (OSError, ValueError, AttributeError):
        return None


def _open_run(run, later, records, now) -> tuple:
    """(is it a fault, its words) for a run without an end line. `later`: the run after it, or None. One updater runs at a
    time, so a run with a later one is over. `records`: {pass: the launcher's record}, which can speak of the newest run of
    its pass only: it still runs, or its clock stopped it (D3: no fault, and not called good)."""
    rec = records.get(run.get("pass"))
    began = _utc(run["started"])
    rec_began = _utc(rec.get("started")) if isinstance(rec, dict) else None
    if rec_began and rec_began <= began:
        rec_ended = _utc(rec.get("ended"))
        if rec_ended is None and later is None and (now - began).total_seconds() < OPEN_MAX_H * 3600:
            return False, "has not ended yet"
        if rec_ended and rec_ended >= began and rec.get("rc") == 124 and rec.get("end") == "clock":
            return False, "NOT ENDED by itself: the clock of the pass stopped it"
    return True, "NOT ENDED: it was stopped or it crashed, and it wrote no end"


def lines(records: dict, now, logs=None) -> list:
    """The mail's lines: every run since the last report that did not end with 0, with its times."""
    runs, bad = read(logs)
    no_list, runs = runs is None, runs or []
    since = _last_report(logs)
    word = f"since the last report ({since:%Y-%m-%d %H:%M}Z)" if since else f"in {KEEP_DAYS} days (no earlier report on record)"
    since = max(since or now - dt.timedelta(days=KEEP_DAYS), now - dt.timedelta(days=KEEP_DAYS))
    # one day more than the window: a pass can begin before a report and end after it
    ends, bad_logs = launcher_ends(min(since, now - dt.timedelta(days=CLOCK_DAYS + 1)) - dt.timedelta(days=1), since, logs)
    out, n, faults = [], 0, 0
    for i, r in enumerate(runs):
        later = runs[i + 1] if i + 1 < len(runs) else None
        # an open run is known to be over when the next one starts, so that moment decides if a report had it already
        known = _utc(r["ended"]) if "rc" in r else _utc(later["started"]) if later else now
        if known <= since:
            continue
        n += 1
        if "rc" in r:
            if r["rc"] == 0:
                continue
            fault, words = True, f"to {_utc(r['ended']):%Y-%m-%d %H:%M}Z, exit {r['rc']}: {meaning(r['rc'])}"
        else:
            fault, words = _open_run(r, later, records, now)
        faults += fault
        out.append((_utc(r["started"]), f"     {'ATTENTION ' if fault else ''}{_utc(r['started']):%Y-%m-%d %H:%M}Z "
                                        f"{r.get('pass')} pass of {r.get('day')}, {words}"))
    for e in ends:
        mine = [r for r in runs if e["began"] <= _utc(r["started"]) <= e["ended"]]
        if e["rc"] == 0 or e["known"] <= since or any(r.get("rc", e["rc"]) == e["rc"] for r in mine):
            continue                                       # good, told before, or the updater's own line has it (or has no end)
        n += not mine
        faults += 1
        what = (f"its own last line says exit {mine[-1]['rc']}, and then the process ended with exit {e['rc']}: "
                + ("it did not end by itself, and the launcher stopped it" if e["rc"] == 124 else
                   "Python crashed after its work, or something ended it") if mine else
                f"exit {e['rc']} before its first line: {meaning(e['rc'])}")
        out.append((e["began"], f"     ATTENTION {e['began']:%Y-%m-%d %H:%M}Z {e['pass']} pass of {e['day']}, to "
                                f"{e['ended']:%Y-%m-%d %H:%M}Z, {what}"))
    out = [text for _t, text in sorted(out)]
    if len(out) > MAX_LINES:
        out = [f"     and {len(out) - MAX_LINES} earlier one(s), see logs/{RUNS_FILE}"] + out[-MAX_LINES:]
    if bad:
        out.append(f"     ATTENTION {bad} line(s) of logs/{RUNS_FILE} cannot be read")
    if bad_logs:
        out.append(f"     ATTENTION {bad_logs} log(s) of the launcher cannot be read: a crash can be hidden")
    out += (tired := _never_through(ends))
    if no_list:
        return [f"  ATTENTION runs of the updater: no list (logs/{RUNS_FILE}): a code of an earlier run can be hidden"] + out
    return [f"  {'ATTENTION ' if faults or bad or bad_logs or tired else ''}runs of the updater {word}: {n}"
            + (f", {faults} ended with an error or not at all" if faults else "")] + out
