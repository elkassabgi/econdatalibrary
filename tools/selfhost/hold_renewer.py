"""Renew the guard's .PAUSED holds during the T0 switch (T0 plan item B21, review M5).

WHY. tools/machine/RELAUNCH_GUARD.ps1 skips a job while logs\\<job>.PAUSED is younger than 120 minutes; it REMOVES an
older one and relaunches the job. The switch (S-L, and S4 to S8a) is longer than that, so something must renew the
files. The S10b tools also refuse a hold older than 70 minutes (r888_licence_sweep.PAUSE_FRESH_MIN).

WHAT IT DOES. At the start, and then every 60 minutes, it sets the modified time of each guard job's .PAUSED to now
and writes ONE line for the tick to stdout and to the log. It stops when the stop file exists; it looks for the stop
file every 15 seconds and before each touch.

WHAT IT NEVER DOES. It never creates a .PAUSED (os.utime on a missing path is an error, not a create): a hold that is
gone is reported as ABSENT, because the job behind it can already be running again. It never deletes a file, never
starts or stops a process, and never reads a job's data.

IT DIES AT A RESTART. Start it again at once after logon (plan S-L).

  python -I -B tools/selfhost/hold_renewer.py                      all jobs of the guard's versioned copy
  python -I -B tools/selfhost/hold_renewer.py --jobs a,b           only these (each must be a guard job)

Exit: 0 = stopped by the stop file and every hold was renewed in time at every tick; 1 = stopped by the stop file, but
a hold was absent, late or not renewable at some tick (the lines say which); 2 = refused, nothing was touched.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GUARD_COPY = os.path.join(ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.workstation-copy")
LIVE_LOGS = r"E:\research\econfindatalibrary\logs"          # the guard's $logsDir on the workstation
STOP_FILE = r"F:\work\econ_finish\t0\B21_STOP"
LOG_FILE = r"F:\work\econ_finish\t0\B21_renew.log"

EVERY_MIN = 60
LATE_MIN = 70           # the S10b tools refuse a hold this old (r888_licence_sweep.PAUSE_FRESH_MIN)
EXPIRED_MIN = 120       # the guard removes a hold this old (RELAUNCH_GUARD.ps1 $PAUSE_MAX_MIN)
RETRY_S = 60            # a hold that could not be renewed (sharing violation) is tried again this soon
POLL_S = 15

_JOB_RX = re.compile(r"@\{\s*n\s*=\s*'([^']+)'\s*;\s*match\s*=\s*'([^']+)'")


def guard_jobs(path: str = GUARD_COPY) -> list:
    """The guard's job names, from its versioned copy. Empty when the list cannot be read whole."""
    try:
        with open(path, encoding="utf-8-sig") as f:
            text = "\n".join(ln for ln in f.read().splitlines() if not ln.lstrip().startswith("#"))
    except OSError:
        return []
    jobs = [n for n, _ in _JOB_RX.findall(text)]
    return jobs if len(jobs) == text.count("@{") else []


def renew(logs: str, job: str, now) -> tuple:
    """(state, text) for one job. States: ok, done, absent, late, expired, failed."""
    flag = os.path.join(logs, job + ".PAUSED")
    try:
        age = (now() - os.stat(flag).st_mtime) / 60.0
        t = now()
        os.utime(flag, (t, t))                               # never creates
        left = abs(now() - os.stat(flag).st_mtime)           # read it back: the renewal is a fact, not a hope
    except FileNotFoundError:
        if os.path.exists(os.path.join(logs, job + ".DONE")):
            return "done", f"{job} no hold (.DONE: the guard skips it)"
        return "absent", f"{job} ABSENT (not created; the guard can relaunch this job)"
    except OSError as e:
        return "failed", f"{job} NOT RENEWED ({type(e).__name__})"
    if left > 60:
        return "failed", f"{job} NOT RENEWED (its time reads back {left:.0f} s away)"
    if age >= EXPIRED_MIN:
        return "expired", (f"{job} EXPIRED, renewed at {age:.0f} min (past {EXPIRED_MIN}: look for a relaunched "
                           "process of this job)")
    if age >= LATE_MIN:
        return "late", f"{job} LATE, renewed at {age:.0f} min"
    return "ok", f"{job} renewed at {age:.0f} min"


def emit(line: str, log: str) -> None:
    """One line to stdout and to the log. A log that cannot be written never stops the renewal."""
    print(line, flush=True)
    try:
        with open(log, "a", encoding="utf-8", newline="\n") as f:
            f.write(line + "\n")
    except OSError as e:
        print(f"the log could not be written ({type(e).__name__}); the renewal goes on", file=sys.stderr, flush=True)


def stamp(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def loop(logs: str, jobs: list, stop: str, log: str, now=time.time, mono=time.monotonic, sleep=time.sleep) -> int:
    tick, bad, due_w, due_m, pending = 0, False, None, None, []
    while True:
        if os.path.exists(stop):
            emit(f"{stamp(now())} B21 stopped: the stop file is there after {tick} ticks"
                 + ("; NOT every hold was renewed in time, read the lines above" if bad else ""), log)
            return 1 if bad else 0
        w, m = now(), mono()
        # Two clocks: the monotonic one can stand still while the computer sleeps, the wall clock can be set back.
        full = due_w is None or w >= due_w or m >= due_m or w < due_w - EVERY_MIN * 60 - 5
        names = jobs if full else (pending if pending and m >= retry_m else [])
        if names:
            tick += 1
            if full:
                due_w, due_m = w + EVERY_MIN * 60, m + EVERY_MIN * 60
            states, texts = [], []
            for j in names:
                if os.path.exists(stop):
                    texts.append("stop file seen, the rest not touched")
                    break
                s, t = renew(logs, j, now)
                states.append((j, s))
                texts.append(t)
            pending = [j for j, s in states if s == "failed"]
            retry_m = m + RETRY_S
            bad = bad or any(s not in ("ok", "done") for _, s in states)
            emit(f"{stamp(w)} B21 {'tick' if full else 'retry'} {tick}: " + "; ".join(texts), log)
        sleep(POLL_S)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--jobs", default="", help="guard job names, comma separated (default: every guard job)")
    ap.add_argument("--logs", default=LIVE_LOGS)
    ap.add_argument("--stop-file", default=STOP_FILE)
    ap.add_argument("--log", default=LOG_FILE)
    a = ap.parse_args(argv)

    known = guard_jobs()
    if not known:
        print("refused: the guard's job list could not be read whole", file=sys.stderr)
        return 2
    jobs = [j.strip() for j in a.jobs.split(",") if j.strip()] or known
    unknown = [j for j in jobs if j not in known]
    if unknown:
        print(f"refused: not a guard job: {', '.join(unknown)} (known: {', '.join(known)})", file=sys.stderr)
        return 2
    if not os.path.isdir(a.logs):
        print("refused: the logs folder does not exist", file=sys.stderr)
        return 2
    if not os.path.isdir(os.path.dirname(os.path.abspath(a.stop_file))):
        print("refused: the folder of the stop file does not exist, so nothing could stop this loop", file=sys.stderr)
        return 2
    if os.path.exists(a.stop_file):
        print("refused: the stop file is there; delete it first (plan S9 GO-BACK)", file=sys.stderr)
        return 2
    left_out = [j for j in known if j not in jobs]
    emit(f"{stamp(time.time())} B21 started, pid {os.getpid()}: {', '.join(jobs)}"
         + (f"; NOT held here: {', '.join(left_out)}" if left_out else ""), a.log)
    return loop(a.logs, jobs, a.stop_file, a.log)


if __name__ == "__main__":
    sys.exit(main())
