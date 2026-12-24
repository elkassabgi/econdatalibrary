"""Publish the workstation watchdog's heartbeat to R2, and read it back from CI.

WHY. The cloud-infeasible sources (noaa, bea, comtrade, ons_uk, wid, eia, ... - 30 on 2026-09-29, listed by
tools/_list_local_sources.py) update ONLY
from the workstation, driven by RELAUNCH_GUARD_LOOP.ps1. When that loop dies, those sources
stop and nothing says so: the cloud health gate deliberately declines to judge
`run_location: local` sources, and its silence about them is by design.

`health.route_silence` added the coarse net — three days with no successful local run anywhere
reddens the gate. Its own docstring is explicit that this CANNOT catch a short outage: on
2026-08-02 the loop died at 15:16, the local heavy pass went ~7h past due, and bis/bls/
cepii_gravity/faostat still carried successes from the day before, so no three-day threshold
could have fired. It said the instrument for that case is "the guard's own heartbeat on that
machine" — and that heartbeat was a LOCAL FILE that nothing outside the machine ever read. This
is the missing half: the beat, published where CI can see it.

WHAT IS PUBLISHED. `_aqueduct/guard_heartbeat.json`, holding the UTC instant of the last
COMPLETED guard tick plus which tracked jobs were alive at that moment.

DELIBERATELY NOT THE STATE STORE. The state store is single-writer via ETag compare-and-swap
(R5); a 5-minutely write from a second machine would contend with the updater for no reason.
This is its own key, written blindly, read by anyone.

AGE COMES FROM THE CONTENT, NOT FROM LastModified. The loop stamps the instant it finished a
tick and that string is what `--check` measures. An object's LastModified says when R2 accepted
a PUT, which is a fact about the upload, not about the watchdog — and a re-upload of a stale
body would look perfectly fresh.

THE OBSERVER CANNOT FAKE IT. R260: a liveness probe once matched its own command line and
reported a dead loop alive. Here the writer is the loop on the workstation and the reader is a
gate in CI — a different machine, different process. Nothing the reader does can produce a beat.

    python tools/guard_heartbeat.py --publish          # workstation, once per guard tick
    python tools/guard_heartbeat.py --check            # CI; exit 1 if stale
    python tools/guard_heartbeat.py --check --max-age-min 45
"""
from __future__ import annotations
import argparse
import datetime as dt
import json
import os
import re
import shlex
import socket
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import r2_util                                    # noqa: E402

BUCKET = "econ-data"
KEY = "_aqueduct/guard_heartbeat.json"

# The loop ticks every 5 minutes. 45 allows several consecutive missed ticks (a slow guard
# call is killed at 120s and the loop continues, so a single overrun must not cry wolf)
# while still catching a dead watchdog long before the local heavy pass is due again.
DEFAULT_MAX_AGE_MIN = 45.0

# Jobs the guard is responsible for keeping alive. Reported so a beat distinguishes "the
# watchdog is running" from "the watchdog is running AND its crawlers are up".
TRACKED = ("ingest_cbs_nl.py", "ingest_gus_dbw.py", "ingest_istat_sliced.py", "statcan_lane.py")
# AFTER T0 the statcan slot is the post-T0 lane (T0 item B3): jobs/statcan_lane.py refuses then and the post-T0 guard
# (tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy, swapped in at S13) launches jobs/statcan_selfhost_lane.py instead.
STATCAN_LANE_SCRIPT, STATCAN_POST_T0_SCRIPT = "statcan_lane.py", "statcan_selfhost_lane.py"
TRACKED_POST_T0 = tuple(STATCAN_POST_T0_SCRIPT if t == STATCAN_LANE_SCRIPT else t for t in TRACKED)


def _tracked() -> tuple:
    """The jobs the guard keeps alive NOW: TRACKED before T0, TRACKED_POST_T0 after (core.cutover's one rule)."""
    from core import cutover                                 # noqa: PLC0415
    return TRACKED_POST_T0 if cutover.is_cut_over() else TRACKED


# A tracked process younger than this was (re)started within the last guard tick, which is a FACT
# worth printing and never a verdict. Measured by me over logs/_guard.log (2026-06-15..2026-09-06,
# tools/measure_relaunch_cadence.py) rather than copied: tick cadence median 315.0 s
# (n=2,850 gaps under 1 h), and the relaunch cadences the window has to tolerate are
# istat_sliced 5.3 min (n=1,642), cbs_nl 68.2 min (n=372) and gus_dbw 22.2 h (n=38).
# An earlier draft of this comment said gus_dbw was "every ~53 min" — I had taken that from a
# review instead of measuring it and it was wrong by a factor of ~25 (R804 #4). A number in a
# shipped comment needs its own instrument, same as a number in a report.
RELAUNCH_WINDOW_S = 330


# Interpreter flags that do NOT change which file python runs. Anything not on these two lists -
# including `-`, `-c`, `-m`, a combined `-mpdb`, a bundled `-c"..."`, or any long option - makes
# the command line unrecognised and `_script_of` refuses it. An ALLOW-list, because the deny-list
# is what kept leaking: two rounds of review found `python - X.py`, `python -c"..." X.py` and
# `python -mpdb X.py` each forging a match against a rule that named `-m` and `-c` (R802, R804).
_SAFE_FLAGS = frozenset(("-u", "-B", "-E", "-s", "-S", "-O", "-OO", "-q", "-I", "-b", "-d", "-v"))
_SAFE_FLAGS_WITH_ARG = frozenset(("-X", "-W"))


def _script_of(cmdline: str) -> "str | None":
    """The basename of the script a python command line is RUNNING, or None.

    FAIL CLOSED. The script is the first NON-FLAG token, every flag before it must be one this
    module recognises as harmless, and anything else refuses. Two earlier shapes both leaked:
    scanning for any .py token let `python audit_x.py --script ingest_x.py` forge a beat (R802),
    and then naming `-m`/`-c` as the only dangerous flags let `python - X.py`,
    `python -c"..." X.py` and `python -mpdb X.py` through (R804) - all three demonstrated on
    real spawned processes, and `python -` is this session's own tooling shape. The set of ways
    to make python run something other than its first path argument is not closed, so a
    matcher over that set cannot be either; the allow-list is.

    THE PRICE, STATED HONESTLY. The only form that launches a TRACKED job today is
    `RELAUNCH_GUARD.ps1:25-40`'s `$python jobs/ingest_<x>.py`, and it resolves. An earlier
    version of this comment claimed the long-job shim's `python -u ... <script>` as a second
    measured case; it is not one. `$longJobs` is `@()` and has never held a tracked job, and the
    argv actually preserved at `:101` is `-u -m core.derive_csv`, which this rule REFUSES — `-m`
    means python runs a module, not that path. That refusal is correct and irrelevant here,
    because core.derive_csv is not a tracked ingester. `-u`, `-X` and `-W` are on the list
    because they are harmless, not because anything currently uses them.

    A refused form is reported as "not running", which under-reports rather than mis-attributes.
    That is the safe direction for a beat, and it is NOT loud: the beat says `2/3` and "finished
    or dead" like any other absence. Nothing binds this list to RELAUNCH_GUARD.ps1's argv, so a
    launcher change is a silent coverage loss until someone re-reads both.

    Why refusing is the safe direction here: this feeds only the HEARTBEAT. The guard's own
    relaunch decision lives in RELAUNCH_GUARD.ps1 and reads its own process list, so a refusal
    here under-reports a beat and can never cause a duplicate crawler.

    Basenames, so `jobs/ingest_x.py` and `"E:\\...\\jobs\\ingest_x.py"` agree while
    `my_ingest_x.py` and `ingest_x.pyz` match nothing.
    """
    if not cmdline:
        return None
    try:
        parts = shlex.split(cmdline, posix=False)
    except ValueError:
        return None
    i = 1                                       # [0] is the interpreter
    while i < len(parts):
        tok = parts[i].strip("\"'")
        if tok.startswith("-"):
            if tok in _SAFE_FLAGS:
                i += 1
                continue
            if tok in _SAFE_FLAGS_WITH_ARG:
                i += 2
                continue
            return None                         # unknown flag: refuse, do not scan past it
        return (os.path.basename(tok.replace("\\", "/"))
                if tok.lower().endswith(".py") else None)
    return None


def _alive_jobs_detail() -> "list[dict]":
    """Tracked ingesters actually running, each with the age of its process.

    R799/R457 — A BARE SUBSTRING OVER THE CONCATENATED COMMAND LINES IS NOT LIVENESS. The old
    form joined every python.exe command line into one blob and asked `if t in cmds`. That is
    true when ANY process merely MENTIONS the name — an audit script, an editor, a grep, this
    very query — and it is true for a process in its first second. It matched
    `ingest_istat_sliced.py` about two seconds after the guard relaunched it, INSIDE the nine
    seconds that process lived before its designed preflight exit (esploradati times out at
    TCP:443 and sdmx.istat.it 302-redirects to itself), so the beat CI reads published
    `jobs_alive=3/3` while istat had crawled nothing at all. R457 is "a name match is not
    liveness", and this is that rule reintroduced in the publisher that watches the guard.

    Two changes. A tracked name counts only when it is the SCRIPT a single process is running
    (see `_script_of`), never a mention anywhere in the concatenated blob. And every match
    carries its process id and AGE, because "a process exists" and "a crawler is working" differ
    by exactly the nine seconds that failure lived in.

    THE AGE IS REPORTED, NOT JUDGED. An earlier version of this fix dropped young processes out
    of `jobs_alive` on a 60-second floor, which is wrong: measured over logs/_guard.log, cbs_nl
    is legitimately relaunched 372 times at a 68.2-minute median, and `publish` runs ~2 s after a
    tick — so roughly one beat in six would have called a perfectly healthy crawler dead, and the
    existing "not running" note would then have printed something false. One sample per tick
    cannot separate a restart from a crash loop (R54), so this publishes the fact — pid and age —
    and leaves the verdict to a reader who can look at the job's own log.

    THIS DOES NOT REDDEN CI, AND THAT IS A CHOICE I AM NOT DRESSING UP. Three reviews asked why
    the gate still cannot fail on the R799 condition. Failing on it needs a two-tick signal — the
    same job young on CONSECUTIVE beats, or a changed pid between them — and one sample cannot
    carry that; guessing from one sample is exactly the 60-second floor that had to be reverted.

    I previously wrote that this publisher "keeps no state across ticks", and that was false: it
    could read the PREVIOUS beat it just wrote, and `logs/_guard.log` records every relaunch with
    a timestamp (110 istat relaunches in 24 h, measured). Both signals are free and sitting
    beside this function. Implementing the comparison is real work with its own failure modes,
    and I chose not to bundle it into a change that had already failed review three times — but
    the reason is scope, not impossibility, and pretending otherwise put a wrong claim in a
    comment (R808 #6). Until it exists, this beat CARRIES the fact and asserts no health it
    cannot establish.

    Returns None, never [], when the process table could not be read: "unknown" and "nothing is
    running" are different, and a blind instrument must not read as a clean one.
    """
    try:
        import subprocess
        ps = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "[Console]::OutputEncoding=[Text.Encoding]::UTF8; "
             "Get-CimInstance Win32_Process -Filter \"Name='python.exe'\" | "
             "Select-Object ProcessId, "
             "@{n='AgeS';e={[int]((Get-Date) - $_.CreationDate).TotalSeconds}}, "
             "CommandLine | ConvertTo-Json -Compress"],
            # ENCODING IS NOT OPTIONAL HERE. `text=True` decodes PowerShell's stdout with the
            # ANSI code page, so ONE unrelated process anywhere on the box with a non-ASCII path
            # raises UnicodeDecodeError, the bare except swallows it, and the beat reports
            # jobs_alive=[] while both crawlers are running - a BLIND instrument reading as a
            # clean one. Reproduced: a throwaway process with "u-umlaut" in its path took this
            # function from two live crawlers to zero. This fleet crawls Dutch, Polish and
            # Italian sources. `_emptiness_verdict` below already got this right.
            capture_output=True, timeout=60)
    except Exception:                                        # noqa: BLE001
        return None
    rows = _parse_process_table(ps.stdout, ps.returncode)
    return None if rows is None else _match_tracked(rows)


def _parse_process_table(stdout: bytes, returncode: int) -> "list | None":
    """Raw PowerShell bytes -> rows, or None when the sample is not trustworthy.

    SPLIT OUT SO A TEST CAN DRIVE THE REAL DECODE. The previous version's headline encoding test
    stubbed `subprocess.run`, so the decode it existed to pin never executed and the test passed
    against the broken code too (R804 finding 3). Here the bytes are the argument, so a test can
    hand it the real 0x81 that used to blind the instrument.

    ENCODING IS NOT OPTIONAL. `text=True` decoded PowerShell's stdout with the ANSI code page, so
    ONE unrelated process anywhere on the box with a path outside cp1252 raised
    UnicodeDecodeError, a bare except swallowed it, and the beat reported jobs_alive=[] while
    both crawlers were running - a BLIND instrument reading as a clean one. Demonstrated with a
    path containing U+0141 (UTF-8 C5 81; 0x81 is undefined in cp1252, and an o-umlaut probe
    proves nothing because cp1252 has it). This fleet crawls Dutch, Polish and Italian sources.

    None means UNKNOWN; [] means a successful query that found no python processes. Those are
    different, and collapsing them made a blind sample read as an empty machine.
    """
    if returncode != 0:
        return None
    try:
        data = json.loads(stdout.decode("utf-8", "replace") or "null")
    except Exception:                                        # noqa: BLE001
        return None
    if data is None:                  # a successful query with no rows prints nothing
        return []
    if isinstance(data, dict):        # ConvertTo-Json emits a bare object when there is one row
        return [data]
    return data if isinstance(data, list) else None


def _match_tracked(rows: list) -> "list[dict]":
    """Rows -> the tracked ingesters among them, with pid and age."""
    out = []
    for t in _tracked():
        for p in rows:
            if not isinstance(p, dict):
                continue
            if _script_of(p.get("CommandLine") or "") == t:
                age = p.get("AgeS")
                out.append({"name": t, "pid": p.get("ProcessId"),
                            "age_s": age if isinstance(age, int) and age >= 0 else None})
                break
    return out


def _emptiness_verdict() -> dict:
    """Run the crawl-emptiness audit and carry its verdict in the beat.

    WHY IT RIDES THE HEARTBEAT (R274: name the reader). cbs_nl once fetched 144,000,000
    rows and wrote ZERO for weeks — the signal existed the whole time, in checkpoints on
    this machine, with nobody reading it. An audit only the workstation can see is a log,
    not monitoring; CI reads this beat every day, so the verdict travels to a reader who
    can act. Failure to RUN the audit is reported as unknown, never as clean."""
    import subprocess
    tool = os.path.join(os.path.dirname(os.path.abspath(__file__)), "audit_crawl_emptiness.py")
    # THE INNER TIMEOUT MUST SIT INSIDE THE OUTER ONE (2026-09-07, post-reboot sweep). This was
    # 900 s, while RELAUNCH_GUARD_LOOP.ps1 kills the whole publish at <= 120 s - and this audit
    # is evaluated INSIDE the `body` literal in publish(), BEFORE c.put_object(). So on a cold
    # machine the outer cap fired first and NO beat reached R2 at all: 8 "heartbeat publish
    # EXCEEDED 90s - killed" lines on 2026-09-07 alone, every post-reboot tick among them, while
    # the cloud's daily `--check` reads exactly that object and reds a stale beat. 60 s leaves
    # the publish room to finish; a slow audit now lands as {"ran": False, "error":
    # "TimeoutExpired..."} through the except below - reported as UNKNOWN, never as clean, which
    # is the contract this docstring already states. The beat itself is what must never be lost.
    try:
        r = subprocess.run([sys.executable, tool, "--json"], capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=60)
        reports = json.loads(r.stdout)
        return {"ran": True,
                "fetch_without_write": sum(len(x["empty"]) for x in reports),
                "unreadable": sum(len(x["unreadable"]) for x in reports),
                "detail": {x["source"]: [e[0] for e in x["empty"]][:10] for x in reports}}
    except Exception as e:                                   # noqa: BLE001
        return {"ran": False, "error": f"{type(e).__name__}: {e}"[:200]}


LOGS_LOCAL = os.path.join(ROOT, "logs")
STOP_STARTS = 3          # so many starts in a row that end with such a line: not one bad answer of a publisher
JUST_STARTED_S = 120.0   # the newest start can be a few seconds old when the beat is made, with no line yet
CRASH_SOON_S = 600.0     # a trace counts only when the start ended so soon: a crawler that crashes after hours has worked
_STOP_LINE = re.compile(r"^(?:\[\d\d:\d\d:\d\d\]\s*)?((?:FATAL|REFUSING)\b.*)")


def _tail(path: str) -> list:
    """The last lines with text of a log, [] for none. Only its end is read."""
    try:
        with open(path, "rb") as fh:
            fh.seek(max(0, os.path.getsize(path) - 8192))
            lines = fh.read().decode("utf-8", "replace").splitlines()
    except FileNotFoundError:
        return []
    return [x.rstrip() for x in lines if x.strip()]


def _lasted_s(path: str) -> float:
    """Seconds from the start that the name of the log says (MMdd_HHmm, local time) to the last write of its two logs."""
    err = path[:-len(".log")] + ".err.log"
    end = dt.datetime.fromtimestamp(max(os.path.getmtime(p) for p in (path, err) if os.path.exists(p)))
    month, day, hour, minute = (int(x) for x in re.search(r"_(\d\d)(\d\d)_(\d\d)(\d\d)\.log$", path).groups())
    year = end.year - (month > end.month)                    # started in December, ended in January
    return (end - dt.datetime(year, month, day, hour, minute)).total_seconds()


def _stop_line(path: str) -> "str | None":
    """The line with which this start ended by itself: FATAL, REFUSING, or the error of a crash soon after the start."""
    out, err = _tail(path), _tail(path[:-len(".log")] + ".err.log")
    for lines in (out, err):
        m = _STOP_LINE.match(lines[-1]) if lines else None
        if m:
            return m.group(1)
    # A crawler that prints a trace and works on is not a crash: it lasts longer.
    if any(x.startswith("Traceback (most recent call last)") for x in err) and _lasted_s(path) < CRASH_SOON_S:
        return "crash: " + err[-1].strip()
    return None


def _crawler_stops(logs: "str | None" = None) -> list:
    """The crawlers that stop at each start: [{"job", "line", "starts", "log"}]; [] when none does.

    WHY. A crawler that finds a damaged state file stops before its first request and says so in its log (FATAL; the CBS
    crawler writes REFUSING to the error stream). The guard starts it again at each tick, so it stops again, for weeks, and
    the beat said only "not running: finished or dead". Read here: the last line of the output and of the error log of its
    newest starts, as RELAUNCH_GUARD.ps1 names them. All of the last STOP_STARTS starts (or as many as there are) must end
    so. The newest start is left out only while neither of its logs has a line: a repaired crawler that works writes lines,
    and must not be called stopped for the starts before it. A job with logs/<job>.DONE is retired."""
    logs, now, out = logs or LOGS_LOCAL, dt.datetime.now().timestamp(), []
    names = {e.name: e for e in os.scandir(logs)}
    for script in _tracked():
        if not script.startswith("ingest_"):
            continue                                         # the statcan lane has its own verdict (_lane_problem)
        job = script[len("ingest_"):-len(".py")]
        if job + ".DONE" in names:
            continue
        starts = sorted((e for n, e in names.items() if re.fullmatch(rf"guard_{job}_\d{{4}}_\d{{4}}\.log", n)),
                        key=lambda e: e.stat().st_mtime, reverse=True)[:STOP_STARTS + 1]
        if len(starts) > 1 and now - os.path.getmtime(starts[0].path) < JUST_STARTED_S \
                and not _tail(starts[0].path) and not _tail(starts[0].path[:-len(".log")] + ".err.log"):
            starts = starts[1:]
        found = [_stop_line(e.path) for e in starts[:STOP_STARTS]]
        if found and all(found):
            out.append({"job": job, "line": found[0][:300], "starts": len(found), "log": "logs/" + starts[0].name})
    return out


def _crawler_stops_beat() -> dict:
    """{"stopped": [...]} or {"unreadable": why}: a fault here is never "none has stopped"."""
    try:
        return {"stopped": _crawler_stops()}
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def crawler_stop_lines(beat) -> list:
    """One line in plain words for each crawler that has stopped. The daily check and the daily mail both print these."""
    if not isinstance(beat, dict) or "crawler_stops" not in beat:
        return []                                            # an older publisher: check() says so
    d = beat["crawler_stops"]
    if not isinstance(d, dict) or not isinstance(d.get("stopped"), list):
        return [f"the workstation could not read the crawlers' logs, so a stopped crawler is not seen: {str(d)[:200]}"]
    return [f"the crawler {s['job']} has STOPPED and loads nothing: each of its last {s['starts']} start(s) ended with "
            f"\"{s['line']}\". It does not repair itself. A person must look at {s['log']} on the workstation."
            for s in d["stopped"]]


LANE_PROGRESS_LOCAL = os.path.join(ROOT, "logs", "statcan_lane.progress.json")


def _lane_beat():
    """jobs/statcan_lane.py's progress, as it last wrote it on THIS machine (the lane writes it from
    its work path - every phase boundary and every 500 parts - never from a timer). None when the
    file does not exist; an unreadable file is reported as such, never as absent."""
    try:
        with open(LANE_PROGRESS_LOCAL, encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return None
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def _lane_expected() -> bool:
    """The registry says statcan is served by its lane - so a missing beat is a fault."""
    try:
        from updater import registry                         # noqa: PLC0415
        return any(e.get("source_id") == "statcan" and e.get("served_by") == "lane"
                   for e in registry.load().get("sources", []))
    except Exception:                                        # noqa: BLE001
        return True                  # cannot tell: expect it, so a missing beat is not waved through


def _lane_post_t0() -> "str | None":
    """The registry's post-T0 statcan lane (statcan's `lane_post_t0`, T0 item B3), None when it names none or the
    registry cannot be read (a reader then reports the missing lane - never a healthy one)."""
    try:
        from updater import registry                         # noqa: PLC0415
        for e in registry.load().get("sources", []):
            if e.get("source_id") == "statcan":
                v = e.get("lane_post_t0")
                return v if isinstance(v, str) and v else None
    except Exception:                                        # noqa: BLE001
        return None
    return None


def _lane_name() -> str:
    """The lane that serves statcan NOW, for messages: the pre-T0 lane before T0, the registry's after."""
    from core import cutover                                 # noqa: PLC0415
    return (_lane_post_t0() or "the post-T0 lane (none named)") if cutover.is_cut_over() else "jobs/statcan_lane.py"


def _lane_problem(beat, now) -> "str | None":
    """Why the statcan lane's beat is NOT healthy, or None. The rule is the reporter's own
    (statcan.verdict: dead/wedged past max(2 h, the current cube's estimate x 1.5), or the oldest
    owed release past its SLA) - one predicate, read here because statcan is run_location: local
    and the cloud health gate does not judge it (statcan lane design review, finding 8). A
    quarantine is `partial` there and is NOT a failure here: it needs a human, not a red run.

    AFTER T0 (T0 item B3) the lane is the registry's `lane_post_t0` (jobs/statcan_selfhost_lane.py). The progress
    file is SHARED with the pre-T0 lane, so after T0 it first holds that lane's LAST beat: a beat counts only when
    it carries the post-T0 lane's own marker ("lane": <module>) - the state the machine will really be in between
    T0 and the post-T0 lane's first beat is named for what it is (R1279 rule (b))."""
    from core import cutover                                 # noqa: PLC0415
    if cutover.is_cut_over() and _lane_expected():
        module = _lane_post_t0()
        if module is None:
            return ("the registry names no post-T0 statcan lane (statcan's lane_post_t0) - jobs/statcan_lane.py "
                    "refuses after T0, so statcan has NO refresh path")
        if beat is None:
            return f"no progress file on the workstation - {module} has never run there since T0"
        if "unreadable" in beat:
            return f"its progress file is unreadable ({beat['unreadable']})"
        if beat.get("lane") != module:
            return (f"the progress file is not {module}'s (lane {beat.get('lane')!r}, last beat "
                    f"{beat.get('beat_utc')}): it is the pre-T0 lane's last beat, so {module} has not run since "
                    f"T0 - is it in the live guard (the S13 swap of tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy)?")
    elif beat is None:
        return ("no progress file on the workstation - jobs/statcan_lane.py has never run there, "
                "while the registry says it serves statcan") if _lane_expected() else None
    if "unreadable" in beat:
        return f"its progress file is unreadable ({beat['unreadable']})"
    from updater.errors import DefinitiveError               # noqa: PLC0415
    from updater.strategies.fetchers import statcan as sc    # noqa: PLC0415
    try:
        sc.verdict({"cubes": {}}, beat, now)
    except DefinitiveError as e:
        return str(e)
    return None


SEC_EDGAR_STATUS_LOCAL = os.path.join(ROOT, "logs", "sec_edgar_local.last.json")
SEC_EDGAR_OK_MAX_H = 26.0          # one day plus the 2 h retry spacing: a day whose run never succeeded is late
SEC_EDGAR_RUN_MAX_H = 4.0          # CI's runs take 1-3 min; a run "started" 4 h ago with no end was killed or hung


def _sec_edgar_beat():
    """tools/selfhost/run_sec_edgar_local.ps1's status file on THIS machine: {started, ended, rc, pid,
    last_ok_started}. None when it does not exist; an unreadable file is reported as such, never as absent."""
    try:
        with open(SEC_EDGAR_STATUS_LOCAL, encoding="utf-8") as fh:
            rec = json.load(fh)
    except FileNotFoundError:
        return None
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    return rec if isinstance(rec, dict) else {"unreadable": f"not a JSON object: {type(rec).__name__}"}


def _sec_edgar_problem(rec, now) -> "str | None":
    """Why the self-hosted daily refresh of sec_edgar is NOT healthy, or None. Before T0 it is CI's job
    (sec-edgar-daily) and the local run does nothing, so there is nothing to judge here. After T0 this is its only
    reader (review AR-210: a status file nothing reads is not monitoring)."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return None
    if rec is None:
        return ("no status file - tools/selfhost/run_sec_edgar_local.ps1 has never run on the workstation (is it in "
                "the guard loop? the first run after T0 is manual, with --days)")
    if "unreadable" in rec:
        return f"its status file is unreadable ({rec['unreadable']})"

    def _t(v):
        try:
            d = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
            return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
        except Exception:                                    # noqa: BLE001
            return None
    started, ok = _t(rec.get("started")), _t(rec.get("last_ok_started"))
    if rec.get("ended") is None and started and (now - started).total_seconds() > SEC_EDGAR_RUN_MAX_H * 3600:
        return (f"the run started {rec.get('started')} never ended (killed or hung; pid {rec.get('pid')}) - if that "
                f"pid is gone, logs/sec_edgar_local.lock is stale and the next due tick takes it over")
    if rec.get("ended") is not None and rec.get("rc") != 0:
        return f"the last run (started {rec.get('started')}) exited {rec.get('rc')} - read logs/sec_edgar_local_*.log"
    if ok is None or (now - ok).total_seconds() > SEC_EDGAR_OK_MAX_H * 3600:
        return f"no successful daily run in {SEC_EDGAR_OK_MAX_H:.0f} h (last ok start: {rec.get('last_ok_started')})"
    return None


# THE DAILY MAIL AND GATE AFTER T0 (tools/selfhost/run_daily_gate.ps1; T0 plan B39, C10). If the mail does not go out,
# the mail cannot say so: this verdict crosses to selfhost-watch on GitHub, an off-machine reader.
# BY CHICAGO DAY, NOT BY HOURS SINCE THE LAST MAIL. The mail goes after the small pass, so two good mails can be 30 h
# apart (08:00 one day, 14:00 the next); a 26 h limit would be red on a good day. The rule: the mail of today is there
# from 16:00 on (14:00 at the latest, one tick, and under 110 minutes of time limits), before 16:00 the one of yesterday.
DAILY_GATE_STATUS_LOCAL = os.path.join(ROOT, "logs", "daily_gate.last.json")
DAILY_GATE_BY_HOUR = 16


def _chicago(now):
    """`now` (aware) as Chicago wall time, naive. The US rule is written out (second Sunday of March 08:00Z to first
    Sunday of November 07:00Z), because Windows Python has no time zone data without an extra package."""
    u = now.astimezone(dt.timezone.utc).replace(tzinfo=None)
    mar, nov = dt.datetime(u.year, 3, 1, 8), dt.datetime(u.year, 11, 1, 7)
    start = mar + dt.timedelta(days=(6 - mar.weekday()) % 7 + 7)
    end = nov + dt.timedelta(days=(6 - nov.weekday()) % 7)
    return u - dt.timedelta(hours=5 if start <= u < end else 6)


def _daily_gate_beat():
    """run_daily_gate.ps1's status file on THIS machine, None when absent; unreadable is said, never read as absent."""
    try:
        with open(DAILY_GATE_STATUS_LOCAL, encoding="utf-8-sig") as fh:
            rec = json.load(fh)
    except FileNotFoundError:
        return None
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    return rec if isinstance(rec, dict) else {"unreadable": f"not a JSON object: {type(rec).__name__}"}


def _daily_gate_problem(rec, now) -> "str | None":
    """Why the daily mail and its checks are NOT healthy, or None. Before T0 the workflow updater-daily does them."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return None
    if rec is None:
        return "no status file - tools/selfhost/run_daily_gate.ps1 has never run (is it in the guard loop?)"
    if "unreadable" in rec:
        return f"its status file is unreadable ({rec['unreadable']})"
    local = _chicago(now)
    want = (local if local.hour >= DAILY_GATE_BY_HOUR else local - dt.timedelta(days=1)).strftime("%Y-%m-%d")
    last = str(rec.get("last_sent_day") or "")
    if last < want:
        return (f"no confirmed daily mail for {want} (last: {last or 'never'}; the last try started "
                f"{rec.get('started')}, mail: {rec.get('mail')}) - read logs/daily_gate_*_report_mail.log")
    if rec.get("ended") is not None:
        silent = [str(p.get("name")) for p in rec.get("parts") or [] if p.get("state") not in ("ok", "red")]
        if silent or not rec.get("parts"):
            return f"no answer from: {', '.join(silent) or 'every check'} - read logs/daily_gate_*.log"
    return None


def _health_gate_problem(rec) -> "str | None":
    """The health gate's own RED (a source past its limit, or a fault of the value check).
    Kept apart from _daily_gate_problem: the mail says it every
    day by name, and one late source must not hide "no mail" behind a watch that is always red (R244)."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over() or not isinstance(rec, dict) or rec.get("gate") in (None, "ok"):
        return None
    return (f"the health gate ended {rec.get('gate')} on {rec.get('day')}: a source past its limit, a value fault, or values "
            f"not checked (the daily mail says which)")


# THE CATALOGUE THAT USERS SEE (T0 plan B42, section (i)8). After T0 the origin serves a copy; a nightly swap renews it.
# Which copy is shown, and its age, come from the router and instances.json (tools/selfhost/served_generation.py), so a
# flip back by hand shows too; the swap runner's record adds what it found. Nothing here opens the live catalogue (W5).
LOGS_LOCAL = os.path.join(ROOT, "logs")


def _small_json(name: str) -> dict:
    """{} when absent; {"unreadable": why} when it cannot be read."""
    try:
        with open(os.path.join(LOGS_LOCAL, name), encoding="utf-8-sig") as fh:
            rec = json.load(fh)
    except FileNotFoundError:
        return {}
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{name}: {type(e).__name__}"}
    return rec if isinstance(rec, dict) else {"unreadable": f"{name}: not a JSON object"}


def _catalogue_swap_beat(active=None) -> "dict | None":
    """None before T0. After it: the shown copy (copied_utc, generation, series, waiting) and the runner's record."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return None
    from updater import desktop_passes as dp                 # noqa: PLC0415
    rec, count = _small_json(dp.SWAP_RECORD), _small_json(dp.COUNT_RECORD)
    out = {k: rec.get(k) for k in ("last_good_utc", "night", "new_series", "small_losses", "exit", "hold", "red", "reason")}
    if not rec:
        out["reason"] = "the swap runner has written no record"
    if "unreadable" in rec:                                  # a record that cannot be read may hold a HOLD
        out["red"], out["reason"] = True, f"the swap record is unreadable ({rec['unreadable']})"
    try:
        if active is None:
            sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
            import served_generation                         # noqa: PLC0415
            active = served_generation.active
        act = active()
    except Exception as e:                                   # noqa: BLE001 - said by the problem and by the mail
        out["unreadable"] = f"{type(e).__name__}: {e}"[:200]
        return out
    out.update(copied_utc=act["copied"].strftime("%Y-%m-%dT%H:%M:%SZ"), generation=os.path.basename(act["gen"]),
               series=act["series"],
               waiting=count["series"] - act["series"] if isinstance(count.get("series"), int) else None)
    return out


def _catalogue_swap_problem(rec, now) -> "str | None":
    """Why the catalogue that users see is NOT healthy, or None. Red at two missed nights; at once for a HOLD, a red check
    of the swap (the runner's word), and when the shown copy cannot be told."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return None
    from updater import desktop_passes as dp                 # noqa: PLC0415
    if not isinstance(rec, dict) or "unreadable" in rec:
        return f"cannot tell which copy of the catalogue is shown ({(rec or {}).get('unreadable', 'no record')})"
    if rec.get("hold") or rec.get("red"):
        return f"the swap {'is on HOLD' if rec.get('hold') else 'has a red check'}: {rec.get('reason')}"
    age_h = (now - dt.datetime.fromisoformat(rec["copied_utc"].replace("Z", "+00:00"))).total_seconds() / 3600
    if age_h > dp.SWAP_RED_H:
        return f"the catalogue that users see is {age_h / 24:.1f} days old: {rec.get('reason')}"
    return None


# THE DESKTOP PASSES AFTER T0 (tools/run_local_heavy.ps1; T0 plan B36 and B39). They are then the only updater of most
# sources, and their log lines are read by nobody. Read from the files they write themselves; the lock is only read.
LOGS = os.path.join(ROOT, "logs")
DESKTOP_PASS_FILES = {k: os.path.join(LOGS, "local_heavy." + k) for k in ("lock", "step")}
DESKTOP_PASS_RECORDS = {k: os.path.join(LOGS, f"desktop_pass_{k}.last.json") for k in ("small", "second", "big")}
DESKTOP_PASS_UNITS = os.path.join(LOGS, "desktop_pass_units.json")
DESKTOP_PASS_STEP_MAX_H = 8.0      # Test-LockWedged's own limit (tools/cadence_decision.ps1)


def _pass_file(name: str) -> "list | None":
    """The lines of one of the pass's files, None when it is not there. Any other failure is raised."""
    try:
        with open(DESKTOP_PASS_FILES[name], encoding="utf-8-sig") as fh:
            return [ln.strip() for ln in fh.read().splitlines()]
    except FileNotFoundError:
        return None


def _utc_or_none(v):
    """An ISO time as UTC. PowerShell's 'o' form has 7 decimals; a Python before 3.11 reads at most 6."""
    try:
        d = dt.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", str(v).strip()).replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
    except (TypeError, ValueError):
        return None


def _desktop_pass_beat(now=None) -> dict:
    """{running, lock_utc, step_utc} of the pass that holds the lock. running is None when the lock cannot be judged.
    {"unreadable": ...} when a file is there and cannot be read."""
    try:
        out = {"running": False, "lock_utc": None, "step_utc": None}
        lock = _pass_file("lock")
        if lock is None:
            return out
        try:
            taken = dt.datetime.fromtimestamp(os.path.getmtime(DESKTOP_PASS_FILES["lock"]), dt.timezone.utc)
            pid, ticks = lock[0].split(",")[:2]
            from updater import writer_lock                  # noqa: PLC0415
            st = writer_lock._start_time(int(pid))
            # .NET ticks: 100 ns since 0001-01-01 UTC; 62,135,596,800 s from there to the Unix epoch
            live = st is not None and abs((st + 62_135_596_800) * 10_000_000 - int(ticks)) <= 2 * 10_000_000
        except FileNotFoundError:
            return out                                       # released between the two reads
        except Exception:                                    # noqa: BLE001 - cannot tell
            out["running"] = None
            return out
        if live:
            out.update(running=True, lock_utc=taken.isoformat())
            step = (_pass_file("step") or [""])[0].split(",")
            if len(step) == 3 and step[0] == pid and step[1] == ticks:
                at = _utc_or_none(step[2])
                out["step_utc"] = at.isoformat() if at else None
        return out
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def _desktop_records() -> dict:
    """{"small", "second", "big"}: the record of the last pass of each kind (tools/desktop_pass_plan.ps1), None when it never
    ran, {"unreadable": ...} when the file cannot be read."""
    out = {}
    for name, path in DESKTOP_PASS_RECORDS.items():
        try:
            with open(path, encoding="utf-8-sig") as fh:
                rec = json.load(fh)
            out[name] = rec if isinstance(rec, dict) else {"unreadable": "not a record"}
        except FileNotFoundError:
            out[name] = None
        except Exception as e:                               # noqa: BLE001
            out[name] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    return out


def _progress_unknown(rec) -> bool:
    """Did this pass end without an answer of the progress check (tools/run_local_heavy.ps1: it failed, or its limit ended
    it)? Unknown is never good. A pass that runs, or that was cut, has no end and is judged by its age."""
    return isinstance(rec, dict) and rec.get("ended") is not None and "advanced" in rec and rec["advanced"] is None


def _one_pass_problem(name, rec, now, since, red_hours) -> "str | None":
    """Why the small or the big pass is late, or None. Its last GOOD end must be younger than red_hours: a pass that advanced
    something, also when the clock ended it (D3), or one with nothing due (D1). Before the first good one the time runs from
    `since`, the first day that the updater wrote down. A last pass whose progress is unknown is a problem at once."""
    if isinstance(rec, dict) and "unreadable" in rec:
        return f"the record of the {name} pass cannot be read ({rec['unreadable']})"
    if _progress_unknown(rec):
        return f"the progress of the last {name} pass is unknown (day {rec.get('day')})"
    rec = rec or {}
    ok = _utc_or_none(rec.get("last_ok_ended"))
    at = ok or since
    if at is not None and (now - at).total_seconds() <= red_hours * 3600:
        return None
    last = f"; the last one: day {rec.get('day')}, {rec.get('end') or 'no end'}, {rec.get('why')}" if rec.get("day") else ""
    if ok is None:
        return f"there is no good {name} pass on record{last}"
    return f"the last good {name} pass ended {(now - ok).total_seconds() / 3600:.0f} h ago (allowed: {red_hours} h){last}"


def _desktop_verdicts(records, now, settings=None, units=None) -> dict:
    """The fields of the beat about the passes, from their records and the updater's own lists (updater/pass_plan.py). All
    empty before T0: updater-daily's health gate reads the route then (updater/health.py route_silence)."""
    out = {"desktop_pass_small_problem": None, "desktop_pass_big_problem": None, "desktop_pass_starved_problem": None,
           "desktop_pass_never_finish": [], "desktop_pass_big_unfinished": [], "desktop_pass_big_refused": []}
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return out
    from updater import pass_plan                            # noqa: PLC0415
    if settings is None:
        try:
            settings = pass_plan.load_settings()
        except (OSError, ValueError, KeyError) as e:
            # the launcher refuses the same file, so no pass runs: said now, not after red_hours (the mail prints 160 characters)
            why = "no pass starts: " + (str(e).replace("configs/", "") or type(e).__name__)
            return {**out, "desktop_pass_small_problem": why, "desktop_pass_big_problem": why}
    units = pass_plan.read_units(DESKTOP_PASS_UNITS) if units is None else units
    since = pass_plan.clock(units["since"], "00:00", settings) if units.get("since") else None
    for name in ("small", "big"):
        out[f"desktop_pass_{name}_problem"] = _one_pass_problem(name, records.get(name), now, since,
                                                                settings[name]["red_hours"])
    if not out["desktop_pass_small_problem"] and _progress_unknown(records.get("second")):
        out["desktop_pass_small_problem"] = "the progress of the last turn 2 of the daily sources is unknown"
    if units.get("damaged"):
        out["desktop_pass_starved_problem"] = "logs/desktop_pass_units.json cannot be read: no daily source can be judged"
    else:
        bad = pass_plan.starved(units, now, settings)
        if bad:
            out["desktop_pass_starved_problem"] = (f"{len(bad)} daily source(s) without a finished run on "
                                                   f"{settings['starved_days']} days in a row: "
                                                   + ", ".join(f"{s} ({why})" for s, why in sorted(bad.items())))
    out["desktop_pass_never_finish"] = pass_plan.never_finish(units, now, settings)
    late = pass_plan.big_late(units, now, settings)
    out["desktop_pass_big_unfinished"], out["desktop_pass_big_refused"] = late["unfinished"], late["refused"]
    return out


def _desktop_pass_problem(body, now) -> "str | None":
    """Why the desktop passes are NOT healthy, or None, from the fields of a beat: the lock (a pass that hangs), the three
    verdicts of _desktop_verdicts and the sources that never finish. Nothing to judge before T0."""
    from core import cutover                                 # noqa: PLC0415
    if not cutover.is_cut_over():
        return None
    why = [body[k] for k in ("desktop_pass_small_problem", "desktop_pass_big_problem", "desktop_pass_starved_problem")
           if body.get(k)]
    if body.get("desktop_pass_never_finish"):
        why.append(f"{len(body['desktop_pass_never_finish'])} source(s) stopped before the end in each of the last runs "
                   "(desktop_pass_never_finish; the daily mail names them)")
    rec = body.get("desktop_pass")
    if not isinstance(rec, dict) or "unreadable" in rec:
        why.append(f"the pass's own files cannot be read ({(rec or {}).get('unreadable') if isinstance(rec, dict) else rec})")
        return "; ".join(why)
    taken, limit = _utc_or_none(rec.get("lock_utc")), DESKTOP_PASS_STEP_MAX_H * 3600
    if rec.get("running") and taken and (now - taken).total_seconds() > limit:
        step = _utc_or_none(rec.get("step_utc"))
        if step is None or (now - step).total_seconds() > limit:
            why.append(f"LONG STEP: the running pass opened or closed no unit for {DESKTOP_PASS_STEP_MAX_H:.0f} h, or "
                       f"has no record of its steps (last: {rec.get('step_utc')})")
    return "; ".join(dict.fromkeys(why)) or None


GUS_DBW_DIR = os.path.join(ROOT, "data", "clean_full", "gus_dbw")


def _sending_closed_beat() -> dict:
    """{source: the day} for the crawled sources whose files are not sent now (core/crawl_out.py may_send). Never raises."""
    try:
        from core import crawl_out                           # noqa: PLC0415
        return {s: crawl_out.closed_since(s) for s in sorted(crawl_out.JOBS) if not crawl_out.may_send(s)}
    except Exception as e:                                   # noqa: BLE001 - the beat must go out regardless
        return {"?": f"not known ({type(e).__name__})"}


def _not_prepared_beat() -> dict:
    """{job: its line} for the crawlers that stopped with exit 4 (core/crawl_out.py begin). The guard does not start them
    again, so without this line in the mail they would stand still in silence. Never raises."""
    out = {}
    try:
        from core import crawl_out                           # noqa: PLC0415
        jobs = sorted(crawl_out.JOBS.items())
    except Exception as e:                                   # noqa: BLE001 - the beat must go out regardless
        return {"?": f"not known ({type(e).__name__})"}
    for source, job in jobs:
        try:
            with open(crawl_out.not_prepared_mark(source), encoding="utf-8") as fh:
                out[job] = fh.read(600).strip() or "the mark is empty"
        except FileNotFoundError:
            pass
        except Exception as e:                               # noqa: BLE001 - the beat must go out regardless
            out[job] = f"its mark could not be read ({type(e).__name__})"
    return out


def _gus_dbw_beat(gus_dir: "str | None" = None) -> dict:
    """gus_dbw's owed publishes and guard refusals (jobs/gus_dbw_refresh.publish_summary) for the daily
    digest. The digest runs on CI, where data/ is absent, so without this the owed/refused lines could
    never reach the owner (R1938). Never raises: a fault is `unreadable`, never "0 owed"."""
    try:
        from jobs.gus_dbw_refresh import publish_summary     # noqa: PLC0415
        from core import crawl_out                           # noqa: PLC0415
        return publish_summary(gus_dir or crawl_out.out_dir("gus_dbw"))
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        return {"measured_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                "unreadable": f"{type(e).__name__}: {e}"[:200]}


def _local_publish_beat(work: "str | None" = None) -> dict:
    """status.json of tools/publish_local_crawl.py --round for each locally crawled source, for the daily mail
    (updater/send_digest.py local_publish_lines). /v1/guard-heartbeat copies none of it. Never raises; an absent or
    unreadable file is said, never "nothing waits"."""
    from updater import writer_lock                          # noqa: PLC0415
    out = {}
    for src in writer_lock.LOCAL_CRAWLS:
        try:
            with open(os.path.join(work or writer_lock.LOCAL_PUBLISH_WORK, src, "status.json"), encoding="utf-8") as fh:
                s = json.load(fh)
            # Every refused table by its name, the ten first ones also with the reason: a table that no person can allow
            # (two rows for one key and date) must not wait unseen.
            s["refused_more"] = sorted(s.get("refused") or {})[10:]
            s["refused"] = dict(sorted((s.get("refused") or {}).items()))
            for k in ("refused", "held"):                    # the mail explains ten; the file on this machine has them all
                s[k + "_n"] = len(s.get(k) or {})
                s[k] = {t: str(w)[:120] for t, w in list((s.get(k) or {}).items())[:10]}
            for k in ("not_in_search", "names_to_clear"):
                s[k + "_n"] = len(s.pop(k, None) or [])
            new = s.get("new") or {}
            new["refused_n"] = len(new.get("refused") or {})
            new["refused"] = {t: str(w)[:120] for t, w in list((new.get("refused") or {}).items())[:10]}
            out[src] = s
        except FileNotFoundError:
            out[src] = {"absent": True}
        except Exception as e:                               # noqa: BLE001 - the beat must go out regardless
            out[src] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    return out


NOTICES_STATUS_LOCAL = os.path.join(ROOT, "logs", "notices.last.json")
NOTICES_QUEUE_LOCAL = os.path.join(ROOT, "data", "_maintenance", "queue.jsonl")
NOTICES_ITEMS_MAX = 10


def _notices_beat():
    """The publisher-notice watch for the daily digest (docs/maintenance/SOURCE_NOTICES.md): the runner's status
    file (tools/selfhost/run_notices.ps1) and the queue's NEW items, best score first. The digest runs on CI and
    cannot see this machine, so the beat carries it. /v1/guard-heartbeat copies none of it (that route serves
    whitelisted counts only), so the titles stay off the public surface. Never raises: a fault is reported as
    `unreadable`, never as an empty queue."""
    out = {"run": None, "new": 0, "broken": 0, "items": []}
    try:
        with open(NOTICES_STATUS_LOCAL, encoding="utf-8-sig") as fh:
            rec = json.load(fh)
        out["run"] = rec if isinstance(rec, dict) else {"unreadable": "not a JSON object"}
    except FileNotFoundError:
        pass
    except Exception as e:                                   # noqa: BLE001
        out["run"] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    # EVERYTHING that touches queue lines is inside the guard, and the sort keys are coerced: a line with
    # score "5" beside score 3, or mixed-type found_utc, raised TypeError in sort() below the old guard and
    # stopped the whole beat - the watchdog - until the line was removed (review AR-436, R1810).
    def _num(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return 0.0
    try:
        try:
            import maintenance_queue as mq                   # noqa: PLC0415 - run as a script from tools/
        except ImportError:
            from tools import maintenance_queue as mq        # noqa: PLC0415
        new = [d for d in mq.load(NOTICES_QUEUE_LOCAL).values()
               if isinstance(d, dict) and d.get("status") == "new"]
        out["new"] = len(new)
        out["broken"] = sum(1 for d in new if d.get("kind") == "feed_broken")
        new.sort(key=lambda d: (-_num(d.get("score")), str(d.get("found_utc") or "")))
        out["items"] = [{"publisher_id": str(d.get("publisher_id") or ""), "kind": str(d.get("kind") or ""),
                         "score": _num(d.get("score")), "title": str(d.get("title") or "")[:120],
                         "link": str(d.get("link") or "")[:300]}
                        for d in new[:NOTICES_ITEMS_MAX]]
    except (Exception, SystemExit) as e:                     # noqa: BLE001 - load() exits on a bad line
        out.update(new=0, broken=0, items=[], unreadable=f"queue: {type(e).__name__}: {e}"[:200])
    return out


RELEASE_WATCH_RECORD_LOCAL = os.path.join(ROOT, "data", "_release_watch", "record.json")
RELEASE_WATCH_STATUS_LOCAL = os.path.join(ROOT, "logs", "release_watch.last.json")


def _release_watch_beat():
    """body["release_watch"] (updater/release_watch.py beat_value): the release watch's record, scrubbed of gated
    ids, plus its runner's status file, for the CI digest, which applies the rules against its own state.db. It
    only READS two small files; the probes run in tools/selfhost/run_release_watch.ps1, never in the tick.
    /v1/guard-heartbeat copies none of it (that route serves whitelisted counts only). Never raises, and catches
    BaseException: a fault in one section must not stop the beat (R1810). Any fault, a corrupt record or one over
    the size cap is {"unreadable": ...}, never a partial record."""
    try:
        from updater import release_watch as rw              # noqa: PLC0415
        return rw.beat_value(RELEASE_WATCH_RECORD_LOCAL, RELEASE_WATCH_STATUS_LOCAL)
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def _list_renewal_beat():
    """body["list_renewal"] (updater/list_renewal.py beat_value): the tables that the publishers have and we do not, and
    the date of each list. It reads one small file. Any fault is {"unreadable": ...}: the beat must go out regardless."""
    try:
        from updater import list_renewal                     # noqa: PLC0415
        return list_renewal.beat_value()
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def _store_audit_beat():
    """body["store_audit"] (updater/store_audit.py beat_value): which files of our own store cannot be read, and the date
    of each look; nothing before the switch. It reads one small file and no store file. Any fault is {"unreadable": ...}."""
    try:
        from updater import store_audit                      # noqa: PLC0415
        return store_audit.beat_value()
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


LAUNCHER_WATCHDOG_DIR = r"F:\launcher_watchdog"
LW_MAX_AGE_MIN = 30.0      # the hook starts one look per guard tick (5 min); six missed ticks is not a slow tick
LW_ATTENTION = ("GAVE-UP", "cannot-tell", "bad-stamp", "no-write", "launch-failed", "disagree", "alive-stale")


def _lw_age_min(utc, now):
    try:
        t = dt.datetime.fromisoformat(str(utc).replace("Z", "+00:00"))
        t = t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
        return (now - t).total_seconds() / 60.0
    except (TypeError, ValueError):
        return None


def _launcher_watchdog_beat(now=None) -> dict:
    """The launcher watchdog's state, for the beat (review AR-481: a heartbeat nobody off the machine reads is a log).

    The watchdog (F:\\launcher_watchdog\\launcher_watchdog.ps1, outside this repo) relaunches the workstation's other
    log-on loops - IpGuard, HfRunner, HfRunnerDaily, HfDailyDispatch, EconSlotDispatch - from RELAUNCH_GUARD.ps1's tick.
    Two files say how it is doing: status.json (written by the watchdog after every look: {utc, look, summary,
    targets: {name: {state, since}}}) and hook.status (written by the guard's hook every tick: "<utc> <started |
    missing | sha-mismatch | failed> <detail>"). This reads both and names what needs a person, judged HERE on the
    machine at publish time so a reader needs no clock arithmetic. Never raises.

    Neither file = the watchdog is not installed: {"installed": False}, and no problem (nothing to watch yet). Once
    either exists, an absent or unreadable other one IS a problem, never a clean read.
    """
    now = now or dt.datetime.now(dt.timezone.utc)
    out = {"installed": False, "status": None, "hook": None, "problems": []}
    try:
        st_path = os.path.join(LAUNCHER_WATCHDOG_DIR, "status.json")
        hk_path = os.path.join(LAUNCHER_WATCHDOG_DIR, "hook.status")
        try:
            with open(st_path, encoding="utf-8-sig") as fh:
                st = json.load(fh)
            out["status"] = st if isinstance(st, dict) else {"unreadable": "not a JSON object"}
        except FileNotFoundError:
            pass
        except Exception as e:                               # noqa: BLE001
            out["status"] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
        try:
            with open(hk_path, encoding="utf-8-sig") as fh:
                parts = fh.read().strip().split(" ", 2)
            out["hook"] = ({"utc": parts[0], "state": parts[1], "detail": parts[2] if len(parts) > 2 else ""}
                           if len(parts) >= 2 else {"unreadable": "not '<utc> <state> [detail]'"})
        except FileNotFoundError:
            pass
        except Exception as e:                               # noqa: BLE001
            out["hook"] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
        out["installed"] = out["status"] is not None or out["hook"] is not None
        if out["installed"]:
            out["problems"] = _launcher_watchdog_problems(out["status"], out["hook"], now)
    except Exception as e:                                   # noqa: BLE001 - the beat must go out regardless
        out["problems"] = [f"could not be read ({type(e).__name__}: {str(e)[:160]})"]
    return out


def _launcher_watchdog_problems(st, hk, now) -> list:
    """What needs a person, one line each; [] = healthy. GAVE-UP, CANNOT TELL (one launcher or the whole process
    list), a stale look (a look that hangs keeps the lock, and every later copy leaves silently - only the age shows
    it) and a hook that did not start the watchdog (a hash that no longer matches the pinned one, a missing file)."""
    p = []
    if hk is None:
        p.append("hook.status is missing: the guard hook has never run (or was removed and status.json is left over)")
    elif "unreadable" in hk:
        p.append(f"hook.status is unreadable ({hk['unreadable']})")
    else:
        age = _lw_age_min(hk.get("utc"), now)
        if age is None or age > LW_MAX_AGE_MIN:
            p.append("the guard hook last ran " + ("at an unreadable time" if age is None else f"{age:.0f} min ago")
                     + " (hook removed, or the guard loop is not ticking)")
        if hk.get("state") != "started":
            p.append(f"the guard hook did not start the watchdog: {hk.get('state')} {hk.get('detail') or ''}".rstrip()
                     + (" - the installed file is not the reviewed one; reinstall after review"
                        if hk.get("state") == "sha-mismatch" else ""))
    if st is None:
        p.append("status.json is missing: the watchdog has never finished a look")
        return p
    if "unreadable" in st:
        p.append(f"status.json is unreadable ({st['unreadable']})")
        return p
    age = _lw_age_min(st.get("utc"), now)
    if age is None or age > LW_MAX_AGE_MIN:
        p.append("the last finished look is " + ("undated" if age is None else f"{age:.0f} min old")
                 + " (a look that hangs holds the lock, and every later copy leaves silently)")
    look = st.get("look")
    if look and look != "ok":
        p.append({"STOP": "paused: the watchdog's STOP file is present",
                  "CANNOT-TELL-processes": "CANNOT TELL: the last look could not trust the process list; nothing done",
                  "ERROR": "the last look stopped on an error (watchdog.log has it)"}.get(look, f"the last look: {look}"))
    targets = st.get("targets") if isinstance(st.get("targets"), dict) else {}
    for name, t in sorted(targets.items()):
        state = t.get("state") if isinstance(t, dict) else None
        if state in LW_ATTENTION:
            p.append(f"{name} {state} since {t.get('since') or '?'}")
    return p


def _stall_summary():
    """The scheduler-stall check's last evaluation (tools/scheduler_stall.py), from its local state file."""
    try:
        import scheduler_stall                               # noqa: PLC0415
        return scheduler_stall.summary_for_beat()
    except Exception as e:                                   # noqa: BLE001
        return {"unreadable": f"{type(e).__name__}: {e}"[:200]}


def _stall_tick(started: float) -> str:
    """Run the scheduler-stall check (it warns the owner when GitHub stops creating the scheduled updater
    runs - review AR-362; in SHADOW mode, the default, it only records the mail it would send - R1661). Called
    AFTER the beat is published, so a slow GitHub can cost this check, never the beat. `started` is when this
    publish began: the loop kills it at 90 s and the check budgets against that. It evaluates at most every
    30 min and never raises."""
    try:
        import scheduler_stall                               # noqa: PLC0415
        return scheduler_stall.tick(started=started)
    except Exception as e:                                   # noqa: BLE001
        return f"scheduler-stall: could not run ({type(e).__name__}: {str(e)[:160]})"


def publish(stall_check: bool = False) -> int:
    """stall_check: also run tools/scheduler_stall.py after the PUT. `--publish` (the guard loop) turns it on;
    a direct call does not, so a test of the beat never reaches GitHub or mail."""
    import time                                              # noqa: PLC0415
    started = time.monotonic()
    # `jobs_alive` keeps its meaning - the tracked ingesters PRESENT - so every existing reader
    # is unchanged. What was missing is why `3/3` could be published while istat_sliced was
    # exiting after nine seconds (R799): the beat carried no way to tell a crawl from a
    # relaunch. `jobs_detail` adds the pid and age of each one, and `table_ok` says whether the
    # process table was readable at all, so a blind sample can never be read as an empty
    # machine.
    detail = _alive_jobs_detail()
    body = {
        "utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "host": socket.gethostname(),
        "jobs_alive": [d["name"] for d in (detail or [])],
        "jobs_detail": detail or [],
        "table_ok": detail is not None,
        "relaunch_window_s": RELAUNCH_WINDOW_S,
        "tracked": list(_tracked()),
        "emptiness": _emptiness_verdict(),
        "statcan_lane": _lane_beat(),
    }
    # THE LANE'S VERDICT, for the public route (T0 item B3; the sec_edgar shape): None before T0 - CI's R2 --check
    # judges the pre-T0 lane from `statcan_lane` itself until T0 switches it off, and from S4 to S13 that lane is
    # paused on purpose (T0 plan) - and after T0 the post-T0 lane's problem, or None when it is healthy. A verdict
    # that cannot be computed is a problem, never None; the beat goes out regardless.
    from core import cutover as _cutover                     # noqa: PLC0415
    try:
        body["statcan_lane_problem"] = (_lane_problem(body["statcan_lane"], dt.datetime.now(dt.timezone.utc))
                                        if _cutover.is_cut_over() else None)
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["statcan_lane_problem"] = f"could not judge the statcan lane: {type(e).__name__}: {e}"[:300]
    sec = _sec_edgar_beat()
    body["sec_edgar_local"] = sec
    # judged here as well as in check(): the public route carries only this verdict, never the record
    body["sec_edgar_local_problem"] = _sec_edgar_problem(sec, dt.datetime.now(dt.timezone.utc))
    body["desktop_pass"] = _desktop_pass_beat()
    body["desktop_passes"] = _desktop_records()
    try:
        _now = dt.datetime.now(dt.timezone.utc)
        body.update(_desktop_verdicts(body["desktop_passes"], _now))
        body["desktop_pass_problem"] = _desktop_pass_problem(body, _now)
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["desktop_pass_problem"] = f"could not judge the desktop pass: {type(e).__name__}: {e}"[:300]
    try:
        gate = _daily_gate_beat()
        body["daily_gate"] = gate
        body["daily_gate_problem"] = _daily_gate_problem(gate, dt.datetime.now(dt.timezone.utc))
        body["health_gate_problem"] = _health_gate_problem(gate)
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["daily_gate_problem"] = f"could not judge the daily mail: {type(e).__name__}: {e}"[:300]
    try:
        swap = _catalogue_swap_beat()
        body["catalogue_swap"] = swap
        body["catalogue_swap_problem"] = _catalogue_swap_problem(swap, dt.datetime.now(dt.timezone.utc))
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["catalogue_swap_problem"] = f"could not judge the catalogue swap: {type(e).__name__}: {e}"[:300]
    try:
        body["notices"] = _notices_beat()
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["notices"] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    try:
        body["release_watch"] = _release_watch_beat()
    except BaseException as e:                               # noqa: BLE001 - the beat must go out regardless
        body["release_watch"] = {"unreadable": f"{type(e).__name__}: {e}"[:200]}
    body["list_renewal"] = _list_renewal_beat()
    body["store_audit"] = _store_audit_beat()
    # the launcher watchdog's own state; /v1/guard-heartbeat copies none of it (that route serves whitelisted counts)
    body["launcher_watchdog"] = _launcher_watchdog_beat()
    body["gus_dbw"] = _gus_dbw_beat()
    body["local_publish"] = _local_publish_beat()
    body["crawlers_not_prepared"] = _not_prepared_beat()
    body["sending_closed"] = _sending_closed_beat()
    body["crawler_stops"] = _crawler_stops_beat()
    if stall_check:
        body["scheduler_stall"] = _stall_summary()
    data = json.dumps(body, indent=2).encode("utf-8")
    from core import cutover                                 # noqa: PLC0415
    if cutover.is_cut_over():
        # AFTER T0 the beat goes where /v1/guard-heartbeat reads it: the self-hosted store (R2 is frozen, and
        # its write key is revoked). A status key: the live checkout, but not the updater's writer lock.
        from updater.blob import SelfhostBlob                # noqa: PLC0415
        SelfhostBlob().put_atomic(KEY, data)
    else:
        c = r2_util.client(write=True)
        c.put_object(Bucket=BUCKET, Key=KEY, Body=data, ContentType="application/json")
    print(f"published {KEY}: {body['utc']} host={body['host']} "
          + (f"jobs_alive={len(body['jobs_alive'])}/{len(body['tracked'])}" if detail is not None
             else "jobs_alive=UNKNOWN (process table unreadable)"))
    if stall_check:
        print(_stall_tick(started))
    return 0


def check(max_age_min: float, local: bool = False) -> int:
    """The full check, names included. From R2 (before T0, CI), or with local=True from the self-hosted store
    on this machine (after T0: the beat's full text, which the public route does not carry)."""
    try:
        if local:
            from updater.blob import SelfhostBlob            # noqa: PLC0415
            raw = SelfhostBlob().get(KEY)
            if raw is None:
                raise FileNotFoundError(KEY)
        else:
            raw = r2_util.client().get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    except Exception as e:                                   # noqa: BLE001
        # ABSENT IS NOT HEALTHY, but it is also not proof of an outage — it is proof the
        # instrument was never installed. Say which, so nobody reads a missing file as a pass.
        print(f"GUARD HEARTBEAT ABSENT ({type(e).__name__}) — {KEY} has never been published. "
              f"The workstation route is UNINSTRUMENTED, not proven healthy.")
        return 1
    try:
        body = json.loads(raw.decode("utf-8"))
        beat = dt.datetime.fromisoformat(body["utc"])
    except Exception as e:                                   # noqa: BLE001
        print(f"GUARD HEARTBEAT UNREADABLE ({type(e).__name__}): {raw[:200]!r}")
        return 1
    if beat.tzinfo is None:
        beat = beat.replace(tzinfo=dt.timezone.utc)
    age = (dt.datetime.now(dt.timezone.utc) - beat).total_seconds() / 60.0
    alive, tracked = body.get("jobs_alive") or [], body.get("tracked") or []
    detail = body.get("jobs_detail")
    detail = detail if isinstance(detail, list) else []
    table_ok = body.get("table_ok", True)          # older beats have no such field
    where = (f"host={body.get('host','?')} jobs_alive={len(alive)}/{len(tracked)}"
             if table_ok else
             f"host={body.get('host','?')} jobs_alive=UNKNOWN (process table unreadable)")

    if age > max_age_min:
        print(f"GUARD HEARTBEAT STALE: last tick {beat.isoformat()} "
              f"({age:.1f} min ago > {max_age_min:.0f}) — {where}")
        # no count here: it went stale at 17 while the registry grew to 30 (2026-09-29)
        print("  The workstation watchdog is not ticking. The run_location=local sources "
              "(tools/_list_local_sources.py lists them) have NO other update path; "
              "nothing else in CI will notice this.")
        return 1

    emp = body.get("emptiness") or {}
    if emp.get("ran") and emp.get("fetch_without_write"):
        print(f"CRAWL EMPTINESS DEFECT: {emp['fetch_without_write']} unit(s) are FETCHING AND "
              f"WRITING NOTHING — {emp.get('detail')}")
        print("  This is the cbs_nl class (144,000,000 rows fetched, 0 written, for weeks). "
              "Read that unit's parser before letting the crawl continue.")
        return 1
    if emp and not emp.get("ran"):
        print(f"  NOTE: crawl-emptiness audit did NOT run on the workstation "
              f"({emp.get('error')}) — emptiness is UNKNOWN this tick, not clean.")

    # A beat WITHOUT the key comes from a publisher older than the lane (the workstation's checkout
    # has not been updated): it cannot report the lane either way, so it is named, not failed. A
    # beat WITH the key and a null value is a new publisher saying the lane never ran - a fault.
    lane_bad = (_lane_problem(body["statcan_lane"], dt.datetime.now(dt.timezone.utc))
                if "statcan_lane" in body else None)
    if "statcan_lane" not in body:
        print("  NOTE: this beat predates the statcan lane (no `statcan_lane` field) - the "
              "workstation's checkout of tools/guard_heartbeat.py is older than the lane, so the "
              "lane is UNMONITORED from CI until it is updated.")
    # THE SCHEDULER-STALL ALARM (tools/scheduler_stall.py) warns from the workstation when GitHub stops creating
    # the updater runs (in shadow mode, the default, it records the mail and sends nothing). Whether it is ARMED is
    # judged by its OWN step (--check-stall-armed, AR-366), never here: a lasting "not armed" in this step would
    # hide a later dead watchdog behind it. This only prints its verdict.
    stall = body.get("scheduler_stall")
    if isinstance(stall, dict) and stall.get("last_verdict") in ("stalled", "unknown"):
        print(f"  NOTE: the workstation's scheduler-stall check ({stall.get('mode') or 'send'} mode) reads "
              f"{stall.get('last_verdict')} (writers {stall.get('stalled')}, evaluated "
              f"{stall.get('last_evaluated_utc')}, alert {'recorded' if stall.get('mode') == 'shadow' else 'mailed'}: "
              f"{bool(stall.get('alert_active'))})")
    # THE LAUNCHER WATCHDOG is printed, never failed: it keeps the workstation's hf and IP loops alive, not an econ
    # source, so it must not redden the econ updater's gate. The daily digest carries the same lines to the owner.
    lw = body.get("launcher_watchdog")
    if isinstance(lw, dict) and lw.get("installed"):
        for line in lw.get("problems") or []:
            print(f"  NOTE: LAUNCHER WATCHDOG: {line}")
    sec_bad = (_sec_edgar_problem(body["sec_edgar_local"], dt.datetime.now(dt.timezone.utc))
               if "sec_edgar_local" in body else None)
    if "sec_edgar_local" not in body:
        print("  NOTE: this beat predates the sec_edgar local run (no `sec_edgar_local` field) - the "
              "workstation's checkout of tools/guard_heartbeat.py is older, so that run is UNMONITORED until it is "
              "updated.")
    pass_bad = (_desktop_pass_problem(body, dt.datetime.now(dt.timezone.utc))
                if "desktop_pass" in body else None)
    if body.get("desktop_pass_big_unfinished"):
        print(f"  NOTE: big sources due and not finished on 3 nights: {', '.join(body['desktop_pass_big_unfinished'])}; refused "
              f"by the start gate each night: {', '.join(body.get('desktop_pass_big_refused') or []) or 'none'}")
    if pass_bad:
        print(f"DESKTOP PASS: {pass_bad}")
        print("  After T0 tools/run_local_heavy.ps1 (the guard loop) is the updater of every source without a lane or "
              "a runner of its own. Read the newest logs/local_heavy_*.log and local_heavy_updater_*.log.")
    gate_bad = (_daily_gate_problem(body["daily_gate"], dt.datetime.now(dt.timezone.utc))
                if "daily_gate" in body else body.get("daily_gate_problem"))
    if gate_bad:
        print(f"DAILY MAIL AND GATE: {gate_bad}")
        print("  After T0 tools/selfhost/run_daily_gate.ps1 (the guard loop) is the only sender of the daily report.")
    swap_bad = (_catalogue_swap_problem(body["catalogue_swap"], dt.datetime.now(dt.timezone.utc))
                if "catalogue_swap" in body else body.get("catalogue_swap_problem"))
    if swap_bad:
        print(f"CATALOGUE SWAP: {swap_bad}")
        print("  New series and dates reach users only through the nightly swap (tools/selfhost/run_catalogue_swap.ps1).")
    if body.get("health_gate_problem"):
        print(f"  NOTE: HEALTH GATE: {body['health_gate_problem']}")
    if sec_bad:
        # printed now, failed below: the lane's verdict is still read and printed (two faults, two lines)
        print(f"SEC_EDGAR LOCAL RUN: {sec_bad}")
        print("  After T0 sec_edgar is refreshed ONLY by tools/selfhost/run_sec_edgar_local.ps1 (the guard loop); "
              "every day it misses widens the next scan window, up to the 120-day refusal.")
    stops = crawler_stop_lines(body)                         # printed now, failed below, as sec_bad
    for line in stops:
        print(f"CRAWLER STOPPED: {line}")
    if "crawler_stops" not in body:
        print("  NOTE: this beat has no `crawler_stops` field - the workstation's checkout of tools/guard_heartbeat.py is "
              "older, so a crawler that stops at each start is not seen until it is updated.")
    if lane_bad:
        print(f"STATCAN LANE: {lane_bad}")
        print(f"  statcan is refreshed and served ONLY by {_lane_name()} (a guard job); nothing "
              "else in CI judges a run_location=local source.")
        return 1
    if sec_bad or stops or pass_bad or gate_bad or swap_bad:
        return 1

    print(f"guard heartbeat OK: {age:.1f} min old ({beat.isoformat()}) — {where}"
          + (f", emptiness clean ({emp.get('fetch_without_write', 0)} defect units)"
             if emp.get("ran") else ""))
    # The ages, under the line they annotate. This is the half R799 found missing: `3/3` was
    # published every tick while istat_sliced exited after nine seconds, and nothing in the beat
    # let a reader see it. A job restarted within the last guard tick is FLAGGED, not judged —
    # cbs_nl is legitimately relaunched every ~68 min, so this fires on a healthy crawler about
    # one beat in six, and calling that dead is a worse lie than the one being fixed.
    window = body.get("relaunch_window_s", RELAUNCH_WINDOW_S)
    young = [d for d in detail
             if isinstance(d, dict) and isinstance(d.get("age_s"), int) and d["age_s"] < window]

    def _age(d):
        a = d.get("age_s")
        return f"{a}s" if isinstance(a, int) else "age unknown"

    if detail:
        print("  jobs: " + ", ".join(f"{d.get('name')} (pid {d.get('pid')}, {_age(d)})"
                                     for d in detail if isinstance(d, dict)))
    if young:
        # ONE LINE, not a paragraph. istat_sliced is relaunched on a 5.3-minute median (n=1,642),
        # so this fires on essentially every run; a lecture repeated for ever is how a signal
        # stops being read, which is the failure that let a 44-day red streak go unexamined.
        # The ages above are the information; this only says which one to look at.
        print(f"  restarted within the last guard tick ({window}s): "
              + ", ".join(f"{d.get('name')} {_age(d)} ago" for d in young)
              + " — read that job's log; one sample cannot tell a relaunch from a crash loop.")

    if not table_ok:
        print("  NOTE: the workstation could not read its own process table, so job liveness is "
              "UNKNOWN this tick, not empty. An unreadable instrument is not a clean one.")
    elif tracked and len(alive) < len(tracked):
        # The loop is alive but not doing its job — a different failure from a dead loop, and
        # one a bare timestamp would hide. Reported, not failed: a crawler that has FINISHED is
        # legitimately absent, and this tool cannot tell finished from dead.
        missing = [t for t in tracked if t not in alive]
        print(f"  NOTE: watchdog alive but {len(missing)} tracked job(s) not running: "
              f"{', '.join(missing)} — finished or dead, this cannot distinguish them.")
    return 0


def check_url(url: str, max_age_min: float, require_sec_edgar: bool = False, require_statcan: bool = False,
              require_desktop_pass: bool = False, require_daily_gate: bool = False,
              require_catalogue_swap: bool = False) -> int:
    """The OFF-MACHINE check after T0: read the beat through the public /v1/guard-heartbeat route (the edge,
    then the workstation's origin), which serves only its timestamp and counts. Every failure to get a fresh
    beat is a failure - a workstation that is down answers "unavailable", and that is exactly the outage this
    exists to catch (R1210: T0 switches off updater-daily's --check, the beat's only reader)."""
    import urllib.request                                    # noqa: PLC0415
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "guard-heartbeat-check"})
        with urllib.request.urlopen(req, timeout=60) as r:   # noqa: S310 - a fixed https URL from the workflow
            body = json.loads(r.read().decode("utf-8"))
    except Exception as e:                                   # noqa: BLE001
        print(f"GUARD HEARTBEAT UNREACHABLE via {url} ({type(e).__name__}: {str(e)[:160]}) - the workstation "
              f"origin is down or the beat is absent; either way the watchdog is not proven alive.")
        return 1
    try:
        beat = dt.datetime.fromisoformat(body["utc"])
    except Exception as e:                                   # noqa: BLE001
        print(f"GUARD HEARTBEAT UNREADABLE via {url} ({type(e).__name__}): {str(body)[:200]}")
        return 1
    if beat.tzinfo is None:
        beat = beat.replace(tzinfo=dt.timezone.utc)
    age = (dt.datetime.now(dt.timezone.utc) - beat).total_seconds() / 60.0
    jobs = f"jobs_alive={body.get('jobs_alive')}/{body.get('jobs_tracked')}" if body.get("table_ok") else \
        "jobs_alive=UNKNOWN (process table unreadable)"
    if age > max_age_min:
        print(f"GUARD HEARTBEAT STALE: last tick {beat.isoformat()} ({age:.1f} min ago > {max_age_min:.0f}) - {jobs}")
        return 1
    faults = 0                       # all of them are printed, not only the first: one red pass must not hide "no daily mail"
    if body.get("emptiness_ran") and body.get("fetch_without_write"):
        print(f"CRAWL EMPTINESS DEFECT: {body['fetch_without_write']} unit(s) are fetching and writing nothing "
              f"(the names are on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("sec_edgar_local_ok") is False:
        print("SEC_EDGAR LOCAL RUN NOT HEALTHY: the self-hosted daily refresh of sec_edgar failed, is late or was "
              "killed (the reason is on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if "sec_edgar_local_ok" not in body or body.get("sec_edgar_local_ok") is None:
        if require_sec_edgar:
            # t0_ready's gate: after T0 this route is the sec_edgar run's only off-machine reader (AR-210 round 2)
            print("SEC_EDGAR LOCAL RUN UNREPORTED: the route or the workstation's publisher is older than the "
                  "sec_edgar local run - deploy the worker route and pull the live checkout before T0")
            faults += 1
        else:
            print("  NOTE: the route or the workstation's publisher is older than the sec_edgar local run - that run is "
                  "UNMONITORED from here until both are updated.")
    # THE STATCAN LANE (T0 item B3; R1279 rule (c): the post-T0 reader reports the lane). true = healthy, or it is
    # before T0; false = the post-T0 lane is dead, wedged, blocked or behind; null = an older route or publisher.
    if body.get("statcan_lane_ok") is False:
        print("STATCAN LANE NOT HEALTHY: the post-T0 statcan lane (jobs/statcan_selfhost_lane.py) is dead, wedged, "
              "blocked or behind (the reason is on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("statcan_lane_ok") is None:
        if require_statcan:
            print("STATCAN LANE UNREPORTED: the route or the workstation's publisher is older than T0 item B3 - deploy "
                  "the worker route and pull the live checkout before T0")
            faults += 1
        else:
            print("  NOTE: the route or the workstation's publisher is older than T0 item B3 - the statcan lane is "
                  "UNMONITORED from here until both are updated.")
    # THE DESKTOP PASS (T0 item B36), the same three answers.
    if body.get("desktop_pass_ok") is False:
        print("DESKTOP PASS NOT HEALTHY: the updater pass on the workstation advanced nothing twice in a row, is late, "
              "or stands on one unit (the reason is on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("desktop_pass_ok") is None:
        if require_desktop_pass:
            print("DESKTOP PASS UNREPORTED: the route or the workstation's publisher is older than T0 item B36 - deploy "
                  "the worker route and pull the live checkout before T0")
            faults += 1
        else:
            print("  NOTE: the route or the workstation's publisher is older than T0 item B36 - the desktop pass is "
                  "UNMONITORED from here until both are updated.")
    # THE DAILY MAIL AND GATE (T0 item B39), the same three answers. The health gate's own red is a note: the mail
    # names those sources (_health_gate_problem).
    if body.get("health_gate_ok") is False:
        print("  NOTE: the health gate is red on the workstation; the daily mail names the sources.")
    if body.get("daily_gate_ok") is False:
        print("DAILY MAIL NOT HEALTHY: no confirmed daily report for the day it was due, or one of its checks gave no "
              "answer (the reason is on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("daily_gate_ok") is None:
        if require_daily_gate:
            print("DAILY MAIL UNREPORTED: the route or the workstation's publisher is older than T0 item B39 - deploy "
                  "the worker route and pull the live checkout before T0")
            faults += 1
        else:
            print("  NOTE: the route or the workstation's publisher is older than T0 item B39 - the daily mail is "
                  "UNMONITORED from here until both are updated.")
    # THE CATALOGUE SWAP (T0 item B42), the same three answers.
    if body.get("catalogue_swap_ok") is False:
        print("CATALOGUE SWAP NOT HEALTHY: users see a copy of the catalogue that is two nights old, or a check of the "
              "swap is red (the reason is on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("catalogue_swap_ok") is None:
        if require_catalogue_swap:
            print("CATALOGUE SWAP UNREPORTED: the route or the workstation's publisher is older than T0 item B42 - "
                  "deploy the worker route and pull the live checkout before T0")
            faults += 1
        else:
            print("  NOTE: the route or the workstation's publisher is older than T0 item B42 - the catalogue swap is "
                  "UNMONITORED from here until both are updated.")
    # THE CRAWLERS: no switch asks for this answer, so an older publisher is a note only.
    if body.get("crawlers_ok") is False:
        print("CRAWLER STOPPED: a crawler ends at each start and loads nothing, or its logs could not be read (its name and "
              "the reason are on the workstation: python tools/guard_heartbeat.py --check --local)")
        faults += 1
    if body.get("crawlers_ok") is None:
        print("  NOTE: the route or the workstation's publisher does not say whether a crawler has stopped - not seen from "
              "here until both are updated.")
    if faults:
        print(f"GUARD HEARTBEAT: {faults} fault(s) above; the beat itself is {age:.1f} min old - {jobs}")
        return 1
    print(f"guard heartbeat OK: {age:.1f} min old ({beat.isoformat()}) - {jobs}")
    return 0


def check_stall_armed() -> int:
    """CI, its OWN step (AR-366): fail when the beat says the scheduler-stall alarm is NOT ARMED.

    The alarm warns from the workstation when GitHub stops creating the updater runs - and then CI does not run.
    So the only time it can be shown to be armed is while the scheduler still works, which is here. A separate
    step from --check, so that a lasting "not armed" never hides a later dead watchdog, and the log says WHICH
    claim failed. A beat without the field (an older publisher) is a NOTE; an unreadable beat is --check's
    failure, not this one's, and is reported as a NOTE here.

    In SHADOW mode (the default, R1661) the alarm sends nothing, so this fails only when it is not EVALUATING
    (no evaluation for 6 h, never evaluated, an unreadable state); it never fails on "no mail service" or an
    unsent mail. It prints the shadow verdict and the would-be mails, so a week of these logs is the evidence the
    owner reads before he turns sending on."""
    try:
        raw = r2_util.client().get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
        body = json.loads(raw.decode("utf-8"))
    except Exception as e:                                   # noqa: BLE001
        print(f"  NOTE: no readable beat ({type(e).__name__}) - the watchdog step reports that; the scheduler-stall "
              f"alarm cannot be judged this run")
        return 0
    if "scheduler_stall" not in body:
        print("  NOTE: this beat predates the scheduler-stall check (no `scheduler_stall` field) - the "
              "workstation's checkout is older, so a stall of GitHub's scheduler is UNALERTED until it is updated.")
        return 0
    import scheduler_stall                                   # noqa: PLC0415
    stall = body["scheduler_stall"]
    now = dt.datetime.now(dt.timezone.utc)
    bad = scheduler_stall.armed_problem(stall, now)
    shadow = isinstance(stall, dict) and stall.get("mode") == "shadow"
    lines = scheduler_stall.shadow_report(stall, now) if shadow else []
    if bad:
        print(f"SCHEDULER-STALL ALARM NOT ARMED{' (shadow mode: not evaluating)' if shadow else ''}: {bad}")
        print("  It is the only alert that reaches the owner when GitHub stops creating the scheduled updater "
              "runs (every other one runs in a GitHub workflow). On the workstation: "
              "python tools/scheduler_stall.py, and logs/scheduler_stall.json.")
        for line in lines:
            print(line)
        return 1
    s_ = stall if isinstance(stall, dict) else {}
    if shadow:
        print("scheduler-stall alarm evaluating in SHADOW mode (it sends nothing until the owner creates "
              "logs/SCHEDULER_STALL_SEND on the workstation):")
        for line in lines:
            print(line)
        return 0
    print(f"scheduler-stall alarm armed: last evaluation {s_.get('last_evaluated_utc')}, verdict "
          f"{s_.get('last_verdict')}, transport {s_.get('transport')}, step at {s_.get('last_step_elapsed_s')} s")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--publish", action="store_true", help="workstation: stamp a completed tick")
    g.add_argument("--check", action="store_true", help="CI: fail if the beat is stale")
    g.add_argument("--check-stall-armed", action="store_true",
                   help="CI: fail if the beat says the scheduler-stall alarm is not armed")
    ap.add_argument("--max-age-min", type=float, default=DEFAULT_MAX_AGE_MIN)
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--from-url", default=None,
                     help="with --check: read the beat through this /v1/guard-heartbeat URL (the off-machine "
                          "reader after T0) instead of R2")
    src.add_argument("--local", action="store_true",
                     help="with --check: read the full beat from the self-hosted store on this machine")
    ap.add_argument("--after-t0", default="", metavar="T0_MOMENT",
                    help="with --from-url: not empty = T0 is past (the workflow passes SELFHOST_NO_WRITES_SINCE, set at "
                         "T0). Then every verdict of the beat MUST be reported; a missing field fails")
    a = ap.parse_args()
    if a.publish:
        return publish(stall_check=True)
    if a.check_stall_armed:
        return check_stall_armed()
    if a.from_url is not None:
        after = bool(a.after_t0.strip())
        if not a.from_url.strip():                           # never fall through to R2, which is frozen after T0
            print("GUARD HEARTBEAT NOT READ: no URL was given (repository variable GUARD_HEARTBEAT_URL is empty)")
            return 1
        return check_url(a.from_url, a.max_age_min, require_sec_edgar=after, require_statcan=after,
                         require_desktop_pass=after, require_daily_gate=after, require_catalogue_swap=after)
    return check(a.max_age_min, local=a.local)


if __name__ == "__main__":
    raise SystemExit(main())
