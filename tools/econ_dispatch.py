"""The desktop slot dispatcher: starts each cloud writer's cron slot at the cron's own time (PLAN V2, AR-470).

WHY. GitHub creates the scheduled runs of updater-heavy.yml (03:00Z, 12:00Z) and updater-daily.yml (06:00Z) hours
late (21-day median 388-402 min to 2026-11-11), and the writer gate (tools/ci_writer_gate.py) blocks the desktop
pass from each cron until its run is created: ~707 min/day of cron-not-created blocking. This program dispatches
each slot at its time, as `gh workflow run <wf> -f slot=<tag>`, so the gate can credit the cron at once. The crons
are NOT removed: they are the fallback when this machine or this program is off, and a late cron whose slot is
settled is a no-op (tools/slot_check.py ends it before any state pull).

ONE LOOK (the loop looks once a minute; `--once` is one look):
  - a STOP file (logs/STOP_DISPATCH, or STOP_DISPATCH at the repo root): nothing.
  - the OPEN slots: crons of the gate's WRITERS whose own window (ci_writer_gate.cron_windows: heavy 03Z 9 h,
    daily 06Z 24 h, heavy 12Z 15 h) holds `now` and that the gate does not credit (slot_credited, with
    run_settles on the jobs of finished slot dispatches) - exactly the crons the gate is blocking on, so every
    dispatch instant is one the gate already blocks (AR-470 H1). A slot whose window has ended is given up.
  - an open slot is dispatchable only if no slot dispatch of it exists yet, or every one that exists concluded
    `cancelled` with ZERO jobs (evicted while pending, R291 shape) and fewer than MAX_DISPATCHES were made
    (AR-470 H2: a timed-out, failed or human-cancelled run is left to the cron); and a dispatch this program sent
    that is not listed is NEVER sent again (AR-470 L2).
  - THE ORDER, under the critical-section lock shared with `manual` (one dispatcher at a time):
      1. write the marker (logs/econ_dispatch.marker; the gate blocks for 10 min after it);
      2. logs/local_heavy.lock absent;            (run_local_heavy.ps1 takes that lock atomically, THEN re-asks
      3. no run_local_heavy.ps1 process, and no    the gate: of the two orders, one side always backs off)
         powershell with an unreadable command line that cannot be waived (rule L-c);
      4. both writers' listings, read through the gate's read_unfiltered / read_sched (an empty listing is
         re-read and, still empty, means "do not dispatch", R1660), show NO unfinished run (queued, pending,
         in progress, waiting): R81/R291 - never dispatch while a run is pending;
      5. no dispatch sent in the last 10 min;
      6. refresh the marker, `gh workflow run` (60 s timeout), record it, and wait for the run to be listed.
    A failed check after 1 removes the marker (no dispatch was sent).

EXTRAS - ONE SMALL RUN OF ONE SOURCE, NOT A SLOT. A look with no slot to dispatch may send one targeted run
(`source`, no `slot`) for a source whose publisher is later than the cron that reads it: nyfed at 14:30Z, Monday to
Friday. It goes through the same steps 1-6. Nothing waits for it and nothing is held for it: the gate does not know
its time, so a desktop pass that has the lock goes on, and the run is sent when the lock is free, until the end of
its time (EXTRAS). It is sent at most ONCE for a day, also when it fails or is evicted: the next daily slot reads the
source, because its registry entry makes it due (release_calendar.daily_at). It never settles a slot.

RULE M - MANUAL DISPATCHES. Every human or agent dispatch of either writer goes through
    python tools/econ_dispatch.py manual --workflow updater-daily.yml [--source S] [--force] [--dry-run]
which takes the same critical section, waits (up to --wait-min) for no STOP file, an empty group, a free lock, no
local pass and no young marker, then dispatches with those inputs and NO slot (a manual run never settles a slot).

WHAT IT CANNOT KNOW: a cron run GitHub creates between step 4 and step 6 lands behind the dispatch (both are then
real or one is a no-op by the guard's rule; workflow-level concurrency serialises them); a dispatch from the
GitHub web page or a bare `gh workflow run` bypasses rule M; lane tools that pull and push state without
local_heavy.lock (derive_csv_bulk --clear-owed-only, clear_csv_desktop_owed, clear_fed_board_z1_retries,
prune_series_cursors) are NOT seen here at all. Some of them ask the gate (which blocks on the marker) before they
start; others ask nothing. A dispatch can therefore land inside such a lane's pull..push - the state CAS (R5) is
then the only guard, as for any cloud run today. Run those lanes only while this dispatcher is stopped (STOP file).
The process check (step 3) is the only guard against a pass this program cannot see through the lock or the
marker: a -SkipCiCheck pass before its lock, a pass run from ANOTHER checkout (its lock and marker are its own),
and a live pass whose lock file is gone. A pass that is typed INSIDE an open interactive powershell runs in that
window's process, whose command line never names the script (measured 2026-12-15): such a pass was never seen
by the pattern match. The waiver of rule L-c gives up three more things: such a typed pass in an old ELEVATED
window with -SkipCiCheck, in the instants that window has no child process (before the waiver that window
blocked everything); a clock stepped FORWARD by more than UNREADABLE_BLOCKS_FOR, which makes a young process
read old; and an elevated pass of another checkout, or one whose lock is gone, that is older than the limit, at
an instant with no child process.

FILES (under --root/logs): econ_dispatch.log, econ_dispatch.state.json, econ_dispatch.heartbeat,
econ_dispatch.marker, econ_dispatch.cs.lock (critical section), econ_dispatch.loop.lock (one loop per root).

INSTALL HARDENING (AR-470 round 2, low findings L-a, L-b, L-c):
  L-a  the dispatch count of a slot is max(the count in the state file, the slot dispatches GitHub lists for that
       slot). A lost or reset state file therefore cannot reset the limit of MAX_DISPATCHES.
  L-b  with the REAL gh this program refuses to start unless its marker and lock paths are the ones the desktop
       pass uses: the marker is the file the gate of this checkout reads, tools/run_local_heavy.ps1 of this
       checkout still derives its lock and its gate from its own checkout, and the live guard script
       (RELAUNCH_GUARD.ps1, machine-local, not in git) starts run_local_heavy.ps1 from THIS checkout. In
       production that is E:\\research\\econfindatalibrary; a clone anywhere else is refused (root_problems()).
  L-c  a powershell whose command line cannot be read (elevated, or another log-on session) may be a
       run_local_heavy.ps1, so it BLOCKS every dispatch (fail safe) - unless it can be WAIVED. It is waived only
       when BOTH hold in one process listing: it is at least UNREADABLE_BLOCKS_FOR old (a pass takes its lock or
       exits long before that age; the numbers are at the constant), AND it has no child process other than
       conhost.exe (a pass at work always has a python child: the gate, the pull, the updater, the push; an
       idle window has none). A young one, one whose age or children cannot be measured, and one with any
       other child block as before. A READABLE run_local_heavy.ps1 blocks at any age and wins over every
       waiver. Until 2026-12 every unreadable powershell blocked with no way out, and a window left open
       stopped every dispatch for days.
       Nothing here is silent: the state field "process_check" ("unreadable" = blocked, "waived" = dispatching
       past the listed processes, "clear") with each process's pid, creation time and age; the same field on
       line 2 of the heartbeat, which the slot alarm's shadow (tools/scheduler_stall.py dispatch_shadow) reads;
       a LOUD log line when a block or a waiver starts and at most once per LOUD_EVERY after; and every
       DISPATCHED line made under a waiver names the waived pids.
       WHAT THE WAIVER GIVES UP: (1) a pass typed INSIDE an old elevated window with -SkipCiCheck, in the
       instants that window has no child process (between two python calls, before its lock). The same pass
       in a window whose command line CAN be read was never seen. `powershell -File ...` starts a NEW
       process, which is young and blocks. (2) A clock that is stepped FORWARD by more than
       UNREADABLE_BLOCKS_FOR makes a young process read old; this cannot be detected. A clock stepped back
       gives a negative age, which blocks. (3) A pass of ANOTHER checkout, or one whose lock is gone, that is
       elevated, older than the limit and at an instant with no child process.
  The loop also holds a named mutex (Local\\EconSlotDispatchLoop_<root>) besides the loop lock: one copy per
  root in a log-on session. Launcher draft (NOT installed): tools/machine/EconSlotDispatch.cmd.draft.
TEST GUARDS (copied from the hfdatalibrary daily dispatch starter): without --gh the REAL gh is used, so
--now, --looks and --sleep are refused, --root is taken only with --once --dry-run, and --dry-run only with --once;
--root must be a folder that exists; --gh must be a path with no double quote and no " -" in it.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_writer_gate as g  # noqa: E402

REAL_ROOT = g.ROOT
REAL_GH = "gh"
DISPATCH_SPACING = dt.timedelta(minutes=10)
MAX_DISPATCHES = 2                  # the first dispatch + at most one re-dispatch after an eviction
# name -> (workflow, source, hour and minute UTC, how long after it the run may still be sent). The end, 02:30Z, leaves
# 30 min before the 03:00Z slot; a run of one source took 7 to 10 min to the end of its D1 step (runs 48322816995 and
# 49266722257, 2026-12). The source must be in the EXTRA list of updater-heavy.yml.
EXTRAS = {"nyfed": ("updater-heavy.yml", "nyfed", (14, 30), dt.timedelta(hours=12))}
LIST_WAIT_S = 300                   # wait this long for a sent dispatch to be listed
LIST_POLL_S = 15
GH_TIMEOUT_S = 60
LOCAL_PASS_SCRIPT = "run_local_heavy.ps1"
_IS_WINDOWS = os.name == "nt"              # the process check is a CIM query (tests patch this, not os.name)
LOUD_EVERY = dt.timedelta(minutes=60)     # L-c: the "process check unreadable" line repeats at most this often
# L-c: a powershell with an unreadable command line blocks a dispatch while it is YOUNGER than this (age = now -
# Win32_Process.CreationDate of the same row, both in UTC, both read by the one powershell call). The value is a
# JUDGEMENT, not a derived limit: the code gives NO hard bound for the time a run_local_heavy.ps1 can live before
# it takes logs/local_heavy.lock or exits (its source lister and its core.cutover call have no timeout). What is
# known:
#   - the bounded part: before the lock a pass makes two gate calls, each at most gate_call_ceiling_s() (every gh
#     call at its 60 s timeout, every empty listing re-read, one jobs read per titled run) = 2 x 2,416 s =
#     80.5 min;
#   - measured 2026-12-15 on 617 pass logs (logs/local_heavy_20261112-* to 20261215-*): at most 81 s from the
#     first log line to the last line before the lock (the 31 passes that took it), at most 410 s to the exit
#     of a tick that stopped before the lock. A pass that hung and was killed before the lock writes no later
#     line, so the logs are a lower bound for hung passes.
# 180 min is 2.2 x the bounded part. tests/test_slot_dispatch.py fails if this is set below 180 min, or if the
# gate's own bounds grow until it is less than 2 x the bounded part.
UNREADABLE_BLOCKS_FOR = dt.timedelta(minutes=180)
WAIVER_CHILD_NAMES = frozenset({"conhost.exe"})   # L-c: the only child an idle powershell window has
GUARD_SCRIPT = "RELAUNCH_GUARD.ps1"         # L-b: the machine-local script that starts run_local_heavy.ps1
MUTEX_PREFIX = "Local\\EconSlotDispatchLoop_"
# L-b: how tools/run_local_heavy.ps1 derives its lock and its gate from its OWN checkout. If one of these lines
# changes, root_problems() refuses until this list is checked against the new runner (fail closed).
RUNNER_PATH_LITERALS = (
    "$repo = Split-Path -Parent $PSScriptRoot",
    "$logDir = Join-Path $repo 'logs'",
    "Join-Path $logDir 'local_heavy.lock'",
    "Join-Path $repo 'tools\\ci_writer_gate.py'",
)
_GUARD_ROOT_RE = re.compile(r"""(?m)^\s*\$root\s*=\s*["']([^"']+)["']""")


def _iso(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _norm(p: str) -> str:
    return os.path.normcase(os.path.realpath(p))


def root_paths(root: str) -> dict:
    """The two shared files, as THIS program derives them from its root: the marker the gate reads and the lock the
    desktop pass takes. Dispatcher and root_problems() both use this one definition."""
    logs = os.path.join(root, "logs")
    return {"marker": os.path.join(logs, os.path.basename(g.MARKER_PATH)),
            "lock": os.path.join(logs, "local_heavy.lock")}


def _read_text(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8-sig", errors="replace") as f:
            return f.read()
    except OSError:
        return None


def root_problems(root: str, gate_root: str | None = None, gate_marker: str | None = None) -> list:
    """L-b: why `root` is NOT the checkout the desktop pass runs from ([] = it is). Fail closed: a file that cannot be
    read is a problem, never a pass."""
    gate_root = g.ROOT if gate_root is None else gate_root
    gate_marker = g.MARKER_PATH if gate_marker is None else gate_marker
    out = []
    r = _norm(root)
    if r != _norm(gate_root):
        out.append(f"the root {root} is not the checkout this program and its gate run from ({gate_root})")
    p = root_paths(root)
    if _norm(p["marker"]) != _norm(gate_marker):
        out.append(f"the marker this program writes ({p['marker']}) is not the file the gate reads ({gate_marker})")
    runner = os.path.join(root, "tools", LOCAL_PASS_SCRIPT)
    src = _read_text(runner)
    if src is None:
        out.append(f"{runner} cannot be read: this root has no desktop pass")
    else:
        missing = [lit for lit in RUNNER_PATH_LITERALS if lit not in src]
        if missing:
            out.append(f"{runner} no longer derives its lock and gate from its own checkout the way this check "
                       f"reads it (missing {missing}); its lock may not be {p['lock']} - check RUNNER_PATH_LITERALS")
    guard = os.path.join(root, GUARD_SCRIPT)
    gsrc = _read_text(guard)
    if gsrc is None:
        out.append(f"{guard} cannot be read: the guard loop does not start the desktop pass from this checkout")
    else:
        m = _GUARD_ROOT_RE.search(gsrc)
        if m is None:
            out.append(f"{guard} has no $root = \"...\" line, so the checkout of the desktop pass is unknown")
        elif _norm(m.group(1)) != r:
            out.append(f"{guard} starts the desktop pass from {m.group(1)}, not from {root}")
        if LOCAL_PASS_SCRIPT not in gsrc:
            out.append(f"{guard} does not start {LOCAL_PASS_SCRIPT}")
    return out


def mutex_name_for(root: str) -> str:
    return MUTEX_PREFIX + re.sub(r"[^a-z0-9]", "_", _norm(root).lower().rstrip("\\/"))[-200:]


class NamedMutex:
    """A Windows named mutex (session-local name), freed by the OS when the process dies. Elsewhere a no-op that
    always acquires: the dispatcher runs on the workstation only (the process check refuses other systems)."""

    def __init__(self, name: str):
        self.name, self.handle = name, None

    def acquire(self) -> bool:
        if os.name != "nt":
            return True
        import ctypes  # noqa: PLC0415
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.CreateMutexW.restype = ctypes.c_void_p
        k.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_bool, ctypes.c_wchar_p]
        h = k.CreateMutexW(None, True, self.name)
        err = ctypes.get_last_error()
        if not h:
            raise OSError(f"CreateMutexW failed ({err})")
        if err == 183:                       # ERROR_ALREADY_EXISTS: another copy holds it
            k.CloseHandle(ctypes.c_void_p(h))
            return False
        self.handle = h
        return True

    def release(self):
        if self.handle is None or os.name != "nt":
            return
        import ctypes  # noqa: PLC0415
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.ReleaseMutex(ctypes.c_void_p(self.handle))
        k.CloseHandle(ctypes.c_void_p(self.handle))
        self.handle = None


# ------------------------------------------------------------------ OS helpers (a file lock that dies with us)
class FileLock:
    """A non-blocking exclusive OS lock on a file, released by the OS when the process dies (msvcrt on Windows,
    fcntl elsewhere). Shared by every copy and every logon session that uses the same --root."""

    def __init__(self, path: str):
        self.path, self.fh = path, None

    def acquire(self) -> bool:
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        fh = open(self.path, "a+b")
        try:
            if os.name == "nt":
                import msvcrt  # noqa: PLC0415
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl  # noqa: PLC0415
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        self.fh = fh
        return True

    def release(self):
        if self.fh is None:
            return
        try:
            if os.name == "nt":
                import msvcrt  # noqa: PLC0415
                self.fh.seek(0)
                msvcrt.locking(self.fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl  # noqa: PLC0415
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
        finally:
            self.fh.close()
            self.fh = None


# The process check. A run_local_heavy.ps1 is visible as a process for its whole life, and for these passes the
# process is the ONLY thing this program can see:
#   - a pass started with -SkipCiCheck, before it takes its lock (it reads no gate, so the marker does not stop
#     it; a pass that reads the gate reads it AGAIN after it takes the lock, and the marker stops that one);
#   - a pass started from ANOTHER checkout, for its whole life (its lock and its marker are that checkout's own);
#   - a live pass whose lock file is gone.
# The checker is itself a powershell, so its own row is never counted as a pass (R1859); the pattern goes in
# through the environment, not the command line.
# It lists EVERY process once and prints one line per powershell/pwsh row,
#     P <pid> <age s|?> <created UTC|?> <R|U> <M|-> <S|->
# (R = the command line can be read, U = it reads NULL: elevated, or another session; M = it names the pattern;
# S = the checker's own row), then for each U row one line per process whose parent is that pid,
#     C <parent pid> <pid> <age s|?> <name>
# and a last line "END <P rows> <all rows>". The age is now - CreationDate of the SAME row, both in UTC, in whole
# seconds ("?" = no CreationDate). Python decides (parse_process_rows, split_unreadable), so every rule has a
# test that needs no elevated process. A CIM error stops the call (exit 1): it never prints a short listing.
# POSITIVE CONTROL (R2321): the checker's own row must be in the listing, exactly once, with a command line and
# a creation time. It is always running, so a listing without it is a broken listing, never "nothing runs".
# WHAT THE WAIVER OF AN UNREADABLE ROW GIVES UP (rule L-c in the header has the full text): a pass typed inside
# an old elevated window with -SkipCiCheck, in the instants it has no child process; a clock stepped forward by
# more than UNREADABLE_BLOCKS_FOR; and, because this check is also the guard for passes of other checkouts, an
# elevated one of those that is older than the limit, at an instant with no child process.
_PS_CHECK = (
    "$ErrorActionPreference = 'Stop'; "
    "$now = [DateTime]::UtcNow; "
    "$raw = @(Get-CimInstance Win32_Process -ErrorAction Stop); "
    "function Age($p) { if ($null -eq $p.CreationDate) { '?' } else { [string][long][math]::Floor("
    "($now - $p.CreationDate.ToUniversalTime()).TotalSeconds) } }; "
    "$ps = @($raw | Where-Object { $_.Name -eq 'powershell.exe' -or $_.Name -eq 'pwsh.exe' }); "
    "$out = @(); "
    "foreach ($p in $ps) { "
    "$c = '?'; if ($null -ne $p.CreationDate) { "
    "$c = $p.CreationDate.ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }; "
    "$k = 'U'; $m = '-'; "
    "if ($null -ne $p.CommandLine) { $k = 'R'; "
    "if ($p.CommandLine -match [regex]::Escape($env:ECON_DISPATCH_PATTERN)) { $m = 'M' } }; "
    "$s = '-'; if ($p.ProcessId -eq $PID) { $s = 'S' }; "
    "$out += ('P ' + $p.ProcessId + ' ' + (Age $p) + ' ' + $c + ' ' + $k + ' ' + $m + ' ' + $s); "
    "if ($k -eq 'U') { foreach ($ch in @($raw | Where-Object { $_.ParentProcessId -eq $p.ProcessId })) { "
    "$n = ([string]$ch.Name -replace '[^A-Za-z0-9._-]', '_'); if (-not $n) { $n = '?' }; "
    "$out += ('C ' + $p.ProcessId + ' ' + $ch.ProcessId + ' ' + (Age $ch) + ' ' + $n) } } }; "
    "$out += ('END ' + $ps.Count + ' ' + $raw.Count); "
    "Write-Output ($out -join [char]10)"
)
_ROW_P = re.compile(r"^P (\d+) (-?\d+|\?) (\?|\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ) ([RU]) ([M-]) ([S-])$")
_ROW_C = re.compile(r"^C (\d+) (\d+) (-?\d+|\?) ([A-Za-z0-9._?-]+)$")
_ROW_END = re.compile(r"^END (\d+) (\d+)$")


def _age(tok: str) -> int | None:
    """Whole seconds, or None when the age is not measured: no CreationDate, or a creation time after now."""
    return None if tok == "?" or int(tok) < 0 else int(tok)


def parse_process_rows(text: str) -> list:
    """The rows _PS_CHECK printed, one dict per powershell: pid, age_s, created_utc, readable, matched, self and
    children (pid, age_s, name of each process whose parent is an unreadable row). Raises ValueError on anything
    it cannot read as a complete listing: no output, no END line (cut short), a line in another shape, a pid
    twice, a count that differs from the END line, or a failed positive control."""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    end = _ROW_END.match(lines[-1]) if lines else None
    if end is None:
        raise ValueError("no END line: the listing is empty or cut short")
    rows, by_pid = [], {}
    for ln in lines[:-1]:
        p = _ROW_P.match(ln)
        if p:
            r = {"pid": int(p.group(1)), "age_s": _age(p.group(2)),
                 "created_utc": None if p.group(3) == "?" else p.group(3), "readable": p.group(4) == "R",
                 "matched": p.group(5) == "M", "self": p.group(6) == "S", "children": []}
            if r["pid"] in by_pid or (r["matched"] and not r["readable"]):
                raise ValueError(f"a row the check cannot use: {ln[:80]!r}")
            rows.append(r)
            by_pid[r["pid"]] = r
            continue
        c = _ROW_C.match(ln)
        parent = by_pid.get(int(c.group(1))) if c else None
        if parent is None or parent["readable"]:
            raise ValueError(f"a line the check cannot read: {ln[:80]!r}")
        parent["children"].append({"pid": int(c.group(2)), "age_s": _age(c.group(3)), "name": c.group(4)})
    if len(rows) != int(end.group(1)) or int(end.group(2)) < len(rows):
        raise ValueError(f"{len(rows)} powershell row(s) read, the END line says {end.group(1)} of {end.group(2)}")
    own = [r for r in rows if r["self"]]
    if len(own) != 1 or not own[0]["readable"] or own[0]["age_s"] is None or own[0]["created_utc"] is None:
        raise ValueError(f"positive control (R2321): the checker's own process is in the listing {len(own)} time(s)"
                         f", or without a command line or a creation time - the listing cannot be trusted")
    return rows


def process_rows(pattern: str = LOCAL_PASS_SCRIPT, timeout: int = 60) -> list:
    """Run the process check and return parse_process_rows() of its answer. Anything that cannot be measured
    raises (fail closed: the dispatcher then sends nothing)."""
    if not _IS_WINDOWS:
        raise RuntimeError("the process check needs Windows")
    env = dict(os.environ, ECON_DISPATCH_PATTERN=pattern)
    out = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", _PS_CHECK], capture_output=True,
                         text=True, timeout=timeout, env=env)
    if out.returncode != 0:
        raise RuntimeError(f"process check failed (exit {out.returncode}): {out.stderr.strip()[:160]}")
    try:
        return parse_process_rows(out.stdout)
    except ValueError as e:
        raise RuntimeError(f"process check failed: {e}") from None


def local_pass_probe(pattern: str = LOCAL_PASS_SCRIPT, timeout: int = 60) -> tuple:
    """(matched, unreadable): the count of other powershells whose command line names `pattern`, and one dict
    (pid, age_s, created_utc, children) per other powershell whose command line cannot be read. `children` holds
    the name of every process whose parent is that pid and that was not created before it (a pid can be used
    again: a process older than its "parent" is not its child; a child with no creation time counts)."""
    matched, unreadable = 0, []
    for r in process_rows(pattern, timeout):
        if r["self"]:
            continue
        if r["readable"]:
            matched += 1 if r["matched"] else 0
            continue
        kids = [c["name"] for c in r["children"]
                if c["age_s"] is None or r["age_s"] is None or c["age_s"] <= r["age_s"]]
        unreadable.append({"pid": r["pid"], "age_s": r["age_s"], "created_utc": r["created_utc"], "children": kids})
    return matched, unreadable


def split_unreadable(unreadable, limit: dt.timedelta | None = None) -> tuple:
    """(blocking, waived) of the probe's unreadable powershells (rule L-c). One is WAIVED only when its age is
    measured and at least `limit` (UNREADABLE_BLOCKS_FOR; at exactly the limit it is waived, one second below it
    blocks) AND its children are listed and none is anything but conhost.exe. Everything else blocks, with the
    reason in "why": younger, an age that is not a whole non-negative number, children that are not listed, any
    other child. A bare count (the older probe form) carries nothing to measure: each of them blocks."""
    limit_s = (UNREADABLE_BLOCKS_FOR if limit is None else limit).total_seconds()
    if isinstance(unreadable, int) and not isinstance(unreadable, bool):
        unreadable = [{} for _ in range(unreadable)]
    blocking, waived = [], []
    for p in unreadable:
        p = p if isinstance(p, dict) else {}
        age, kids = p.get("age_s"), p.get("children")
        rec = {"pid": p.get("pid"), "created_utc": p.get("created_utc"), "age_s": age}
        if not isinstance(age, int) or isinstance(age, bool) or age < 0:
            rec["age_s"], why = None, "its age cannot be measured"
        elif age < limit_s:
            why = f"it is younger than {int(limit_s // 60)} min"
        elif not isinstance(kids, list) or not all(isinstance(k, str) for k in kids):
            why = "its child processes cannot be listed"
        else:
            other = sorted({k for k in kids if k.lower() not in WAIVER_CHILD_NAMES})
            why = f"it has a child process ({', '.join(other[:3])})" if other else None
        if why:
            blocking.append({**rec, "why": why})
        else:
            waived.append(rec)
    return blocking, waived


def gate_call_ceiling_s() -> float:
    """The longest one tools/ci_writer_gate.py call can take when every gh call runs to its timeout, from the
    gate's own constants: per writer an unfiltered and a scheduled listing, each re-read while empty; one workflow
    list; and one jobs read per completed titled run (settled_runs reads the runs whose slot is at most 2 days
    old; 3 days of crons are counted here, each with its cron run and at most MAX_DISPATCHES slot dispatches).
    A pass makes two such calls before it takes its lock. This is the BOUNDED part of its life before the lock."""
    gh_s = g._gh_json.__defaults__[0]
    listings = 2 * len(g.WRITERS) * (gh_s + g.SCHED_EMPTY_RETRIES * (gh_s + g.SCHED_RETRY_PAUSE_S)) + gh_s
    crons = 3 * sum(len(h) for h in g.WRITERS.values())
    return listings + crons * (1 + MAX_DISPATCHES) * g._gh_jobs.__defaults__[0]


def local_pass_running(pattern: str = LOCAL_PASS_SCRIPT, timeout: int = 60) -> bool:
    """True when a run_local_heavy.ps1 runs, or an unreadable powershell that blocks (see split_unreadable)."""
    m, unreadable = local_pass_probe(pattern, timeout)
    return m > 0 or bool(split_unreadable(unreadable)[0])


# ------------------------------------------------------------------ gh
class Gh:
    """The gh calls, bounded. `exe` may be a .py fake (run with this Python) for the tests."""

    def __init__(self, exe: str = REAL_GH):
        self.exe = exe

    def _argv(self, args):
        if self.exe.lower().endswith(".py"):
            return [sys.executable, self.exe, *args]
        return [self.exe, *args]

    def _json(self, args):
        out = subprocess.run(self._argv(args), capture_output=True, text=True, timeout=GH_TIMEOUT_S)
        if out.returncode != 0:
            raise RuntimeError(f"gh {' '.join(args[:3])} failed ({out.returncode}): {out.stderr.strip()[:160]}")
        data = json.loads(out.stdout)
        if not isinstance(data, list):
            raise RuntimeError(f"gh {' '.join(args[:3])}: not a list")
        return data

    def runs(self, wf):
        return self._json(["run", "list", "--repo", g.REPO, "--workflow", wf, "--limit", str(g.RUN_LIMIT),
                           "--json", g.RUN_FIELDS])

    def sched(self, wf):
        return self._json(["run", "list", "--repo", g.REPO, "--workflow", wf, "--event", "schedule", "--limit",
                           str(g.SCHED_LIMIT), "--json", g.RUN_FIELDS])

    def jobs(self, run_id):
        return self._json(["api", f"repos/{g.REPO}/actions/runs/{int(run_id)}/jobs?per_page=100", "--jq",
                           "[.jobs[] | {name, status, conclusion, steps: [.steps[]? | {name, conclusion}]}]"])

    def dispatch(self, wf, inputs: dict) -> tuple[bool, str]:
        args = ["workflow", "run", wf, "--repo", g.REPO, "--ref", "main"]
        for k, v in inputs.items():
            args += ["-f", f"{k}={v}"]
        try:
            out = subprocess.run(self._argv(args), capture_output=True, text=True, timeout=GH_TIMEOUT_S)
        except Exception as e:  # noqa: BLE001
            return False, f"{type(e).__name__}: {e}"
        return out.returncode == 0, (out.stdout + out.stderr).strip()[:200]


# ------------------------------------------------------------------ the decision
class Dispatcher:
    """One dispatcher over one root. Every outside effect is a method or an injected callable, so the tests can
    replace gh, the clock, the lock and the process check, and record the ORDER of the checks."""

    def __init__(self, root: str, gh: Gh | None = None, now=None, sleep=time.sleep, dry_run=False, echo=False,
                 lock_present=None, pass_running=None, pass_probe=None, mutex_name=None):
        self.root = root
        self.logs = os.path.join(root, "logs")
        self.gh = gh or Gh()
        self._now = now
        self.sleep = sleep
        self.dry_run = dry_run
        self.echo = echo
        self.paths = {k: os.path.join(self.logs, f"econ_dispatch.{k}") for k in ("log", "heartbeat")}
        # ONE marker name, the gate's (F4): the gate reads <its repo>/logs/<this name>; one definition (root_paths)
        shared = root_paths(root)
        self.paths["marker"] = shared["marker"]
        self.paths["state"] = os.path.join(self.logs, "econ_dispatch.state.json")
        self.paths["cs"] = os.path.join(self.logs, "econ_dispatch.cs.lock")
        self.paths["loop"] = os.path.join(self.logs, "econ_dispatch.loop.lock")
        self.lock_file = shared["lock"]
        self.stop_files = [os.path.join(self.logs, "STOP_DISPATCH"), os.path.join(root, "STOP_DISPATCH")]
        self._lock_present = lock_present or (lambda: os.path.exists(self.lock_file))
        if pass_probe is not None:
            self._pass_probe = pass_probe
        elif pass_running is not None:      # the older bool form (tests): a hit is a matched process
            self._pass_probe = lambda: (1 if pass_running() else 0, 0)
        else:
            self._pass_probe = local_pass_probe
        self.mutex_name = mutex_name or mutex_name_for(root)
        self.trace = []                   # the order of the checks, for the tests (AR-470 H1 mutants)

    # -- small effects
    def now(self) -> dt.datetime:
        return self._now() if self._now else dt.datetime.now(dt.timezone.utc)

    def log(self, text: str):
        line = f"{_iso(self.now())} {text}"
        os.makedirs(self.logs, exist_ok=True)
        for _ in range(5):              # shared-read append (a viewer holding the log open must not lose lines)
            try:
                with open(self.paths["log"], "a", encoding="utf-8") as f:
                    f.write(line + "\n")
                break
            except OSError:
                time.sleep(0.2)
        if self.echo:
            print(line)

    def stopped(self) -> str | None:
        return next((p for p in self.stop_files if os.path.exists(p)), None)

    def load_state(self) -> dict:
        try:
            with open(self.paths["state"], encoding="utf-8") as f:
                s = json.load(f)
            return s if isinstance(s, dict) else {}
        except FileNotFoundError:
            return {}
        except Exception as e:  # noqa: BLE001
            # an unreadable state must not read as "never dispatched": stop dispatching until a person looks
            return {"_unreadable": f"{type(e).__name__}: {e}"}

    def save_state(self, s: dict):
        os.makedirs(self.logs, exist_ok=True)
        tmp = self.paths["state"] + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(s, f, indent=1, sort_keys=True)
        os.replace(tmp, self.paths["state"])

    def write_marker(self, what: str):
        self.trace.append("marker")
        if self.dry_run:
            return
        os.makedirs(self.logs, exist_ok=True)
        with open(self.paths["marker"], "w", encoding="utf-8") as f:
            f.write(f"{_iso(self.now())}\n{what}\n")

    def remove_marker(self):
        if self.dry_run:
            return
        try:
            os.remove(self.paths["marker"])
        except FileNotFoundError:
            pass

    def heartbeat_field(self) -> dict:
        """Line 2 of the heartbeat (L-c): the process-check state, read by scheduler_stall.dispatch_shadow."""
        s = self.load_state()
        if "_unreadable" in s:
            return {"process_check": "unknown", "state_file": "unreadable"}
        pc = s.get("process_check")
        if not isinstance(pc, dict) or not pc.get("state"):
            return {"process_check": "not_checked_yet"}
        return {"process_check": pc["state"], **{k: v for k, v in pc.items() if k != "state"}}

    def heartbeat(self):
        os.makedirs(self.logs, exist_ok=True)
        field = self.heartbeat_field()
        with open(self.paths["heartbeat"], "w", encoding="utf-8") as f:
            f.write(_iso(self.now()) + "\n" + json.dumps(field, sort_keys=True) + "\n")

    def _set_process_check(self, rec: dict | None):
        """Write state["process_check"] (None removes it). Not in a dry run; never over an unreadable state."""
        if self.dry_run:
            return
        s = self.load_state()
        if "_unreadable" in s:
            return
        if rec is None:
            s.pop("process_check", None)
        else:
            s["process_check"] = rec
        self.save_state(s)

    @staticmethod
    def _procs_text(procs) -> str:
        """For a log line: pid 123 (created 2026-12-12T22:37:55Z, 3541 min old): why; pid ? (age not measured)."""
        out = []
        for p in procs:
            age = p.get("age_s")
            out.append(f"pid {'?' if p.get('pid') is None else p['pid']} "
                       + ("(age not measured)" if age is None
                          else f"(created {p.get('created_utc') or '?'}, {int(age // 60)} min old)")
                       + (f": {p['why']}" if p.get("why") else ""))
        return "; ".join(out) or "none"

    def process_unreadable(self, key: str, blocking, waivable=()):
        """L-c: the command line of some powershells cannot be read, and `blocking` of them cannot be waived
        (split_unreadable: young, an age that is not measured, or a child process). Fail safe (no dispatch), loud
        and recorded. `waivable` are the other unreadable ones: counted, and waived only when nothing blocks. A
        bare count means that many blocking ones with nothing measured (the older call form)."""
        if isinstance(blocking, int):
            blocking = split_unreadable(blocking)[0]
        n = len(blocking) + len(waivable)
        limit_min = int(UNREADABLE_BLOCKS_FOR.total_seconds() // 60)
        now = self.now()
        s = self.load_state()
        pc = s.get("process_check") if isinstance(s.get("process_check"), dict) else {}
        was = pc.get("state") == "unreadable"
        since = pc.get("unreadable_since") if was else _iso(now)
        looks = (int(pc.get("blocked_looks", 0)) if was else 0) + 1
        last_loud = g._parse(pc["last_loud_utc"]) if was and pc.get("last_loud_utc") else None
        loud = last_loud is None or now - last_loud >= LOUD_EVERY
        self._set_process_check({"state": "unreadable", "unreadable_since": since, "last_seen_utc": _iso(now),
                                 "unreadable_procs": n, "blocking_procs": len(blocking), "blocked_looks": looks,
                                 "blocking": list(blocking),
                                 "last_loud_utc": _iso(now) if loud else pc.get("last_loud_utc")})
        if loud:
            self.log(f"LOUD: {key}: NO DISPATCH - the process check cannot read the command line of {n} powershell "
                     f"process(es) (elevated, or another log-on session), and {len(blocking)} of them cannot be "
                     f"waived: {self._procs_text(blocking)}. It cannot rule out a {LOCAL_PASS_SCRIPT}. Fail safe: "
                     f"nothing is dispatched while this lasts and the crons serve the slots. V2 IS STALLED since "
                     f"{since} ({looks} blocked look(s)). An unreadable powershell is waived only when it is at "
                     f"least {limit_min} min old and has no child process but conhost.exe. Find them with: "
                     f"Get-CimInstance "
                     f"Win32_Process -Filter \"Name='powershell.exe' OR Name='pwsh.exe'\" | Where-Object "
                     f"{{ $null -eq $_.CommandLine }}. This line repeats at most once per "
                     f"{int(LOUD_EVERY.total_seconds() // 60)} min; the heartbeat carries the state on line 2.")
        elif self.echo:
            self.log(f"{key}: no dispatch: {len(blocking)} unreadable powershell command line(s) that cannot be "
                     f"waived (blocked since {since})")

    def process_waived(self, key: str, waived):
        """L-c: every unreadable powershell is at least UNREADABLE_BLOCKS_FOR old and has no child but conhost.exe.
        No block. Never silent: the state and the heartbeat list each one (pid, creation time, age), one log line
        when the waiver starts and at most one per LOUD_EVERY after."""
        limit_min = int(UNREADABLE_BLOCKS_FOR.total_seconds() // 60)
        now = self.now()
        s = self.load_state()
        pc = s.get("process_check") if isinstance(s.get("process_check"), dict) else {}
        was = pc.get("state") == "waived"
        if pc.get("state") == "unreadable":
            self.log(f"process check no longer blocks (blocked since {pc.get('unreadable_since')}, "
                     f"{pc.get('blocked_looks')} blocked look(s)): every unreadable powershell can now be waived")
        since = pc.get("waived_since") if was else _iso(now)
        last_loud = g._parse(pc["last_loud_utc"]) if was and pc.get("last_loud_utc") else None
        loud = last_loud is None or now - last_loud >= LOUD_EVERY
        self._set_process_check({"state": "waived", "waived_since": since, "last_seen_utc": _iso(now),
                                 "waived_procs": len(waived), "older_than_min": limit_min, "waived": list(waived),
                                 "last_loud_utc": _iso(now) if loud else pc.get("last_loud_utc")})
        if loud:
            self.log(f"LOUD: {key}: WAIVER - {len(waived)} powershell process(es) whose command line cannot be read "
                     f"(elevated, or another log-on session) do not block: {self._procs_text(waived)}. Each is at "
                     f"least {limit_min} min old and has no child process but conhost.exe, so it is not a "
                     f"{LOCAL_PASS_SCRIPT} at work (waived since {since}). NOT SEEN: a pass typed INSIDE such a "
                     f"window with -SkipCiCheck, in the instants it has no child process. Close the window(s) to "
                     f"end this line; it repeats at most once per {int(LOUD_EVERY.total_seconds() // 60)} min and "
                     f"the heartbeat carries the state on line 2.")

    def process_readable(self):
        """L-c: the process check read every command line. Clear a recorded block or waiver, and say it ended."""
        s = self.load_state()
        pc = s.get("process_check") if isinstance(s.get("process_check"), dict) else {}
        if pc.get("state") == "unreadable":
            self.log(f"process check readable again (blocked since {pc.get('unreadable_since')}, "
                     f"{pc.get('blocked_looks')} blocked look(s)); dispatching can resume")
        elif pc.get("state") == "waived":
            self.log(f"process check readable again: the waiver of {pc.get('waived_procs')} unreadable "
                     f"powershell(s) (since {pc.get('waived_since')}) has ended, none is left")
        self._set_process_check({"state": "clear", "checked_utc": _iso(self.now())})

    # -- readings
    def read_listings(self):
        """({wf: unfiltered}, {wf: sched}, notes, why_not) through the gate's own readers; why_not is set when the
        group cannot be ruled empty (R1660: a still-empty listing, or a read that failed)."""
        runs, sched, notes = {}, {}, []
        try:
            for wf in g.WRITERS:
                runs[wf], n = g.read_unfiltered(wf, self.gh.runs, sleep=self.sleep)
                notes += n
            for wf in g.WRITERS:
                sched[wf], n = g.read_sched(wf, self.gh.sched, runs[wf], sleep=self.sleep)
                notes += n
        except Exception as e:  # noqa: BLE001
            return runs, sched, notes, f"a listing could not be read ({type(e).__name__}: {str(e)[:120]})"
        empty = [wf for wf in g.WRITERS if not runs[wf] or not sched[wf]]
        if empty:
            return runs, sched, notes, f"listing still empty for {', '.join(empty)} (R1660: not 'no runs')"
        # A KNOWN-ROW POSITIVE CONTROL (review AR-470 round 2, F6): the newest run id seen by an earlier look must
        # still be in this unfiltered listing (newest-first, RUN_LIMIT rows). A non-empty but partial or stale
        # answer that lacks it is not evidence that the group is empty.
        state = self.load_state()
        seen = state.get("seen_max") if isinstance(state.get("seen_max"), dict) else {}
        for wf in g.WRITERS:
            ids = {r.get("databaseId") for r in runs[wf]}
            top = max((i for i in ids if isinstance(i, int)), default=None)
            known = seen.get(wf)
            if isinstance(known, int) and known not in ids and (top is None or top < known):
                return runs, sched, notes, (f"{wf} listing lacks run {known} seen by an earlier look (newest listed "
                                            f"{top}): a partial or stale answer")
        if not self.dry_run and "_unreadable" not in state:
            new = dict(seen)
            for wf in g.WRITERS:
                got = [r["databaseId"] for r in runs[wf] if isinstance(r.get("databaseId"), int)]
                if got:
                    new[wf] = max(got + ([seen[wf]] if isinstance(seen.get(wf), int) else []))
            if new != seen:
                state["seen_max"] = new
                self.save_state(state)
        return runs, sched, notes, None

    @staticmethod
    def unfinished(runs: dict, sched: dict):
        for wf in g.WRITERS:
            for r in list(runs.get(wf, [])) + list(sched.get(wf, [])):
                if r.get("status") != "completed":
                    return wf, r
        return None

    def zero_jobs(self, run_id) -> bool | None:
        try:
            return len(self.gh.jobs(run_id)) == 0
        except Exception:  # noqa: BLE001
            return None

    def open_slots(self, runs: dict, sched: dict, now: dt.datetime) -> list:
        """[(cron, wf, hour)] the gate still blocks on, oldest first (inside their own window, not credited)."""
        settled, _notes = g.settled_runs(runs, sched, now, self.gh.jobs)
        windows = g.cron_windows()
        out = []
        for wf, hours in g.WRITERS.items():
            both = list(runs.get(wf, [])) + list(sched.get(wf, []))
            for back in (1, 0):
                day = (now - dt.timedelta(days=back)).date()
                for h in hours:
                    cron = dt.datetime(day.year, day.month, day.day, h, tzinfo=dt.timezone.utc)
                    if not cron <= now < cron + windows[wf][h]:
                        continue
                    if not g.slot_credited(wf, h, cron, both, sched.get(wf, []), settled, windows):
                        out.append((cron, wf, h))
        return sorted(out)

    @staticmethod
    def listed_dispatches(wf: str, cron: dt.datetime, runs: dict) -> dict:
        """{databaseId: row} of the slot dispatches of this cron that GitHub lists."""
        mine = {}
        for r in runs.get(wf, []):
            s = g.run_slot(wf, r)
            if s and s[1] == "slot" and s[0] == cron and r.get("databaseId") is not None:
                mine[r["databaseId"]] = r
        return mine

    @staticmethod
    def _sent(state: dict, tag: str) -> int:
        try:
            return int((state.get("slots") or {}).get(tag, {}).get("sent", 0))
        except (AttributeError, TypeError, ValueError):
            return MAX_DISPATCHES          # an unreadable count must not read as "none sent"

    def dispatchable(self, wf: str, cron: dt.datetime, runs: dict, state: dict) -> tuple[bool, str]:
        tag = g.slot_tag(wf, cron)
        sent = self._sent(state, tag)
        mine = self.listed_dispatches(wf, cron, runs)
        if len(mine) < sent:
            return False, (f"{tag}: {sent} dispatch(es) sent, {len(mine)} listed - an unlisted dispatch is never "
                           f"sent again (AR-470 L2); the cron serves the slot")
        # L-a: the count is max(state, listing), so a lost or reset state file cannot reset the limit
        count = max(sent, len(mine))
        if count >= MAX_DISPATCHES:
            return False, (f"{tag}: {count} dispatches already (state {sent}, listed {len(mine)}; the limit is "
                           f"{MAX_DISPATCHES}); the cron serves the slot")
        for rid, r in mine.items():
            if r.get("conclusion") != "cancelled":
                return False, (f"{tag}: dispatch {rid} is {r.get('status')}/{r.get('conclusion')} and did not settle "
                               f"the slot - left to the cron (only an eviction is re-dispatched)")
            z = self.zero_jobs(rid)
            if z is not True:
                return False, (f"{tag}: dispatch {rid} was cancelled "
                               + ("WITH jobs (not an eviction)" if z is False else "and its jobs could not be read")
                               + " - left to the cron")
        return True, tag

    def open_extra(self, runs: dict, state: dict, now: dt.datetime):
        """(workflow, inputs, key) of an extra run whose time is now and that was not sent, or None (EXTRAS)."""
        for name, (wf, source, (h, m), window) in EXTRAS.items():
            for back in (0, 1):
                day = (now - dt.timedelta(days=back)).date()
                at = dt.datetime(day.year, day.month, day.day, h, m, tzinfo=dt.timezone.utc)
                if not at <= now < at + window or at.weekday() >= 5:
                    continue
                key = f"extra-{name}-{at:%H%M}Z-{at:%Y-%m-%d}"
                # the listing too: a lost state file must not send it again, and a run by hand serves as well
                listed = any((r.get("displayTitle") or "").startswith(f"manual source={source} ")
                             and g._parse(r["createdAt"]) >= at for r in runs.get(wf, []))
                if not listed and self._sent(state, key) == 0:
                    return wf, {"source": source}, key
        return None

    # -- one look
    def look(self) -> int:
        """0 = nothing wrong (dispatched or nothing to do), 1 = a reading failed."""
        self.trace = []
        stop = self.stopped()
        if stop:
            if self.echo:
                self.log(f"a STOP file is present ({stop}): nothing")
            return 0
        state = self.load_state()
        if "_unreadable" in state:
            self.log(f"the state file is unreadable ({state['_unreadable']}): no dispatch until a person fixes it")
            return 1
        now = self.now()
        runs, sched, notes, why_not = self.read_listings()
        if why_not:
            self.log(f"no dispatch: {why_not}")
            return 1
        busy = self.unfinished(runs, sched)
        if busy:
            if self.echo:
                self.log(f"no dispatch: {busy[0]} run {busy[1].get('databaseId')} is {busy[1].get('status')}")
            return 0
        slots = self.open_slots(runs, sched, now)
        target = None
        for cron, wf, _h in slots:
            ok, why = self.dispatchable(wf, cron, runs, state)
            if ok:
                target = (cron, wf)
                break
            if self.echo:
                self.log(why)
        if target is None:
            extra = self.open_extra(runs, state, now)
            if extra:
                return self._dispatch(*extra, state)
            if self.echo:
                self.log(f"nothing to dispatch ({len(slots)} open slot(s))")
            return 0
        cron, wf = target
        return self._dispatch(wf, {"slot": g.slot_tag(wf, cron)}, g.slot_tag(wf, cron), state)

    def _dispatch(self, wf: str, inputs: dict, key: str, state: dict) -> int:
        """Steps 1-6 of the docstring, in that order, under the critical-section lock."""
        cs = FileLock(self.paths["cs"])
        if not cs.acquire():
            self.log(f"{key}: another dispatcher holds the critical section; not now")
            return 0
        sent_call = False
        try:
            self.write_marker(f"{wf} {key}")                                   # 1
            self.trace.append("lock")
            if self._lock_present():                                          # 2
                self.log(f"{key}: logs/local_heavy.lock is present - a desktop pass holds the state; not now")
                return 0
            self.trace.append("process")
            try:
                matched, unreadable = self._pass_probe()                      # 3
                blocking, waived = split_unreadable(unreadable)
            except Exception as e:  # noqa: BLE001
                self.log(f"{key}: the local-pass process check failed ({e}); not now")
                return 1
            if matched:                          # a readable pass blocks at any age and wins over every waiver
                self.log(f"{key}: a run_local_heavy.ps1 process is running; not now")
                return 0
            if blocking:                         # L-c: fail safe, but loud, recorded and in the heartbeat
                self.process_unreadable(key, blocking, waived)
                return 0
            if waived:                           # L-c: old and childless; loud, recorded, in the heartbeat
                self.process_waived(key, waived)
            else:
                self.process_readable()
            self.trace.append("listings")
            runs, sched, _notes, why_not = self.read_listings()                # 4
            if why_not:
                self.log(f"{key}: no dispatch: {why_not}")
                return 1
            busy = self.unfinished(runs, sched)
            if busy:
                self.log(f"{key}: no dispatch: {busy[0]} run {busy[1].get('databaseId')} is {busy[1].get('status')}")
                return 0
            last = g._parse(state["last_dispatch_utc"]) if state.get("last_dispatch_utc") else None
            if last is not None and self.now() - last < DISPATCH_SPACING:   # 5
                self.log(f"{key}: a dispatch was sent at {state['last_dispatch_utc']}; not within 10 min")
                return 0
            if "slot" in inputs:   # the slot may have been served while we checked
                cron = g.parse_slot_tag(inputs["slot"], wf)
                if (cron, wf, cron.hour) not in self.open_slots(runs, sched, self.now()):
                    self.log(f"{key}: no longer open; nothing sent")
                    return 0
                ok, why = self.dispatchable(wf, cron, runs, state)
                if not ok:
                    self.log(why)
                    return 0
            if self.dry_run:
                self.log(f"DRY RUN: would dispatch {wf} {inputs} now (nothing sent, no state written)")
                return 0
            self.write_marker(f"{wf} {key}")                                   # 6: refresh, then send
            self.trace.append("dispatch")
            sent_call = True
            ok, said = self.gh.dispatch(wf, inputs)
            fresh = self.load_state()                  # keep what read_listings wrote (seen_max)
            state = state if "_unreadable" in fresh else {**state, **{k: v for k, v in fresh.items() if k != "slots"}}
            slots = state.setdefault("slots", {})
            rec = slots.setdefault(key, {"sent": 0})
            listed = (len(self.listed_dispatches(wf, g.parse_slot_tag(inputs["slot"], wf), runs))
                      if "slot" in inputs else 0)
            rec["sent"] = max(self._sent(state, key), listed) + 1          # L-a: heal a reset count too
            rec["last_utc"] = _iso(self.now())
            rec["gh_ok"] = ok
            state["last_dispatch_utc"] = _iso(self.now())
            self.save_state(state)
            if not ok:
                self.log(f"DISPATCH CALL FAILED for {wf} {inputs}: {said}. Not sent again until a listing shows "
                         f"what happened; the cron is the fallback"
                         + (f"; UNDER A WAIVER of {len(waived)} unreadable powershell(s): "
                            f"{self._procs_text(waived)}" if waived else ""))
                return 1
            self.log(f"DISPATCHED {wf} {inputs} (gh returned 0; both listings showed no unfinished run)"
                     + (f"; UNDER A WAIVER of {len(waived)} unreadable powershell(s): {self._procs_text(waived)}"
                        if waived else ""))
            self._wait_listed(wf, inputs)
            return 0
        finally:
            if not sent_call:
                self.remove_marker()
            cs.release()

    def _wait_listed(self, wf, inputs):
        want = f"slot {inputs['slot']}" if "slot" in inputs else None
        t_end = time.monotonic() + LIST_WAIT_S
        while time.monotonic() < t_end:
            self.sleep(LIST_POLL_S)
            try:
                rows = self.gh.runs(wf)
            except Exception:  # noqa: BLE001
                continue
            if want is None or any((r.get("displayTitle") or "") == want for r in rows):
                self.log(f"listed: {wf} {inputs}")
                return True
        self.log(f"NOT LISTED after {LIST_WAIT_S} s: {wf} {inputs} (the marker still blocks the desktop for 10 min "
                 f"from the dispatch; the slot's cron stays uncredited)")
        return False

    # -- rule M
    def manual(self, wf: str, inputs: dict, wait_min: float) -> int:
        t_end = time.monotonic() + wait_min * 60
        while True:
            self.trace = []
            stop = self.stopped()
            marker = g.read_marker(self.paths["marker"], self.now())
            young = marker is not None and self.now() - marker < g.MARKER_BLOCK
            if not stop and not young:
                runs, sched, _n, why_not = self.read_listings()
                busy = None if why_not else self.unfinished(runs, sched)
                if not why_not and not busy and not self._lock_present():
                    rc = self._dispatch(wf, inputs, f"manual {wf} {inputs}", self.load_state())
                    if "dispatch" in self.trace or self.dry_run:
                        return rc
            if time.monotonic() > t_end:
                self.log(f"manual {wf} {inputs}: gave up after {wait_min:g} min (group busy, lock, marker or STOP)")
                return 3
            self.sleep(60)

    # -- the loop
    def loop(self, looks: int = 0, sleep_s: int = 60) -> int:
        mx = NamedMutex(self.mutex_name)
        try:
            got = mx.acquire()
        except OSError as e:
            self.log(f"the loop mutex {self.mutex_name} could not be created ({e}); this copy leaves")
            return 1
        if not got:
            self.log(f"another copy holds the loop mutex {self.mutex_name}; this copy leaves")
            return 0
        lk = FileLock(self.paths["loop"])
        if not lk.acquire():
            mx.release()
            self.log("a dispatch loop is already running for this root; this copy leaves")
            return 0
        try:
            self.log(f"loop started (pid {os.getpid()})")
            n = 0
            while True:
                try:
                    self.look()
                except Exception as e:  # noqa: BLE001
                    self.log(f"a look ended with an error: {type(e).__name__}: {e}")
                try:
                    self.heartbeat()
                except OSError:
                    pass
                n += 1
                if looks and n >= looks:
                    self.log(f"loop ended after {n} look(s)")
                    return 0
                self.sleep(sleep_s)
        finally:
            lk.release()
            mx.release()


# ------------------------------------------------------------------ CLI with the hf starter's guards
def _refuse(msg: str) -> int:
    print(f"econ_dispatch: {msg} Nothing was done.", file=sys.stderr)
    return 2


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("command", choices=["loop", "look", "manual"], nargs="?", default="loop")
    ap.add_argument("--once", action="store_true", help="one look (same as the `look` command)")
    ap.add_argument("--dry-run", action="store_true", help="say what would be dispatched; send nothing")
    ap.add_argument("--root", default=None)
    ap.add_argument("--gh", default=None)
    ap.add_argument("--now", default=None, help="test only: the clock (ISO UTC)")
    ap.add_argument("--looks", type=int, default=None, help="test only: end the loop after N looks")
    ap.add_argument("--sleep", type=int, default=None, help="test only: seconds between looks")
    ap.add_argument("--workflow", choices=sorted(g.WRITERS), help="manual: the writer")
    ap.add_argument("--source", default="", help="manual: one source")
    ap.add_argument("--force", action="store_true", help="manual: force")
    ap.add_argument("--manual-dry-run", action="store_true", help="manual: the workflow's own dry_run input (daily)")
    ap.add_argument("--wait-min", type=float, default=360.0, help="manual: give up after this long")
    a = ap.parse_args(argv)
    once = a.once or a.command == "look"
    if a.root is not None and not os.path.isdir(a.root):
        return _refuse(f"--root {a.root!r} is not a folder that is there.")
    if a.gh is not None and (not a.gh or '"' in a.gh or " -" in a.gh):
        return _refuse(f"--gh {a.gh!r} is not the name of a program.")
    if a.gh is None:
        test_only = [n for n in ("now", "looks", "sleep") if getattr(a, n) is not None]
        if a.root is not None and not (once and a.dry_run):
            test_only.append("root (but with --once --dry-run)")
        if a.dry_run and not once:
            test_only.append("dry-run without --once")
        if test_only:
            return _refuse(f"without --gh the REAL gh is used, and this is for the test only: --{', --'.join(test_only)}.")
        # L-b: with the real gh, refuse to start unless the marker and the lock are the desktop pass's own files
        problems = root_problems(a.root or REAL_ROOT)
        if problems:
            lines = "\n  - ".join(problems)
            if not a.dry_run:
                return _refuse(f"this is not the checkout the desktop pass runs from, so its marker and lock would "
                               f"guard nothing:\n  - {lines}\n")
            print(f"econ_dispatch: WARNING (dry run, nothing is sent): not the desktop pass's checkout:\n  - {lines}",
                  file=sys.stderr)
    now = None
    if a.now:
        try:
            fixed = g._parse(a.now)
        except ValueError:
            return _refuse(f"--now {a.now!r} is not a time.")
        if not once and a.command != "manual" and not a.looks:
            return _refuse("--now without --once needs --looks.")
        now = (lambda: fixed)
    d = Dispatcher(a.root or REAL_ROOT, Gh(a.gh or REAL_GH), now=now, dry_run=a.dry_run, echo=once or a.dry_run)
    if a.command == "manual":
        if not a.workflow:
            return _refuse("manual needs --workflow.")
        inputs = {}
        if a.source:
            inputs["source"] = a.source
        if a.force:
            inputs["force"] = "true"
        if a.manual_dry_run:
            if a.workflow != "updater-daily.yml":
                return _refuse("--manual-dry-run exists only for updater-daily.yml.")
            inputs["dry_run"] = "true"
        return d.manual(a.workflow, inputs, a.wait_min)
    if once:
        return d.look()
    return d.loop(looks=a.looks or 0, sleep_s=60 if a.sleep is None else a.sleep)


if __name__ == "__main__":
    sys.exit(main())
