"""Keeps the self-hosted origin up from the start of Windows, before anybody signs in.

One supervisor process. The boot task (service/boot_task.ps1) starts it as NT AUTHORITY\\LOCAL SERVICE with the
task's own SID, so no password is stored. README.md in this folder says how to use it.

    python -I -B origin_service.py run    --config <service.json>     (what the task runs)
    python -I -B origin_service.py check  --config <service.json>     (starts nothing; exit 0 = could start)
    python -I -B origin_service.py status --config <service.json>     (exit 0 = UP, fresh, nothing to look at)

START ORDER: the disks and files -> the blob sidecar -> the active catalogue instance -> checks straight at the
instance -> the router -> the same checks through the router. The tunnel (its own Windows service) may be up
earlier: its only way in is the router port, and nothing listens there until the instance has passed.

THE CODE IT RUNS comes from its own package only (`code`, `python`, `node` in the config). From a generation in
<root>/work it takes DATA (persist/), never a program: the package's worker serves every generation, whatever
worker the generation was made with. So a swap or a flip back never waits for a new package, and the checks below
refuse data that this worker cannot read. The licence block list is the package's: `swap.py --service` refuses to
build while the package lacks an id of the checkout's list.

IT DOES NOT BUILD A CATALOGUE COPY. It starts the generation that work/instances.json records for the active
target of the router state file. `swap.py --service` builds a new one and asks this program to start it
(work/service_request.json, answered in work/service_answer.json): then this program owns the instance from its
first second, may stop it, and it outlives the session that ran the swap. After the flip this program stops the
old instance when the router shows nothing in flight on it. A swap without --service is refused while
this program writes its status. An instance that a session started before that is served, and is started again from here
when the session ends.

HEALTH is not "the process lives". Every check_every_s, through the router, also while it waits for something:
  - a request WITHOUT the secret must get the origin's 403 (an answer with data is a door fault -> HOLD);
  - swap.health, the check of the swap itself: the source list, and the stored title of one series from EACH
    catalogue file;
  - at least min_sources_share of the number of sources that the swap counted;
  - /v1/withheld answers 200;
  - one CSV per catalogue file has a header and a row whose value is not empty.
LIMITS: fail_limit failures in fail_window_s -> everything stops for cooldown_s; more than max_cooldowns of those
in a day -> HOLD, until a person deletes the file. day_limit failures, or day_limit bad checks, in a day ->
`attention` in the status, no stop (a service that is bad two times and good one time, again and again, never fills
the other limits). A restart of the computer ends a cooldown. STOP is the file for a person's own pause.
`attention` is also set by HOLD, by STOP, by attention_after_s without UP, and when the installed program is more
than program_behind_days behind the checkout (measured by each `swap.py --service`, work/service_program.json).
ONE COPY: a share-none handle on <root>/tmp/origin_logon.lock, the lock the log-on script also takes.
NO ORPHANS: the supervisor puts itself into a job object with KILL_ON_JOB_CLOSE, so its end ends every child.

This file never prints the secret. It reads it from the package worker's .dev.vars, the file wrangler reads.
"""
from __future__ import annotations

import argparse
import contextlib
import ctypes
import datetime as _dt
import http.client
import json
import logging
import logging.handlers
import math
import os
import re
import shutil
import socket
import subprocess
import sys
import time
import urllib.parse
import zlib

WIN = os.name == "nt"
SECRET_HEADER = "x-econ-origin-secret"
MARK_HEADER = "x-econ-origin"
INSTANCE_HEADER = "x-econ-instance"
STATUS_PATH = "/__router/status"
CSV_CAP = 4 * 1024 * 1024
LOG_CAP = 20 * 1024 * 1024
DAY = 86400.0
NOT_INSTANCES = ("sidecar", "router")

DEFAULTS = {
    "router_port": 8787, "sidecar_port": 8798, "tunnel_metrics_port": 20241,
    "disk_wait_s": 900, "start_timeout_s": 300, "tick_s": 5, "check_every_s": 60, "check_fail_limit": 3,
    "http_timeout_s": 30, "fail_limit": 5, "fail_window_s": 1800, "cooldown_s": 1800, "max_cooldowns": 3,
    "day_limit": 12, "attention_after_s": 900, "min_sources_share": 0.95, "drain_settle_s": 3,
    "withheld_memory_s": 900, "program_behind_days": 14,
}
REQUIRED = ("root", "code", "state_dir", "blobs", "python", "node")


class NotReady(RuntimeError):
    """Something is not there yet, or belongs to somebody else: wait and look again. Not counted as a failure."""


class Failed(RuntimeError):
    """A start or a check failed: counted against the limit."""


class DoorFault(RuntimeError):
    """The origin answered data without the secret, or something else answers in its place: HOLD at once."""


class LockBusy(RuntimeError):
    pass


def utc(t: float | None = None) -> str:
    return _dt.datetime.fromtimestamp(time.time() if t is None else t, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_config(path: str) -> dict:
    with open(path, encoding="utf-8-sig") as fh:
        given = json.load(fh)
    here = os.path.dirname(os.path.abspath(path))         # the package folder: its own code and Python by default
    given = {"code": os.path.join(here, "code"), "python": os.path.join(here, "python", "python.exe"), **given}
    unknown = sorted(k for k in given if k not in DEFAULTS and k not in REQUIRED and not k.startswith("_"))
    if unknown:
        raise ValueError(f"unknown keys in {path}: {unknown}")
    missing = [k for k in REQUIRED if not given.get(k)]
    if missing:
        raise ValueError(f"missing keys in {path}: {missing}")
    cfg = {**DEFAULTS, **{k: v for k, v in given.items() if not k.startswith("_")}}
    for k in DEFAULTS:
        if isinstance(cfg[k], bool) or not isinstance(cfg[k], (int, float)) or cfg[k] <= 0:
            raise ValueError(f"{k} in {path} must be a number above 0")
    for k in REQUIRED:
        if not os.path.isabs(cfg[k]):
            raise ValueError(f"{k} in {path} must be a full path")
        cfg[k] = os.path.normpath(cfg[k])
    return cfg


def write_json(path: str, obj: dict) -> None:
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=1)
    for attempt in range(50):                             # a reader without delete-sharing blocks a replace briefly
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == 49:
                raise
            time.sleep(0.02)


def package_commit(code: str) -> str | None:
    """The commit in PACKAGE.json (make_package.py), beside the package's code folder; None without one."""
    try:
        with open(os.path.join(os.path.dirname(code), "PACKAGE.json"), encoding="utf-8") as fh:
            return str(json.load(fh)["commit"])
    except (OSError, ValueError, KeyError, TypeError):
        return None


# ---- Windows: the lock, the job object ---------------------------------------------------------------------
def _k32():
    from ctypes import wintypes as w
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID, w.DWORD, w.DWORD, w.HANDLE]
    k.CreateFileW.restype = w.HANDLE
    k.CreateJobObjectW.argtypes = [w.LPVOID, w.LPCWSTR]
    k.CreateJobObjectW.restype = w.HANDLE
    k.SetInformationJobObject.argtypes = [w.HANDLE, ctypes.c_int, w.LPVOID, w.DWORD]
    k.SetInformationJobObject.restype = w.BOOL
    k.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
    k.AssignProcessToJobObject.restype = w.BOOL
    k.TerminateJobObject.argtypes = [w.HANDLE, w.UINT]
    k.TerminateJobObject.restype = w.BOOL
    k.GetCurrentProcess.restype = w.HANDLE
    k.CloseHandle.argtypes = [w.HANDLE]
    k.GetProcessTimes.argtypes = [w.HANDLE] + [ctypes.POINTER(w.FILETIME)] * 4
    k.GetProcessTimes.restype = w.BOOL
    return k


def take_lock(path: str):
    """The share-none handle the log-on script takes ([IO.File]::Open(..., 'None')): one of the two at a time.
    Held until this process ends. Raises LockBusy when somebody has it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if WIN:
        k = _k32()
        h = k.CreateFileW(path, 0x80000000 | 0x40000000, 0, None, 4, 0x80, None)      # OPEN_ALWAYS, share 0
        if h is None or h == ctypes.c_void_p(-1).value:
            err = ctypes.get_last_error()
            if err == 32:                                 # ERROR_SHARING_VIOLATION
                raise LockBusy(path)
            raise OSError(err, f"cannot open {path} (Windows error {err})")
        return h
    import fcntl
    fh = open(path, "a+b")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        raise LockBusy(path) from None
    return fh


def open_append(path: str):
    """A log handle for a child. On Windows the right "append" only: the system puts each write at the end of the
    file, so trim_logs can empty the file while the child writes (Python's own "ab" keeps an offset there)."""
    if not WIN:
        return open(path, "ab")
    import msvcrt
    h = _k32().CreateFileW(path, 0x0004 | 0x00100000, 7, None, 4, 0x80, None)     # FILE_APPEND_DATA | SYNCHRONIZE
    if h is None or h == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_last_error(), f"cannot open {path}")
    return os.fdopen(msvcrt.open_osfhandle(h, os.O_APPEND), "ab")


class Job:
    """A job object whose processes all end when its last handle closes (JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)."""

    def __init__(self):
        from ctypes import wintypes as w

        class Basic(ctypes.Structure):
            _fields_ = [("PerProcessUserTimeLimit", ctypes.c_int64), ("PerJobUserTimeLimit", ctypes.c_int64),
                        ("LimitFlags", w.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                        ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", w.DWORD),
                        ("Affinity", ctypes.c_size_t), ("PriorityClass", w.DWORD), ("SchedulingClass", w.DWORD)]

        class Extended(ctypes.Structure):
            _fields_ = [("Basic", Basic), ("IoInfo", ctypes.c_uint64 * 6), ("ProcessMemoryLimit", ctypes.c_size_t),
                        ("JobMemoryLimit", ctypes.c_size_t), ("PeakProcessMemoryUsed", ctypes.c_size_t),
                        ("PeakJobMemoryUsed", ctypes.c_size_t)]
        self.k = _k32()
        self.h = self.k.CreateJobObjectW(None, None)
        if not self.h:
            raise OSError(ctypes.get_last_error(), "CreateJobObject failed")
        info = Extended()
        info.Basic.LimitFlags = 0x2000                    # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not self.k.SetInformationJobObject(self.h, 9, ctypes.byref(info), ctypes.sizeof(info)):
            raise OSError(ctypes.get_last_error(), "SetInformationJobObject failed")

    def add(self, handle) -> None:
        if not self.k.AssignProcessToJobObject(self.h, handle):
            raise OSError(ctypes.get_last_error(), "AssignProcessToJobObject failed")

    def add_self(self) -> None:
        self.add(self.k.GetCurrentProcess())

    def end(self) -> None:
        if self.h:
            self.k.TerminateJobObject(self.h, 1)
            self.k.CloseHandle(self.h)
            self.h = None


class Child:
    """One program with its whole tree: a nested job on Windows, a session elsewhere."""

    def __init__(self, name: str, argv: list, cwd: str, env: dict, log_path: str):
        self.name = name
        self.job = Job() if WIN else None
        with open_append(log_path) as log:
            log.write(f"--- {utc()} start {name}\n".encode())
            log.flush()
            kw: dict = {"creationflags": 0x08000000 | 0x200} if WIN else {"start_new_session": True}
            self.p = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                      stderr=subprocess.STDOUT, **kw)
        if self.job:
            try:
                self.job.add(int(self.p._handle))
            except OSError:
                self.p.kill()
                raise
        self.created = self._created()

    def _created(self) -> float | None:
        """The same number psutil gives (swap.py compares it within 1 s before it stops anything)."""
        if not WIN:
            try:
                import psutil
                return psutil.Process(self.p.pid).create_time()
            except Exception:                             # noqa: BLE001 - no psutil here: the record stays without it
                return None
        from ctypes import wintypes as w
        t = [w.FILETIME() for _ in range(4)]
        if not _k32().GetProcessTimes(int(self.p._handle), *[ctypes.byref(x) for x in t]):
            return None
        return ((t[0].dwHighDateTime << 32) + t[0].dwLowDateTime) / 1e7 - 11644473600.0

    def alive(self) -> bool:
        return self.p.poll() is None

    def stop(self) -> None:
        if self.job:
            self.job.end()
        else:
            import signal
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(self.p.pid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired):
            self.p.wait(timeout=30)


# ---- probes ------------------------------------------------------------------------------------------------
def listening(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(2)
        return s.connect_ex(("127.0.0.1", port)) == 0


def get(port: int, path: str, timeout: float, secret: str | None = None, cap: int | None = None):
    """(status, headers, body). At most `cap` bytes of the body are read."""
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        c.request("GET", path, headers={SECRET_HEADER: secret} if secret else {})
        r = c.getresponse()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read(cap) if cap else r.read()
    finally:
        c.close()


def csv_has_values(body: bytes, headers: dict) -> bool:
    """A header line with a comma and at least one row after it whose last field is not empty. Rows of empty
    cells are NOT data. A body cut at the cap is judged on what was read."""
    if (headers.get("content-encoding") or "").strip().lower() == "gzip":
        try:
            body = zlib.decompressobj(31).decompress(body, CSV_CAP)
        except zlib.error:
            return False
    lines = [ln for ln in body.decode("utf-8", "replace").splitlines() if ln.strip() and not ln.startswith("#")]
    if len(lines) < 2 or "," not in lines[0]:
        return False
    return any("," in ln and ln.rsplit(",", 1)[1].strip().strip('"').lower() not in ("", "nan", "null", "none")
               for ln in lines[1:])


def door_check(port: int, instance: str, timeout: float) -> None:
    """A request without the secret: the origin's own 403, from the instance on record. It comes FIRST, so the
    secret is never sent to a program that has not shown the instance id."""
    status, headers, _ = get(port, "/v1/sources", timeout)
    if status == 200:
        raise DoorFault(f"port {port} answered /v1/sources WITHOUT the secret")
    if status != 403 or headers.get(MARK_HEADER) != "1":
        raise Failed(f"port {port}: a request without the secret got {status}, not the origin's 403")
    if headers.get(INSTANCE_HEADER) != instance:
        raise DoorFault(f"port {port} is answered by another instance than the one on record")


# ---- the supervisor ----------------------------------------------------------------------------------------
class Supervisor:
    def __init__(self, cfg: dict, commands: dict | None = None, log: logging.Logger | None = None):
        self.cfg = cfg
        self.root = cfg["root"]
        self.work = os.path.join(self.root, "work")
        self.worker = os.path.join(cfg["code"], "api", "worker")
        self.logs = os.path.join(cfg["state_dir"], "logs")
        self.tmp = os.path.join(cfg["state_dir"], "tmp")
        self.state_path = os.path.join(self.root, "router_state.json")
        self.status_path = os.path.join(self.work, "service_status.json")
        self.request_path = os.path.join(self.work, "service_request.json")
        self.answer_path = os.path.join(self.work, "service_answer.json")
        self.program_path = os.path.join(self.work, "service_program.json")
        self.memory_path = os.path.join(self.logs, "service_memory.json")
        self.package = package_commit(cfg["code"])
        self.commands = commands or {}
        self.log = log or logging.getLogger("origin_service")
        self.kids: dict = {}                              # "sidecar", "router", and one per target name -> Child
        self.active: str | None = None
        self.adopted: str | None = None                   # the instance id of a process that a swap session started
        self.answered: str | None = None                  # the id of the last request that was answered
        self.record_pending = False
        self.tunnel, self.tunnel_at = None, -1e9
        self.withheld_seen: dict = {}                     # series id -> when the list last held it
        self.checked: dict = {}
        self.bad_checks = 0
        self.last_check = self.last_trim = 0.0
        self.last_good = None
        self.not_up_since = time.monotonic()
        self.zero_since: dict = {}
        self.state, self.why = "STARTING", ""
        self.memory = self._load_memory()

    # -- small state --
    def _load_memory(self) -> dict:
        """Failures and cooldowns, kept over a restart of this program. A restart of the COMPUTER ends a cooldown
        (a person who restarts to repair must not wait for it); the count of the day stays."""
        boot = time.time() - time.monotonic()
        m = {"failures": [], "day": [], "cooldowns": [], "bad": [], "boot": boot}
        try:
            with open(self.memory_path, encoding="utf-8") as fh:
                d = json.load(fh)
            for k in ("failures", "day", "cooldowns", "bad"):
                m[k] = [float(x) for x in d.get(k, [])]
            before = float(d.get("boot", 0))
        except FileNotFoundError:
            return m
        except (ValueError, TypeError, AttributeError, OSError) as e:
            self.log.warning("the memory file is not readable (%s): counting from zero", e)
            return {"failures": [], "day": [], "cooldowns": [], "bad": [], "boot": boot}
        if abs(boot - before) > 600:
            if m["failures"] or m["cooldowns"]:
                self.log.info("the computer was restarted: %d failures and %d cooldowns no longer hold the start",
                              len(m["failures"]), len(m["cooldowns"]))
            m["failures"], m["cooldowns"] = [], []
        return m

    def attention(self) -> list:
        """What a person must look at. The log-on note shows it; `status` ends with 1 while there is any."""
        out = []
        if self.state in ("HOLD", "STOP"):
            out.append(self.why)
        elif self.state != "UP" and time.monotonic() - self.not_up_since > self.cfg["attention_after_s"]:
            out.append(f"not UP for {(time.monotonic() - self.not_up_since) / 60:.0f} minutes: {self.state}: {self.why}")
        n = len(self._recent("day", DAY))
        if n >= self.cfg["day_limit"]:
            out.append(f"{n} failures in 24 hours")
        n = len(self._recent("bad", DAY))
        if n >= self.cfg["day_limit"]:
            out.append(f"{n} bad checks in 24 hours")
        lag = self.program_lag()
        if lag:
            out.append(lag)
        return out

    def program_lag(self) -> str | None:
        """What the last swap wrote about the age of the installed program (swap.py note_program)."""
        try:
            with open(self.program_path, encoding="utf-8") as fh:
                d = json.load(fh)
            if d["package"] != self.package:
                return None                               # written for the package before this one
            if d.get("error"):
                return f"the installed program could not be compared with the checkout: {str(d['error'])[:200]}"
            if not d.get("behind_since"):
                return None
            since = _dt.datetime.strptime(d["behind_since"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_dt.timezone.utc)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None
        days = (time.time() - since.timestamp()) / DAY
        if days <= self.cfg["program_behind_days"]:
            return None
        return f"the installed program is {days:.0f} days behind the checkout: install a new package"

    def beat(self) -> None:
        """The status file: written each turn and while something is waited for."""
        if time.monotonic() - self.tunnel_at > 60:        # reported, never acted on: Windows restarts the tunnel
            self.tunnel, self.tunnel_at = None, time.monotonic()
            with contextlib.suppress(Exception):
                self.tunnel = get(int(self.cfg["tunnel_metrics_port"]), "/ready", 2)[0] == 200
        with contextlib.suppress(OSError):
            write_json(self.status_path, {
                "utc": utc(), "state": self.state, "why": self.why, "attention": self.attention(),
                "supervisor_pid": os.getpid(), "last_good_check": self.last_good, "checked": self.checked,
                "active": self.active, "started_by_a_session": bool(self.adopted),
                "package_commit": self.package, "code": self.cfg["code"],
                "children": {k: c.p.pid for k, c in self.kids.items() if c.alive()}, "tunnel_ready": self.tunnel,
                "failures_in_window": len(self._recent()), "failures_24h": len(self._recent("day", DAY)),
                "bad_checks_24h": len(self._recent("bad", DAY)),
                "cooldowns_24h": len(self.memory["cooldowns"])})

    def set_state(self, state: str, why: str = "") -> None:
        if (state, why) != (self.state, self.why):
            self.log.info("%s%s", state, f": {why}" if why else "")
        if state == "UP" or self.state == "UP":
            self.not_up_since = time.monotonic()
        self.state, self.why = state, why
        self.beat()

    def _recent(self, what: str = "failures", span: float | None = None) -> list:
        now, span = time.time(), span or self.cfg["fail_window_s"]
        return [t for t in self.memory[what] if 0 <= now - t < span]      # a clock set back: the future does not count

    def parked(self) -> str | None:
        for name in ("HOLD", "STOP"):
            if os.path.lexists(os.path.join(self.root, name)):
                return name
        return None

    def hold(self, why: str) -> None:
        self.log.error("HOLD: %s", why)
        try:
            with open(os.path.join(self.root, "HOLD"), "x", encoding="utf-8") as fh:
                fh.write(f"{utc()} origin_service: {why}\nRead service.log in {self.logs}. Delete this file to let "
                         "the service start again.\n")
        except FileExistsError:
            pass
        finally:
            self.stop_all()

    def failed(self, why: str) -> None:
        now = time.time()
        self.memory["failures"] = self._recent() + [now]
        self.memory["day"] = self._recent("day", DAY) + [now]
        n = len(self.memory["failures"])
        self.log.error("failure %d of %d in the window, %d in 24 hours: %s", n, self.cfg["fail_limit"],
                       len(self.memory["day"]), why)
        if n >= self.cfg["fail_limit"]:
            self.stop_all()
            self.memory["failures"] = []
            self.memory["cooldowns"] = self._recent("cooldowns", DAY) + [now]
        too_many = len(self.memory["cooldowns"]) > self.cfg["max_cooldowns"]
        if too_many:                                      # counting starts again after a person deletes HOLD
            self.memory["failures"], self.memory["cooldowns"] = [], []
        write_json(self.memory_path, self.memory)
        if too_many:
            self.hold(f"more than {self.cfg['max_cooldowns']} cooldowns in a day; the last failure: {why}")

    def cooling(self) -> float:
        """Seconds left to wait: the cooldown after the limit, or a growing pause after each failure."""
        now = time.time()
        left = 0.0
        if self.memory["cooldowns"] and now >= self.memory["cooldowns"][-1]:
            left = self.memory["cooldowns"][-1] + self.cfg["cooldown_s"] - now
        recent = self._recent()
        if recent:
            left = max(left, recent[-1] + min(self.cfg["tick_s"] * 2 ** (len(recent) - 1), 120) - now)
        return left

    # -- programs --
    def env(self) -> dict:
        """A small, fixed environment: nothing of the account that starts us. HOME and TEMP are inside state_dir,
        which no ordinary user can write: node looks for modules in HOME too."""
        home = os.path.join(self.cfg["state_dir"], "home")
        os.makedirs(home, exist_ok=True)
        e = {"TMP": self.tmp, "TEMP": self.tmp, "TMPDIR": self.tmp, "HOME": home, "USERPROFILE": home,
             "APPDATA": home, "LOCALAPPDATA": home, "PYTHONIOENCODING": "utf-8", "PYTHONDONTWRITEBYTECODE": "1",
             "WRANGLER_SEND_METRICS": "false"}
        if WIN:
            sysroot = os.environ.get("SystemRoot", r"C:\Windows")
            e.update({"SystemRoot": sysroot, "SystemDrive": sysroot[:2], "ComSpec": sysroot + r"\System32\cmd.exe",
                      "PATHEXT": ".COM;.EXE;.BAT;.CMD",
                      "PATH": os.pathsep.join([os.path.dirname(self.cfg["node"]), sysroot + r"\System32", sysroot])})
            for k in ("NUMBER_OF_PROCESSORS", "PROCESSOR_ARCHITECTURE", "OS", "windir", "ProgramData", "ProgramFiles"):
                if k in os.environ:
                    e[k] = os.environ[k]
        else:
            e["PATH"] = os.environ.get("PATH", "/usr/bin:/bin")
        return e

    def start(self, name: str, rec: dict | None = None) -> None:
        cfg = self.cfg
        kind = name if name in NOT_INSTANCES else "instance"
        if kind in self.commands:
            argv, cwd = self.commands[kind](cfg, rec)
        elif kind == "sidecar":
            argv = [cfg["python"], "-I", "-B", "-u", os.path.join(cfg["code"], "tools", "selfhost", "blob_sidecar.py"),
                    "--root", cfg["blobs"], "--port", str(cfg["sidecar_port"])]
            cwd = cfg["code"]
        elif kind == "router":
            argv = [cfg["python"], "-I", "-B", "-u", os.path.join(cfg["code"], "tools", "selfhost", "router.py"),
                    "--state", self.state_path, "--port", str(cfg["router_port"])]
            cwd = cfg["code"]
        else:
            import swap                                   # the one place that knows wrangler's command line
            argv = swap.wrangler_command(rec["port"], os.path.join(rec["gen"], "persist"), rec["instance"])
            argv[0], cwd = cfg["node"], self.worker
        self.kids[name] = Child(name, argv, cwd, self.env(), self.child_log(kind))
        self.log.info("started %s: pid %d", name, self.kids[name].p.pid)

    def child_log(self, kind: str) -> str:
        return os.path.join(self.logs, f"service_{kind}.log")

    def trim_logs(self) -> None:
        """A child's log stays under LOG_CAP, also while it runs: one old copy, then the file is emptied. The
        children append (open_append), so they go on at the new end."""
        self.last_trim = time.monotonic()
        for kind in (*NOT_INSTANCES, "instance"):
            path = self.child_log(kind)
            with contextlib.suppress(OSError):
                if os.path.getsize(path) > LOG_CAP:
                    shutil.copyfile(path, path + ".1")
                    os.truncate(path, 0)

    def stop(self, name: str) -> None:
        kid = self.kids.pop(name, None)
        if kid:
            kid.stop()
            self.log.info("stopped %s", name)

    def stop_all(self) -> None:
        for name in ["router"] + [k for k in self.kids if k not in NOT_INSTANCES] + ["sidecar"]:
            self.stop(name)                               # the public way in first

    def wait_port(self, name: str, port: int) -> None:
        end = time.monotonic() + self.cfg["start_timeout_s"]
        while not listening(port):
            if not self.kids[name].alive():
                raise Failed(f"{name} ended with {self.kids[name].p.returncode} before it listened on {port}")
            if time.monotonic() > end:
                raise Failed(f"{name} did not listen on {port} in {self.cfg['start_timeout_s']} s")
            self.beat()
            time.sleep(0.5)

    # -- what to serve --
    def read_json(self, path: str) -> dict:
        try:
            with open(path, encoding="utf-8") as fh:
                d = json.load(fh)
            if not isinstance(d, dict):
                raise ValueError("not an object")
            return d
        except (OSError, ValueError) as e:                # being replaced, or the disk is not there yet
            raise NotReady(f"{os.path.basename(path)} is not readable ({type(e).__name__})") from None

    def valid(self, name: str, rec: dict | None, targets: dict) -> dict:
        """A generation record, checked against the disk. It comes from a file that a user can write: only plain
        values pass, and only a folder directly in <root>/work."""
        if not rec or not isinstance(rec.get("gen"), str) or not rec.get("instance"):
            raise Failed(f"no record of a generation for {name!r}: a new swap is needed")
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", str(rec["instance"])):
            raise Failed(f"the instance id of {name!r} is not a plain word")
        if name not in targets or urllib.parse.urlsplit(targets[name]).port != rec.get("port"):
            raise Failed(f"the port of {name!r} differs between the router state and its record")
        if os.path.normcase(os.path.dirname(os.path.realpath(rec["gen"]))) != os.path.normcase(os.path.realpath(self.work)):
            raise Failed(f"the generation of {name!r} is not a folder in {self.work}")
        if not os.path.isdir(os.path.join(rec["gen"], "persist")):
            raise Failed(f"{rec['gen']} has no persist folder: a new swap is needed")
        return rec

    def target(self) -> tuple[str, dict]:
        st = self.read_json(self.state_path)
        recs = self.read_json(os.path.join(self.work, "instances.json"))
        return st["active"], self.valid(st["active"], recs.get(st["active"]), st["targets"])

    def missing(self) -> list:
        need = [self.state_path, os.path.join(self.work, "instances.json"), os.path.join(self.cfg["blobs"], "index.db"),
                os.path.join(self.cfg["blobs"], "objects"), self.worker, self.cfg["python"], self.cfg["node"]]
        return [p for p in need if not os.path.exists(p)]

    def secret(self) -> str:
        import swap
        return swap.read_secret(self.worker)

    def record(self) -> None:
        """Writes the pid of an instance that we started into instances.json. Not while a swap holds the lock: it
        writes the file from its own memory; we write when it is done."""
        import swap
        try:
            with swap.swap_lock(self.work):
                recs = swap.load_instances(self.work)
                for name, kid in self.kids.items():
                    if name in recs and name not in NOT_INSTANCES:
                        recs[name].update({"pid": kid.p.pid, "created": kid.created, "started_by": "origin_service"})
                swap.save_instances(self.work, recs)
            self.record_pending = False
        except swap.SwapRefused:
            self.record_pending = True

    # -- the checks --
    def verify(self, port: int, rec: dict) -> dict:
        """The whole check on one port: the instance's own, or the router's. swap.health is the swap's check; the
        numbers it is held to are the ones that the swap measured on this generation (instances.json, "check")."""
        import swap
        limit, inst = self.cfg["http_timeout_s"], rec["instance"]
        want = rec.get("check")
        if not want or not want.get("sources") or not want.get("candidates", {}).get("primary"):
            raise Failed("the record of this generation holds no check numbers: a new swap is needed")
        door_check(port, inst, limit)
        secret = self.secret()
        st, h, body = get(port, "/v1/withheld", limit, secret)
        if st != 200 or h.get(INSTANCE_HEADER) != inst:
            raise Failed(f"port {port}: /v1/withheld answered {st}")
        now = time.monotonic()
        self.withheld_seen.update({i: now for i in (json.loads(body).get("ids") or {})})
        # a withheld sample answers 404, for some minutes also after it left the list (the worker keeps its copy)
        self.withheld_seen = {i: t for i, t in self.withheld_seen.items() if now - t < self.cfg["withheld_memory_s"]}
        samples = {label: [tuple(c) for c in cs if c[0] not in self.withheld_seen]
                   for label, cs in want["candidates"].items()}
        try:
            out = swap.health(f"http://127.0.0.1:{port}", secret, samples, None, limit, inst)
        except swap.SwapRefused as e:
            raise Failed(f"port {port}: {e}") from None
        least = math.ceil(want["sources"] * self.cfg["min_sources_share"])
        if out["sources"] < least:
            raise Failed(f"port {port}: {out['sources']} sources, fewer than {least} (the swap counted {want['sources']})")
        for label, cs in samples.items():
            if not cs:
                continue                                  # nothing to ask in this file, as at the swap
            if not out.get(label):
                raise Failed(f"port {port}: no series of the {label} catalogue file answers any more")
            why = "no series was asked"
            for sid, _src, _title in cs[:5]:
                st, h, body = get(port, "/v1/series/" + urllib.parse.quote(sid, safe=":") + ".csv", limit, secret, CSV_CAP)
                why = f"{sid}: " + (f"CSV answered {st}" if st != 200 else "the CSV holds no value")
                if st == 200 and csv_has_values(body, h):
                    why = ""
                    break
            if why:
                raise Failed(f"port {port}: no {label} sample has values (last: {why})")
        return out

    def check(self) -> None:
        """The end-to-end check, through the router as the tunnel sees it."""
        self.last_check = time.monotonic()
        _name, rec = self.target()
        try:
            self.checked = self.verify(self.cfg["router_port"], rec)
        except DoorFault:
            if self.target()[1]["instance"] != rec["instance"]:
                return                                    # a swap flipped between our two reads
            raise
        self.bad_checks, self.last_good = 0, utc()

    def scheduled_check(self) -> bool:
        """The check when it is due. False while the last one was bad. At the limit everything stops."""
        if time.monotonic() - self.last_check < self.cfg["check_every_s"]:
            return not self.bad_checks
        try:
            self.check()
            return True
        except DoorFault:
            raise
        except Exception as e:                            # noqa: BLE001 - a check that cannot be made is a bad check
            self.bad_checks += 1
            self.memory["bad"] = [*self._recent("bad", DAY), time.time()]
            with contextlib.suppress(OSError):
                write_json(self.memory_path, self.memory)
            n, of = self.bad_checks, self.cfg["check_fail_limit"]
            self.set_state("DEGRADED", f"check {n} of {of} failed: {e}")
            if n < of:
                return False
            self.bad_checks = 0
            self.stop_all()
            raise Failed(f"{of} checks in a row failed; the last: {e}") from None

    # -- the steps --
    def ensure(self) -> None:
        """Brings up what is not up, in order. Returns only when the router may be open."""
        cfg = self.cfg
        gone = self.missing()
        if gone:
            raise NotReady("not there yet: " + ", ".join(gone[:3]))
        for name, port in (("sidecar", cfg["sidecar_port"]), ("router", cfg["router_port"])):
            kid = self.kids.get(name)
            if kid and not kid.alive():
                self.stop(name)
                raise Failed(f"{name} ended with {kid.p.returncode}")
            if not kid and listening(port):
                raise NotReady(f"port {port} belongs to a program that this service did not start")
        name, rec = self.target()
        if "sidecar" not in self.kids:
            self.set_state("STARTING", "sidecar")
            self.start("sidecar")
            self.wait_port("sidecar", cfg["sidecar_port"])
        fresh = self.ensure_instance(name, rec)
        self.active = name
        self.retire(name)
        if "router" not in self.kids:
            self.start("router")
            self.wait_port("router", cfg["router_port"])
            fresh = True
        if fresh:
            try:
                self.check()
            except BaseException:
                self.stop("router")                       # it stays open only for what has passed
                raise

    def ensure_instance(self, name: str, rec: dict) -> bool:
        """True when it was started now."""
        kid = self.kids.get(name)
        if kid:
            if kid.alive():
                return False
            self.stop(name)
            raise Failed(f"the instance {name} ended with {kid.p.returncode}")
        if listening(rec["port"]):                        # a swap session serves it
            if self.adopted != rec["instance"] or "router" not in self.kids:
                try:
                    self.verify(rec["port"], rec)
                except (Failed, OSError, ValueError, http.client.HTTPException) as e:
                    self.stop("router")
                    raise NotReady(f"the instance {name} was started by another session and does not pass ({e}). This "
                                   "service may not end it: end that process, or flip to the other generation") from None
                self.adopted = rec["instance"]
                self.log.info("%s is served by a process of another session", name)
            return False
        self.adopted = None
        self.set_state("STARTING", f"instance {name}")
        self.launch(name, rec)
        self.record()
        return True

    def launch(self, name: str, rec: dict) -> None:
        """Starts an instance and checks it straight on its own port. It is stopped again when it does not pass."""
        self.start(name, rec)
        try:
            self.wait_port(name, rec["port"])
            self.wait_answer(name, rec)
            if rec.get("check"):
                self.verify(rec["port"], rec)
            elif rec.get("state") == "requested":         # the swap measures it now, before its flip
                door_check(rec["port"], rec["instance"], self.cfg["http_timeout_s"])
            else:
                raise Failed("the record of this generation holds no check numbers: a new swap is needed")
        except BaseException:
            self.stop(name)
            raise

    def wait_answer(self, name: str, rec: dict) -> None:
        """wrangler listens before the worker is built: wait for its first own answer."""
        end = time.monotonic() + self.cfg["start_timeout_s"]
        while True:
            try:
                if get(rec["port"], "/v1/sources", self.cfg["http_timeout_s"])[1].get(MARK_HEADER) == "1":
                    return
                last = "an answer without the origin mark"
            except (OSError, http.client.HTTPException) as e:
                last = type(e).__name__
            if not self.kids[name].alive() or time.monotonic() > end:
                raise Failed(f"the instance {name} gave no answer of its own ({last})")
            self.beat()
            time.sleep(1)

    def request(self) -> dict | None:
        """The open request of a swap, or None."""
        try:
            with open(self.request_path, encoding="utf-8") as fh:
                r = json.load(fh)
            return r if isinstance(r, dict) and r.get("id") and r.get("target") and r.get("record") else None
        except (OSError, ValueError):
            return None

    def retire(self, active: str) -> None:
        """Stops each instance of ours that is neither active nor asked for, when the router shows 0 in flight on it
        for drain_settle_s."""
        req = self.request() or {}
        for name in [k for k in self.kids if k not in NOT_INSTANCES and k not in (active, req.get("target"))]:
            try:
                d = json.loads(get(self.cfg["router_port"], STATUS_PATH, 5)[2])
            except (OSError, ValueError, http.client.HTTPException):
                d = {}
            if d.get("active") != active or d.get("inflight", {}).get(name):
                self.zero_since.pop(name, None)
                continue
            if time.monotonic() - self.zero_since.setdefault(name, time.monotonic()) >= self.cfg["drain_settle_s"]:
                self.log.info("%s is active: %s is drained", active, name)
                self.stop(name)
                self.zero_since.pop(name, None)

    def serve_request(self) -> None:
        """swap.py --service asks for its new generation. The answer says that it runs, or why not. A fault here is
        the swap's to report: it does not count against the service."""
        req = self.request()
        if not req or req["id"] == self.answered:
            return
        import swap
        self.answered, name = req["id"], str(req["target"])
        self.log.info("a swap asks for %s", name)
        try:
            st = self.read_json(self.state_path)
            if name == st["active"] or name in NOT_INSTANCES:
                raise Failed(f"{name} is active")
            rec = self.valid(name, req["record"], st["targets"])
            self.stop(name)                               # the rest of an earlier request
            if listening(rec["port"]):
                raise Failed(f"port {rec['port']} is in use")
            self.launch(name, {**rec, "state": "requested", "check": None})
            out = {"id": req["id"], "ok": True, "pid": self.kids[name].p.pid, "created": self.kids[name].created}
        except Exception as e:                            # noqa: BLE001 - said to the swap, which refuses
            self.log.error("the asked generation did not start: %s", e)
            out = {"id": req["id"], "ok": False, "error": swap.said(e)[:500]}
        write_json(self.answer_path, out)

    def step(self) -> None:
        """One turn of the loop."""
        if time.monotonic() - self.last_trim > 60:
            self.trim_logs()
        parked = self.parked()
        if parked:
            self.stop_all()
            self.set_state(parked, f"{os.path.join(self.root, parked)} exists: nothing runs until a person deletes it")
            return
        left = self.cooling()
        if left > 0 and "router" not in self.kids:
            self.set_state("WAITING", f"after a failure; next try at {utc(time.time() + left)}")
            return
        try:
            wait = ""
            try:
                self.ensure()
                if self.record_pending:
                    self.record()
            except NotReady as e:
                wait = str(e)
            # the router may still be open while something is waited for: the check goes on, and closes it
            good = self.scheduled_check() if "router" in self.kids else True
            if wait:
                self.set_state("WAITING", wait)
            elif good:
                self.set_state("UP")
                self.serve_request()
        except DoorFault as e:
            self.hold(str(e))
        except Exception as e:                            # noqa: BLE001 - every fault is counted against the limit
            if not self.last_good or self.active not in self.kids:
                self.stop("router")                       # never open for something that did not pass
            self.set_state("FAILED", f"{type(e).__name__}: {e}")
            self.failed(str(e))

    def run(self) -> int:
        self.log.info("origin_service start: pid %d, root %s", os.getpid(), self.root)
        for left in (self.tmp, os.path.join(self.worker, ".wrangler", "tmp")):     # leftovers of a hard stop
            for name in os.listdir(left) if os.path.isdir(left) else []:
                shutil.rmtree(os.path.join(left, name), ignore_errors=True)
        while True:
            self.step()
            time.sleep(self.cfg["tick_s"])


# ---- the commands ------------------------------------------------------------------------------------------
def open_log(cfg: dict) -> logging.Logger:
    log = logging.getLogger("origin_service")
    log.setLevel(logging.INFO)
    folder = os.path.join(cfg["state_dir"], "logs")
    for d in (folder, os.path.join(cfg["state_dir"], "tmp")):
        os.makedirs(d, exist_ok=True)
    h = logging.handlers.RotatingFileHandler(os.path.join(folder, "service.log"), maxBytes=5 * 1024 * 1024,
                                             backupCount=9, encoding="utf-8")
    fmt = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")
    fmt.converter = time.gmtime
    h.setFormatter(fmt)
    log.addHandler(h)
    return log


def identity() -> str:
    """The account and the privileges we really hold: the proof of the small rights, in the log of each start."""
    if not WIN:
        return str(os.getuid())
    exe = os.path.join(os.environ.get("SystemRoot", "C:/Windows"), "System32", "whoami.exe")
    try:
        r = subprocess.run([exe, "/user", "/priv", "/fo", "csv", "/nh"], capture_output=True, text=True, timeout=30,
                           stdin=subprocess.DEVNULL, creationflags=0x08000000)
        return " | ".join(ln.split(",")[0] for ln in r.stdout.splitlines() if ln.strip()) or f"exit {r.returncode}"
    except (OSError, subprocess.SubprocessError) as e:
        return f"not readable ({type(e).__name__})"


def cmd_run(cfg: dict, commands: dict | None = None) -> int:
    log = open_log(cfg)
    said, end = False, time.monotonic() + cfg["disk_wait_s"]
    while not os.path.isdir(os.path.join(cfg["root"], "tmp")):          # the data disk can come later
        if not said:
            log.warning("%s is not there (or not readable): waiting", cfg["root"])
            said = True
        if time.monotonic() > end:
            log.error("still not there: ending (the task starts this again)")
            return 4
        time.sleep(cfg["tick_s"])
    try:
        lock = take_lock(os.path.join(cfg["root"], "tmp", "origin_logon.lock"))
    except LockBusy:
        return 0                                          # another copy, or the log-on script, is at work
    job = None
    if WIN:
        job = Job()
        job.add_self()                                    # our end = the end of every child
    sup = Supervisor(cfg, commands, log)
    try:
        log.info("account and privileges: %s", identity())
        return sup.run()
    except BaseException as e:                            # noqa: BLE001 - said in the log, then the task restarts us
        log.exception("origin_service ends: %s", type(e).__name__)
        raise
    finally:
        sup.stop_all()
        del lock, job


def check_rows(cfg: dict) -> list:
    """(ok, text) rows of what `run` would need, as THIS account sees it. Starts and writes nothing."""
    rows = []
    sup = Supervisor(cfg)
    gone = sup.missing()
    rows.append((not gone, "files: " + ("all there" if not gone else "missing " + ", ".join(gone))))
    try:
        name, rec = sup.target()
        rows.append((True, f"active target {name}: {rec['gen']} (port {rec['port']}, commit {str(rec.get('commit'))[:9]})"))
        rows.append((bool(rec.get("check")), "its record holds the numbers that the swap measured"))
    except (NotReady, Failed, OSError, KeyError) as e:
        rows.append((False, f"active target: {e}"))
    rows.append((bool(sup.package), f"the package names its commit: {str(sup.package)[:9]}"))
    rows.append((os.path.isfile(os.path.join(sup.worker, ".dev.vars")), "the secret file is there (not opened)"))
    rows.append((os.path.isfile(os.path.join(sup.worker, "node_modules", "wrangler", "bin", "wrangler.js")),
                 "wrangler is there"))
    try:
        import swap  # noqa: F401
        rows.append((True, "swap.py loads"))
    except ImportError as e:
        rows.append((False, f"swap.py does not load: {e}"))
    parked = sup.parked()
    rows.append((parked is None, f"{parked} file exists" if parked else "no HOLD or STOP file"))
    for what, port in (("sidecar", cfg["sidecar_port"]), ("router", cfg["router_port"])):
        rows.append((True, f"port {port} ({what}): " + ("in use now" if listening(port) else "free")))
    return rows


def cmd_check(cfg: dict) -> int:
    rows = check_rows(cfg)
    for ok, text in rows:
        print(("PASS  " if ok else "FAIL  ") + text)
    return 0 if all(ok for ok, _ in rows) else 1


def cmd_status(cfg: dict) -> int:
    try:
        with open(os.path.join(cfg["root"], "work", "service_status.json"), encoding="utf-8") as fh:
            d = json.load(fh)
        age = time.time() - _dt.datetime.strptime(d["utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_dt.timezone.utc).timestamp()
    except (OSError, ValueError, KeyError) as e:
        print(f"NO STATUS: {type(e).__name__}")
        return 1
    print(json.dumps(d, indent=1))
    # one full check may take several HTTP time limits; older than that means that the supervisor is gone or stuck
    fresh = age < max(300, 10 * cfg["http_timeout_s"])
    print(f"age {age:.0f} s: {'fresh' if fresh else 'OLD - the supervisor does not run'}")
    return 0 if fresh and d.get("state") == "UP" and not d.get("attention") else 1


def main(argv: list | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("what", choices=("run", "check", "status"))
    ap.add_argument("--config", required=True)
    a = ap.parse_args(argv)
    cfg = load_config(a.config)
    sys.path[:0] = [os.path.join(cfg["code"], "tools", "selfhost"), cfg["code"]]
    return {"run": cmd_run, "check": cmd_check, "status": cmd_status}[a.what](cfg)


if __name__ == "__main__":
    raise SystemExit(main())
