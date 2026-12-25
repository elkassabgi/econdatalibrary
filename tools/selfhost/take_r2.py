"""o7 (T0 plan, T27): put R2's copy in place of named parquets, by a signed list.

THE STORES: gus_dbw, cbs_nl, istat and statcan are written on this computer. mirror_sync refuses them, and the row
counts do not show a wrong value in them. ilostat, fao_gf and fed_board are updated in the cloud, but a file with more
rows or a later last date here is "ahead" for footer_diff, and mirror_sync never pulls it (R388). Where a person decides
that R2 is the source of truth, this tool carries the decision out. unctad_ciocgeaia has no program any more
(updater/discontinued.yaml): its file here is a trial of tools/restamp_period_end.py, and R2 holds the original.
No other store can be on the list.

THE LIST (--list, TSV; --list-sha256 pins it): store (<root>/<store>), name (no .parquet), local_size, local_mtime_ns,
local_md5, r2_size, r2_etag, reason, signed_by, signed_utc. `ahead_list.py crawler` writes these columns, unsigned.
Nothing that is not on the list is touched. The whole list is refused when one row is not whole or is double.

    (default)  the dry run: both sides are compared with the list. It writes only plan.json.
    --apply    for one file: the R2 copy is downloaded beside the target and proven against its ETag (its write time is
               set to R2's upload time: jobs/ingest_cbs_nl.py takes the write time of a file with no mark for the
               release that it holds) -> the intent line -> the marks -> the old file gets its second name at the
               waiting place -> R2 and the old file are looked at once more -> the R2 copy takes the name -> the proof
               -> the outcome line.
               ON THE SAME VOLUME the second name is a hard link, so the old bytes are never copied and the store never
               lacks the file; the replace takes the first name away and the old file stays at the waiting place, as
               after a rename. ON ANOTHER VOLUME it is a copy with its sha256 proven. Nothing is ever deleted, and a
               file that is at the waiting place already is never written over.
               istat ALWAYS GETS THE COPY: its crawler writes INTO the file, so with a link a start between the link
               and the replace would destroy the old bytes under both names.
    AGAIN      run the same command again after a cut: the state is read from the bytes on the disk. A file that is
               done is left alone, a file between two steps is finished.

IT REFUSES: after the CUTOVER flag; while a program of the store runs, or while this cannot be told (looked at before
each file, and again directly before the replace). A PROCESS OF ANOTHER ACCOUNT (a service) shows no command line. Each
program that writes a store is a python program, so a process with another name is no writer and is not asked. A python
process with no command line, and a process with no name, can be a writer: it is named with its start and its parent, and
the tool refuses until a person has read its command line (Task Manager as administrator) and names it:
--not-a-writer PID@START. The start is in it because Windows gives a number again. "Secure System" has no name here and
no command line for anybody: a process with no name that the Windows kernel started itself is not asked.
IT REFUSES TOO: a file that is not the signed version any more (VOID); an object on
R2 that is not the signed one; an ETag that proves nothing.
The old files of cbs_nl, istat and statcan may wait below data/; those of the other stores must go to another place.
data/_waiting is the crawlers' folder for NEW files, and the intake sends what is there. So it is the waiting place for
a list of cbs_nl alone (there the file that goes aside is the newer one, and the crawler must still find it) and is
refused for each other store. It must be PREPARED already (data/_waiting/cbs_nl/_prepared.json): a folder without that
mark reads as "lost" to the crawler, so this tool never makes it.
THE ORDER with the crawlers' prepare step: gus_dbw is taken BEFORE its folder is prepared (the take changes
_refresh_state.json in the store); cbs_nl is taken into data/_waiting AFTER its folder is prepared.
A take that stops after the download leaves <name>.parquet.take_r2.new beside the store file: the receipt names it
(`unfinished_downloads`), and the next run uses it.
istat: a flow for which the crawler's own record (_sliced_rows.json) has more rows than R2's copy is refused. The
crawler would call it broken after the take and ask for it again. Its folder must be prepared before it runs again.
gus_dbw: only area files. The entry of the area in _refresh_state.json is taken out first (old file kept in --out), else
the area stays old for up to 30 days. An area with a clearance line of the last 14 days is refused, because without the
entry that line would be good again (gus_dbw_refresh.guard_clearance). --program-commit names a commit of the program that
must be in the checkout. Areas that still owe a publish are named, not changed.
--refused-versions (TSV, pinned by --refused-versions-sha256; needed for gus_dbw): versions on R2 that must not be taken:
store, name, r2_etag, reason, signed_by, signed_utc. A newer version of the object has another ETag and is not refused.

rc 0 all done (dry run: all can be done); 1 a file was left alone; 2 refused.

    python tools/selfhost/take_r2.py --data E:/research/econfindatalibrary/data --list F:/.../signed.tsv \\
        --list-sha256 <64 hex> --waiting E:/research/econfindatalibrary/data/_replaced --out F:/.../take_r2 [--apply]
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402

PROGRAMS = {                                             # store -> the programs that write it (module names in jobs/)
    "gus_dbw": ("ingest_gus_dbw", "gus_dbw_refresh"),
    "cbs_nl": ("ingest_cbs_nl",),
    "istat": ("ingest_istat_sliced",),
    "statcan": ("statcan_lane", "statcan_selfhost_lane", "ingest_statcan"),
    "ilostat": ("ingest_ilostat",),
    "fao_gf": ("ingest_faostat", "faostat"),
    "fed_board": ("ingest_fed_board",),
    "unctad_ciocgeaia": ("restamp_period_end", "ingest_unctad_ds"),
}
# Files that no list may take, in lower case, with the reason.
HELD = {"clean_full/cso/999_retired_upstream": "held: both versions are needed until its own repair is done"}
EVERY = ("mirror_sync", "updater")                       # they can write each store
MAY_WAIT = ("cbs_nl", "istat", "statcan")                # their old files may wait below data/; the others are evidence
IN_PLACE = ("istat",)                                    # its program writes into the file: a link is no second copy
INTAKE = "_waiting"                                      # data/_waiting is the crawlers' folder for new files
PREPARED = "_prepared.json"                              # the crawlers' prepare step writes it as its last file
LOCKS = ("local_heavy.lock", "statcan_writer.lock")      # an updater pass or the lane writes the stores now
COLS = ("store", "name", "local_size", "local_mtime_ns", "local_md5", "r2_size", "r2_etag", "reason", "signed_by",
        "signed_utc")
REFUSED_COLS = ("store", "name", "r2_etag", "reason", "signed_by", "signed_utc")
CLEARANCE_DAYS = 14
SPARE = 5 * 1024 * K.MIB
NEW = ".take_r2.new"                                     # not .parquet: no listing of a store sees it


def hashes(path: str) -> tuple:
    a, b = hashlib.md5(), hashlib.sha256()
    with open(path, "rb") as f:
        for x in iter(lambda: f.read(8 * K.MIB), b""):
            a.update(x)
            b.update(x)
    return a.hexdigest(), b.hexdigest()


STILL_ACTIVE = 259                                       # what GetExitCodeProcess gives for a process that runs


def ended(pid: int) -> bool:
    """Does Windows itself say that this process has ended: its exit code is set? Such a process can stay in the list of
    processes for hours, with a thread that does not end. It can run no more program code, but a disk request of it may still
    be open. A process that cannot be asked counts as running, and so does each process on another system."""
    if os.name != "nt":
        return False
    import ctypes                                                        # noqa: PLC0415
    k, code = ctypes.WinDLL("kernel32"), ctypes.c_ulong()
    k.OpenProcess.restype, k.OpenProcess.argtypes = ctypes.c_void_p, (ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong)
    k.GetExitCodeProcess.argtypes = (ctypes.c_void_p, ctypes.POINTER(ctypes.c_ulong))
    k.CloseHandle.argtypes = (ctypes.c_void_p,)
    h = k.OpenProcess(0x1000, 0, pid)                                    # PROCESS_QUERY_LIMITED_INFORMATION: it can only ask
    if not h:
        return False
    try:
        return bool(k.GetExitCodeProcess(h, ctypes.byref(code))) and code.value != STILL_ACTIVE
    finally:
        k.CloseHandle(h)


KERNEL = 4 if os.name == "nt" else None     # the number of "System" on each Windows; no program of ours is started by it


def command_lines() -> list:
    """[(pid, command line or None)] of each python process but this one. None = it cannot be read, or the process does not
    even show its name. A process with another name is no writer, and none that the kernel started itself (see the head)."""
    import psutil                                                        # noqa: PLC0415
    out = []
    for p in psutil.process_iter(["pid", "name"]):
        name = str(p.info["name"] or "").lower()
        if p.info["pid"] == os.getpid() or (name and not name.startswith("py")):
            continue
        try:
            if not name and p.ppid() == KERNEL:
                continue
            out.append((p.info["pid"], (" ".join(p.cmdline()) or None) if name else None))
        except psutil.NoSuchProcess:
            continue
        except (psutil.Error, OSError):
            out.append((p.info["pid"], None))
    return out


def who(pid: int) -> tuple:
    """(start as PID@START needs it, or None; a text for a person) of a process that does not show its command line."""
    import psutil                                                        # noqa: PLC0415

    def ask(f):
        try:
            return f()
        except (psutil.Error, OSError):
            return None
    p = ask(lambda: psutil.Process(pid))
    name, born, up = (ask(getattr(p, x)) if p else None for x in ("name", "create_time", "ppid"))
    start = born and dt.datetime.fromtimestamp(int(born), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    above = up and ask(lambda: psutil.Process(up).name())
    return start, f"{name or 'no name'}, started {start or 'at a time that cannot be read'}, parent {up or '?'} {above or ''}".rstrip()


def named(s: str) -> tuple:
    """PID@START of --not-a-writer."""
    m = re.fullmatch(r"(\d+)@(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)", s)
    if not m:
        raise argparse.ArgumentTypeError(f"not PID@START, for example 4321@2026-12-24T10:00:00Z: {s!r}")
    return int(m[1]), m[2]


def writer(store: str, data: str, ended_ok=()) -> str | None:
    """Why the store may be written now, else None. ended_ok: what a person has looked at. A number passes only while Windows
    says that the process has ended; one that runs is refused as each other. A pair (number, start) passes only while that
    process does not show its command line; one that shows it is judged by it."""
    logs = os.path.join(os.path.dirname(os.path.abspath(data)), "logs")
    for n in LOCKS:
        if os.path.lexists(os.path.join(logs, n)):
            return f"logs/{n} is present (a writer runs)"
    for pid, line in command_lines():
        if line is None:
            start, text = who(pid)
            if start and (pid, start) in ended_ok:
                continue
            return (f"the command line of process {pid} ({text}) cannot be read, so nobody can say what it writes"
                    + (f". A person can read it in Task Manager as administrator. If it does not write this store: "
                       f"--not-a-writer {pid}@{start}" if start else ""))
        if any(re.search(rf"(?<![A-Za-z0-9_]){m}(?![A-Za-z0-9_])", line) for m in PROGRAMS[store] + EVERY):
            gone = ended(pid)
            if gone and pid in ended_ok:
                continue
            return f"a program of {store} runs (process {pid}): {line[:300]!r}" + (
                f". Windows says that it has ended, but a disk request of it may still be open. If its command line shows that it "
                f"does not write this store: --ended-ok {pid}" if gone else "")
    return None


def load_list(path: str, sha: str) -> list:
    if not re.fullmatch(r"[0-9a-f]{64}", sha or "") or K.sha256_file(path) != sha:
        raise K.Refused("the list is not the one that --list-sha256 names")
    rows = K.read_tsv(path, COLS)
    if not rows:
        raise K.Refused("the list is empty")
    seen = set()
    for i, r in enumerate(rows, 2):
        root, _, st = r["store"].partition("/")
        parts = r["name"].split("/")
        held = HELD.get(f"{r['store']}/{r['name']}".lower())
        if held:
            raise K.Refused(f"row {i}: {r['store']}/{r['name']} is {held}")
        if root not in K.ROOTS or st not in PROGRAMS:
            raise K.Refused(f"row {i}: only parquets of {', '.join(PROGRAMS)} can be on this list")
        if any(p in ("", ".", "..") or "\\" in p or ":" in p for p in parts):
            raise K.Refused(f"row {i}: the name is not a file of the store")
        if st == "gus_dbw" and not re.fullmatch(r"area_\d+", r["name"]):
            raise K.Refused(f"row {i}: only area files of gus_dbw (a part belongs to an open sweep)")
        if not all(r[c] for c in COLS) or not re.fullmatch(r"[0-9a-f]{32}", r["local_md5"]):
            raise K.Refused(f"row {i} is not whole, or nobody signed it")
        try:
            r["_size"], r["_mtime"], r["_rsize"] = (int(r[c]) for c in ("local_size", "local_mtime_ns", "r2_size"))
            if K.parse_utc(r["signed_utc"]) > dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5):
                raise ValueError
        except ValueError:
            raise K.Refused(f"row {i}: a size or a time is not one") from None
        key = (r["store"], r["name"].lower())                            # Windows: one file for both spellings
        if key in seen:
            raise K.Refused(f"row {i}: the file is on the list two times")
        seen.add(key)
        r.update(root=root, st=st, key=f"{r['store']}/{r['name']}.parquet")
    return rows


# ---- gus_dbw: the marks go with the file --------------------------------------------------------------------------

def cleared(folder: str, area: str, now: dt.datetime) -> str | None:
    """Is there a clearance line for this area that would be good again? A line that cannot be read counts."""
    p = os.path.join(folder, "_guard_clearances.jsonl")
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        for ln in filter(str.strip, f):
            try:
                r = json.loads(ln)
                mine, when = str(r["area"]) == area, dt.datetime.fromisoformat(str(r["utc"]).replace("Z", "+00:00"))
                when = when if when.tzinfo else when.replace(tzinfo=dt.timezone.utc)
            except (ValueError, KeyError, TypeError):
                return "_guard_clearances.jsonl has a line that cannot be read"
            if mine and now - when < dt.timedelta(days=CLEARANCE_DAYS):
                return f"the area has a clearance line of the last {CLEARANCE_DAYS} days"
    return None


def drop_mark(folder: str, area: str, out: str) -> bool:
    """Take the area out of _refresh_state.json, so that the program asks for it again. True = there was an entry."""
    from core.atomic import atomic_replace                               # noqa: PLC0415
    p = os.path.join(folder, "_refresh_state.json")
    if not os.path.exists(p):
        return False
    with open(p, "rb") as f:
        raw = f.read()
    state = json.loads(raw)
    if not isinstance(state, dict):
        raise ValueError("_refresh_state.json is not a map")
    if area not in state:
        return False
    keep = os.path.join(out, "marks", f"_refresh_state.{hashlib.sha256(raw).hexdigest()[:16]}.json")
    os.makedirs(os.path.dirname(keep), exist_ok=True)
    with open(keep, "wb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    del state[area]
    tmp = p + ".take_r2.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=0, sort_keys=True)                    # gus_dbw_refresh.save_state's own form
        f.flush()
        os.fsync(f.fileno())
    atomic_replace(tmp, p)
    return True


def fewer_rows(folder: str, flow: str, new: str) -> str | None:
    """istat: would the crawler call R2's copy broken, because its own record has more rows?"""
    p = os.path.join(folder, "_sliced_rows.json")
    if not os.path.exists(p):
        return None
    n = K.read_json(p).get(flow)
    if n is None:
        return None
    import pyarrow.parquet as pq                                         # noqa: PLC0415
    have = pq.read_metadata(new).num_rows
    return f"the crawler's record says {n} rows, R2's copy has {have}: it would ask for the flow again" if have < n else None


# ---- one file -------------------------------------------------------------------------------------------------------

class Job:
    def __init__(self, s3, data, waiting, out, listed, refused=frozenset(), ended_ok=()):
        self.refused, self.ended_ok = refused, ended_ok
        self.s3, self.data, self.waiting, self.out = s3, os.path.abspath(data), os.path.abspath(waiting), out
        self.ledger, self.listed = os.path.join(out, "ledger.jsonl"), listed

    def paths(self, r: dict) -> tuple:
        p = os.path.join(self.data, *r["key"].split("/"))
        first = [] if r["root"] == K.ROOTS[0] else [r["root"]]
        return p, p + NEW, os.path.join(self.waiting, r["st"], *first, *(r["name"] + ".parquet").split("/"))

    def cloud(self, r: dict):
        """(upload time in ns, None) when R2 holds the signed object, else (None, why)."""
        try:
            h = self.s3.head_object(Bucket=K.BUCKET, Key=r["key"])
        except Exception as e:                                            # noqa: BLE001
            return None, "R2 has no such object" if K.is_404(e) else f"R2 gave no answer ({K.error_code(e)})"
        if h["ContentLength"] != r["_rsize"] or K.norm_etag(h.get("ETag")) != r["r2_etag"]:
            return None, "VOID: R2 holds another version than the signed one"
        return int(h["LastModified"].timestamp()) * 10**9, None

    def look(self, r: dict) -> tuple:
        """(state, why) from the bytes: ready | done | kept."""
        p, _new, old = self.paths(r)
        if (r["key"], r["r2_etag"]) in self.refused:
            return "kept", "a signed list refuses this version of R2"
        when, why = self.cloud(r)
        if why:
            return "kept", why
        r["_upload"] = when
        if not os.path.isfile(p):
            return "kept", "the local file is gone"
        md5, sha = hashes(p)
        r["_sha256"] = sha
        waits = hashes(old)[0] if os.path.exists(old) else None
        if waits not in (None, r["local_md5"]):
            return "kept", "another file is at the waiting place"
        if md5 == r["local_md5"]:
            st = os.stat(p)
            if (st.st_size, st.st_mtime_ns) != (r["_size"], r["_mtime"]):
                return "kept", "VOID: the file was written again after the signature"
            if md5 == r["r2_etag"]:
                return "done", "the two copies were equal already"
            if r["st"] == "gus_dbw":
                why = cleared(os.path.dirname(p), r["name"][5:], dt.datetime.now(dt.timezone.utc))
            return ("kept", why) if why else ("ready", "")
        if os.path.getsize(p) == r["_rsize"] and K.file_matches_etag(p, r["r2_etag"]) is True:
            return ("done", "R2's copy is in place") if waits else (
                "kept", "R2's copy is in place, but the old file is not at the waiting place")
        return "kept", "VOID: the local file is another one than the signed one"

    def fetch(self, r: dict, new: str) -> str | None:
        if not (os.path.exists(new) and os.path.getsize(new) == r["_rsize"]
                and K.file_matches_etag(new, r["r2_etag"]) is True):
            got = self.s3.get_object(Bucket=K.BUCKET, Key=r["key"])
            if K.norm_etag(got["ETag"]) != r["r2_etag"]:
                return "VOID: R2 holds another version than the signed one"
            with open(new, "wb") as f:
                for b in iter(lambda: got["Body"].read(8 * K.MIB), b""):
                    f.write(b)
                f.flush()
                os.fsync(f.fileno())
            if os.path.getsize(new) != r["_rsize"] or K.file_matches_etag(new, r["r2_etag"]) is not True:
                return "the download is not proven to be R2's object (size or ETag)"
        os.utime(new, ns=(r["_upload"], r["_upload"]))
        return None

    def set_aside(self, r: dict, p: str, old: str) -> str | None:
        """The old file gets its second name (same volume) or a proven copy. None = it is there."""
        if os.path.exists(old):
            return None if hashes(old)[0] == r["local_md5"] else "another file is at the waiting place"
        os.makedirs(os.path.dirname(old), exist_ok=True)
        if r["st"] not in IN_PLACE and os.stat(os.path.dirname(old)).st_dev == os.stat(p).st_dev:
            os.link(p, old)                                              # it fails when the name exists
            return None
        tmp = old + ".take_r2.tmp"
        shutil.copy2(p, tmp)
        with open(tmp, "rb+") as f:
            os.fsync(f.fileno())
        if hashes(tmp)[1] != r["_sha256"]:
            return "the copy at the waiting place is not equal to the old file"
        os.rename(tmp, old)                                              # Windows: it fails when the name exists
        return None

    def take(self, r: dict) -> str:
        """'taken', or why the file was left alone."""
        from core.atomic import atomic_replace                           # noqa: PLC0415
        p, new, old = self.paths(r)
        why = self.fetch(r, new) or (r["st"] == "istat" and fewer_rows(os.path.dirname(p), r["name"], new))
        if why:
            return why
        note = {"key": r["key"], "etag": r["r2_etag"], "old_md5": r["local_md5"], "old_sha256": r["_sha256"],
                "waiting": old, "list_sha256": self.listed}
        K.append_line(self.ledger, {"utc": K.utcnow(), "event": "intent", **note})
        if r["st"] == "gus_dbw":
            hit = drop_mark(os.path.dirname(p), r["name"][5:], self.out)
            K.append_line(self.ledger, {"utc": K.utcnow(), "event": "mark", "key": r["key"], "was_there": hit})
        why = self.set_aside(r, p, old) or self.cloud(r)[1] or writer(r["st"], self.data, self.ended_ok)
        st = os.stat(p)
        if why or (st.st_size, st.st_mtime_ns) != (r["_size"], r["_mtime"]):
            return why or "VOID: the file was written again during the work"
        atomic_replace(new, p)
        ok = (K.file_matches_etag(p, r["r2_etag"]) is True and os.stat(p).st_mtime_ns == r["_upload"]
              and hashes(old) == (r["local_md5"], r["_sha256"]))
        K.append_line(self.ledger, {"utc": K.utcnow(), "event": "outcome", "proven": ok, **note})
        return "taken" if ok else "FAILED: the proof after the replace is not good"


# ---- the run ----------------------------------------------------------------------------------------------------------

def waiting_place(waiting: str, data: str, stores: set) -> str:
    w, d = (os.path.normcase(os.path.realpath(x)) for x in (waiting, data))
    if not os.path.isabs(waiting) or any(K._within(w, os.path.join(d, r)) or K._within(os.path.join(d, r), w)
                                         for r in K.ROOTS):
        raise K.Refused("--waiting must be an absolute folder outside the two store roots")
    if K._within(w, os.path.join(d, INTAKE)) and (stores != {"cbs_nl"} or w != os.path.join(d, INTAKE)):
        raise K.Refused("--waiting may be data/_waiting only for a list of cbs_nl alone: the intake sends what is there")
    if w == os.path.join(d, INTAKE) and not os.path.isfile(os.path.join(w, "cbs_nl", PREPARED)):
        raise K.Refused(f"data/_waiting/cbs_nl is not prepared (no {PREPARED}): the crawler would read it as lost")
    if stores - set(MAY_WAIT) and K._within(w, d):
        raise K.Refused("the old files of these stores are evidence, not files that wait: --waiting must be outside data/")
    return waiting


def refused_versions(path: str | None, sha: str | None) -> frozenset:
    if not path or not sha:
        raise K.Refused("gus_dbw needs --refused-versions and --refused-versions-sha256")
    if K.sha256_file(path) != sha.lower():
        raise K.Refused("--refused-versions is not the pinned file")
    rows = K.read_tsv(path, REFUSED_COLS)
    if not rows or not all(r[c] for r in rows for c in REFUSED_COLS):
        raise K.Refused("--refused-versions is empty or has a row that is not whole or not signed")
    for i, r in enumerate(rows, 2):                                      # a row that can never fit protects nothing
        root, _, st = r["store"].partition("/")
        if (root not in K.ROOTS or st not in PROGRAMS or r["name"].lower().endswith(".parquet") or "\\" in r["name"]
                or not re.fullmatch(r"[0-9a-f]{32}(-[1-9]\d*)?", r["r2_etag"])):
            raise K.Refused(f"--refused-versions row {i} can never fit a file of these stores")
    return frozenset((f"{r['store']}/{r['name']}.parquet", r["r2_etag"]) for r in rows)


def program_fixed(data: str, commit: str | None) -> None:
    if not commit or not re.fullmatch(r"[0-9a-f]{7,40}", commit):
        raise K.Refused("gus_dbw needs --program-commit <commit>")
    repo = os.path.dirname(os.path.abspath(data))
    r = subprocess.run(["git", "--no-optional-locks", "-C", repo, "merge-base", "--is-ancestor", commit, "HEAD"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise K.Refused("the checkout does not hold --program-commit")


def one_at_a_time(out: str):
    """A lock on a file in --out. The system takes it away when the process ends."""
    f = open(os.path.join(out, "take_r2.lock"), "a+b")
    try:
        if os.name == "nt":
            import msvcrt                                                # noqa: PLC0415
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl                                                 # noqa: PLC0415
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise K.Refused("another run uses this --out folder") from None
    return f


def room(rows: list, data: str, waiting: str) -> None:
    need = sum(r["_rsize"] for r in rows)
    p = os.path.abspath(waiting)
    while not os.path.isdir(p):
        p = os.path.dirname(p)
    same = os.stat(p).st_dev == os.stat(data).st_dev
    copies = sum(r["_size"] for r in rows if not same or r["st"] in IN_PLACE)            # the others get a link
    if shutil.disk_usage(data).free < need + (copies if same else 0) + SPARE:
        raise K.Refused("not enough free space beside the store")
    if not same and shutil.disk_usage(p).free < copies + SPARE:
        raise K.Refused("not enough free space at the waiting place")


def run(a, client=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("take_r2 - it copies R2 objects into the local store, which is the live one after T0")
    out = K.out_dir(a.out)
    rows = load_list(a.list, a.list_sha256)
    stores = {r["st"] for r in rows}
    waiting = waiting_place(a.waiting, a.data, stores)
    refused = refused_versions(a.refused_versions, a.refused_versions_sha256) if "gus_dbw" in stores else frozenset()
    lock = one_at_a_time(out)
    try:
        ok = [*a.ended_ok, *a.not_a_writer]
        busy = [w for s in sorted(stores) if (w := writer(s, a.data, ok))]
        if a.apply:
            if busy:
                raise K.Refused("; ".join(busy))
            if "gus_dbw" in stores:
                program_fixed(a.data, a.program_commit)
            room(rows, a.data, waiting)
        job = Job(client or K.open_client(("HeadObject", "GetObject") if a.apply else ("HeadObject",)), a.data, waiting,
                  out, a.list_sha256, refused, ok)
        res = {}
        for r in rows:
            try:
                state, why = job.look(r)
                if a.apply and state == "ready":
                    why = writer(r["st"], a.data, ok) or job.take(r)
                    state = "taken" if why == "taken" else "kept"
            except Exception as e:                                        # noqa: BLE001 - counted, the next file goes on
                state, why = "kept", f"FAILED: {type(e).__name__} {K.error_code(e)}"
            res[r["key"]] = {"state": state, "why": why, "bytes": r["_rsize"]}
            print(f"  {state:6s} {r['key']}{'  ' + why if state == 'kept' else ''}")
        n = {s: sum(x["state"] == s for x in res.values()) for s in ("ready", "taken", "done", "kept")}
        owed = owed_areas(a.data, rows) if "gus_dbw" in stores else []
        mode = "apply" if a.apply else "plan"
        unfinished = [r["key"] + NEW for r in rows if os.path.lexists(job.paths(r)[1])]
        K.write_json(os.path.join(out, f"{mode}.json"), {
            "utc": K.utcnow(), "mode": mode, "list": os.path.abspath(a.list), "list_sha256": a.list_sha256,
            "waiting": os.path.abspath(waiting), "program_commit": a.program_commit,
            "refused_versions_sha256": a.refused_versions_sha256,
            "refused_versions": sorted(f"{k} {e}" for k, e in refused), "counts": n, "files": res,
            "unfinished_downloads": unfinished, "ended_ok": sorted(a.ended_ok),
            "not_a_writer": sorted(f"{p}@{t}" for p, t in a.not_a_writer), "apply_would_be_refused": busy,
            "gus_dbw_areas_that_owe_a_publish": owed})
        print(f"{mode}: {len(rows)} file(s) on the list; " + ", ".join(f"{k} {v}" for k, v in n.items())
              + f"; bytes of R2's copies {sum(r['_rsize'] for r in rows):,}")
        for w in busy:
            print(f"NOW --apply WOULD BE REFUSED: {w}")
        if refused:
            print(f"versions of R2 that the signed list refuses: {len(refused)}: "
                  + ", ".join(sorted(k.split("/", 1)[1].removesuffix(".parquet") for k, _e in refused)))
        for k in unfinished:
            print(f"  UNFINISHED DOWNLOAD in the store: {k}")
        if owed:
            print(f"gus_dbw areas that still owe a publish of a file that is not in the store now: {', '.join(owed)}")
        return 1 if n["kept"] or (a.apply and n["ready"]) else 0
    finally:
        lock.close()


def owed_areas(data: str, rows: list) -> list:
    from jobs import gus_dbw_refresh as R                                # noqa: PLC0415
    owed, _bad = R.owed_areas(os.path.join(data, "clean_full", "gus_dbw"))
    return sorted({r["name"][5:] for r in rows if r["st"] == "gus_dbw"} & set(owed), key=int)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="o7: put R2's copy in place of named parquets of the crawler stores")
    for x in ("--data", "--list", "--list-sha256", "--waiting", "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--ended-ok", metavar="PID", type=int, action="append", default=[], help="a process that Windows calls ended and "
                    "whose command line a person has read: it cannot write this store. Again for each number")
    ap.add_argument("--not-a-writer", metavar="PID@START", type=named, action="append", default=[], help="a process of another "
                    "account whose command line a person has read as administrator: it does not write this store. Again for each")
    ap.add_argument("--program-commit", metavar="COMMIT")
    ap.add_argument("--refused-versions", metavar="TSV")
    ap.add_argument("--refused-versions-sha256", metavar="HEX")
    a = ap.parse_args(argv)
    try:
        K.below_normal()
        return run(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
