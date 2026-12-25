"""T0 plan, S4 and SB3: move the temporary files that a stopped crawler left behind out of the store.

The four programs of this computer (statcan, istat, cbs_nl, gus_dbw) write each file under a temporary name and rename
it. A program that is stopped in between leaves the temporary file. No signed pattern fits it, so the list of the hold
would stop for no fault. This step runs AFTER the proof of the stop and BEFORE that list.

    (default)  the dry run: it says what would move. It writes only temps.plan.json.
    --apply    for each file: an intent line -> a copy in --out/<root>/<store>/... with its sha256 proven -> the file in
               the store is looked at once more -> the outcome line -> it is taken out of the store. The bytes are never
               lost: the copy in --out stays. The same command again finishes a run that was cut.

WHAT IS TEMPORARY: a name that ENDS in a suffix of SUFFIXES. The suffixes come from the code of the programs;
tests/test_move_temps.py reads that code and fails when a program writes another one. `x.part3.parquet` is data.
IT REFUSES, and moves nothing: after the CUTOVER flag; when --stopped does not name each program with its evidence; when
the writers' hold does not stand (S4: logs/STOP_DISPATCH and logs/local_heavy.DONE; with --pause, for SB3,
where these two are not made: the guard's .PAUSED mark of each of the four jobs, younger than PAUSE_MAX_MIN);
when a program of a store runs or nobody can say so (a process of another account: take_r2.py, --not-a-writer); when one temporary file was
written at or after the stop (somebody still writes); a link in the place of a file or a folder.
BEFORE EACH FILE it looks again at the hold (the locks, and the two files or the four marks) and at the file's write time;
before each store it looks again for its programs.
IT FAILS (rc 1) when a temporary file is in the stores after the step, or when a program of a store runs at its end.

rc 0 no temporary file is left (dry run: all can move); 1 one is left; 2 refused. The time is printed: it is a part of
the measured length of the hold.

    python tools/selfhost/move_temps.py --data E:/research/econfindatalibrary/data --stopped F:/.../stopped.json \\
        --out F:/<BL>/crawler/_tmp [--pause] [--apply]
"""
from __future__ import annotations

import argparse
import os
import shutil
import stat
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402
import sidecar_copy as S  # noqa: E402
import take_r2 as T  # noqa: E402

SUFFIXES = {"statcan": (".tmp", ".part"), "istat": (".tmp",), "cbs_nl": (".tmp",), "gus_dbw": (".tmp",)}
# RELAUNCH_GUARD.ps1: the names of its jobs, and the age at which it takes a mark away and starts the program again.
PAUSED, PAUSE_MAX_MIN = ("statcan_lane", "istat_sliced", "cbs_nl", "gus_dbw"), 120
JUNCTION = 0xA0000003                                    # IO_REPARSE_TAG_MOUNT_POINT
COPY = ".copying"                                        # the name in --out until the copy is proven


def is_link(path: str) -> bool:
    """A symbolic link, or a junction of Windows (os.path.isjunction came with Python 3.12, so its tag is read here)."""
    s = os.lstat(path)
    return stat.S_ISLNK(s.st_mode) or getattr(s, "st_reparse_tag", 0) == JUNCTION


def find(data: str) -> list:
    """[(key, store)] of each temporary file of the four stores. A folder that cannot be read stops the step."""
    def stop(e):
        raise K.Refused(f"a folder of the store cannot be read ({type(e).__name__})")
    out = []
    for root in K.ROOTS:
        for st, ends in SUFFIXES.items():
            top = os.path.join(data, root, st)
            if not os.path.lexists(top):
                if root == K.ROOTS[0]:
                    raise K.Refused(f"{root}/{st} is not in --data")
                continue
            for dp, ds, fs in os.walk(top, onerror=stop):
                if any(is_link(p) for p in (dp, *(os.path.join(dp, d) for d in ds))):
                    raise K.Refused("a link stands in the place of a folder of the store")
                rel = os.path.relpath(dp, data).replace(os.sep, "/")
                out += [(f"{rel}/{f}", st) for f in fs if f.lower().endswith(ends)]
    return sorted(out)


def pauses(data: str) -> list:
    """Why the guard could start one of the four programs again during the step."""
    out = []
    for n in PAUSED:
        try:
            age = (time.time() - os.stat(os.path.join(os.path.dirname(data), "logs", n + ".PAUSED")).st_mtime) / 60
        except OSError:
            out.append(f"logs/{n}.PAUSED is absent")
            continue
        if not -1 <= age < PAUSE_MAX_MIN:
            out.append(f"logs/{n}.PAUSED is {age:.0f} min old (limit {PAUSE_MAX_MIN})")
    return out


def hold(data: str, pause: bool) -> list:
    """Why the hold does not stand now."""
    return S.holds(data, ()) + pauses(data) if pause else S.holds(data)


def programs(data: str, ok=()) -> list:
    return [w for s in SUFFIXES if (w := T.writer(s, data, ok))]


def check_stopped(path: str, data: str, pause: bool = False, ok=()) -> int:
    """The time of the stop in ns, when each program has its evidence, the hold stands and no program runs."""
    st = K.read_json(path)
    if set(st["programs"]) != set(SUFFIXES) or not all(isinstance(v, str) and v.strip() for v in st["programs"].values()):
        raise K.Refused("--stopped must say for each of the four programs how one knows that it stopped")
    why = hold(data, pause) + programs(data, ok)
    if why:
        raise K.Refused("; ".join(why))
    when = K.parse_utc(st["stopped_utc"]).timestamp()
    if when > time.time():
        raise K.Refused("the time of the stop is in the future")
    return int(when) * 10**9


def stat_of(path: str) -> tuple:
    s = os.lstat(path)
    return s.st_size, s.st_mtime_ns


def move(src: str, dst: str, key: str, ledger: str, stop: int) -> dict:
    """The proven copy first, then the file goes out of the store. It raises, and leaves the file, on any doubt."""
    was = stat_of(src)
    if was[1] >= stop:
        raise RuntimeError("STOP: the file was written after the stop: a program still writes")
    sha = K.sha256_file(src)
    rec = {"key": key, "bytes": was[0], "mtime_ns": was[1], "sha256": sha, "to": dst}
    K.append_line(ledger, {"utc": K.utcnow(), "event": "intent", **rec})
    if os.path.lexists(dst):
        if K.sha256_file(dst) != sha:
            raise RuntimeError("another file has its place in --out")
    else:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst + COPY)
        with open(dst + COPY, "rb+") as f:
            os.fsync(f.fileno())
        if K.sha256_file(dst + COPY) != sha:
            raise RuntimeError("the copy is not equal to the file")
        os.rename(dst + COPY, dst)
    if stat_of(src) != was:
        raise RuntimeError("the file was written during the step")
    K.append_line(ledger, {"utc": K.utcnow(), "event": "moved", **rec})
    os.remove(src)                                                       # its proven copy is in --out
    return rec


def run(a) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("move_temps - it takes files out of the local store, which is the live one after T0")
    t0, out, data = time.monotonic(), K.out_dir(a.out), os.path.abspath(a.data)
    if K._within(os.path.normcase(os.path.realpath(out)), os.path.normcase(os.path.realpath(data))):
        raise K.Refused("--out must be outside the store")
    stop = check_stopped(a.stopped, data, a.pause, a.not_a_writer)
    todo = find(data)
    for key, _st in todo:
        p = os.path.join(data, *key.split("/"))
        if is_link(p):
            raise K.Refused(f"a link stands in the place of a file: {key}")
        if stat_of(p)[1] >= stop:
            raise K.Refused(f"STOP: {key} was written at or after the stop: a program still writes")
    lock = T.one_at_a_time(out)
    moved, bad, seen = [], {}, {}
    try:
        for key, st in todo if a.apply else ():
            try:
                part = key.split("/")[0], st
                if part not in seen:
                    seen[part] = T.writer(st, data, a.not_a_writer)
                if seen[part]:
                    raise RuntimeError(seen[part])
                if why := hold(data, a.pause):
                    raise RuntimeError("the hold does not stand any more: " + "; ".join(why))
                moved.append(move(os.path.join(data, *key.split("/")), os.path.join(out, *key.split("/")), key,
                                  os.path.join(out, "temps.jsonl"), stop))
            except Exception as e:                                        # noqa: BLE001 - counted, the next file goes on
                bad[key] = f"{type(e).__name__}: {e}" if type(e) is RuntimeError else type(e).__name__
        left = [k for k, _s in find(data)] if a.apply else []
        late = programs(data, a.not_a_writer) if a.apply else []
        secs = round(time.monotonic() - t0, 1)
        mode = "apply" if a.apply else "plan"
        K.write_json(os.path.join(out, f"temps.{mode}.json"), {
            "utc": K.utcnow(), "mode": mode, "hold": "pause" if a.pause else "switch",
            "found": [k for k, _s in todo], "moved": moved, "failed": bad, "left": left, "programs_after": late,
            "not_a_writer": sorted(f"{p}@{t}" for p, t in a.not_a_writer),
            "seconds": secs, "stopped_sha256": K.sha256_file(a.stopped)})
    finally:
        lock.close()
    for k, why in bad.items():
        print(f"  NOT MOVED  {k}: {why}")
    for k in left:
        print(f"  STILL THERE  {k}")
    for why in late:
        print(f"  AFTER THE STEP: {why}")
    print(f"{mode}: {len(todo)} temporary file(s) found, {len(moved)} moved ({sum(r['bytes'] for r in moved):,} bytes), "
          f"{len(left)} in the store after the step; {secs} s")
    return 1 if bad or left or late else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="move the temporary files of the four stopped crawlers out of the store")
    for x in ("--data", "--stopped", "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--pause", action="store_true", help="SB3: ask for the four .PAUSED marks, not the two hold files")
    ap.add_argument("--not-a-writer", metavar="PID@START", type=T.named, action="append", default=[], help="as in take_r2.py")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    try:
        K.below_normal()
        return run(a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
