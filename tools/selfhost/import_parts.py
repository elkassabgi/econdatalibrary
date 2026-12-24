"""Start import_from_r2.py for series/ in several processes, and prove that no key was left out (T0 plan step S7b-3).

import_from_r2.py copies, compares and removes; this file does not. It cuts series/ into parts, starts one
import_from_r2.py for each part, and checks the sums. The import must end BEFORE the cutover: after it, that tool keeps
each object that the store holds, so a CSV that changed on R2 would stay old.

    ... import_parts.py --root <blob store> --out <new folder> --count
        The rehearsal. It lists R2, compares with the store's index and counts: changed, new, deleted. It writes
        nothing to the store and nothing to R2. It works after the cutover too.
    ... import_parts.py --root <blob store> --out <new folder> --copy
        Copies what changed and what is new. It removes nothing: it counts what R2 does not have any more. Exit 3 =
        there is something to remove, and a person reads the number first.
    ... import_parts.py --root <blob store> --out <new folder> --remove <the folder of that copy> --expect N --at-most L
        Takes out those N objects, and no other number. L is the limit for all parts together; it was set before, from
        an earlier --count. Above it nothing is removed. import_from_r2.py asks R2 for each object and removes it only
        when R2 answers 404.
    ... --copy --again <the folder of a copy that was not good>
        Starts only the parts that were not good, with the same prefixes, and takes the others from that folder. The
        sums are checked over all parts, so the run stays not good until each part is complete. It is refused while a
        process of that run still runs (they go on when the starter is killed hard).
A second --copy after that must say: copied 0, to remove 0.

THE PARTS. The prefixes come from R2 and from the store's index together, never from a list of sources. series/ is one
prefix; a prefix that holds more than its share is cut at its next character, again and again. It is NOT cut where the
store has a branch that R2 does not have: import_from_r2.py refuses to remove anything under a prefix for which R2
lists nothing. So no prefix lies inside another, and all of them together hold every key. The price: one gone branch
near the top can leave one part with most of the keys. When the largest part has more than two times its share,
--copy stops before it starts anything (--largest-part N allows N keys), and --count says it.

WHAT IS PROVED AT THE END, or the run is not good:
  * each process ended, with 0 failures, 0 missing and 0 new keys, and its receipt has its "# END" line;
  * the sum of the keys that R2 listed = the keys under series/ in the store (with --copy: less those to remove);
  * R2 has no key outside the prefixes, and the store has none. This is asked again at the end.
A source that only R2 has, or that only the store has, stops --copy, also when the number is small, until a person names
it (--new-source, --gone-source). plan.json has the names.

WHILE WRITERS STILL WORK (a run some days before the cutover) R2 gets new keys during the run. A --copy then ends with
"r2_new" or a wrong sum and exit 1: that is not a fault of the copy, and it proves nothing either. The proof is the run
after the writers have stopped. In the first --count on the real R2, look at the number of prefixes and at the sum
first: that R2 takes a StartAfter with the last character of Unicode was not tried before.

OUTPUT. The screen has numbers only. The folder --out holds the prefixes, the receipts and the logs, which name keys:
keep it private. Exit codes: 0 good and nothing left to do, 1 not good, 2 refused, 3 good, and a person must act.
"""
from __future__ import annotations

import argparse
import bisect
import datetime as dt
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, ROOT)
sys.path.insert(0, HERE)

import import_from_r2 as imp  # noqa: E402

TOP = "series/"
LAST = chr(0x10FFFF)                         # after every key of a prefix, in UTF-8 byte order
SOURCE_ENDS = "%3A"                          # series/<source>%3A<id>.csv (core/licence_targets.csv_prefix)
IMPORT = [sys.executable, "-B", os.path.join(HERE, "import_from_r2.py")]
SELF = [sys.executable, "-B", os.path.abspath(__file__)]
MAX_PARTS = 8
MAX_SOURCES = 5_000
MAX_COMMAND = 30_000                         # characters; Windows allows 32,767
PLAN, RESULT = "plan.json", "result.json"


if os.name != "nt":
    import fcntl


class Stop(RuntimeError):
    """Refused before any process was started (exit 2)."""


def after(prefix: str) -> str:
    return prefix + LAST


class R2:
    """What this file asks R2: the first key after a place. import_from_r2.py makes the full lists."""

    def __init__(self, s3):
        self.s3, self.asked = s3, 0

    def next_key(self, place: str, prefix: str) -> str | None:
        """The first key under `prefix` that comes after `place`."""
        self.asked += 1
        kw = {"StartAfter": place} if place else {}
        got = self.s3.list_objects_v2(Bucket=imp.BUCKET, Prefix=prefix, MaxKeys=1, **kw).get("Contents") or []
        if not got:
            return None
        k = got[0]["Key"]
        if not k.startswith(prefix) or k.encode("utf-8") <= place.encode("utf-8"):
            raise imp.ListingOutOfOrder("R2 answered with a key that is not after the place that was asked for")
        return k


class Index:
    """The index of the blob store, read only."""

    def __init__(self, root: str):
        path = os.path.join(os.path.abspath(root), "index.db")
        if not os.path.isfile(path):
            raise Stop("there is no blob store at --root")
        self.con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=60)

    def next_key(self, place: str, prefix: str) -> str | None:
        r = self.con.execute("SELECT key FROM blobs WHERE key > ? AND key >= ? AND key < ? ORDER BY key LIMIT 1",
                             (place, prefix, after(prefix))).fetchone()
        return r[0] if r else None

    def last_key(self, prefix: str) -> str | None:
        r = self.con.execute("SELECT key FROM blobs WHERE key >= ? AND key < ? ORDER BY key DESC LIMIT 1",
                             (prefix, after(prefix))).fetchone()
        return r[0] if r else None

    def count(self, prefix: str) -> int:
        return self.con.execute("SELECT COUNT(*) FROM blobs WHERE key >= ? AND key < ?",
                                (prefix, after(prefix))).fetchone()[0]

    def rows(self, prefix: str, page: int = 10_000):
        """(key, etag, size, stored_utc) in key order, each page its own short statement."""
        place = ""
        while True:
            got = self.con.execute("SELECT key, etag, size, stored_utc FROM blobs WHERE key > ? AND key >= ? "
                                   "AND key < ? ORDER BY key LIMIT ?",
                                   (place, prefix, after(prefix), page)).fetchall()
            yield from got
            if len(got) < page:
                return
            place = got[-1][0]


# ---- the parts ------------------------------------------------------------------------------------------------
def branches(side, prefix: str) -> list[str] | None:
    """The prefixes that are one character longer and hold a key. None: a key IS the prefix, so a cut would lose it."""
    first = side.next_key("", prefix)
    if first == prefix:
        return None
    out, k = [], first
    while k is not None:
        out.append(k[:len(prefix) + 1])
        k = side.next_key(after(out[-1]), prefix)
    return out


def stem(r2: R2, index: Index, prefix: str) -> str:
    """The longest prefix that has the same keys as `prefix`, on both sides: it saves a question for each character."""
    first = index.next_key("", prefix)
    if first is None:
        return prefix
    long = os.path.commonprefix([first, index.last_key(prefix)])
    if len(long) <= len(prefix):
        return prefix
    k = r2.next_key("", prefix)
    if k is not None and k.startswith(long) and r2.next_key(after(long), prefix) is None:
        return long
    return prefix


def cut(r2: R2, index: Index, prefix: str, share: int) -> list[str]:
    """`prefix`, or the prefixes below it, so that none holds more than `share` keys of the store where a cut is
    possible."""
    if index.count(prefix) <= share:
        return [prefix]
    long = stem(r2, index, prefix)
    mine, theirs = branches(index, long), branches(r2, long)
    if mine is None or theirs is None or set(mine) - set(theirs):
        return [prefix]
    return [q for p in theirs for q in cut(r2, index, p, share)]


def sources(side) -> set[str]:
    """Each different start of a key up to the first %3A; a key without it counts as a source of its own."""
    out, k = set(), side.next_key("", TOP)
    while k is not None:
        n = k.find(SOURCE_ENDS)
        p = k[:n + len(SOURCE_ENDS)] if n >= 0 else k
        out.add(p)
        if len(out) > MAX_SOURCES:
            raise Stop(f"more than {MAX_SOURCES:,} sources: the keys do not have the form that this file knows")
        k = side.next_key(after(p) if n >= 0 else k, TOP)
    return out


def make_plan(r2: R2, index: Index, parts: int) -> dict:
    total = index.count(TOP)
    theirs, mine = sources(r2), sources(index)
    if not theirs:
        raise Stop("R2 lists nothing under series/")
    prefixes = cut(r2, index, TOP, max(1, total // (parts * 8)))
    prefixes.sort(key=lambda p: p.encode("utf-8"))
    bins = [[0, i, []] for i in range(parts)]
    for n, p in sorted(((index.count(p), p) for p in prefixes), key=lambda x: (-x[0], x[1])):
        b = min(bins, key=lambda b: (b[0], len(b[2]), b[1]))
        b[0] += n
        b[2].append(p)
    return {"in_store": total, "prefixes": prefixes, "parts": [sorted(b[2]) for b in bins if b[2]],
            "keys_of_parts": [b[0] for b in bins if b[2]],
            "new_sources": sorted(theirs - mine), "gone_sources": sorted(mine - theirs)}


def outside(side, prefixes: list[str], threads: int = 1) -> int:
    """How many gaps between the prefixes hold a key. 0 = each key of this side is under a prefix."""
    order = sorted(prefixes, key=lambda p: p.encode("utf-8"))
    codes = [p.encode("utf-8") for p in order]

    def look(place: str) -> bool:
        k = side.next_key(place, TOP)
        if k is None:
            return False
        i = bisect.bisect_right(codes, k.encode("utf-8")) - 1
        return i < 0 or not k.startswith(order[i])
    places = ["", *map(after, order)]
    if threads == 1:
        return sum(map(look, places))
    with ThreadPoolExecutor(threads) as ex:
        return sum(ex.map(look, places))


# ---- the count: nothing is written ----------------------------------------------------------------------------
def compare(s3, index: Index, prefix: str, c: dict, name, tick=lambda: None) -> None:
    """Merge R2's list with the store's rows. "The same object" is the rule of import_from_r2.py --resume."""
    mine = iter(index.rows(prefix))
    row, prev = next(mine, None), None
    for k, etag, size, modified in imp._prefix_listing(s3, prefix):
        b = k.encode("utf-8")
        if prev is not None and b <= prev:
            raise imp.ListingOutOfOrder("R2's list is not in order")
        prev = b
        c["listed"] += 1
        tick()
        while row is not None and row[0].encode("utf-8") < b:
            c["deleted"] += 1
            name("DELETED", row[0])
            row = next(mine, None)
        if row is None or row[0] != k:
            c["new"] += 1
            c["bytes"] += size
            name("NEW", k)
            continue
        if (row[1], row[2]) != (etag, size):
            c["changed"] += 1
            c["bytes"] += size
            name("CHANGED", k)
        elif modified is not None and row[3] != modified:
            c["time_only"] += 1                          # the same bytes, put again: the import copies it once more
            c["bytes"] += size
            name("TIME", k)
        else:
            c["same"] += 1
        row = next(mine, None)
    while row is not None:
        c["deleted"] += 1
        name("DELETED", row[0])
        row = next(mine, None)


COUNTS = ("listed", "same", "changed", "time_only", "new", "deleted", "bytes")


def count_part(root: str, out: str, i: int) -> int:
    from core import r2_util                                                       # noqa: PLC0415
    with open(os.path.join(out, PLAN), encoding="utf-8") as fh:
        prefixes = json.load(fh)["parts"][i]
    s3, index, c = r2_util.cloud_client(), Index(root), dict.fromkeys(COUNTS, 0)
    progress, last = os.path.join(out, f"part{i}.progress.json"), [time.monotonic()]

    def tick():
        if time.monotonic() - last[0] >= 30:
            write_json(progress, {**c, "done": False})
            last[0] = time.monotonic()
    with open(os.path.join(out, f"part{i}.keys.txt"), "x", encoding="utf-8", newline="\n") as fh:
        for p in prefixes:
            compare(s3, index, p, c, lambda word, k: fh.write(f"{word} {k}\n"), tick)
        fh.write("# END\n")
    write_json(progress, {**c, "done": True})
    return 0


# ---- the processes --------------------------------------------------------------------------------------------
def write_json(path: str, value) -> None:
    with open(path + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
        json.dump(value, fh, indent=1)
    for wait in (0.2, 0.4, 0.8, None):                   # on Windows a reader that has the file open refuses this
        try:
            os.replace(path + ".tmp", path)
            return
        except PermissionError:
            if wait is None:
                raise
            time.sleep(wait)


def read_json(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as fh:
            got = json.load(fh)
        return got if isinstance(got, dict) else {}
    except (OSError, ValueError):
        return {}


def open_log(path: str):
    """The log of one process. As long as the process lives, still_open() sees it: Windows does not let a file be renamed
    that is open, and elsewhere the process inherits this lock."""
    fh = open(path, "x", encoding="utf-8")
    if os.name != "nt":
        fcntl.flock(fh, fcntl.LOCK_EX)
    return fh


def still_open(path: str) -> bool:
    try:
        if os.name == "nt":
            os.rename(path, path + ".look")
            os.rename(path + ".look", path)
        else:
            with open(path, encoding="utf-8") as fh:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return False
    except FileNotFoundError:
        return False
    except OSError:
        return True


def run_all(commands: dict[int, list[str]], out: str, say, every: float = 60.0) -> dict[int, int]:
    """Start all commands, wait for all of them, and give their exit codes. When this process stops, they stop."""
    long = [i for i, c in commands.items() if len(subprocess.list2cmdline(c)) > MAX_COMMAND]
    if long:
        raise Stop(f"the command of {len(long)} part(s) is too long for Windows: give more --parts")
    flags = getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0)
    running, logs, started, told = {}, [], time.monotonic(), time.monotonic()
    try:
        for i, c in commands.items():
            logs.append(open_log(os.path.join(out, f"part{i}.log")))
            running[i] = subprocess.Popen(c, stdout=logs[-1], stderr=subprocess.STDOUT, creationflags=flags, cwd=ROOT)
        while any(p.poll() is None for p in running.values()):
            time.sleep(0.2)
            if time.monotonic() - told >= every:
                told = time.monotonic()
                now = [read_json(os.path.join(out, f"part{i}.progress.json")) for i in running]
                say(f"{(told - started) / 60:.0f} min: {sum(p.poll() is None for p in running.values())} process(es) "
                    "run; " + ", ".join(f"{w} {sum(int(x.get(w) or 0) for x in now):,}"
                                        for w in ("listed", "copied", "failed")))
        return {i: p.returncode for i, p in running.items()}
    finally:
        for p in running.values():
            if p.poll() is None:
                p.terminate()
                p.wait()
        for fh in logs:
            fh.close()


def receipt_end(path: str) -> str:
    """The last line of a receipt of import_from_r2.py, when it says that the list is complete; else ''."""
    try:
        with open(path, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
    except OSError:
        return ""
    return lines[-1] if lines and lines[-1].startswith("# END") else ""


def judge(out: str, i: int, rc: int, removing: int | None) -> tuple[dict, list[str]]:
    """(the counts of one import_from_r2.py, what is wrong with it)."""
    p, bad = read_json(os.path.join(out, f"part{i}.progress.json")), []
    end = receipt_end(os.path.join(out, f"part{i}.absent.txt"))
    c = {w: int(p.get(w) or 0) for w in ("listed", "skipped_held", "copied", "failed", "bytes", "absent_listed",
                                         "absent", "pruned", "kept_on_r2", "r2_not_held", "r2_new")}
    left = c["absent"] - c["pruned"]
    if p.get("done") is not True or not end:
        bad.append("it did not end")
    if rc != (1 if left or c["failed"] or c["r2_not_held"] else 0):
        bad.append(f"exit code {rc}")
    for w in ("failed", "r2_not_held", "r2_new", "kept_on_r2"):
        if c[w]:
            bad.append(f"{w} {c[w]:,}")
    if c["listed"] != c["absent_listed"]:
        bad.append(f"its two lists have {c['listed']:,} and {c['absent_listed']:,} keys")
    if "REFUSED" in end:
        bad.append("it refused to remove")
    if removing is not None and (c["absent"] != removing or left):
        bad.append(f"{removing:,} to remove, {c['pruned']:,} removed")
    return c, bad


def absent_keys(path: str) -> list[str]:
    with open(path, encoding="utf-8") as fh:
        return [x[len("ABSENT "):].rstrip("\n") for x in fh if x.startswith("ABSENT ")]


# ---- the three runs -------------------------------------------------------------------------------------------
def prove(s3, index: Index, plan: dict, want: int, bad: list[str]) -> None:
    have = index.count(TOP)
    if have != want:
        bad.append(f"the store has {have:,} keys under {TOP}, and the lists give {want:,}")
    for name, side, threads in (("R2", R2(s3), 16), ("the store", index, 1)):
        n = outside(side, plan["prefixes"], threads)
        if n:
            bad.append(f"{name} has keys outside the parts ({n:,} place(s))")


def start(a, s3, say) -> dict:
    index, r2 = Index(a.root), R2(s3)
    say(f"making the parts; {index.count(TOP):,} keys in the store")
    plan = {"root": place_of(a.root), **make_plan(r2, index, a.parts)}
    write_json(os.path.join(a.out, PLAN), plan)
    say(f"{len(plan['prefixes']):,} prefixes in {len(plan['parts'])} parts; the largest part has "
        f"{max(plan['keys_of_parts']):,} keys, the smallest {min(plan['keys_of_parts']):,}; {r2.asked:,} questions to R2")
    say(f"sources that only R2 has: {len(plan['new_sources'])}; that only the store has: {len(plan['gone_sources'])}")
    if too_large(a, plan):
        say("THE PARTS ARE NOT EQUAL: --copy will refuse this without --largest-part")
    return plan


def too_large(a, plan: dict) -> bool:
    return max(plan["keys_of_parts"]) > (a.largest_part or 2 * -(-plan["in_store"] // a.parts))


def source_key(name: str) -> str:
    """A name as plan.json has it, or the id of the source alone."""
    return name if name.startswith(TOP) else f"{TOP}{name}{SOURCE_ENDS}"


def count(a, s3, say) -> tuple[int, dict]:
    plan = start(a, s3, say)
    codes = run_all({i: [*SELF, "--root", a.root, "--out", a.out, "--count-part", str(i)]
                     for i in range(len(plan["parts"]))}, a.out, say)
    n, bad = dict.fromkeys(COUNTS, 0), []
    for i, rc in codes.items():
        p = read_json(os.path.join(a.out, f"part{i}.progress.json"))
        for w in COUNTS:
            n[w] += int(p.get(w) or 0)
        if rc or p.get("done") is not True:
            bad.append(f"part {i} did not end (exit code {rc})")
    prove(s3, Index(a.root), plan, n["listed"] - n["new"] + n["deleted"], bad)
    say(f"R2 lists {n['listed']:,}; the same {n['same']:,}; changed {n['changed']:,}; put again with the same bytes "
        f"{n['time_only']:,}; new {n['new']:,}; deleted {n['deleted']:,}; to copy {n['bytes'] / 1e9:.2f} GB")
    todo = n["changed"] + n["time_only"] + n["new"] + n["deleted"]
    return 1 if bad else 3 if todo else 0, {"counts": n, "bad": bad}


def part_command(a, i: int, prefixes: list[str], *more: str) -> list[str]:
    where = os.path.join(a.out, f"part{i}")
    return [*IMPORT, "--root", a.root, *(x for p in prefixes for x in ("--prefix", p)), "--workers", str(a.workers),
            "--resume", "--quiet", "--progress", where + ".progress.json", "--absent-out", where + ".absent.txt",
            *more]


def finish(codes: dict[int, int], a, removing: dict[int, int] | None) -> tuple[dict[int, dict], dict, list[str]]:
    """(the counts of each part, their sums, what is wrong)."""
    parts, bad = {}, []
    for i, rc in codes.items():
        parts[i], b = judge(a.out, i, rc, removing[i] if removing else None)
        bad += [f"part {i}: {x}" for x in b]
    return parts, {w: sum(c[w] for c in parts.values()) for w in next(iter(parts.values()))}, bad


def place_of(root: str) -> str:
    return os.path.normcase(os.path.abspath(root))


def earlier(a, say) -> tuple[dict, dict[int, int]]:
    """(the plan of the copy in --again, the exit codes of its good parts). Their files are taken over into --out."""
    old, plan = read_json(os.path.join(a.again, RESULT)), read_json(os.path.join(a.again, PLAN))
    if not plan or old.get("run", "copy") != "copy" or plan.get("root") != place_of(a.root):
        raise Stop("--again needs the folder of a --copy into this store")
    alive = sum(still_open(os.path.join(a.again, f"part{i}.log")) for i in range(len(plan["parts"])))
    if alive:
        raise Stop(f"{alive} process(es) of that run still run: wait for their end, or stop them")
    good = {}                                            # no result (the starter itself died) = no part is good
    for i in range(len(plan["parts"])):
        rc = old.get("codes", {}).get(str(i))
        if rc is not None and not judge(a.again, i, rc, None)[1]:
            good[i] = rc
            for name in (f"part{i}.progress.json", f"part{i}.absent.txt"):
                shutil.copyfile(os.path.join(a.again, name), os.path.join(a.out, name))
    if len(good) == len(plan["parts"]):
        raise Stop("each part of that copy was good: make a new --copy without --again")
    write_json(os.path.join(a.out, PLAN), plan)
    say(f"{len(good)} part(s) are good and stay; these start again: "
        + ", ".join(str(i) for i in range(len(plan["parts"])) if i not in good))
    return plan, good


def copy(a, s3, say) -> tuple[int, dict]:
    plan, good = earlier(a, say) if a.again else (start(a, s3, say), {})
    for w, given in (("new_sources", a.new_source), ("gone_sources", a.gone_source)):
        unnamed = set(plan[w]) - set(map(source_key, given))
        if unnamed:
            raise Stop(f"{len(unnamed)} {w.replace('_', ' ')} that nobody has named. {PLAN} has the names; a person "
                       f"reads them and gives each with --{w.replace('_', '-')[:-1]}")
    if not a.again and too_large(a, plan):
        raise Stop(f"one part has {max(plan['keys_of_parts']):,} of {plan['in_store']:,} keys, so the run would be "
                   "long. A branch that R2 does not have any more is the usual reason. --largest-part allows it")
    codes = good | run_all({i: part_command(a, i, p) for i, p in enumerate(plan["parts"]) if i not in good},
                           a.out, say)
    parts, n, bad = finish(codes, a, None)
    prove(s3, Index(a.root), plan, n["listed"] + n["absent"], bad)
    say(f"R2 lists {n['listed']:,}; held already {n['skipped_held']:,}; copied {n['copied']:,} "
        f"({n['bytes'] / 1e9:.2f} GB); failures {n['failed']:,}; to remove {n['absent']:,}")
    return 1 if bad else 3 if n["absent"] else 0, {
        "counts": n, "bad": bad, "codes": {str(i): rc for i, rc in codes.items()},
        "absent_of_parts": {str(i): c["absent"] for i, c in parts.items()}}


def remove(a, s3, say) -> tuple[int, dict]:
    old, plan = read_json(os.path.join(a.remove, RESULT)), read_json(os.path.join(a.remove, PLAN))
    if old.get("run") != "copy" or old.get("exit") != 3 or not plan:
        raise Stop("--remove needs the folder of a --copy that ended with exit 3")
    if plan["root"] != place_of(a.root):
        raise Stop("that copy was made into another store")
    n = old["counts"]["absent"]
    if a.expect != n:
        raise Stop(f"that copy counted {n:,} objects to remove, and --expect is {a.expect}")
    if a.at_most is None or n > a.at_most:
        raise Stop(f"{n:,} objects to remove in all parts together, and --at-most is {a.at_most}: nothing is removed. A "
                   "fault of a list looks like this")
    work, want = {}, {}
    for i, absent in old["absent_of_parts"].items():
        if absent:
            keys = absent_keys(os.path.join(a.remove, f"part{i}.absent.txt"))
            if len(keys) != absent:
                raise Stop(f"the receipt of part {i} has {len(keys):,} keys, and its count is {absent:,}")
            hit = sorted({p for p in plan["parts"][int(i)] for k in keys if k.startswith(p)})
            want[int(i)] = absent
            work[int(i)] = part_command(a, int(i), hit, "--prune-absent", "--prune-max", str(absent))
    say(f"{n:,} objects to remove, in {len(work)} part(s)")
    _parts, c, bad = finish(run_all(work, a.out, say), a, want)
    if c["copied"]:
        bad.append(f"{c['copied']:,} objects changed on R2 after the copy: something still writes there")
    prove(s3, Index(a.root), plan, old["counts"]["listed"], bad)
    say(f"removed {c['pruned']:,}; kept, because R2 has them, {c['kept_on_r2']:,}; copied {c['copied']:,}")
    return 1 if bad else 0, {"counts": c, "bad": bad}


def inside(path: str, folder: str) -> bool:
    p, f = (os.path.normcase(os.path.realpath(x)) for x in (path, folder))
    return p == f or p.startswith(f.rstrip(os.sep) + os.sep)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", required=True, help="the blob store")
    ap.add_argument("--out", required=True, help="a folder that does not exist yet; it will name keys: keep it private")
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--count", action="store_true", help="count only; nothing is written to the store")
    what.add_argument("--copy", action="store_true", help="copy what changed and what is new; remove nothing")
    what.add_argument("--remove", metavar="FOLDER", help="the --out of the copy whose deleted objects are taken out")
    what.add_argument("--count-part", type=int, help=argparse.SUPPRESS)
    ap.add_argument("--again", metavar="FOLDER", help="with --copy: start only the parts that were not good there")
    ap.add_argument("--parts", type=int, default=MAX_PARTS, help=f"processes, 1 to {MAX_PARTS}")
    ap.add_argument("--workers", type=int, default=4, help="objects that one process copies at once")
    ap.add_argument("--largest-part", type=int, help="the most keys that one part may have")
    ap.add_argument("--new-source", action="append", default=[], help="with --copy: a source that only R2 has")
    ap.add_argument("--gone-source", action="append", default=[], help="with --copy: a source that only the store has")
    ap.add_argument("--expect", type=int, help="with --remove: the number that a person has read")
    ap.add_argument("--at-most", type=int, help="with --remove: the limit for all parts together, set before")
    a = ap.parse_args(argv)
    if a.count_part is not None:
        return count_part(a.root, a.out, a.count_part)

    def say(text: str) -> None:
        print(f"{dt.datetime.now(dt.timezone.utc):%H:%M:%SZ} {text}", flush=True)
    began = time.monotonic()
    try:
        from core import cutover, r2_util                                          # noqa: PLC0415
        if a.again and not a.copy:
            raise Stop("--again goes with --copy only")
        if not 1 <= a.parts <= MAX_PARTS:
            raise Stop(f"--parts must be 1 to {MAX_PARTS}")
        if not a.count and cutover.is_cut_over():
            raise Stop("the cutover is made: import_from_r2.py then keeps what the store has. Only --count is possible")
        if inside(a.out, a.root) or inside(a.out, ROOT):
            raise Stop("--out lies in the blob store or in this checkout")
        try:
            os.makedirs(a.out)
        except FileExistsError:
            raise Stop("--out exists already: each run needs its own folder") from None
        run = "count" if a.count else "copy" if a.copy else "remove"
        rc, result = {"count": count, "copy": copy, "remove": remove}[run](a, r2_util.cloud_client(), say)
    except Stop as e:
        print(f"REFUSED: {e}", flush=True)
        return 2
    seconds = round(time.monotonic() - began)
    write_json(os.path.join(a.out, RESULT), {
        "run": run, "exit": rc, "seconds": seconds,
        "ended_utc": f"{dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%SZ}", **result})
    for x in result["bad"]:
        say(f"NOT GOOD: {x}")
    say(f"{run}: " + {0: "GOOD, nothing is left to do", 1: "NOT GOOD", 3: "good, and a person must act"}[rc]
        + f"; {seconds / 60:.1f} min")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
