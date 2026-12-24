"""take_r2.py --pull: the same take, for the many files of ALL other stores that are only behind R2 (T0 plan, SB2 and S5 (3)).

It is a part of take_r2.py, not a tool of its own: the download with its proof, the second name for the old file, the lock
and the look at running programs are the ones of take_r2.py. The crawler stores (SIGNED_ONLY) keep the signed list there.

THE LIST (`python -B tools/selfhost/take_r2_pull.py` makes it from the scan and the comparisons; --list-sha256 pins it): the columns of take_r2.py
and `kind`:
    behind    R2 has more rows or a later date        revised   the same shape with other content, R2 is later
    r2_only   the file is only on R2                  signed    a person decided it (signed_by, signed_utc)
A file is known by its size and write time here and its size and ETag on R2, as in rule U; the md5 is read now. The whole
list is refused when a row is not whole. A store that this computer writes (`run_location: local`), or that the registry
does not know, needs a signature for each file (P2): "behind" does not say that R2 holds each of our rows.

FOR EACH FILE
    P1  before the download and again directly before the replace: no logs/local_heavy.lock, no QUIET_PYTHON, more than 30
        minutes to --next-pass-utc, no running program of the store, and the writer gate (tools/ci_writer_gate.py) CLEAR in
        the last 10 minutes. In the hold of S4 (logs/STOP_DISPATCH and logs/local_heavy.DONE) nobody else writes, and the
        gate is not asked.
        "Again" is not "at the same moment": the list of processes can be 10 s old and the gate's answer 10 minutes. So the size and the
        time of our file are compared directly before each replace, and before each step of the way back.
    P3  the old file is kept below --waiting/<store>/, proven by sha256, before the replace. On the same drive it is a second
        name (no copy), on another drive a copy. A file that is there already is never written over.
        The rows that only the old file has are counted with mirror_sync's own comparison and named in the receipt. They are
        no reason to stop (R2 is the source of these stores), but a comparison that fails leaves our file in place.
    P4  one line in ledger.jsonl: path, "replaced" or "new", size, time, md5 and sha256 of the old file, size, md5 and ETag of
        the new one, the lost rows, UTC, commit and sha256 of this program.
A file that was written here after R2's upload is never replaced without a signature.

STOP AND GO ON: --budget-s, a cut, or a closed window. The same command goes on; the state is read from the bytes.
WAY BACK: --undo with the same list, --only <store>/<name> for one file (again for each). The old file comes back with its
bytes and its time; a file that was new goes to --waiting/_undone/. The kept file stays at the waiting place.

rc 0 all done (dry run: all can be done); 1 a file was left alone; 2 refused; 4 stopped before the end."""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import os
import re
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ahead_list as A  # noqa: E402
import evidence as E  # noqa: E402
import footer_runs  # noqa: E402
import levelkit as K  # noqa: E402
import sidecar_copy  # noqa: E402
import take_r2 as T  # noqa: E402

COLS = (*T.COLS, "kind")
KINDS = ("behind", "revised", "r2_only", "signed")
SIGNED_ONLY = ("gus_dbw", "cbs_nl", "istat", "statcan", "unctad_ciocgeaia")
NO_FILE = "-"                                            # the local columns of a file that is only on R2
GATE_S, SCAN_S = 600, 10                                 # how long an answer of the gate and of the process list is good


def registry(data: str) -> dict:
    """{store: {"local": bool, "programs": (names of its scripts)}} from the registry beside the store."""
    import yaml                                                          # noqa: PLC0415
    path = os.path.join(os.path.dirname(os.path.abspath(data)), "updater", "registry.yaml")
    out = {st: {"local": r["local"], "programs": set()} for st, r in K.registry_sources(path).items()}
    with open(path, encoding="utf-8") as f:
        for e in yaml.safe_load(f)["sources"]:
            for d in (e.get("out_dir") or e["source_id"], *(e.get("second_dirs") or ())):
                out[d]["programs"] |= {os.path.splitext(os.path.basename(str(s)))[0] for s in e.get("scripts") or ()}
    return out


def load_list(path: str, sha: str, reg: dict, hide: K.Withheld) -> list:
    if not re.fullmatch(r"[0-9a-f]{64}", sha or "") or K.sha256_file(path) != sha:
        raise K.Refused("the list is not the one that --list-sha256 names")
    rows, seen = K.read_tsv(path, COLS), set()
    if not rows:
        raise K.Refused("the list is empty")
    for i, r in enumerate(rows, 2):
        root, _, st = r["store"].partition("/")
        if hide.source(st):
            raise K.Refused(f"row {i}: this store is not judged here")
        if root not in K.ROOTS or not K.SOURCE_RE.fullmatch(st) or r["kind"] not in KINDS:
            raise K.Refused(f"row {i}: the store or the kind is not one")
        if st in SIGNED_ONLY:
            raise K.Refused(f"row {i}: {st} goes with the signed list of take_r2.py, without --pull")
        if any(p in ("", ".", "..") or "\\" in p or ":" in p for p in r["name"].split("/")):
            raise K.Refused(f"row {i}: the name is not a file of the store")
        held = T.HELD.get(f"{r['store']}/{r['name']}".lower())
        if held:
            raise K.Refused(f"row {i}: {r['store']}/{r['name']} is {held}")
        mine = (r["local_size"], r["local_mtime_ns"])
        new = mine == (NO_FILE, NO_FILE)
        if (new != (r["kind"] == "r2_only") and r["kind"] != "signed") or not r["reason"]:
            raise K.Refused(f"row {i} is not whole")
        signed = bool(r["signed_by"] and r["signed_utc"])
        if (r["kind"] == "signed" or st not in reg or reg[st]["local"]) and not signed:
            raise K.Refused(f"row {i}: {st} is written on this computer, or the registry does not know it, or a person has to "
                            "decide: it needs a signature")
        try:
            r["_size"], r["_mtime"] = (0, 0) if new else map(int, mine)
            r["_rsize"] = int(r["r2_size"])
            if not re.fullmatch(r"[0-9a-f]{32}(-[1-9]\d*)?", r["r2_etag"]) or r["_rsize"] <= 0:
                raise ValueError
            if signed and K.parse_utc(r["signed_utc"]) > dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5):
                raise ValueError
        except ValueError:
            raise K.Refused(f"row {i}: a size, a time or an ETag is not one") from None
        key = (r["store"], r["name"].lower())
        if key in seen:
            raise K.Refused(f"row {i}: the file is on the list two times")
        seen.add(key)
        r.update(root=root, st=st, key=f"{r['store']}/{r['name']}.parquet", new=new, signed=signed)
    return rows


class Watch:
    """P1. Each question is asked again; only the two slow answers are kept for a short time."""

    def __init__(self, data: str, reg: dict, next_pass, ended_ok=(), quiet: str = footer_runs.QUIET):
        self.data, self.repo, self.reg = data, os.path.dirname(os.path.abspath(data)), reg
        self.next_pass, self.ended_ok, self.quiet = next_pass, ended_ok, quiet
        self.lock, self.lines, self.gate = threading.Lock(), (-1e9, []), (-1e9, "")

    def ask_gate(self) -> str:
        """'' when the gate is CLEAR."""
        r = subprocess.run([sys.executable, "-B", os.path.join(self.repo, "tools", "ci_writer_gate.py")], cwd=self.repo,
                           capture_output=True, text=True, timeout=180)
        said = " ".join((r.stdout + r.stderr).split())[-300:]
        return "" if r.returncode == 0 else f"the writer gate is not CLEAR (exit {r.returncode}): {said}"

    def closed(self) -> str | None:
        """Why no store may be written now."""
        why = footer_runs.window(self.repo, self.next_pass, self.quiet)
        if why or not sidecar_copy.holds(self.data):
            return why
        with self.lock:
            if time.monotonic() - self.gate[0] > GATE_S:
                try:
                    said = self.ask_gate()
                except Exception as e:                                    # noqa: BLE001 - no answer is not CLEAR
                    said = f"the writer gate gave no answer ({type(e).__name__})"
                self.gate = (time.monotonic(), said)
            return self.gate[1] or None

    def busy(self, st: str) -> str | None:
        """Why this store may not be written now: a program of it runs."""
        with self.lock:
            if time.monotonic() - self.lines[0] > SCAN_S:
                self.lines = (time.monotonic(), T.command_lines())
            lines = self.lines[1]
        names = {*T.EVERY, *T.PROGRAMS.get(st, ()), *self.reg.get(st, {"programs": ()})["programs"], st}
        for pid, line in lines:
            if line is None:
                return f"the command line of python process {pid} cannot be read, so nobody can say what it writes"
            if any(re.search(rf"(?<![A-Za-z0-9_]){re.escape(n)}(?![A-Za-z0-9_])", line) for n in names):
                if not (pid in self.ended_ok and T.ended(pid)):
                    return f"a program of {st} runs (process {pid}): {line[:300]!r}"
        return None


def program() -> dict:
    r = subprocess.run(["git", "--no-optional-locks", "-C", K.ROOT, "rev-parse", "HEAD"], capture_output=True, text=True)
    here = os.path.dirname(os.path.abspath(__file__))
    return {"commit": r.stdout.strip() if r.returncode == 0 else None,
            "programs_sha256": {n: K.sha256_file(os.path.join(here, n)) for n in ("take_r2.py", "take_r2_pull.py")}}


def lost_rows(old: str, new: str) -> tuple:
    """(rows that only the old file has, one line about them), by mirror_sync's own comparison."""
    from tools import mirror_sync                                        # noqa: PLC0415
    lost, mode = mirror_sync.lost_identities(old, new)
    if not lost:
        return 0, ""
    try:
        bd = mirror_sync.loss_breakdown(old, new, lost, mode)
    except Exception:                                                     # noqa: BLE001 - it only describes
        bd = None
    return lost, mirror_sync.describe_loss(lost, bd)


class Pull(T.Job):
    def __init__(self, s3, data, waiting, out, listed, watch: Watch, who: dict):
        super().__init__(s3, data, waiting, out, listed)
        self.watch, self.who, self.write, self.log = watch, who, threading.Lock(), threading.Lock()
        self.before = {}                                                  # {(key, etag): the last line of the ledger}
        if os.path.exists(self.ledger):
            with open(self.ledger, encoding="utf-8") as f:
                for i, ln in enumerate(f, 1):
                    try:
                        x = T.json.loads(ln)
                        self.before[x["key"], x["etag"]] = x
                    except (ValueError, KeyError, TypeError):
                        raise K.Refused(f"line {i} of {self.ledger} is not whole (a cut during the write?). A person looks at the "
                                        "file of that line, keeps a copy of the ledger and takes the line out") from None

    def note(self, r: dict, event: str, **more) -> None:
        x = {"utc": K.utcnow(), "event": event, "key": r["key"], "etag": r["r2_etag"], "list_sha256": self.listed,
             "what": "new" if r["new"] else "replaced", **self.who, **r["_old"], **more}
        with self.log:
            K.append_line(self.ledger, x)
            self.before[r["key"], r["r2_etag"]] = x

    def is_r2s(self, r: dict, p: str) -> bool:
        return os.path.getsize(p) == r["_rsize"] and K.file_matches_etag(p, r["r2_etag"]) is True

    def look(self, r: dict) -> tuple:
        p, _new, old = self.paths(r)
        when, why = self.cloud(r)
        if why:
            return "kept", why
        r["_upload"], r["_old"] = when, {}
        if not os.path.lexists(p):
            return ("ready", "") if r["new"] else ("kept", "the local file is gone")
        st = os.stat(p)
        if not r["new"] and (st.st_size, st.st_mtime_ns) == (r["_size"], r["_mtime"]):
            r["local_md5"], r["_sha256"] = T.hashes(p)
            r["_old"] = {"old_size": st.st_size, "old_mtime_ns": st.st_mtime_ns, "old_md5": r["local_md5"],
                         "old_sha256": r["_sha256"], "waiting": old}
            if r["local_md5"] == r["r2_etag"]:
                return "done", "the two copies were equal already"
            if st.st_mtime_ns >= when and not r["signed"]:
                return "kept", "our file was written after R2's upload: a person decides"
            if os.path.exists(old) and T.hashes(old)[1] != r["_sha256"]:
                return "kept", "another file is at the waiting place"
            return "ready", ""
        if self.is_r2s(r, p):
            if r["new"]:
                return "done", "R2's copy is in place"
            was = self.before.get((r["key"], r["r2_etag"]), {})
            if was.get("old_sha256") and os.path.exists(old) and T.hashes(old)[1] == was["old_sha256"]:
                return "done", "R2's copy is in place"
            return "kept", "R2's copy is in place, but the old file is not at the waiting place"
        return "kept", "VOID: a file is here now" if r["new"] else "VOID: the local file is another one than the listed one"

    def take(self, r: dict) -> str:
        from core.atomic import atomic_replace                           # noqa: PLC0415
        import pyarrow.parquet as pq                                     # noqa: PLC0415
        p, new, old = self.paths(r)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        why = self.fetch(r, new)
        if why:
            return why
        r["_rows"] = pq.read_metadata(new).num_rows                       # not a parquet: the file is left alone
        lost, said = (0, "") if r["new"] else lost_rows(p, new)
        r["_lost"] = lost
        if r["new"] and os.path.exists(old):
            return "a file of this name is at the waiting place"
        self.note(r, "intent", lost_rows=lost, about=said)
        if not r["new"]:
            why = self.set_aside(r, p, old)
            if why:
                return why
        with self.write:
            why = self.cloud(r)[1] or self.watch.closed() or self.watch.busy(r["st"])
            if why:
                return why
            if r["new"]:
                if os.path.lexists(p):
                    return "VOID: a file is here now"
                os.rename(new, p)
            else:
                st = os.stat(p)
                if (st.st_size, st.st_mtime_ns) != (r["_size"], r["_mtime"]):
                    return "VOID: the file was written again during the work"
                atomic_replace(new, p)
        md5 = T.hashes(p)[0]
        ok = (self.is_r2s(r, p) and os.stat(p).st_mtime_ns == r["_upload"]
              and (r["new"] or T.hashes(old) == (r["local_md5"], r["_sha256"])))
        self.note(r, "outcome", proven=ok, new_size=r["_rsize"], new_md5=md5, new_rows=r["_rows"], lost_rows=lost, about=said)
        return "taken" if ok else "FAILED: the proof after the replace is not good"

    def undo(self, r: dict, apply: bool) -> tuple:
        """(state, why): undone | ready | done | kept."""
        from core.atomic import atomic_replace                           # noqa: PLC0415
        p, new, old = self.paths(r)
        was = self.before.get((r["key"], r["r2_etag"]))
        if not was or was["event"] == "undone":
            return "done", "this list did not write it"
        r["_old"] = {k: was[k] for k in ("old_size", "old_mtime_ns", "old_md5", "old_sha256", "waiting") if k in was}
        here = os.path.isfile(p)
        seen = here and (os.stat(p).st_size, os.stat(p).st_mtime_ns)      # before the first hash
        if r["new"]:
            if not here:
                return "done", "the file is not here"
        elif here and T.hashes(p)[1] == was["old_sha256"] and os.stat(p).st_mtime_ns == was["old_mtime_ns"]:
            return "done", "the old file is in place"
        if not here or not self.is_r2s(r, p):
            return "kept", "the file is not the one that this list wrote: a person looks first"
        src, dest = (p, os.path.join(self.waiting, "_undone", r["root"], r["st"], *(r["name"] + ".parquet").split("/"))) if r[
            "new"] else (old, new)
        sha = T.hashes(p)[1] if r["new"] else was["old_sha256"]
        if not os.path.exists(src) or T.hashes(src)[1] != sha:
            return "kept", "the old file is not at the waiting place"
        if r["new"] and os.path.exists(dest) and T.hashes(dest)[1] != sha:
            return "kept", "a file of this name is at the place for undone files"
        if not apply:
            return "ready", ""
        why = self.watch.busy(r["st"])
        if why:
            return "kept", why
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.copy2(src, dest)
        with open(dest, "rb+") as f:
            os.fsync(f.fileno())
        if not r["new"]:
            os.utime(dest, ns=(was["old_mtime_ns"], was["old_mtime_ns"]))
        if T.hashes(dest)[1] != sha:
            return "kept", "the copy is not equal"
        with self.write:
            why = self.watch.closed() or self.watch.busy(r["st"])
            if why:
                return "kept", why
            if not os.path.isfile(p) or (os.stat(p).st_size, os.stat(p).st_mtime_ns) != seen:
                return "kept", "VOID: the file was written again during the work"
            if r["new"]:
                os.remove(p)                                             # its bytes are proven at dest, and R2 has them
            else:
                atomic_replace(dest, p)
        ok = not os.path.exists(p) if r["new"] else (
            T.hashes(p)[1] == sha and os.stat(p).st_mtime_ns == was["old_mtime_ns"])
        self.note(r, "undone", proven=ok)
        return ("undone", "") if ok else ("kept", "FAILED: the proof after the way back is not good")


def run(a, client=None, watch=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("take_r2 --pull - it copies R2 objects into the local store, which is the live one after T0")
    if not a.next_pass_utc or not 1 <= a.workers <= K.MAX_WORKERS:
        raise K.Refused(f"--pull needs --next-pass-utc, and --workers from 1 to {K.MAX_WORKERS}")
    out, reg = K.out_dir(a.out), registry(a.data)
    rows = load_list(a.list, a.list_sha256, reg, K.Withheld())
    if a.only:
        names = set(a.only)
        rows = [r for r in rows if f"{r['store']}/{r['name']}" in names]
        if len(rows) != len(names):
            raise K.Refused("--only names a file that is not on the list")
    waiting = T.waiting_place(a.waiting, a.data, {r["st"] for r in rows})
    watch = watch or Watch(a.data, reg, K.parse_utc(a.next_pass_utc), a.ended_ok)
    end = time.monotonic() + a.budget_s
    lock = T.one_at_a_time(out)
    try:
        now = watch.closed()
        if a.apply:
            if now:
                raise K.Refused(now)
            if not a.undo:
                T.room(rows, a.data, waiting)
        job = Pull(client or K.open_client(("HeadObject", "GetObject") if a.apply else ("HeadObject",)), a.data, waiting, out,
                   a.list_sha256, watch, program())
        stopped = threading.Event()

        def one(r):
            if stopped.is_set() or time.monotonic() > end:
                return r, "not reached", ""
            try:
                if a.apply and (why := watch.closed()):
                    stopped.set()                                        # a closed window stops all, not one file
                    return r, "not reached", why
                if a.undo:
                    return (r, *job.undo(r, a.apply))
                state, why = job.look(r)
                if a.apply and state == "ready":
                    why = watch.busy(r["st"]) or job.take(r)
                    state = "taken" if why == "taken" else "kept"
                return r, state, "" if why == "taken" else why
            except Exception as e:                                        # noqa: BLE001 - counted, the next file goes on
                return r, "kept", f"FAILED: {type(e).__name__} {K.error_code(e)}"

        began = time.monotonic()
        with cf.ThreadPoolExecutor(a.workers) as ex:
            got = list(ex.map(one, rows))
        secs = time.monotonic() - began
        n = {s: sum(x[1] == s for x in got) for s in ("ready", "taken", "undone", "done", "kept", "not reached")}
        moved = sum(r["_rsize"] for r, s, _w in got if s == "taken")
        lost = {r["key"]: r["_lost"] for r, s, _w in got if s == "taken" and r["_lost"]}
        mode = ("undo" if a.undo else "pull") + ("" if a.apply else ".plan")
        left = [r["key"] + T.NEW for r in rows if os.path.lexists(job.paths(r)[1])]
        K.write_json(os.path.join(out, f"{mode}.json"), {
            "utc": K.utcnow(), "list": os.path.abspath(a.list), "list_sha256": a.list_sha256, "waiting": os.path.abspath(waiting),
            **job.who, "counts": n, "seconds": round(secs, 1), "bytes_taken": moved, "now_closed": now, "rows_only_in_old_files": lost,
            "unfinished_downloads": left, "files": {r["key"]: {"state": s, "why": w, "kind": r["kind"]} for r, s, w in got}})
        print(f"{mode}: {len(rows):,} file(s) on the list; " + ", ".join(f"{k} {v:,}" for k, v in n.items())
              + f"; {moved:,} bytes in {secs:.0f} s")
        if now:
            print(f"NOW --apply WOULD BE REFUSED: {now}")
        for r, s, w in [x for x in got if x[1] == "kept"][:50]:
            print(f"  kept  {r['key']}  {w}")
        for w in sorted({w for _r, s, w in got if s == "not reached" and w}):
            print(f"  STOPPED: {w}")
        if lost:
            print(f"files whose old copy has rows that R2's does not have: {len(lost)} (see rows_only_in_old_files)")
        for k in left[:20]:
            print(f"  UNFINISHED DOWNLOAD in the store: {k}")
        return 4 if n["not reached"] else 1 if n["kept"] or (a.apply and n["ready"]) else 0
    finally:
        lock.close()


# ---- the list ----------------------------------------------------------------------------------------------------------

def make_list(a, may_replace=None) -> int:
    """The list for `take_r2.py --pull`: each file that is behind R2, revised there, or only there. A file that needs a
    person (a store that this computer writes, or a write here after R2's upload) goes to <out>.sign.tsv."""
    may_replace = may_replace or A.mirror_may_replace
    K.out_dir(os.path.dirname(a.out))
    sources, scan = A.load_sources(a.sources), A.open_scan(a.scan)
    runs, reg = E.Runs(a.runs, a.econ_repo, sources), registry(os.path.join(a.econ_repo, "data"))
    go, sign, left, size = [], [], {}, 0

    def skip(why):
        left[why] = left.get(why, 0) + 1
    for s in sources:
        st = s["store"]
        if st in SIGNED_ONLY:
            continue
        if scan.problem(st):
            skip("a store with no good listing")
            continue
        for f in E.files(scan, s, runs):
            if f["kind"] not in ("behind", "revised", "r2_only"):
                if f["kind"] in ("open", "ahead"):
                    skip({"open": "no answer yet: a comparison is owed", "ahead": "ahead of R2: a decision of `build`"}[f["kind"]])
                continue
            r2 = scan.listing(f["root"], st)["r2"][f["name"]]
            if not r2[1]:
                skip("R2 gave no ETag")
                continue
            here = f["here"] or (NO_FILE, NO_FILE)
            row = {"store": f"{f['root']}/{st}", "name": f["name"], "local_size": here[0], "local_mtime_ns": here[1], "local_md5": NO_FILE,
                   "r2_size": r2[0], "r2_etag": r2[1], "kind": f["kind"], "reason": " ".join(map(str, (f["kind"], *f["ev"])))}
            ours = st not in reg or reg[st]["local"]
            late = f["here"] and here[1] / 1e9 >= r2[2]
            if f["kind"] == "revised" and not (ours or late) and not may_replace(st, f["root"], f["name"], f["ev"][4], a.data):
                ours = True
            size += 0 if ours or late else r2[0]
            (sign if ours or late else go).append(row)
    K.write_tsv(a.out, COLS, go)
    K.write_tsv(a.out + ".sign.tsv", COLS, sign)
    kinds = {k: sum(r["kind"] == k for r in go) for k in ("behind", "revised", "r2_only")}
    K.write_json(a.out + ".receipt.json", {"utc": K.utcnow(), "sha256": K.sha256_file(a.out), "rows": len(go), "bytes": size,
                                           "kinds": kinds, "need_a_person": len(sign), "left_out": left})
    print(f"{len(go):,} file(s), {size:,} bytes to pull: " + ", ".join(f"{k} {n:,}" for k, n in kinds.items())
          + f"; {len(sign):,} need a person (.sign.tsv)\nsha256 {K.sha256_file(a.out)}")
    for k, n in sorted(left.items()):
        print(f"  left out, {k}: {n:,}")
    return 1 if left or sign else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="make the list for `take_r2.py --pull`; it changes no store")
    for x in ("--sources", "--scan", "--econ-repo", "--data", "--out"):
        ap.add_argument(x, required=True)
    ap.add_argument("--runs", action="append", default=[], metavar="FOLDER", help="an --out folder of footer_runs.py; the newest first")
    try:
        return make_list(ap.parse_args(argv))
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
