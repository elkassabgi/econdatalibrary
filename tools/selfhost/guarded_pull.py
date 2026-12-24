"""T0 plan, step SB2 and S5 (3): bring named files from R2 to the local store under the conditions P1 to P4.

tools/mirror_sync.py keeps the judgment (behind, ahead, corrupt, one axis, revised, lost identities). This file gives
it a list and a gate. The gate can only stop a file that mirror_sync would replace; it never admits one. Design:
GUARDED_PULL_DESIGN.md (reviewed 2026-12-24, Round 34 M2 and M3, Round 35 N1 to N6).

  build   the list, from the scan (B20) and the comparisons (B27), by rule U (evidence.py): one row for each file, in
          BOTH ROOTS, that is `behind` or only on R2, and for the content set each `revised` file that mirror_sync may
          replace, with the version of both sides. An answer is good for exactly the listed version of both sides, by the
          comparing code of now, in the store list of now. A file with no such answer is named in <list>.left_out.tsv and
          is not pulled: `ahead_list.py todo` and `footer_runs.py run --files` give it one. An `ahead` file is only
          counted: it needs a decision (B20). The four stores whose own programs write all the time are never in a list.
          THE SIGNATURE is a file that a person writes, <list>.signed.json:
            {"list_sha256": ..., "signed_by": ..., "signed_utc": ...,
             "r2_only": {"<root>/<store>": {"files": <number>, "reason": ...}}}
          A file that is only on R2 can be absent here on purpose (a withdrawal, a re-key, a retired table), so each
          store with such files needs a reason and the exact number (build prints them: <list>.r2_only.tsv). A list
          that is changed later has no signature. The columns lost_rows, reason, signed_by and signed_utc of a ROW are
          for a file that rule P2 stops (below); fill them first, then sign the list.
  pull    without --apply it says what it would do, and the bytes. With --apply, for each file:
            P1 no local_heavy.lock, no QUIET_PYTHON, more than 30 min to --next-pass-utc: before the download and
               directly before the replace. When this is false, no more file starts.
            -- GET with If-Match on the listed ETag, beside the target; then size, and md5 against the ETag.
            P2 a store OUTSIDE the content set (run_location local, or no registry entry: nobody can prove that R2 is
               the authority): each local row must be on R2 with the same value in every local column, as many times
               as here. A local column that R2 lacks, or a type that cannot be compared, is HELD. A file only on R2
               has nothing to compare, so there its row must be signed.
               A store IN the content set: HELD when more than 5% of the local identities are absent on R2 (a file with
               no key column gives only a number: it also counts revised values).
               A HELD file goes only when its row is signed for exactly the number that this tool named (lost_rows).
            P3 the old file is copied to <out>/old, and the copy has the same sha256.
            P4 `intent` line on disk, replace, read back by sha256, `outcome` line. receipt.tsv is made from them.
          The replace: size, time and ETag on R2 are asked first, then the window, then size and time of the local
          file, then os.replace. When a reader holds the file open it waits (3.1 s in all) and asks ALL of it again
          before each new try. One difference = nothing is written and the file is named.
          A file that does not read back as it was written is "replaced, not proven", and the run stops.
          RESUME: the same command. A file with a good outcome that is still that file is not downloaded again. An
          intent with no outcome is settled by the bytes on disk. Only temporary files that this tool recorded are
          removed. The counts come from the receipts and the disk, not from mirror_sync's return value.
  status  each listed file on disk against its ETag (a multipart ETag that no part size gives: against the sha256 in
          the receipts, with --out).
  undo    takes back the last pull of each file, newest first; without --apply it only says what it would do. The
          bytes on disk must still be the ones that this tool wrote; else the file is left and named. A replaced file
          gets its copy back WITH ITS OLD TIME (else a later pull of a revised file calls it newer). A new file is
          moved to <out>/undone, not deleted. An undone file is not pulled again with the same list.
          AFTER T0 pull and undo refuse: the local store is then the live one, and a pass can have written on top of
          a pulled file. The copies stay until S14 all the same. To go back as a whole is the plan's own way back; a
          single old file is then compared by a person, never put back by this tool.

    python -B tools/selfhost/guarded_pull.py build --scan <BL>/b20 --sources <BL>/sources.json --runs <BL>/footer --runs <BL>/content --out <BL>/pull.tsv
    python -B tools/selfhost/guarded_pull.py pull --list <BL>/pull.tsv --out <BL>/pull --next-pass-utc 2026-12-27T19:00Z --apply

It reads R2 with the read-only client of levelkit (get and head). It writes below data/clean_full and
data/clean_grouped of ITS OWN checkout (refused when that folder is absent or is a link to another place), its lock
logs/guarded_pull.lock, mirror_sync's ledger in logs/, and --out. One pull or undo at a time. It never touches an
`ahead` file, a `revised` file outside the content set, or a sidecar. It proves no level: footer_runs and level_proof
do that afterwards.
rc 0 = each listed file is the listed object; 1 = one is not; 2 = refused.
"""
from __future__ import annotations

import argparse
import collections
import contextlib
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ahead_list as A  # noqa: E402
import evidence as E  # noqa: E402
import footer_runs as R  # noqa: E402
import levelkit as K  # noqa: E402

COLS = ("source", "root", "kind", "name", "r2_size", "r2_etag", "r2_time", "local_size", "local_mtime_ns", "local_rows",
        "r2_rows", "local_fp", "r2_fp", "lost_rows", "reason", "signed_by", "signed_utc")
KINDS = ("behind", "r2_only", "revised")
NOT_SCANNED = "no answer: the scan lists no file of the store (a scan with --only?)"
# cbs_nl, gus_dbw, istat and statcan: their own programs write at any time (Round 34, M3)
OWN_WRITERS = frozenset(E.CRAWLER)
RESERVE = 50 * 10**9                                                    # bytes that stay free on each drive
MAX_AGE_H = 168.0                                                       # the baseline lives 7 days; no list is older
LOST_SHARE = 0.05                                                       # of the local identities of a file with a key
NAME_RE = re.compile(r"^[^\\:*?\"<>|\x00-\x1f]+$")
TEMP_RE = re.compile(r"\.\d+\.[0-9a-f]{8}\.tmp$")
UNPROVEN = "replaced, not proven"
CODE = ("tools/mirror_sync.py", "tools/footer_diff.py", "tools/selfhost", "core", "updater/registry.yaml")
RECEIPT = ("source", "root", "name", "what", "old_size", "old_time", "old_sha256", "new_size", "new_md5", "new_sha256",
           "etag", "proof", "lost", "utc", "commit", "state")


def repo() -> str:
    from tools import mirror_sync                                        # noqa: PLC0415
    return mirror_sync.ROOT


def own_stores() -> None:
    """Refuse unless the two store roots are real folders of this checkout: a worktree has none, or a link."""
    for r in K.ROOTS:
        p = os.path.join(repo(), "data", r)
        want = os.path.join(os.path.realpath(repo()), "data", r)
        if not os.path.isdir(p) or os.path.normcase(os.path.realpath(p)) != os.path.normcase(want):
            raise K.Refused(f"data/{r} is not a real folder of this checkout: run the tool of the checkout that owns the stores")


def target(row: dict) -> str:
    return os.path.join(repo(), "data", row["root"], row["source"], *(row["name"] + ".parquet").split("/"))


def key_of(row: dict) -> str:
    return f"{row['root']}/{row['source']}/{row['name']}.parquet"


def store_of(row: dict) -> str:
    return f"{row['root']}/{row['source']}"


def hashes(path: str) -> tuple:
    """(md5, sha256) from one read."""
    a, b = hashlib.md5(), hashlib.sha256()
    with open(path, "rb") as f:
        for x in iter(lambda: f.read(8 * K.MIB), b""):
            a.update(x)
            b.update(x)
    return a.hexdigest(), b.hexdigest()


def version(path: str) -> list | None:
    """[size, mtime_ns] now, or None when there is no file."""
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return None
    return [st.st_size, st.st_mtime_ns]


def listed_version(row: dict) -> list | None:
    return [int(row["local_size"]), int(row["local_mtime_ns"])] if row["local_size"] else None


def content_set() -> set:
    return {d for d, r in K.registry_sources().items() if not r["local"]}


# ---- the list --------------------------------------------------------------------------------------------------

def build(a, gate=None, may_replace=A.mirror_may_replace) -> int:
    own_stores()
    data = os.path.join(repo(), "data")
    K.out_dir(os.path.dirname(a.out))
    hide, cset, sources = K.Withheld(gate), content_set(), {s["store"]: s for s in A.load_sources(a.sources)}
    scan = A.open_scan(a.scan)
    runs, rows, out, ahead = E.Runs(a.runs, repo(), list(sources.values())), [], [], 0

    def leave(st, kind, name, why):
        out.append({"source": st, "kind": kind, "name": name, "why": why})
    for st in sorted({*scan.stores, *sources, *(x.split("/")[1] for x in scan.not_listed)}):
        if hide.source(st):
            continue
        why = ("its own program writes this store at any time" if st in OWN_WRITERS else
               "no answer: the store is not in the source list" if st not in sources else scan.problem(st)
               or ("" if st in scan.stores else NOT_SCANNED))
        if why:
            leave(st, "*", "*", why)
            continue
        on_r2 = {root: scan.listing(root, st)["r2"] for root in scan.stores.get(st, [])}
        for f in E.files(scan, sources[st], runs):
            root, name, kind, ev = f["root"], f["name"], f["kind"], [*f["ev"], *[""] * 5]
            ahead += kind == "ahead"
            if kind == "open":
                leave(st, kind, f["label"], f"no answer: {f['why']}")
            if kind not in KINDS:
                continue
            r2, lo = on_r2[root][name], f["here"] or ["", ""]
            if not good_name(name) or not r2[1]:
                leave(st, kind, f["label"], "a strange name, or R2 gave no ETag")
            elif version(os.path.join(data, root, st, *(name + ".parquet").split("/"))) != f["here"]:
                leave(st, kind, f["label"], "the local file changed after the listing: scan --relist")
            elif kind == "revised" and not (st in cset and may_replace(st, root, name, ev[4], data)):
                leave(st, kind, f["label"], "outside the content set, or the local file is newer: a decision (B20)")
            else:
                rows.append({"source": st, "root": root, "kind": kind, "name": name, "r2_size": r2[0], "r2_etag": r2[1],
                             "r2_time": A._iso(r2[2]), "local_size": lo[0], "local_mtime_ns": lo[1], "local_rows": ev[0],
                             "r2_rows": ev[1], "local_fp": ev[2], "r2_fp": ev[3]})
    K.write_tsv(a.out, COLS, rows)
    K.write_tsv(a.out + ".left_out.tsv", ("source", "kind", "name", "why"), out)
    sha = K.sha256_file(a.out)
    started = dt.datetime.fromtimestamp(scan.start, dt.timezone.utc).isoformat()
    K.write_json(a.out + ".receipt.json", {"utc": K.utcnow(), "scan_utc": started, "list_sha256": sha, "rows": len(rows),
                                           "left_out": len(out), "ahead": ahead,
                                           "not_scanned": [x["source"] for x in out if x["why"] == NOT_SCANNED]})
    for k in KINDS:
        x = [r for r in rows if r["kind"] == k]
        print(f"{k:8s} {len(x):>7,} file(s), {sum(int(r['r2_size']) for r in x):>16,} bytes on R2, "
              f"{sum(int(r['local_size'] or 0) for r in x):>16,} bytes to keep")
    print(f"ahead    {ahead:>7,} file(s), not in the list: each needs a decision (B20)")
    only = only_stores(rows)
    K.write_tsv(a.out + ".r2_only.tsv", ("store", "files", "bytes", "in_content_set"),
                [{"store": s, "files": n, "bytes": sum(int(r["r2_size"]) for r in rows if r["kind"] == "r2_only"
                                                       and store_of(r) == s),
                  "in_content_set": s.split("/")[1] in cset} for s, n in sorted(only.items())])
    print(f"stores with files only on R2: {len(only)}, each needs a signed reason ({a.out}.r2_only.tsv)")
    print(f"left out: {len(out):,} (named in {a.out}.left_out.tsv)")
    print(f"stores that this tool may not handle: {'YES' if hide.hit else 'NO'}")
    print(f"sha256 of the list: {sha}")
    return 1 if out else 0


def only_stores(rows: list) -> dict:
    return dict(collections.Counter(store_of(r) for r in rows if r["kind"] == "r2_only"))


def good_name(name: str) -> bool:
    return bool(NAME_RE.match(name)) and not any(p in ("", ".", "..") for p in name.split("/"))


def signed(d: dict) -> bool:
    try:
        when = K.parse_utc(d["signed_utc"])
    except (KeyError, ValueError):
        return False
    return bool(str(d.get("signed_by") or "").strip()) and when <= dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5)


def load_list(path: str, gate=None) -> tuple[list, str]:
    """(rows, sha256 of the list). Refused as a whole when one row is not what `build` writes."""
    rows, sha, hide = K.read_tsv(path, COLS), K.sha256_file(path), K.Withheld(gate)
    if not rows:
        raise K.Refused("the list is empty")
    for i, r in enumerate(rows, 2):
        ok = (K.SOURCE_RE.match(r["source"]) and r["root"] in K.ROOTS and r["kind"] in KINDS and good_name(r["name"])
              and r["r2_size"].isdigit() and re.fullmatch(r"[0-9a-f]{32}(-\d+)?", r["r2_etag"])
              and (r["local_size"] == r["local_mtime_ns"] == "" if r["kind"] == "r2_only"
                   else r["local_size"].isdigit() and r["local_mtime_ns"].isdigit()))
        if not ok:
            raise K.Refused(f"row {i} of the list is not complete or not safe")
        K.parse_utc(r["r2_time"])
        if r["source"] in OWN_WRITERS:
            raise K.Refused(f"row {i}: the program of {r['source']} writes this store at any time - never pulled here")
        if hide.source(r["source"]):
            raise K.Refused("stores that this tool may not handle: YES")
    if len({key_of(r).lower() for r in rows}) != len(rows):
        raise K.Refused("the list holds one file two times")
    return rows, sha


def check_signature(path: str, sha: str, rows: list) -> None:
    p = path + ".signed.json"
    if not os.path.exists(p):
        raise K.Refused("the list is not signed: no .signed.json beside it")
    s = K.read_json(p)
    if s.get("list_sha256") != sha:
        raise K.Refused("the signature is for another version of the list")
    if not signed(s):
        raise K.Refused("the signature has no name or no good time")
    for store, n in sorted(only_stores(rows).items()):
        g = (s.get("r2_only") or {}).get(store) or {}
        if g.get("files") != n or not str(g.get("reason") or "").strip():
            raise K.Refused(f"{store}: {n:,} file(s) only on R2 have no signed reason for exactly this number")


# ---- the receipts ----------------------------------------------------------------------------------------------

class Ledger:
    """receipts.jsonl: every line is on the disk before the step after it."""

    def __init__(self, out: str):
        self.path, self.lock, self.lines = os.path.join(out, "receipts.jsonl"), threading.Lock(), []
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as f:
                text = f.read()
            for ln in text.splitlines():
                try:
                    self.lines.append(json.loads(ln))
                except ValueError:                                        # the cut last line of a killed run
                    continue
            self.cut = bool(text) and not text.endswith("\n")             # the next line must not join a cut one
        else:
            self.cut = False

    def add(self, **kw) -> dict:
        kw = {"utc": K.utcnow(), **kw}
        with self.lock:
            if self.cut:
                with open(self.path, "a", encoding="utf-8", newline="\n") as f:
                    f.write("\n")
                self.cut = False
            K.append_line(self.path, kw)
            self.lines.append(kw)
        return kw

    def last(self) -> dict:
        """{key: the last outcome with the fields of its intent}. A try that wrote nothing changes nothing."""
        intents, out = {}, {}
        for x in self.lines:
            if x["event"] == "intent":
                intents[x["id"]] = x
            elif x["event"] == "outcome" and x["state"] != "not done":
                out[x["key"]] = {**intents.get(x["id"], {}), **x}
        return out

    def open_intents(self) -> list:
        ended = {x["id"] for x in self.lines if x["event"] == "outcome"}
        return [x for x in self.lines if x["event"] == "intent" and x["id"] not in ended]

    def temps(self) -> list:
        return [x["tmp"] for x in self.lines if x["event"] == "temp"]


def settle(led: Ledger) -> int:
    """After a stop: clear the temporary files that this tool recorded, and end each open intent by the bytes. In an
    intent, new_* is always the pulled file and old_* the file before it, for an undo too."""
    data, n = os.path.abspath(os.path.join(repo(), "data")), 0
    for t in led.temps():
        for p in (t, t + ".part"):
            if TEMP_RE.search(t) and os.path.abspath(p).startswith(data + os.sep) and os.path.exists(p):
                os.remove(p)
                n += 1
    for i in led.open_intents():
        v = version(i["dest"])
        sha = hashes(i["dest"])[1] if v else None
        what = ("done" if sha == i["new_sha256"] else
                ("undone" if i["act"] == "undo" else "not done") if sha == i["old_sha256"] else "unknown")
        led.add(event="outcome", id=i["id"], key=i["key"], state=what, settled=True, now=v)
    return n


def is_done(row: dict, o: dict | None) -> bool:
    """Did this tool put exactly the listed object there, and is that file still there?"""
    return bool(o and o["state"] == "done" and o["etag"] == row["r2_etag"] and o["now"] and version(target(row)) == o["now"])


def write_receipt(out: str, led: Ledger) -> None:
    K.write_tsv(os.path.join(out, "receipt.tsv"), RECEIPT,
                [{**o, "old_time": A._iso(o["old_version"][1] / 1e9) if o.get("old_version") else ""}
                 for o in led.last().values()])


# ---- the gate --------------------------------------------------------------------------------------------------

def watched_replace(tmp: str, dest: str, look) -> str | None:
    """os.replace, tried again while a reader holds the file (the waits of core.atomic). look() runs directly before
    EACH try, so nothing that was written during a wait is lost. Returns None = replaced, or why not."""
    from core.atomic import BACKOFF_S                                    # noqa: PLC0415
    for wait in (*BACKOFF_S, None):
        why = look()
        if why:
            return why
        try:
            os.replace(tmp, dest)
            return None
        except PermissionError:
            if wait is None:
                return "another program holds the local file open"
            time.sleep(wait)
    raise AssertionError("not reached")


def read_back(dest: str, sha: str) -> list | None:
    """The version of dest when its bytes have this sha256 and it did not move while it was read, else None."""
    try:
        v = version(dest)
        return v if v and hashes(dest)[1] == sha and version(dest) == v else None
    except OSError:
        return None


def closed(next_pass, quiet) -> str | None:
    """Why no file may be touched now, or None. The T0 flag too: a run is long, and the flag can come in the middle."""
    from core import cutover                                             # noqa: PLC0415
    return "the T0 flag is set" if cutover.is_cut_over() else R.window(repo(), next_pass, quiet)


class Run:
    """What all sources of one pull share. `stop` holds the first reason why no more file may start."""

    def __init__(self, rows, sha, out, next_pass, commit, quiet=R.QUIET, free=None):
        self.rows, self.sha, self.out, self.s3 = {key_of(r): r for r in rows}, sha, out, None
        self.next_pass, self.commit, self.quiet = next_pass, commit, quiet
        self.free = free or (lambda p: shutil.disk_usage(p).free)
        self.led, self.stop, self.held, self.cset = Ledger(out), None, {}, content_set()

    def window(self) -> str | None:
        if self.stop is None:
            self.stop = closed(self.next_pass, self.quiet)
        return self.stop


class Gate:
    WORKERS = 8

    def __init__(self, run: Run, source: str, root: str):
        self.run, self.source, self.root, self.pending = run, source, root, {}

    def _key(self, n) -> str:
        return f"{self.root}/{self.source}/{n}.parquet"

    def _hold(self, n, why):
        self.run.held[self._key(n)] = why
        with contextlib.suppress(OSError):                               # the reason is in memory and in not_pulled.tsv
            self.run.led.add(event="held", key=self._key(n), why=why)
        return why

    def _asked(self, n, fn, *a) -> str | None:
        """fn's answer. A guard that cannot run holds the file: only the type of the error is shown, because the text
        of a client error can hold the endpoint."""
        try:
            why = fn(n, *a)
        except Exception as e:                                            # noqa: BLE001
            from tools.mirror_sync import IdentityCheckFailed           # noqa: PLC0415
            why = f"a check of the guard could not run ({type(e).__name__})"
            if isinstance(e, IdentityCheckFailed):
                why += f": {e}"
        return self._hold(n, why) if why else None

    def start(self, n, tmp) -> str | None:
        return self._asked(n, self._start, tmp)

    def _start(self, n, tmp):
        row = self.run.rows.get(self._key(n))
        if row is None:
            return "the file is not in the signed list"
        why = self.run.window()
        if why:
            return why
        if version(target(row)) != listed_version(row):
            return "the local file is not the listed version"
        if self.run.free(repo()) - int(row["r2_size"]) < RESERVE:
            return "not enough free space on the drive of the store"
        self.run.led.add(event="temp", key=self._key(n), tmp=os.path.abspath(tmp))
        return None

    def allow(self, n, dest, tmp, lost, mode) -> str | None:
        return self._asked(n, self._allow, dest, tmp, lost, mode)

    def _allow(self, n, dest, tmp, lost, mode):
        row = self.run.rows[self._key(n)]
        if os.path.getsize(tmp) != int(row["r2_size"]):
            return "the download has not the listed size"
        same = K.file_matches_etag(tmp, row["r2_etag"])
        if same is False:
            return "the md5 of the download is not the listed ETag"
        proof = "md5" if same else "If-Match, size and sha256 (no part size gives this multipart ETag)"
        old = version(dest)                                              # moved() compares it with the list again
        why, lost = self.losses(row, dest, tmp, lost, mode)
        if why and not (row["lost_rows"] == str(lost) and row["reason"] and signed(row)):
            return f"{why}: the row must be signed with lost_rows = {lost}"
        old_sha = backup = None
        if old is not None:
            if self.run.free(self.run.out) - old[0] < RESERVE:
                return "not enough free space for the copy of the old file"
            old_sha = hashes(dest)[1]
            backup = os.path.join(self.run.out, "old", self.root, self.source, *f"{n}.{old_sha[:8]}.parquet".split("/"))
            copy_proved(dest, backup, old_sha)
        new_md5, new_sha = hashes(tmp)
        self.pending[n] = dict(
            event="intent", act="pull", id=uuid.uuid4().hex, key=self._key(n), dest=os.path.abspath(dest),
            source=self.source, root=self.root, name=n, what="new" if old is None else "replaced", old_version=old,
            old_size=old[0] if old else None, old_sha256=old_sha, old_copy=backup, new_size=int(row["r2_size"]),
            new_md5=new_md5, new_sha256=new_sha, etag=row["r2_etag"], proof=proof, lost=lost, list_sha256=self.run.sha,
            commit=self.run.commit)
        return None

    def losses(self, row, dest, tmp, lost, mode) -> tuple:
        """(why this file needs a signed row, or None; the number that the row must name)."""
        if self.source not in self.run.cset:
            if version(dest) is None:
                return "only on R2, and nobody can prove that R2 is the authority", 0
            from tools import mirror_sync                                # noqa: PLC0415
            lost, _mode = mirror_sync.lost_rows(dest, tmp)
            return (f"{lost:,} local row(s) are not on R2 with the same values" if lost else None), lost
        if lost and not mode.startswith("WHOLE ROW"):
            import pyarrow.parquet as pq                                 # noqa: PLC0415
            have = pq.read_metadata(dest).num_rows
            if lost > LOST_SHARE * have:
                return f"{lost:,} of {have:,} local identities are not on R2 (limit {LOST_SHARE:.0%})", lost
        return None, lost

    def replace(self, n, dest, tmp) -> str | None:
        """None = R2's copy is on disk, proven or not. After the replace nothing may say "local kept"."""
        i = self.pending.pop(n)
        why = self._asked(n, lambda _n: self.run.led.add(**i) and watched_replace(tmp, dest, lambda: self.moved(n, dest)))
        if why:
            with contextlib.suppress(OSError):                           # without this line settle() asks the bytes
                self.run.led.add(event="outcome", id=i["id"], key=i["key"], state="not done", now=version(dest))
            return why
        try:
            v = read_back(dest, i["new_sha256"])
            if v is None:
                self.stop_unproven(i["key"], "it did not read back as it was written")
            self.run.led.add(event="outcome", id=i["id"], key=i["key"], state="done" if v else UNPROVEN, now=v or version(dest))
        except Exception as e:                                            # noqa: BLE001 - the intent stays open for settle()
            self.stop_unproven(i["key"], f"the outcome could not be written ({type(e).__name__})")
        return None

    def stop_unproven(self, key, why) -> None:
        self.run.held[key] = f"{UNPROVEN}: {why}"
        self.run.stop = self.run.stop or f"{key}: {why}"

    def moved(self, n, dest) -> str | None:
        """The last look: R2 first, then the window, and the local file last, because nothing may come after it."""
        row = self.run.rows[self._key(n)]
        h = self.run.s3.head_object(Bucket=K.BUCKET, Key=self._key(n))
        if (h["ContentLength"] != int(row["r2_size"]) or K.norm_etag(h["ETag"]) != row["r2_etag"]
                or int(h["LastModified"].timestamp()) != int(K.parse_utc(row["r2_time"]).timestamp())):
            return "the object on R2 changed after the list"
        why = self.run.window()
        if why:
            return why
        return None if version(dest) == listed_version(row) else "the local file changed after the list"


def copy_proved(src: str, dst: str, sha: str) -> None:
    """A copy with this sha256 at dst, or an exception. An equal copy of an earlier run is kept."""
    if os.path.exists(dst) and hashes(dst)[1] == sha:
        return
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = dst + ".part"
    try:
        with open(src, "rb") as f, open(tmp, "wb") as g:
            shutil.copyfileobj(f, g, 8 * K.MIB)
            g.flush()
            os.fsync(g.fileno())
        if hashes(tmp)[1] != sha:
            raise RuntimeError("the copy is not equal")
        os.replace(tmp, dst)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


class PullS3:
    """What mirror_sync.sync_source asks of its client: one download and one head, of a listed key only."""

    def __init__(self, ro, rows):
        self.ro, self.etag = ro, {key_of(r): r["r2_etag"] for r in rows}

    def head_object(self, Bucket, Key):                                  # noqa: N803
        return self.ro.head_object(Bucket=Bucket, Key=Key)

    def download_file(self, Bucket, Key, dest):                          # noqa: N803
        want = self.etag[Key]
        try:
            r = self.ro.get_object(Bucket=Bucket, Key=Key, IfMatch=f'"{want}"')
        except Exception as e:                                            # noqa: BLE001 - its text can hold the endpoint
            raise RuntimeError(f"GET refused: {K.error_code(e)} (412 = another object than the listed one)") from None
        if K.norm_etag(r["ETag"]) != want:
            raise RuntimeError("R2 gave another object than the listed one")
        try:
            with open(dest, "wb") as f:
                for b in iter(lambda: r["Body"].read(8 * K.MIB), b""):
                    f.write(b)
                f.flush()
                os.fsync(f.fileno())
        except Exception as e:                                            # noqa: BLE001
            raise RuntimeError(f"the download broke ({type(e).__name__})") from None


# ---- the commands ----------------------------------------------------------------------------------------------

def commit_of(root: str) -> str:
    """The commit of the code that runs. Changed code has no commit, so it is refused."""
    def git(*a):
        return subprocess.run(["git", "-C", root, *a], capture_output=True, text=True, timeout=120)
    head = git("rev-parse", "HEAD")
    if head.returncode or git("diff", "--quiet", "HEAD", "--", *CODE).returncode:
        raise K.Refused(f"the code of this checkout is not a commit (git diff HEAD -- {' '.join(CODE)})")
    return head.stdout.strip()


@contextlib.contextmanager
def one_run():
    """One pull or undo at a time in this checkout: an operating system lock, so a killed run leaves none."""
    path = os.path.join(repo(), "logs", "guarded_pull.lock")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a+b") as fh:
        try:
            if os.name == "nt":
                import msvcrt                                            # noqa: PLC0415
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl                                             # noqa: PLC0415
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise K.Refused("another pull or undo works in this checkout (logs/guarded_pull.lock)") from None
        yield                                                            # the close of the file gives the lock back


def pull(a, client=None, gate=None, commit=None, quiet=R.QUIET, free=None) -> int:
    from tools import mirror_sync                                        # noqa: PLC0415
    own_stores()
    out = K.out_dir(a.out)
    rows, sha = load_list(a.list, gate)
    if a.apply:
        check_signature(a.list, sha, rows)
    rec = K.read_json(a.list + ".receipt.json")
    began, blind = rec["scan_utc"], set(rec["not_scanned"]) & {*a.only, *(r["source"] for r in rows)}
    if blind:
        raise K.Refused(f"the scan of the list did not look at {', '.join(sorted(blind))}: scan and build again")
    limit = min(a.max_age_h, MAX_AGE_H)
    age = (dt.datetime.now(dt.timezone.utc) - K.parse_utc(began)).total_seconds() / 3600
    if not 0 <= age <= limit:
        raise K.Refused(f"the scan of the list is {age:.1f} h old (limit {limit:g} h)")
    unknown = set(a.only) - {r["source"] for r in rows}
    if unknown:
        raise K.Refused(f"--only names a source that is not in the list: {', '.join(sorted(unknown))}")
    todo = [r for r in rows if not a.only or r["source"] in a.only]
    run = Run(rows, sha, out, K.parse_utc(a.next_pass_utc), commit or commit_of(repo()), quiet, free)
    if not a.apply:
        return _pull(a, run, todo, mirror_sync, None)
    with one_run():
        run.led = Ledger(out)
        run.s3 = client or K.open_client(("GetObject", "HeadObject"), pool=Gate.WORKERS)
        why = run.window()
        if why:
            raise K.Refused(why)
        print(f"temporary files of a stopped run removed: {settle(run.led)}")
        try:
            return _pull(a, run, todo, mirror_sync, PullS3(run.s3, rows))
        finally:
            write_receipt(out, run.led)


def _pull(a, run, rows, mirror_sync, s3) -> int:
    last, todo = run.led.last(), []
    for r in rows:
        o = last.get(key_of(r))
        if o and o["state"] == "undone" and o["list_sha256"] == run.sha:
            run.held[key_of(r)] = "it was undone: a new list is needed"
        elif not is_done(r, o):
            todo.append(r)
    grow = sum(max(0, int(r["r2_size"]) - int(r["local_size"] or 0)) for r in todo)
    temp = sum(sorted((int(r["r2_size"]) for r in todo), reverse=True)[:Gate.WORKERS])
    keep = sum(int(r["local_size"] or 0) for r in todo)
    print(f"{len(rows):,} file(s) in the list, {len(rows) - len(todo) - len(run.held):,} done before, {len(todo):,} to do: "
          f"{sum(int(r['r2_size']) for r in todo):,} bytes from R2, {keep:,} bytes of old files to keep")
    for what, path, need in (("store", repo(), grow + temp), ("copies", run.out, keep)):
        have = run.free(path)
        print(f"free space, {what}: {have:,} bytes; needed {need:,} + reserve {RESERVE:,}")
        if have < need + RESERVE:
            raise K.Refused(f"not enough free space for the {what}")
    if not a.apply:
        print("NOTHING WAS DONE (no --apply)")
        return 0
    groups = collections.defaultdict(list)
    for r in todo:
        groups[(r["root"], r["source"])].append(r)
    for (root, src), rs in sorted(groups.items()):
        if run.window():
            break
        rec = {"source": src, "root": root, "ahead": [], "r2_only": [r["name"] for r in rs if r["kind"] == "r2_only"],
               "behind": [[r["name"], r["local_rows"], r["r2_rows"]] for r in rs if r["kind"] == "behind"],
               "revised": [[r["name"], r["local_rows"], r["r2_rows"], r["local_fp"], r["r2_fp"], r["r2_time"]]
                           for r in rs if r["kind"] == "revised"]}
        mirror_sync.sync_source(s3, rec, True, include_revised=bool(rec["revised"]), gate=Gate(run, src, root))
        last = run.led.last()
        print(f"  {root}/{src}: {sum(is_done(r, last.get(key_of(r))) for r in rs):,} of {len(rs):,} pulled", flush=True)
    if run.stop:
        print(f"STOPPED: {run.stop}. The same command continues.")
    last = run.led.last()
    bad = [{"key": key_of(r), "why": run.held.get(key_of(r)) or
            (f"not started: {run.stop}" if run.stop else "mirror_sync kept the local file: see its ledger in logs/")}
           for r in rows if not is_done(r, last.get(key_of(r)))]
    for b in bad[:20]:
        print(f"  NOT PULLED  {b['key']}: {b['why']}")
    K.write_tsv(os.path.join(run.out, "not_pulled.tsv"), ("key", "why"), bad)
    print(f"{len(rows) - len(bad):,} of {len(rows):,} are the listed object; {len(bad):,} are not (not_pulled.tsv)")
    return 1 if bad else 0


def status(a, gate=None) -> int:
    rows, _sha = load_list(a.list, gate)
    last, bad = (Ledger(a.out).last() if a.out else {}), []
    for r in rows:
        p, o = target(r), last.get(key_of(r))
        v = version(p)
        ok = bool(v) and v[0] == int(r["r2_size"]) and K.file_matches_etag(p, r["r2_etag"])
        if ok is None and o and o["state"] == "done" and o["etag"] == r["r2_etag"]:
            ok = hashes(p)[1] == o["new_sha256"]
        if ok is not True:
            bad.append((r, "cannot be told from the bytes (give --out)" if ok is None else "not the listed object"))
    for r, why in bad[:20]:
        print(f"  {why}: {key_of(r)}")
    print(f"{len(rows) - len(bad):,} of {len(rows):,} files on disk are the listed object")
    return 1 if bad else 0


def undo(a, commit=None, quiet=R.QUIET) -> int:
    own_stores()
    out, next_pass = K.out_dir(a.out), K.parse_utc(a.next_pass_utc)
    commit = commit or commit_of(repo())
    with one_run():
        led = Ledger(out)
        if a.apply:
            settle(led)
        jobs = [o for o in led.last().values() if o["state"] != "undone" and (not a.only or o["source"] in a.only)]
        left = 0
        for o in sorted(jobs, key=lambda o: o["utc"], reverse=True):
            why = closed(next_pass, quiet)
            if why:
                raise K.Refused(f"{why}. The same command continues")
            why = _undo_stop(o)
            if not why:
                print(f"  {'undo' if a.apply else 'would undo'}  {o['key']} ({o['what']})")
                why = _undo_one(o, led, out, commit, lambda: closed(next_pass, quiet)) if a.apply else None
            if why:
                left += 1
                print(f"  LEFT  {o['key']}: {why}")
        if a.apply:
            write_receipt(out, led)
    print(f"{len(jobs) - left:,} file(s) {'undone' if a.apply else 'can be undone'}, {left:,} left")
    return 1 if left else 0


def _undo_stop(o: dict) -> str | None:
    """Why this file must stay as it is, or None. A file that never read back is ours by its size and time only."""
    dest, old = o["dest"], o["old_copy"]
    if o["state"] not in ("done", UNPROVEN) or version(dest) != o["now"] or not o["now"]:
        return "another write came after the pull"
    if o["state"] == "done" and hashes(dest)[1] != o["new_sha256"]:
        return "the bytes are not the ones that were pulled"
    if old and (not os.path.exists(old) or hashes(old)[1] != o["old_sha256"]):
        return "the copy of the old file is absent or changed"
    return None


def _undo_one(o: dict, led: Ledger, out: str, commit: str, window) -> str | None:
    dest, old = o["dest"], o["old_copy"]
    i = {k: o[k] for k in ("key", "dest", "source", "root", "name", "what", "old_version", "old_size", "old_sha256", "old_copy",
                           "new_size", "new_md5", "new_sha256", "etag", "proof", "lost", "list_sha256")}
    i.update(event="intent", act="undo", id=uuid.uuid4().hex, commit=commit)

    def look():
        return window() or (None if version(dest) == o["now"] else "another write came after the pull")

    if old:
        tmp = f"{dest}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
        led.add(event="temp", key=o["key"], tmp=os.path.abspath(tmp))
        try:
            copy_proved(old, tmp, o["old_sha256"])
            os.utime(tmp, ns=(o["old_version"][1], o["old_version"][1]))
            led.add(**i)
            why = watched_replace(tmp, dest, look)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    else:
        copy_proved(dest, os.path.join(out, "undone", *o["key"].split("/")), hashes(dest)[1])
        led.add(**i)
        why = look()
        if not why:
            try:
                os.remove(dest)
            except PermissionError:
                why = "another program holds the local file open"
    if why:                                                              # the pull stays the last act on this file
        led.add(event="outcome", id=i["id"], key=o["key"], state="not done", now=version(dest))
        return why
    good = version(dest) == o["old_version"] and (not old or hashes(dest)[1] == o["old_sha256"])
    led.add(event="outcome", id=i["id"], key=o["key"], state="undone" if good else "unknown", now=version(dest))
    return None if good else "the old file did not read back"


def main(argv=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("guarded_pull - it copies R2 objects into the local store, which is the live one after T0")
    ap = argparse.ArgumentParser(description="SB2: pull named files from R2 under the conditions P1 to P4")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("build")
    for x in ("--scan", "--sources", "--out"):
        p.add_argument(x, required=True)
    p.add_argument("--runs", action="append", required=True, help="a folder of footer_runs.py, the newest first; repeat it")
    p = sub.add_parser("pull")
    p.add_argument("--list", required=True)
    p.add_argument("--max-age-h", type=float, default=6.0,
                   help=f"limit for the scan of the list; {MAX_AGE_H:g} h, the life of the baseline, is the most")
    u = sub.add_parser("undo")
    for q in (p, u):
        q.add_argument("--out", required=True)
        q.add_argument("--next-pass-utc", required=True)
        q.add_argument("--only", action="append", default=[], metavar="SOURCE")
        q.add_argument("--apply", action="store_true")
    p = sub.add_parser("status")
    p.add_argument("--list", required=True)
    p.add_argument("--out")
    a = ap.parse_args(argv)
    try:
        print(f"priority: {K.below_normal()}")
        return {"build": build, "pull": pull, "status": status, "undo": undo}[a.cmd](a)
    except K.Refused as e:
        print(f"REFUSED: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
