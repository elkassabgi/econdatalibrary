"""List, and at S13 set aside, the old configurations of the public edge worker (T0 plan item B26).

WHY. After T0 the public worker `econdl-api` forwards to the workstation (FORWARD = "on" in main's
api/worker/wrangler.toml). A checkout from before that still says `econdl-api` with no FORWARD, and a plain
deploy from there would put back a worker that serves the frozen R2 and D1 copy. This tool finds those files, so that
S13 can rename them BEFORE FORWARD is committed (review R1165).

  python -I -B tools/selfhost/stale_worker_configs.py --places PLACES.txt --out LIST.tsv    look only
  python -I -B tools/selfhost/stale_worker_configs.py --apply LIST.tsv                      rename the reviewed rows
  python -I -B tools/selfhost/stale_worker_configs.py --undo LIST.tsv                       put the names back

PLACES.txt is a local file, never committed (this repository is public): one parent folder per line, `leave <folder>`
for a checkout that must keep its file, `#` for a comment. With no parent folder at all the tool refuses: the worktrees
alone are not the search. It refuses also when a folder that is given does not exist, and names it.

WHERE IT LOOKS. Every git worktree of the econ repository (`git worktree list`), each folder one level below the
parents, with the usual names of a clone inside it (INSIDE), and every worktree of each clone found there. It lists one
level only and never walks a tree, so a clone deeper than that, or under another name, is NOT found: give it with
--also. The report prints that limit.

CLASSES. RENAME: a deploy from here can put back econdl-api without FORWARD. ACTIVE: the same, but git was used there in
the last --quiet-hours, or that cannot be told: somebody works there, and one `git add -A` would commit the rename.
LEFT: the same, but the places file says to leave it (the frozen code of the origin: its update recipe stops on a
changed tree; move that clone to the FORWARD commit instead). LIVE: the production checkout, by its real path (it gets
FORWARD by the S13 pull). CURRENT: every target named econdl-api has FORWARD = "on" itself - an environment does not get
the vars of the top level. OTHER: another worker's name. LOOK: a file that cannot be read or parsed, a config in a
folder above api/worker (wrangler searches upwards when the near one is gone), or a .wrangler/deploy/config.json (a
plain deploy obeys it, AR-151). ACTIVE, LEFT and LOOK make the exit code 1: they are not a pass.

--apply renames only a row whose file still has the sha256 of the reviewed list, never in the live checkout, never where
git was used in the last --quiet-hours, and never over an existing file. It deletes nothing. A later `git checkout` or
`git restore` in that folder brings the file back, so run the list again after the rename and once more before FORWARD
is committed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import tomllib

WORKER = "econdl-api"
LIVE = r"E:\research\econfindatalibrary"
SUFFIX = ".stale-before-T0"
INSIDE = ("", "repo", "econ", "econdatalibrary", "econfindatalibrary", "clone", "code", "src", "main", "base", "head",
          "wt", "tree", "checkout")
NAMES = ("wrangler.toml", "wrangler.json", "wrangler.jsonc", "wrangler.soak.toml")
REDIRECT = os.path.join(".wrangler", "deploy", "config.json")
HEAD = ("class", "path", "worker", "forward", "sha256")
CLASSES = ("RENAME", "ACTIVE", "LEFT", "LIVE", "CURRENT", "OTHER", "LOOK")


def key(p: str) -> str:
    """The real path: a junction, a symlink or a subst drive to a folder has the key of that folder."""
    return os.path.normcase(os.path.realpath(p))


def under(p: str, folder: str) -> bool:
    return (key(p) + os.sep).startswith(key(folder).rstrip(os.sep) + os.sep)


def read_places(path: str) -> tuple:
    """(parent folders, folders to leave) of the local places file."""
    parents, leave = [], []
    with open(path, encoding="utf-8-sig") as f:
        for ln in (x.strip() for x in f):
            if ln and not ln.startswith("#"):
                left = ln.startswith("leave ")
                where = ln[len("leave "):].strip() if left else ln
                if not os.path.isabs(where):
                    raise ValueError(f"not a full path: {ln!r}")
                (leave if left else parents).append(where)
    return parents, leave


def in_use(checkout: str, quiet_h: float) -> bool:
    """True when git was used in `checkout` in the last quiet_h hours, or when that cannot be told. A folder with no
    .git at all is False: nothing there can commit the rename."""
    dot, times = os.path.join(checkout, ".git"), []
    try:
        if not os.path.lexists(dot):
            return False
        gitdir = dot
        if os.path.isfile(dot):                              # a worktree: "gitdir: <folder>"
            with open(dot, encoding="utf-8") as f:
                first = f.readline().strip()
            if not first.startswith("gitdir:"):
                return True
            gitdir = os.path.join(checkout, first[len("gitdir:"):].strip())
        for n in ("HEAD", "index", "index.lock", os.path.join("logs", "HEAD")):
            try:
                times.append(os.stat(os.path.join(gitdir, n)).st_mtime)
            except FileNotFoundError:
                if n == "HEAD":
                    return True                              # not a git folder that can be judged
    except (OSError, ValueError):
        return True
    return max(times) > time.time() - quiet_h * 3600


def worktrees(repo: str) -> list:
    r = subprocess.run(["git", "--no-optional-locks", "-C", repo, "worktree", "list", "--porcelain"],
                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    out = [ln[len("worktree "):] for ln in r.stdout.splitlines() if ln.startswith("worktree ")]
    if r.returncode != 0 or not out:
        raise RuntimeError(f"git worktree list failed for {repo} (exit {r.returncode})")
    return out


def checkouts(trees: list, parents: list, also: list) -> tuple:
    """(existing checkout folders that hold api/worker, parents that could not be listed)."""
    cand, bad = list(trees) + list(also), []
    for p in parents:
        try:
            with os.scandir(p) as it:
                kids = [e.path for e in it if e.is_dir()]
        except OSError:                                      # main() refused an absent one; it can go while this runs
            bad.append(p)
            continue
        cand += [os.path.join(k, i) if i else k for k in kids for i in INSIDE]
    seen, out = set(), []
    for c in cand:
        if os.path.isdir(os.path.join(c, "api", "worker")) and key(c) not in seen:
            seen.add(key(c))
            out.append(os.path.abspath(c))
    return sorted(out, key=key), bad


def parse(path: str) -> tuple:
    """(worker name, FORWARD, sha256). Raises when the file cannot be read or has no name."""
    with open(path, "rb") as f:
        raw = f.read()
    text = raw.decode("utf-8-sig")
    if path.endswith(".toml"):
        d = tomllib.loads(text)
    else:
        try:
            d = json.loads(text)
        except ValueError:                                   # jsonc: whole-line comments and trailing commas
            t = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("//"))
            d = json.loads(re.sub(r",(\s*[}\]])", r"\1", t))
    name = d.get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("no worker name")
    # every environment counts: a deploy with --env x goes to the environment's own name or to <name>-x, and an
    # environment does not get the vars of the top level. FORWARD is "on" only when each econdl-api target has it.
    targets = [(name, d.get("vars"))]
    for k, e in (d.get("env") or {}).items():
        targets.append((e.get("name") or f"{name}-{k}", e.get("vars")))
    ours = [str((v or {}).get("FORWARD", "")) for n, v in targets if n == WORKER]
    fwd = next((f for f in ours if f != "on"), "on") if ours else str((d.get("vars") or {}).get("FORWARD", ""))
    return WORKER if ours else name, fwd, hashlib.sha256(raw).hexdigest()


def classify(checkout: str, live: str, leave: list, quiet_h: float) -> list:
    rows, near = [], os.path.join(checkout, "api", "worker")
    for n in NAMES:
        p = os.path.join(near, n)
        if not os.path.lexists(p):
            continue
        try:
            worker, fwd, sha = parse(p)
        except (OSError, ValueError, AttributeError, TypeError) as e:
            rows.append(("LOOK", p, f"unreadable: {type(e).__name__}", "", ""))
            continue
        if worker != WORKER:
            cls = "OTHER"
        elif under(p, live):
            cls = "LIVE"
        elif fwd == "on":
            cls = "CURRENT"
        elif any(under(p, x) for x in leave):
            cls = "LEFT"
        elif in_use(checkout, quiet_h):
            cls = "ACTIVE"
        else:
            cls = "RENAME"
        rows.append((cls, p, worker, fwd, sha))
    if os.path.lexists(os.path.join(near, REDIRECT)):
        rows.append(("LOOK", os.path.join(near, REDIRECT), "a deploy redirect", "", ""))
    up = os.path.dirname(near)
    while True:                                              # api, the checkout, and every folder above it
        for n in (*NAMES[:3], REDIRECT):
            if os.path.lexists(os.path.join(up, n)):
                rows.append(("LOOK", os.path.join(up, n), "a config above api/worker", "", ""))
        parent = os.path.dirname(up)
        if parent == up:
            return rows
        up = parent


def inventory(trees: list, parents: list, also: list, live: str, leave: list, quiet_h: float) -> tuple:
    found, bad = checkouts(trees, parents, also)
    # A clone can have worktrees of its own, in a folder that no parent names.
    more, listed = [], {key(t) for t in trees}
    for c in found:
        if key(c) not in listed and os.path.isdir(os.path.join(c, ".git")):
            try:
                more += worktrees(c)
            except (OSError, RuntimeError, subprocess.SubprocessError):
                bad.append(os.path.join(c, ".git"))
    found = checkouts(found + more, [], [])[0]
    rows, seen = [], set()
    for c in found:
        for r in classify(c, live, leave, quiet_h):
            if key(r[1]) not in seen:
                seen.add(key(r[1]))
                rows.append(r)
    rows += [("LOOK", p, "this folder or repository could not be listed", "", "") for p in bad]
    return found, rows


def read_list(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    if not lines or tuple(lines[0].split("\t")) != HEAD:
        raise ValueError("not a list of this tool")
    rows = [tuple(ln.split("\t")) for ln in lines[1:] if ln.strip()]
    if any(len(r) != len(HEAD) for r in rows):
        raise ValueError("a row does not have five fields")
    return [r for r in rows if r[0] == "RENAME"]


def sha_of(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def move(rows: list, live: str, quiet_h: float, undo: bool = False) -> int:
    """Rename each reviewed row. Prints one line per row; returns the number that did not end as asked."""
    bad = 0
    for _cls, path, worker, _fwd, sha in rows:
        src, dst = (path + SUFFIX, path) if undo else (path, path + SUFFIX)
        near = os.path.dirname(path)
        where = os.path.basename(path) in NAMES and key(near).endswith(os.path.join("api", "worker"))
        try:
            if under(path, live) or not where or worker != WORKER:
                why = "refused: the live checkout, or not an econdl-api config in api/worker"
            elif not os.path.exists(src) and os.path.exists(dst) and sha_of(dst) == sha:
                print(f"already done  {path}")
                continue
            elif not os.path.exists(src):
                why = "refused: the file is gone"
            elif os.path.lexists(dst):
                why = "refused: the target name exists"
            elif sha_of(src) != sha:
                why = "refused: the file changed after the review"
            elif not undo and in_use(os.path.dirname(os.path.dirname(near)), quiet_h):
                why = f"refused: git was used in this checkout in the last {quiet_h:g} h, or that cannot be told"
            else:
                os.rename(src, dst)
                print(f"renamed       {src} -> {os.path.basename(dst)}")
                continue
        except OSError as e:
            why = f"failed: {type(e).__name__}"
        bad += 1
        print(f"NOT DONE      {path}  {why}")
    return bad


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--repo", default=LIVE, help="the repository whose worktrees are listed")
    ap.add_argument("--live", default=LIVE, help="the production checkout (never renamed)")
    ap.add_argument("--places", help="the local places file: parent folders, and `leave <folder>` lines")
    ap.add_argument("--parents", nargs="*", default=[], help="more parent folders")
    ap.add_argument("--also", nargs="*", default=[], help="more checkout folders")
    ap.add_argument("--quiet-hours", type=float, default=48.0,
                    help="a checkout where git was used more recently than this is ACTIVE and is not renamed")
    ap.add_argument("--out", help="write the list to this file (tab separated)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--apply", metavar="LIST")
    g.add_argument("--undo", metavar="LIST")
    a = ap.parse_args(argv)
    if not a.quiet_hours > 0:
        ap.error("--quiet-hours must be more than 0")

    if a.apply or a.undo:
        try:
            rows = read_list(a.apply or a.undo)
        except (OSError, ValueError) as e:
            print(f"refused: the list cannot be used ({e})", file=sys.stderr)
            return 2
        if not rows:
            print("refused: the list has no RENAME row", file=sys.stderr)
            return 2
        bad = move(rows, a.live, a.quiet_hours, undo=bool(a.undo))
        print(f"{len(rows) - bad} of {len(rows)} rows done")
        return 1 if bad else 0

    try:
        parents, leave = read_places(a.places) if a.places else ([], [])
        parents += a.parents
        if not parents:
            raise ValueError("no parent folder is given (--places or --parents)")
        absent = [p for p in [*parents, *leave, *a.also] if not os.path.isdir(p)]
        if absent:                                           # a typing fault would hide a folder from the search
            raise ValueError("these folders do not exist: " + ", ".join(absent))
        trees = worktrees(a.repo)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 2
    found, rows = inventory(trees, parents, a.also, a.live, leave, a.quiet_hours)
    if a.out:
        with open(a.out, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join("\t".join(r) for r in [HEAD, *rows]) + "\n")
    else:
        for r in rows:
            print("\t".join(r))
    n = {c: sum(r[0] == c for r in rows) for c in CLASSES}
    gone = sum(not os.path.isdir(t) for t in trees)
    print(f"{len(trees)} git worktrees ({gone} with no folder), {len(found)} checkouts with api/worker; "
          + ", ".join(f"{c} {v}" for c, v in n.items()))
    print("limit: one level below each parent, with the usual clone names; a deeper clone is not seen (--also)")
    if n["ACTIVE"] + n["LEFT"]:
        print(f"--apply does not settle these: {n['ACTIVE']} ACTIVE and {n['LEFT']} LEFT can still deploy an old worker")
    if not n["LIVE"]:
        print("the live checkout was not found - the search itself is in doubt", file=sys.stderr)
        return 1
    return 1 if n["LOOK"] + n["ACTIVE"] + n["LEFT"] else 0


if __name__ == "__main__":
    sys.exit(main())
