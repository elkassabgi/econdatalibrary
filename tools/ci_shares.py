"""ci_shares.py - run the test suite in shares, and prove that the shares together ran every test once.

.github/workflows/tests.yml uses it:

  python tools/ci_shares.py run --share 2 --of 6 --out share_2.json     one share: pytest on its files
  python tools/ci_shares.py collect --out all.json                      the full collection, by pytest itself
  python tools/ci_shares.py check --dir results --of 6                  the proof (standard library only)
  python tools/ci_shares.py seconds --dir results                       write new times to tests/ci_seconds.tsv

THE DIVISION is by file: a file stays in one process, in the same order as before, so tests of one file can use each other's
module fixtures. The files with a time in tests/ci_seconds.tsv go first, the slowest first, each to the share with the least
time; then the files without a time, by their size. So a new file always has a share, and it moves no measured file. The
times only balance the shares: a wrong one makes a share longer and loses nothing.

THE PROOF does not trust the division. `collect` asks pytest for all tests of tests/, on its own computer. `check` is red
unless each of these tests was collected by exactly one share AND has a result there, each share ended with 0, and every
other job of the workflow ($NEEDS) succeeded. A share that is absent, cancelled, killed or skipped is red.

The part below `pytest hooks` is the plugin (`-p tools.ci_shares`) that writes down what pytest collected and ran.
"""
from __future__ import annotations

import argparse
import collections
import glob
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SECONDS = os.path.join(ROOT, "tests", "ci_seconds.tsv")
NEW_FILE_S = 3.0                    # the least time of a file that has no measured one


def test_files(root: str = ROOT) -> list:
    """Every file that `pytest tests/` looks into (its two default patterns), sorted as pytest sorts them."""
    out = set()
    for pattern in ("test_*.py", "*_test.py"):
        out |= set(glob.glob(os.path.join(root, "tests", "**", pattern), recursive=True))
    return sorted(os.path.relpath(p, root).replace(os.sep, "/") for p in out)


def read_seconds(path: str = SECONDS) -> dict:
    out = {}
    with open(path, encoding="utf-8") as fh:
        for ln in fh:
            if ln.strip() and not ln.startswith("#"):
                name, sec = ln.rstrip("\n").split("\t")
                out[name] = float(sec)
    return out


def guesses(files: list, seconds: dict, root: str = ROOT) -> dict:
    """The time of each file without a measured one: its size, at the rate of the measured files."""
    size = {f: os.path.getsize(os.path.join(root, f)) for f in files}
    known = [f for f in files if f in seconds and size[f]]
    rate = sum(seconds[f] for f in known) / sum(size[f] for f in known) if known else 0.0
    return {f: max(NEW_FILE_S, size[f] * rate) for f in files if f not in seconds}


def divide(files: list, seconds: dict, of: int, guess: "dict | None" = None) -> list:
    """`of` lists of files. The same tree gives the same lists in every job."""
    guess = guess or {}
    shares, load = [[] for _ in range(of)], [0.0] * of
    known = sorted((f for f in files if f in seconds), key=lambda f: (-seconds[f], f))
    for f in known + sorted((f for f in files if f not in seconds), key=lambda f: (-guess.get(f, NEW_FILE_S), f)):
        i = load.index(min(load))
        shares[i].append(f)
        load[i] += seconds.get(f, guess.get(f, NEW_FILE_S))
    return [sorted(s) for s in shares]


def run(share: int, of: int, out: str, extra: list) -> int:
    seconds, every = read_seconds(), test_files()
    guess = guesses(every, seconds)
    files = divide(every, seconds, of, guess)[share - 1]
    print(f"share {share} of {of}: {len(files)} files, about {sum({**guess, **seconds}[f] for f in files) / 60:.0f} min "
          f"({sum(f in guess for f in files)} of them without a measured time)", flush=True)
    if not files:
        print("this share has no file: there are more shares than test files")
        return 1
    return _pytest([*files, "-q", *extra], out)


def _pytest(args: list, out: str) -> int:
    if os.path.exists(out):                                           # never the result of an earlier run
        os.remove(out)
    # `python -m pytest` in the root, as before: the root is the first folder of sys.path
    return subprocess.call([sys.executable, "-m", "pytest", "-p", "tools.ci_shares", "--ci-shares-out", os.path.abspath(out), *args], cwd=ROOT)


def load(folder: str, name: str) -> "dict | None":
    try:
        with open(os.path.join(folder, name), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as e:
        print(f"RED {name}: {type(e).__name__}")
        return None


def check(folder: str, of: int, needs: "str | None") -> int:
    """0 = every test of the full collection ran once, and everything is green."""
    red = []
    if needs is not None:
        jobs = json.loads(needs)
        red += [f"the job {k} is {v['result']}" + (" (a time limit, or somebody stopped it)" if v["result"] == "cancelled" else "") for k, v in sorted(jobs.items()) if v["result"] != "success"]
        if not jobs:
            red.append("the workflow names no job")
    whole = load(folder, "all.json")
    if whole is None or whole["exit"] != 0 or not whole["collected"]:
        red.append("there is no full collection to compare with")
        whole = {"collected": []}
    ran, seen, failed, skipped = collections.Counter(), collections.Counter(), [], []
    for i in range(1, of + 1):
        s = load(folder, f"share_{i}.json")
        if s is None:
            red.append(f"share {i} left no result")
            continue
        print(f"share {i}: {len(s['collected'])} tests, {len(s['failed'])} failed, {len(s['skipped'])} skipped, "
              f"{sum(s['seconds'].values()) / 60:.1f} min")
        if s["exit"] != 0:
            red.append(f"share {i} ended with {s['exit']}")
        seen.update(s["collected"])
        ran.update(set(s["ran"]))
        failed += s["failed"]
        skipped += s["skipped"]
    want = collections.Counter(whole["collected"])
    for text, tests in (("test(s) of the full collection were in no share", want - seen),
                        ("test(s) were collected by a share and not by the full collection, or twice", seen - want),
                        ("test(s) were collected and have no result", seen - ran)):
        if tests:
            red.append(f"{sum(tests.values())} {text}: " + ", ".join(sorted(tests)[:10]))
    print(f"full collection {sum(want.values())}, in the shares {sum(seen.values())}, with a result {sum(ran.values())}, skipped {len(skipped)}")
    for t in sorted(skipped):                                         # green, but it proved nothing: compare with an older run
        print(f"skipped {t}")
    for t in failed:
        print(f"FAILED {t}")
    if failed:
        red.append(f"{len(failed)} test(s) failed")
    for r in red:
        print(f"RED {r}")
    print("RED" if red else "GREEN: every test ran once")
    return 1 if red else 0


def write_seconds(folder: str) -> int:
    """New times from the results of one run (download its artifacts into one folder)."""
    sec = {}
    for path in glob.glob(os.path.join(folder, "**", "share_*.json"), recursive=True):
        with open(path, encoding="utf-8") as fh:
            sec.update(json.load(fh)["seconds"])
    if not sec:
        print("no share_*.json there")
        return 1
    with open(SECONDS, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("# seconds of each test file on a GitHub runner; written by `python tools/ci_shares.py seconds --dir <results>`\n")
        fh.writelines(f"{f}\t{s:.1f}\n" for f, s in sorted(sec.items()))
    print(f"{len(sec)} files, {sum(sec.values()) / 60:.1f} min")
    return 0


# ---------------------------------------------------------------- pytest hooks

def pytest_addoption(parser):
    parser.addoption("--ci-shares-out", default=None)


def pytest_configure(config):
    if config.getoption("--ci-shares-out"):
        config.pluginmanager.register(Recorder(config.getoption("--ci-shares-out")), "ci-shares-recorder")


class Recorder:
    def __init__(self, out: str):
        self.out, self.collected, self.ran, self.failed, self.skipped = out, [], [], [], []
        self.seconds = collections.Counter()

    def pytest_collection_finish(self, session):
        self.collected = [i.nodeid for i in session.items]

    def pytest_collectreport(self, report):
        if report.skipped:                                            # importorskip at the top: no test of the file has an id
            self.skipped.append(f"{report.nodeid} (the whole file)")

    def pytest_runtest_logreport(self, report):
        self.seconds[report.nodeid.split("::")[0]] += report.duration
        if report.when == "teardown":                                 # the last report of a test
            self.ran.append(report.nodeid)
        if report.failed:
            self.failed.append(report.nodeid + ("" if report.when == "call" else f" ({report.when})"))
        if report.skipped:
            self.skipped.append(report.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        with open(self.out, "w", encoding="utf-8") as fh:
            json.dump({"exit": int(exitstatus), "collected": self.collected, "ran": self.ran, "failed": self.failed,
                       "skipped": self.skipped, "seconds": {f: round(s, 2) for f, s in self.seconds.items()}}, fh)


def main(argv: "list | None" = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--share", type=int, required=True)
    r.add_argument("--of", type=int, required=True)
    r.add_argument("--out", required=True)
    r.add_argument("rest", nargs="*", help="after --: for pytest")
    c = sub.add_parser("collect")
    c.add_argument("--out", required=True)
    k = sub.add_parser("check")
    k.add_argument("--dir", required=True)
    k.add_argument("--of", type=int, required=True)
    sub.add_parser("seconds").add_argument("--dir", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "run":
        if not 1 <= a.share <= a.of:
            ap.error("--share must be from 1 to --of")
        return run(a.share, a.of, a.out, a.rest)
    if a.cmd == "collect":
        return _pytest(["tests/", "--collect-only", "-q", "-q"], a.out)
    if a.cmd == "check":
        return check(a.dir, a.of, os.environ.get("NEEDS"))
    return write_seconds(a.dir)


if __name__ == "__main__":
    sys.exit(main())
