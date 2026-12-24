"""One share of the planted faults: python -B .github/planted/run.py <share> <shares>

A planted fault is one small wrong change of the product code. A named test file must fail with it: if it does not, no
test would see that fault. faults.json holds the list. This runner changes one file, runs one test file, and puts the
file back. It needs no network, no key and no stored data. The branch is never merged.

FOUND        a test or its fixture failed (exit code 1, and a FAILED or ERROR line that names the test)
NOT FOUND    all tests passed: a test is missing
OTHER        no clear answer: an import or collection error (it names no test), or a run over the time limit
NOT APPLIED  the text of the fault is not exactly once in the file

The share is wrong (exit 1) when the clean run fails, when the control fault is not FOUND, or when a fault is not FOUND."""
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
LIMIT_S = 1500
# The control: with it the helper calls every file "equal". A runner that cannot see this one sees nothing.
CONTROL = {"set": "control", "name": "every file is called equal", "file": "updater/strategies/fetchers/_csv_pending.py",
           "old": 'return "" if c["verdict"] == "equal" else', "new": 'return "" if True else',
           "test": "tests/test_csv_pending.py"}


def tests(*files) -> tuple:
    """(verdict, the first failed test or the last line, seconds)"""
    t0 = time.monotonic()
    try:
        r = subprocess.run([sys.executable, "-B", "-m", "pytest", *files, "-x", "-q", "-p", "no:cacheprovider"], cwd=REPO,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", timeout=LIMIT_S)
        rc, text = r.returncode, r.stdout
    except subprocess.TimeoutExpired:
        return "OTHER", f"longer than {LIMIT_S} s", time.monotonic() - t0
    failed = re.findall(r"^(?:FAILED|ERROR) (\S+::\S+)", text, re.M)
    last = (text.strip().splitlines() or [""])[-1]
    verdict = "NOT FOUND" if rc == 0 else "FOUND" if rc == 1 and failed else "OTHER"
    if verdict == "OTHER" or (rc == 1 and not re.search(r"^FAILED ", text, re.M)):
        print(text[-3000:], flush=True)                                  # a person reads why the fixture failed
    return verdict, (failed[0].split("::", 1)[-1] if verdict == "FOUND" else last)[:110], time.monotonic() - t0


def plant(f: dict) -> tuple:
    path = os.path.join(REPO, f["file"])
    with open(path, "rb") as fh:
        raw = fh.read()
    old, new = f["old"].encode(), f["new"].encode()
    if raw.count(old) != 1:
        return "NOT APPLIED", f"{raw.count(old)} times in the file", 0.0
    try:
        with open(path, "wb") as fh:
            fh.write(raw.replace(old, new))
        return tests(*f["test"].split())
    finally:
        with open(path, "wb") as fh:
            fh.write(raw)


def main() -> int:
    share, shares = int(sys.argv[1]), int(sys.argv[2])
    with open(os.path.join(HERE, "faults.json"), encoding="utf-8") as fh:
        every = json.load(fh)
    mine = every[share::shares]
    print(f"share {share} of {shares}: {len(mine)} of {len(every)} faults", flush=True)
    for t in sorted({t for f in [CONTROL, *mine] for t in f["test"].split()}):
        verdict, why, s = tests(t)
        print(f"clean run  {'passes' if verdict == 'NOT FOUND' else 'FAILS'}  {t}  {why}  {s:.0f} s", flush=True)
        if verdict != "NOT FOUND":
            print("NOTHING MEASURED: the tests fail without a fault")
            return 1
    count = {}
    for f in [CONTROL, *mine]:
        verdict, why, s = plant(f)
        print(f"| {verdict:11} | {f['set']} | {f['name']} | {f['file']} | {f['test']} | {why} | {s:.0f} s |", flush=True)
        if f is CONTROL:
            if verdict != "FOUND":
                print("NOTHING MEASURED: the control fault was not found")
                return 1
            continue
        key = (f["set"], verdict)
        count[key] = count.get(key, 0) + 1
    for (s, verdict), n in sorted(count.items()):
        print(f"COUNT share {share} | {s} | {verdict} | {n}")
    done = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=REPO, capture_output=True, text=True)
    if done.returncode or done.stdout.strip():
        print(f"THE TREE IS NOT CLEAN after the run:\n{done.stdout}{done.stderr}")
        return 1
    verdict, why, _s = tests(CONTROL["test"])
    if verdict != "NOT FOUND":
        print(f"NOTHING IS SURE: the control file fails without a fault at the end of the share: {why}")
        return 1
    bad = sum(n for (_s, v), n in count.items() if v != "FOUND")
    print(f"TOTAL share {share}: planted {len(mine)}, found {len(mine) - bad}, not found or not clear {bad}, control found")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
