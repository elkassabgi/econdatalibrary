"""usda's CSV phase: ONE batch render of every served table, not 69,704 per-id derives.

WHY (econ PR #346, ledger R2299; csvq plan review F4, 2026-12-03). usda is served at TABLE grain and most
tables have rows in many parquet parts, so the orchestrator's per-id path scans the whole store once per id:
56 ids in 594 s with 8 workers on 2026-11-28, about 200 h for the catalogue. Each new NASS dump therefore put
~69,000 ids into csv_retry_queue, no pass could drain them, and an id the per-id path did write was stored
gzip where every other usda object is plain (R1206). tools/derive_usda_tables.py renders ALL tables in one
sorted pass: 1,079 s on 2026-12-01. This module runs that tool as the CSV phase of the usda fetcher.

THE RECEIPT IS THE DEBT RECORD. A complete derive writes `_csv_build.json` in the store directory: the
fingerprint of the parquet parts it rendered and the object store it wrote to. The CSVs are current when the
receipt names the parts that are live now AND the store that is served now. No receipt, or another
fingerprint, means the CSVs are owed: the fetcher then runs the batch, and books a named transient unit when
it cannot, so the pass is `partial`, the vintage stays, and the next pass tries again. Nothing goes into
csv_retry_queue.

A CHILD PROCESS WITH HARD LIMITS. The render runs as its own process, so it can be ended without the pass:
a time limit (never past the run ceiling), a memory limit over its process tree, and a refusal to start with
too little of either. A past usda run took a 16 GB cloud runner down with the state of every source that had
finished (run 32590277003, 2026-08-22); the batch therefore refuses to start on a cloud runner at all. A
killed batch leaves whole objects only (each PUT is atomic) and no receipt.
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOL = os.path.join(ROOT, "tools", "derive_usda_tables.py")
BUCKET = "econ-data"
RECEIPT = "_csv_build.json"

# TIME. Measured full runs: 1,646 s (2026-08-01) and 1,079 s (2026-12-01).
LIMIT_MIN = 90.0          # the batch is ended after this long
START_MIN = 45.0          # it does not start with less than this before the run ceiling
END_MARGIN_MIN = 5.0      # left for the fetcher's own end and the state writes
# MEMORY. DuckDB is held to DUCKDB_MEMORY; the rest is Python row lists and the PUT queue.
DUCKDB_MEMORY = "12GB"
RSS_LIMIT_GB = 32.0       # the child's process tree is ended above this
FREE_MIN_GB = 48.0        # it does not start with less memory available than this
WORKERS = 16
POLL_S = 2.0


@dataclass
class Outcome:
    ok: bool              # the served CSVs are current with the live store
    ran: bool             # a batch was started in this call
    why: str


def served_target() -> str | None:
    """The object store users are served from, as the derive would open it (updater.blob.csv_store): "selfhost"
    after T0 or with AQUEDUCT_BACKEND=selfhost, "r2:econ-data" with AQUEDUCT_BACKEND=r2. None for the local
    backend: a developer's or a test's run has no served store, and csv_store would open R2 for it."""
    from core import cutover                                              # noqa: PLC0415
    b = os.environ.get("AQUEDUCT_BACKEND", "").strip().lower()
    if cutover.is_cut_over() or b == "selfhost":
        return "selfhost"
    return f"r2:{BUCKET}" if b == "r2" else None


def written_target(store, bucket: str) -> str:
    """The target name of an open CSV store: what the derive puts in its receipt."""
    return "selfhost" if type(store).__name__ == "SelfhostBlob" else f"r2:{bucket}"


def fingerprint(store_dir: str) -> str | None:
    """sha256 over (relative path, size, mtime_ns) of every parquet part - the file set the derive reads. None
    for an empty store. A rebuilt cube has new files, so a re-parse of the SAME dump also moves it."""
    rows = []
    for p in glob.glob(os.path.join(store_dir, "**", "*.parquet"), recursive=True):
        st = os.stat(p)
        rows.append(f"{os.path.relpath(p, store_dir).replace(os.sep, '/')}|{st.st_size}|{st.st_mtime_ns}")
    return hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest() if rows else None


def read_receipt(store_dir: str) -> dict | None:
    try:
        with open(os.path.join(store_dir, RECEIPT), encoding="utf-8") as fh:
            r = json.load(fh)
        return r if isinstance(r, dict) else None
    except (OSError, ValueError):
        return None


def write_receipt(store_dir: str, fp: str, target: str, **facts) -> str:
    """Atomic. Called by tools/derive_usda_tables.py only, after a complete run with no error."""
    path = os.path.join(store_dir, RECEIPT)
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"fingerprint": fp, "target": target,
                   "written_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **facts}, fh, indent=1)
    os.replace(tmp, path)
    return path


def is_current(store_dir: str, target: str) -> bool:
    r = read_receipt(store_dir)
    fp = fingerprint(store_dir)
    return bool(r and fp and r.get("fingerprint") == fp and r.get("target") == target)


def _available_gb() -> float:
    import psutil                                                         # noqa: PLC0415
    return psutil.virtual_memory().available / 1e9


def _tree(pid: int) -> list:
    """The process and its descendants (a venv's python.exe is a launcher: the work is in its child)."""
    import psutil                                                         # noqa: PLC0415
    try:
        p = psutil.Process(pid)
        return [p, *p.children(recursive=True)]
    except psutil.NoSuchProcess:
        return []


def _tree_rss_gb(pid: int) -> float:
    import psutil                                                         # noqa: PLC0415
    n = 0
    for p in _tree(pid):
        try:
            n += p.memory_info().rss
        except psutil.NoSuchProcess:
            pass
    return n / 1e9


def _kill_tree(proc) -> None:
    import psutil                                                         # noqa: PLC0415
    for p in reversed(_tree(proc.pid)):
        try:
            p.kill()
        except psutil.NoSuchProcess:
            pass
    proc.wait(timeout=60)


def _command() -> list:
    return [sys.executable, TOOL, "--bucket", BUCKET, "--workers", str(WORKERS), "--memory-limit", DUCKDB_MEMORY]


def _run_child(cmd: list, limit_min: float) -> str | None:
    """Run the derive under both limits. None when it ended with exit code 0, else why it did not."""
    kw = {"creationflags": subprocess.BELOW_NORMAL_PRIORITY_CLASS} if os.name == "nt" else {}
    t0, peak = time.monotonic(), 0.0
    proc = subprocess.Popen(cmd, cwd=ROOT, **kw)
    try:
        while proc.poll() is None:
            peak = max(peak, _tree_rss_gb(proc.pid))
            if peak > RSS_LIMIT_GB:
                return f"ended: its memory reached {peak:.1f} GB, the limit is {RSS_LIMIT_GB:g} GB"
            if time.monotonic() - t0 > limit_min * 60.0:
                return f"ended: it passed its {limit_min:.0f}-min limit"
            time.sleep(POLL_S)
    finally:
        # EVERY exit but a finished child: a limit above, an error in the poll, Ctrl-C.
        if proc.poll() is None:
            _kill_tree(proc)
        print(f"[usda] CSV batch: {(time.monotonic() - t0) / 60.0:.1f} min, peak memory {peak:.1f} GB, "
              f"exit {proc.returncode}", flush=True)
    return None if proc.returncode == 0 else f"exit code {proc.returncode}"


def ensure_current(store_dir: str, target: str, remaining_min: float | None) -> Outcome:
    """Make the served CSVs current with the store in `store_dir`, by at most one batch. `remaining_min`: minutes
    to the run ceiling (orchestrate._remaining_run_min), None when the run has no ceiling."""
    if is_current(store_dir, target):
        return Outcome(True, False, "the last complete batch rendered exactly these parts")
    if os.path.normcase(os.path.abspath(store_dir)) != os.path.normcase(
            os.path.join(ROOT, "data", "clean_full", "usda")):
        return Outcome(False, False, f"the derive reads its own checkout's store, not {store_dir}")
    if os.environ.get("GITHUB_ACTIONS", "").strip():
        return Outcome(False, False, "not on a cloud runner: a usda run took one down (2026-08-22)")
    limit = LIMIT_MIN
    if remaining_min is not None:
        if remaining_min - END_MARGIN_MIN < START_MIN:
            return Outcome(False, False, f"{remaining_min:.0f} min remain in this pass, it needs "
                                         f"{START_MIN + END_MARGIN_MIN:.0f} to start")
        limit = min(limit, remaining_min - END_MARGIN_MIN)
    free = _available_gb()
    if free < FREE_MIN_GB:
        return Outcome(False, False, f"{free:.0f} GB of memory available, it needs {FREE_MIN_GB:g} to start")
    print(f"[usda] CSV batch: starting {os.path.basename(TOOL)} (limits {limit:.0f} min, {RSS_LIMIT_GB:g} GB)",
          flush=True)
    why = _run_child(_command(), limit)
    if why is not None:
        return Outcome(False, True, why)
    # EXIT 0 IS NOT THE PROOF, THE RECEIPT IS: it names the parts that were rendered and the store written to.
    if not is_current(store_dir, target):
        return Outcome(False, True, f"exit 0, but {RECEIPT} does not name the live parts and {target}")
    return Outcome(True, True, "complete")
