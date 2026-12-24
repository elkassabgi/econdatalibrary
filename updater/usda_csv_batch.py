"""usda's CSV phase: ONE batch render of every served table, not 69,704 per-id derives.

WHY (econ PR #346, ledger R2299; csvq plan review F4, 2026-12-03). usda is served at TABLE grain and most
tables have rows in many parquet parts, so the orchestrator's per-id path scans the whole store once per id:
56 ids in 594 s with 8 workers on 2026-11-28, about 200 h for the catalogue. Each new NASS dump therefore put
~69,000 ids into csv_retry_queue, no pass could drain them, and an id the per-id path did write was stored
gzip where every other usda object is plain (R1206). One sorted scan renders all tables: 1,079 s on 2026-12-01.

WHO WRITES (review of 2026-12-24, B1). A child process RENDERS ONLY (tools/derive_usda_tables.py --render-to):
it puts numbered segment files in a private work folder, opens no object store and takes no lock. THIS process
reads the segments and does every PUT. After T0 the pass holds core.catalog_path.writer_lock from start to end,
and a second process that wrote the served store would be refused on every object.

WHAT IS RECORDED, in the store directory:
  _csv_build_done.txt   the finished tables, one line each, added after each segment is stored. The first line names
                        the parquet parts and the object store. A batch that ends early goes on with the tables that
                        are not in it, so a slow computer finishes in several passes (R190).
  _csv_build.json       the RECEIPT: every table of these parts is stored. Written only then.
  _csv_build_gone.json  served CSVs that have no table in these parts, known and new: never deleted here (_gone).
A table that is not finished is owed: ensure_current() says which tables are written, the fetcher moves a freshness
cursor only for those, and orchestrate._settle_csv_batch books the others in csv_retry_queue and clears the rows of
the written ones.

LIMITS. The child has a time limit (never past the run ceiling) and a memory limit over its process tree; the batch
does not start with too little time, memory or disk. A past usda run took a 16 GB cloud runner down with the state
of every source that had finished (run 32590277003, 2026-08-22), so it never starts on a cloud runner. Any error
ends as Outcome(ok=False), never as an exception: the pass then saves its state.
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import shutil
import struct
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOL = os.path.join(ROOT, "tools", "derive_usda_tables.py")
SOURCE = "usda"
BUCKET = "econ-data"
RECEIPT, DONE, GONE = "_csv_build.json", "_csv_build_done.txt", "_csv_build_gone.json"
# TABLES THAT NASS REMOVED: this many NEW ones in one dump, or more, make the pass partial. 0.14 % of the 71,244 tables,
# and over 4 times what all dumps up to 2026-11-28 left behind (71,266 served CSVs on 2026-12-01, by arithmetic). NASS
# drops a few tables at a time; a hundred at once is a renamed group, a cut file or a parse fault.
MANY_GONE = 100

# TIME. The render alone took 54 min on a busy computer (3,238 s, 2026-12-23) and 18 min with uploads on a quiet one
# (2026-12-01). A batch that is ended goes on in a later pass.
START_MIN = 70.0          # it does not start with less than this before the run ceiling
LIMIT_MIN = 150.0         # it is ended after this long
END_MARGIN_MIN = 5.0      # left for the end of the fetcher and the state writes (one PUT retries for ~2 min)
# MEMORY AND DISK. Measured peak of the render: 12.8 GB with DuckDB held to 12 GB.
DUCKDB_MEMORY = "12GB"
RSS_LIMIT_GB = 32.0       # the child's process tree is ended above this
FREE_MIN_GB = 48.0        # it does not start with less memory available than this
FREE_DISK_GB = 60.0       # nor with less free disk for the spill (~7 GB seen) and the waiting segments
SEG_BYTES = 256 << 20     # a segment is closed after this many bytes or this many tables
SEG_TABLES = 1000
SEG_WAITING = 4           # the child waits while this many segments are not yet read
WORKERS = 16
MAX_FAILED = 50           # a store that refuses this many PUTs refuses the rest too: stop
POLL_S = 1.0
_FRAME = struct.Struct(">IQ")
# Windows answers PermissionError while another program holds a file that was just written (a virus scan is one). Seen
# 2026-12-24 on a busy computer: the pass could not open a segment that its render had just finished, and the batch ended.
HELD_WAITS_S = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.0, 6.0, 12.0)


@dataclass
class Outcome:
    ok: bool                                          # every table of the live store is stored
    ran: bool                                         # a render was started in this call
    why: str
    written: list = field(default_factory=list)       # ids whose stored CSV is the live store's
    failed: dict = field(default_factory=dict)        # {id: why} of PUTs that failed in this call
    note: str = ""                                    # about served CSVs with no table
    many_gone: bool = False                           # MANY_GONE or more of them are new: the pass is partial


# ------------------------------------------------------------------ which store, which parts
def served_target() -> str | None:
    """The object store users are served from, as updater.blob.csv_store opens it: "selfhost" after T0 or with
    AQUEDUCT_BACKEND=selfhost, "r2:econ-data" with AQUEDUCT_BACKEND=r2. None for the local backend: a developer's or a
    test's run has no served store, and csv_store would open R2 for it."""
    from core import cutover                                              # noqa: PLC0415
    b = os.environ.get("AQUEDUCT_BACKEND", "").strip().lower()
    if cutover.is_cut_over() or b == "selfhost":
        return "selfhost"
    return f"r2:{BUCKET}" if b == "r2" else None


def written_target(store, bucket: str) -> str:
    """The target name of an open CSV store."""
    return "selfhost" if type(store).__name__ == "SelfhostBlob" else f"r2:{bucket}"


def fingerprint(store_dir: str) -> str | None:
    """sha256 over (relative path, size, mtime_ns) of every parquet part - the file set the render reads. None
    for an empty store. A rebuilt cube has new files, so a re-parse of the SAME dump also moves it."""
    rows = []
    for p in _parts(store_dir):
        st = os.stat(p)
        rows.append(f"{os.path.relpath(p, store_dir).replace(os.sep, '/')}|{st.st_size}|{st.st_mtime_ns}")
    return hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest() if rows else None


def _parts(store_dir: str) -> list:
    return glob.glob(os.path.join(store_dir, "**", "*.parquet"), recursive=True)


def _when_free(do, *a, **k):
    """do(*a, **k), tried again while another program holds the file. One that stays held still raises, after ~24 s."""
    for w in (*HELD_WAITS_S, None):
        try:
            return do(*a, **k)
        except PermissionError:
            if w is None:
                raise
            time.sleep(w)


# ------------------------------------------------------------------ the receipt and the list of finished tables
def _replace_text(path: str, text: str) -> None:
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    _when_free(os.replace, tmp, path)


def read_receipt(store_dir: str) -> dict | None:
    try:
        with _when_free(open, os.path.join(store_dir, RECEIPT), encoding="utf-8") as fh:
            r = json.load(fh)
        return r if isinstance(r, dict) else None
    except (OSError, ValueError):
        return None


def write_receipt(store_dir: str, fp: str, target: str, **facts) -> str:
    """Atomic. Only after every table of `fp` was stored without an error."""
    path = os.path.join(store_dir, RECEIPT)
    _replace_text(path, json.dumps({"fingerprint": fp, "target": target, "written_utc": time.strftime(
        "%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **facts}, indent=1))
    return path


def is_current(store_dir: str, target: str) -> bool:
    r = read_receipt(store_dir)
    fp = fingerprint(store_dir)
    return bool(r and fp and r.get("fingerprint") == fp and r.get("target") == target)


def _head(fp: str, target: str) -> str:
    return json.dumps({"fingerprint": fp, "target": target}, sort_keys=True)


def read_done(store_dir: str, fp: str | None, target: str) -> list:
    """The finished tables of exactly these parts in exactly this store; [] for a list of anything else. A last line
    that a kill cut short is left out: its table is rendered again."""
    try:
        with _when_free(open, os.path.join(store_dir, DONE), encoding="utf-8") as fh:
            lines = fh.read().split("\n")
    except (OSError, UnicodeDecodeError):
        return []
    if not fp or lines[0] != _head(fp, target):
        return []
    out = []
    for ln in lines[1:-1]:                             # what follows the last newline is not a whole line
        try:
            s = json.loads(ln)
        except ValueError:
            continue
        if isinstance(s, str):
            out.append(s)
    return list(dict.fromkeys(out))


def write_done(store_dir: str, fp: str, target: str, ids) -> None:
    """A whole new list (atomic)."""
    _replace_text(os.path.join(store_dir, DONE),
                  "\n".join([_head(fp, target), *(json.dumps(s) for s in ids)]) + "\n")


def _append_done(store_dir: str, ids: list) -> None:
    with _when_free(open, os.path.join(store_dir, DONE), "a", encoding="utf-8", newline="\n") as fh:
        fh.write("".join(json.dumps(s) + "\n" for s in ids))
        fh.flush()
        os.fsync(fh.fileno())


# ------------------------------------------------------------------ segment files: child -> this process
def seg_path(work: str, n: int) -> str:
    return os.path.join(work, f"seg_{n:06d}.bin")


def write_segments(work: str, tables, stats: dict, keep_going) -> None:
    """CHILD side. `tables` yields (id, CSV bytes). A segment appears under its name only when it is whole. Waits
    while SEG_WAITING segments are unread; `keep_going()` False (the pass is gone) ends the render."""
    n = count = size = total = 0
    fh = None

    def close():
        nonlocal n, count, size, fh
        if fh is None:
            return
        fh.close()
        _when_free(os.replace, seg_path(work, n) + ".tmp", seg_path(work, n))
        n, count, size, fh = n + 1, 0, 0, None
        while True:
            if not keep_going():
                raise SystemExit("the pass that started this render is gone")
            if sum(os.path.exists(seg_path(work, k)) for k in range(max(0, n - SEG_WAITING), n)) < SEG_WAITING:
                return
            time.sleep(0.2)

    for sid, body in tables:
        if fh is None:
            fh = open(seg_path(work, n) + ".tmp", "wb")
        name = sid.encode("utf-8")
        fh.write(_FRAME.pack(len(name), len(body)))
        fh.write(name)
        fh.write(body)
        count, size, total = count + 1, size + len(body), total + 1
        if count >= SEG_TABLES or size >= SEG_BYTES:
            close()
    close()
    _replace_text(os.path.join(work, "end.json"), json.dumps({"segments": n, "tables": total, **stats}))


def read_segment(path: str) -> list:
    out = []
    with _when_free(open, path, "rb") as fh:
        while head := fh.read(_FRAME.size):
            a, b = _FRAME.unpack(head)
            name, body = fh.read(a), fh.read(b)
            if len(name) != a or len(body) != b:
                raise ValueError(f"{os.path.basename(path)} is cut short")
            out.append((name.decode("utf-8"), body))
    return out


# ------------------------------------------------------------------ the child process
def _available_gb() -> float:
    import psutil                                                         # noqa: PLC0415
    return psutil.virtual_memory().available / 1e9


def _free_disk_gb(path: str) -> float:
    return shutil.disk_usage(path).free / 1e9


def _tree(pid: int) -> list:
    """The process and its descendants (a venv's python.exe is a launcher: the work is in its child)."""
    import psutil                                                         # noqa: PLC0415
    try:
        p = psutil.Process(pid)
        try:
            return [p, *p.children(recursive=True)]
        except psutil.Error:
            return [p]
    except psutil.Error:
        return []


def _tree_rss_gb(pid: int) -> float | None:
    """Memory of the process tree; None when no process of it could be read (that is not "0 GB")."""
    import psutil                                                         # noqa: PLC0415
    n, read = 0, False
    for p in _tree(pid):
        try:
            n += p.memory_info().rss
            read = True
        except psutil.Error:
            pass
    return n / 1e9 if read else None


def _kill_tree(proc) -> None:
    """End every process of the tree. A process that cannot be ended is said, and the others are still ended."""
    import psutil                                                         # noqa: PLC0415
    for p in reversed(_tree(proc.pid)):
        try:
            p.kill()
        except psutil.NoSuchProcess:
            pass
        except (psutil.Error, OSError) as e:
            print(f"[usda] CSV batch: could not end process {p.pid}: {type(e).__name__}", flush=True)
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        print(f"[usda] CSV batch: process {proc.pid} did not end in 60 s", flush=True)


def _command(store_dir: str, work: str, skip: str) -> list:
    import psutil                                                         # noqa: PLC0415
    me = psutil.Process()
    return [sys.executable, TOOL, "--render-to", work, "--store", store_dir, "--skip-ids", skip,
            "--parent", f"{me.pid}:{me.create_time()}", "--memory-limit", DUCKDB_MEMORY]


# ------------------------------------------------------------------ the PUTs, in this process
def _dates():
    """core.coverage_dates (PR 396) when this checkout has it and it is active (after T0), else None. It keeps the
    first and last date of each CSV that is stored and the pass writes them to the catalogue row. Raises before the
    render when no state store is bound: book() would then refuse every table after it was rendered and stored."""
    try:
        from core import coverage_dates                                   # noqa: PLC0415
    except ImportError:
        return None
    return coverage_dates if coverage_dates.keeping() else None


def step(text: str) -> None:
    """A step line for the watchdog of a desktop pass (tools/desktop_pass_plan.ps1): this unit goes on."""
    print(f"[orchestrator] STEP {SOURCE}/_all {text}", flush=True)


def _put_segment(pool, store, tables: list, must_end, dates) -> tuple:
    """Store the CSVs of one segment. ([ids stored], {id: why} failed). must_end() is read each second (the time and
    memory limits); an id that it left out is in neither. A PUT that has started is waited for."""
    from . import derive                                                  # noqa: PLC0415
    stop = threading.Event()

    def one(sid, body):
        if stop.is_set():
            return None
        # PLAIN at rest, as every usda object is (R1206)
        if not derive._put_with_retry(store, derive.r2_key(sid), body, plain=True):
            return f"PUT refused or {derive.PUT_TRIES} tries used up"
        if dates is not None:
            dates.note(sid, body)
        return ""

    futures = {pool.submit(one, sid, body): sid for sid, body in tables}
    left, failed = set(futures), 0
    try:
        while left:
            done, left = wait(left, timeout=1.0)
            failed += sum(1 for f in done if f.exception() is not None or f.result())
            if failed >= MAX_FAILED or must_end():
                stop.set()
    finally:
        stop.set()                                     # an error here: nothing new starts
    ok, bad = [], {}
    for f, sid in futures.items():
        e = f.exception()
        why = f"{type(e).__name__}: {str(e)[:100]}" if e is not None else f.result()
        if why == "":
            ok.append(sid)
        elif why:
            bad[sid] = why
    return ok, bad


def _run(store_dir: str, store, fp: str, target: str, work: str, limit_min: float) -> tuple:
    """Render what is not finished and store it. (why it is not complete or None, {id: why} failed)."""
    done = read_done(store_dir, fp, target)
    if not done:
        write_done(store_dir, fp, target, [])
    skip = os.path.join(work, "skip.json")
    _replace_text(skip, json.dumps(done))
    if done:
        print(f"[usda] CSV batch: {len(done):,} table(s) of these parts are finished; it goes on with the others",
              flush=True)
    dates = _dates()
    kw = {"creationflags": subprocess.BELOW_NORMAL_PRIORITY_CLASS} if os.name == "nt" else {}
    t0 = time.monotonic()
    deadline, peak, unread = t0 + limit_min * 60.0, 0.0, 0
    n, got, failed, why, last = 0, 0, {}, None, done[-1] if done else None
    proc = subprocess.Popen(_command(store_dir, work, skip), cwd=ROOT, stdin=subprocess.DEVNULL,
                            env={**os.environ, "ECONDL_DUCKDB_TMP": os.path.abspath(work)}, **kw)
    pool = ThreadPoolExecutor(max_workers=WORKERS)
    undated: list = []                                 # stored, but their dates are not booked yet

    def look() -> bool:
        """Read the memory of the render; True when a limit is passed (the loop below then says which)."""
        nonlocal unread, peak
        rss = _tree_rss_gb(proc.pid) if proc.poll() is None else 0.0
        unread = unread + 1 if rss is None else 0
        peak = max(peak, rss or 0.0)
        return peak > RSS_LIMIT_GB or time.monotonic() > deadline
    step(f"csv batch starts, {len(done):,} table(s) finished before")
    try:
        while True:
            rc = proc.poll()                           # BEFORE the look for files: what it wrote is then all there
            look()
            if peak > RSS_LIMIT_GB:
                why = f"ended: its memory reached {peak:.1f} GB, the limit is {RSS_LIMIT_GB:g} GB"
            elif unread >= 30:
                why = "ended: its memory could not be read"
            elif time.monotonic() > deadline:
                why = f"ended: it passed its {limit_min:.0f}-min limit"
            if why:
                break
            path = seg_path(work, n)
            if os.path.exists(path):
                tables = read_segment(path)
                ok, bad = _put_segment(pool, store, tables, look, dates)
                failed.update(bad)
                undated += ok
                if dates is None or dates.book():      # the dates first: a table on the list is not rendered again
                    _append_done(store_dir, undated)
                    last, undated = undated[-1] if undated else last, []
                got += len(tables)
                _when_free(os.remove, path)
                n += 1
                step(f"csv batch part {n}: {got:,} tables read, {len(failed):,} failed, "
                     f"{(time.monotonic() - t0) / 60.0:.0f} min")
                if len(failed) >= MAX_FAILED:
                    why = f"ended: {len(failed):,} PUTs failed"
                    break
                continue
            if rc is not None:
                if rc != 0:
                    why = f"the render ended with exit code {rc}"
                else:
                    with _when_free(open, os.path.join(work, "end.json"), encoding="utf-8") as fh:
                        end = json.load(fh)
                    if (end["segments"], end["tables"]) != (n, got):
                        why = f"the render says {end['tables']:,} tables, {got:,} were read"
                    else:
                        print(f"[usda] CSV batch: rendered {end}", flush=True)
                break
            time.sleep(POLL_S)
    finally:
        # EVERY exit but a finished child: a limit above, an error, Ctrl-C.
        if proc.poll() is None:
            _kill_tree(proc)
        pool.shutdown(wait=True, cancel_futures=True)
        print(f"[usda] CSV batch: {(time.monotonic() - t0) / 60.0:.1f} min, peak memory of the render {peak:.1f} GB, "
              f"{got:,} table(s) read, {len(failed):,} PUT(s) failed, last finished table: {last}", flush=True)
    if why is None and failed:
        why = f"{len(failed):,} PUT(s) failed"
    if undated:                                        # stored, but not on the list: rendered again
        text = f"the dates of {len(undated):,} stored table(s) could not be booked"
        why = f"{why}, {text}" if why else text
    return why, failed


# ------------------------------------------------------------------ served CSVs that have no table
def _gone(store_dir: str, store, written: list) -> tuple:
    """Find the served usda CSVs that no table of the live store stands behind: a table that NASS removed keeps its
    last CSV (a deletion is the owner's decision). (note or "", whether too many are NEW).

    NEW = not in the known list, which make_gone_baseline starts. The new ones of a dump become known when a LATER dump
    is looked at, so a killed pass does not lose the message. MANY_GONE or more stay new until accept_gone."""
    from .notes import TABLES_GONE_NOTE                                   # noqa: PLC0415
    path = os.path.join(store_dir, GONE)
    try:
        if not written:
            raise ValueError("no list of the finished tables")
        fp, have = fingerprint(store_dir), set(written)
        with open(path, encoding="utf-8") as fh:                          # no baseline, no answer: never "all known"
            old = json.load(fh)
        known = set(old["known"])
        if old["fingerprint"] != fp and len(old["new"]) < MANY_GONE:
            known |= set(old["new"])
        gone = [s for s in _served_ids(store()) if s not in have]
        new = [s for s in gone if s not in known]
        _replace_text(path, json.dumps({"fingerprint": fp, "new": new, "known": sorted(known & set(gone))}, indent=1))
    except (Exception, SystemExit) as e:                                  # noqa: BLE001 - said in the mail, never "none"
        why = "no baseline" if isinstance(e, FileNotFoundError) else f"{type(e).__name__}: {str(e)[:80]}"
        return f"{TABLES_GONE_NOTE}: NOT COUNTED ({why})", False
    if new:
        return (f"{TABLES_GONE_NOTE}: {len(new):,} new, all in {GONE} in the store, some: "
                + ", ".join(f"'{s}'" for s in new[:5])), len(new) >= MANY_GONE
    return (f"{len(gone):,} served CSV(s) have no table in this dump, none is new ({GONE})" if gone else ""), False


def _id_of(key: str) -> str:
    """derive.r2_key's inverse."""
    return urllib.parse.unquote(key.split("/", 1)[1][:-len(".csv")])


def _served_ids(store) -> list:
    """The ids of every served usda CSV (a listing, no download)."""
    from . import derive                                                  # noqa: PLC0415
    return sorted(_id_of(k) for k in store.list_keys(derive.r2_key(SOURCE + ":")[:-len(".csv")]))


def make_gone_baseline(store_dir: str, census: str, count: int) -> list:
    """BY HAND, once, before the first batch: known = the served CSVs with no table in the dump that is served now.
    `census`: what tools/r2_object_census.py `list --prefix series/usda%3A --ids-file <ids of a full render>` wrote (its
    last column is 1 for a key of those ids). No request is sent. `count`: how many a person read in that file."""
    from . import derive, writer_lock                                     # noqa: PLC0415
    writer_lock.hold("usda_writer", "updater/usda_csv_batch.py --make-gone-baseline")
    path = os.path.join(store_dir, GONE)
    if os.path.exists(path):
        raise SystemExit(f"refused: {path} is there already")
    with open(census, encoding="utf-8") as fh:
        lines = [ln.rstrip("\r\n").split("\t") for ln in fh]
    rows = [r for r in lines if not r[0].startswith("#")]
    total = {r[0]: dict(x.split("=", 1) for x in r[1:]) for r in lines if r[0] in ("# total", "# ids")}
    prefix = derive.r2_key(SOURCE + ":")[:-len(".csv")]
    if (total.get("# total", {}).get("objects") != str(len(rows)) or total.get("# ids", {}).get("absent") != "0"
            or any(len(r) != 5 or not r[0].startswith(prefix) for r in rows) or not any(r[4] == "1" for r in rows)):
        raise SystemExit(f"refused: {census} is not a whole usda listing in which every given id has a CSV")
    known = sorted(_id_of(r[0]) for r in rows if r[4] == "0")
    for s in known:
        print(f"  {s}")
    if len(known) != count:
        raise SystemExit(f"refused: {len(known):,} served CSV(s) have no table, not {count:,}: look first")
    _replace_text(path, json.dumps({"fingerprint": None, "new": [], "known": known}, indent=1))
    print(f"[usda] {len(rows):,} served CSVs, {len(known):,} without a table -> {path}", flush=True)
    return known


def accept_gone(store_dir: str, count: int) -> None:
    """BY HAND, after a person looked at the list: the `count` new ids become known, and a later pass can be ok."""
    from . import writer_lock                                             # noqa: PLC0415
    writer_lock.hold("usda_writer", "updater/usda_csv_batch.py --accept-gone")
    path = os.path.join(store_dir, GONE)
    with open(path, encoding="utf-8") as fh:
        d = json.load(fh)
    if len(d["new"]) != count:
        raise SystemExit(f"refused: {path} holds {len(d['new']):,} new id(s), not {count:,}")
    _replace_text(path, json.dumps({**d, "new": [], "known": sorted({*d["known"], *d["new"]})}, indent=1))
    print(f"[usda] {count:,} table(s) accepted as gone; their CSVs stay served", flush=True)


# ------------------------------------------------------------------ the entry point
def ensure_current(store_dir: str, target: str, remaining_min: float | None) -> Outcome:
    """Make the served CSVs current with the store in `store_dir`, by at most one batch. `remaining_min`: minutes
    to the run ceiling (orchestrate._remaining_run_min), None when the run has no ceiling. Never raises."""
    ran = [False]
    failed: dict = {}
    try:
        return _ensure(store_dir, target, remaining_min, ran, failed)
    except (Exception, SystemExit) as e:          # noqa: BLE001 - the pass must save its state (csv_store can exit)
        why = f"{type(e).__name__}: {str(e)[:200]}"
    try:
        written = read_done(store_dir, fingerprint(store_dir), target)
    except Exception:                                                     # noqa: BLE001 - then every table is owed
        written = []
    return Outcome(False, ran[0], why, written, failed)


def _ensure(store_dir: str, target: str, remaining_min, ran: list, failed: dict) -> Outcome:
    from core import duck_spill                                           # noqa: PLC0415
    from . import blob, writer_lock                                       # noqa: PLC0415

    def finished(ran_: bool) -> Outcome:
        written = read_done(store_dir, fingerprint(store_dir), target)
        note, many = _gone(store_dir, lambda: blob.csv_store(BUCKET), written)
        return Outcome(True, ran_, "every table of this dump is stored" + (f"; BUT {note}" if note else ""),
                       written, {}, note, many)

    def owed(why: str, ran_: bool = False) -> Outcome:
        return Outcome(False, ran_, why, read_done(store_dir, fingerprint(store_dir), target), failed)

    if is_current(store_dir, target):
        return finished(False)
    if os.environ.get("GITHUB_ACTIONS", "").strip():
        return owed("not on a cloud runner: a usda run took one down (2026-08-22)")
    limit = LIMIT_MIN
    if remaining_min is not None:
        if remaining_min - END_MARGIN_MIN < START_MIN:
            return owed(f"{remaining_min:.0f} min remain in this pass, it needs {START_MIN + END_MARGIN_MIN:.0f} to start")
        limit = min(limit, remaining_min - END_MARGIN_MIN)
    free = _available_gb()
    if free < FREE_MIN_GB:
        return owed(f"{free:.0f} GB of memory available, it needs {FREE_MIN_GB:g} to start")
    if not writer_lock.acquire("usda_writer", what="updater/usda_csv_batch.py"):
        return owed(f"another process holds the usda store ({writer_lock.owner('usda_writer')})")
    work = None
    try:
        work = duck_spill.ensure_spill("usda_csv_batch")
        disk = _free_disk_gb(work)
        if disk < FREE_DISK_GB:
            return owed(f"{disk:.0f} GB free on the disk of {work}, it needs {FREE_DISK_GB:g} to start")
        fp = fingerprint(store_dir)
        if fp is None:
            return owed(f"no parquet under {store_dir}")
        store = blob.csv_store(BUCKET, pool=WORKERS)
        if written_target(store, BUCKET) != target:
            return owed(f"the CSV store is {written_target(store, BUCKET)}, not {target}")
        print(f"[usda] CSV batch: starting (limits {limit:.0f} min, {RSS_LIMIT_GB:g} GB; work folder {work})", flush=True)
        ran[0] = True
        why, bad = _run(store_dir, store, fp, target, work, limit)
        failed.update(bad)
        if why is not None:
            return owed(why, True)
        if fingerprint(store_dir) != fp:
            return owed("the parts of the store changed during the batch", True)
        tables = read_done(store_dir, fp, target)
        if not tables:
            return owed("no table was rendered from a store that holds parquet", True)
        write_receipt(store_dir, fp, target, tables=len(tables))
        return finished(True)
    finally:
        writer_lock.release("usda_writer")
        if work is not None:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    import argparse
    from updater import config
    ap = argparse.ArgumentParser(prog="python -m updater.usda_csv_batch")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--accept-gone", type=int, metavar="COUNT",
                   help=f"accept the COUNT new ids of {GONE} as gone, after a person looked at them")
    g.add_argument("--make-gone-baseline", nargs=2, metavar=("CENSUS_TSV", "COUNT"),
                   help=f"start {GONE} from a listing of tools/r2_object_census.py, with the COUNT that a person read")
    a = ap.parse_args()
    if a.make_gone_baseline:
        make_gone_baseline(config.source_dir(SOURCE), a.make_gone_baseline[0], int(a.make_gone_baseline[1]))
    else:
        accept_gone(config.source_dir(SOURCE), a.accept_gone)
