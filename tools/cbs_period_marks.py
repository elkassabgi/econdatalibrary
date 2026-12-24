#!/usr/bin/env python3
"""The frequency marks of cbs_nl (jobs/ingest_cbs_nl.py PERIOD_TYPES) for the files that were made before them.

  plain  makes configs/cbs_plain_period.json: the frequency of each table whose key keeps no mark.
  count  how many rows of each file have the key and the date of another row. Reads only.
  mark   writes MARKED COPIES of the tables that can be marked from their dates, without a new crawl. The files that are
         read are never changed; to put the copies in their place is a step of a person, after a review.

WHY "mark" MAY TRUST A DATE. It does not assume that 31 December is a year. For each table it reads CBS's own period list, gives
every code its date by the crawler's rule, and goes on only when
  * no date belongs to two frequencies,
  * every stored row without a mark has a date of that list, so a file that dates its quarters or months at their end, or that
    holds days or weeks, stops here,
  * the last quarter or month of a year stands in the file on ITS date (1 October, 1 December), so the row of 31 December is not
    that quarter or month,
  * the file has no known wrong dates (tools/cbs_x_code_tables.json) and no mark of a frequency yet.
A table that fails is named with the reason: it goes on the list of tables to crawl again. Every copy is read again and compared
with its source, row by row: the same dates, the same values, the same keys without the marks.

THE LIVE STORE (count and mark, --copy-to) is read by one short copy of one file at a time; everything else works on that copy,
which is deleted afterwards. A crawler may be writing there, and on Windows an open file makes its replace fail, also when the file
is open with FILE_SHARE_DELETE (measured 2026-12-24, Windows build 26300). So:
  * the copy asks Windows for a read-handle oplock: a process that wants to replace the file then waits, we are told, we close the
    file and leave the table out, and the replace goes on. `selftest` proves this on this disk, and each run proves it again first,
  * a file younger than 6 hours, and a table that the crawler is on (marker, checkpoint, temporary or young part file), is left
    out and named in <out>.skipped.tsv; the next run looks at it again,
  * it never opens a file there for writing.
Without --copy-to the tool refuses the live store. Every run is below normal priority, and before it starts and four times a second it
looks for the lock of a heavy pass, for QUIET_PYTHON and for the backup window (02:00 to 06:00 in Chicago), and ends at once.
Tables that were left out (busy, young, too large, no time left) are named in <out>.skipped.tsv and taken by the next run. That file
is written first with every table as "not reached": after a run that was ended, each table is in it or in the report (or in both, then
the report is right).
Both reports hold the size and the time (ns) of each source file as it was read: compare them with the file in the store before a
marked copy takes its place, because the table can have been crawled again since.

--lists is a folder with one <table>.json for each table: CBS's answer to /<table>/<period column>?$format=json.

  python tools/cbs_period_marks.py plain --lists F:/lists
  python tools/cbs_period_marks.py selftest --copy-to F:/one
  python tools/cbs_period_marks.py count --folder F:/copy/cbs_nl --out F:/count.tsv --max-hours 2
  python tools/cbs_period_marks.py mark --folder F:/copy/cbs_nl --lists F:/lists --out F:/marked --only 37230ned
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import shutil
import site
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
if sys.flags.no_user_site and site.getusersitepackages() not in sys.path:
    sys.path.append(site.getusersitepackages())          # python -I: pyarrow and duckdb of the workstation are in the user folder
from jobs import ingest_cbs_nl as cbs  # noqa: E402
from tools import publish_local_crawl as pub  # noqa: E402

MARK = ":period_type="
STOP_FILES = (os.path.join(os.path.dirname(os.path.dirname(pub.LIVE_DATA)), "logs", "local_heavy.lock"), pub.QUIET_FILE)
YOUNG_S = 6 * 3600
STOPPED = 75                         # the exit code of a run that ended because of a stop file; the next run goes on


class CannotMark(Exception):
    """This table must be crawled again; the text says why."""


class Skip(Exception):
    """This file is not read now; the text says why."""


def open_shared(path: str):
    """Open for reading so that another process can still rename or replace the file (FILE_SHARE_READ|WRITE|DELETE)."""
    if os.name != "nt":
        return open(path, "rb")
    import ctypes                                                     # noqa: PLC0415
    import msvcrt                                                     # noqa: PLC0415
    from ctypes import wintypes                                       # noqa: PLC0415
    create = ctypes.WinDLL("kernel32", use_last_error=True).CreateFileW
    create.restype = wintypes.HANDLE
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    h = create(path, 0x80000000, 0x7, None, 3, 0x08000000, None)      # GENERIC_READ, share all, OPEN_EXISTING, SEQUENTIAL_SCAN
    if h is None or h == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    return os.fdopen(msvcrt.open_osfhandle(h, os.O_RDONLY | os.O_BINARY), "rb")


HELD: list = []                      # the YieldingFile that is open now; watch_stop looks at it from its own thread
LOCK = threading.Lock()              # around the look and the close, so that no closed handle is asked
KEEP: list = []                      # memory that Windows may still write to
GIVE_WAY_S = 2.0                     # another process waits for us no longer than this, also when our reading hangs


class YieldingFile:
    """`f`: a file open for reading. wanted() says that another process wants to replace, rename or delete it, and waits until
    we close it. For this a second handle holds a read-handle oplock (FSCTL_REQUEST_OPLOCK); other readers do not break it."""

    def __init__(self, path: str):
        self.k = self.guard = None
        if os.name == "nt":
            self._ask(path)
        try:
            self.f = open_shared(path)
        except OSError:
            self._end()
            raise
        HELD.append(self)

    def _ask(self, path: str) -> None:
        import ctypes                                                 # noqa: PLC0415
        from ctypes import wintypes as w                              # noqa: PLC0415

        class Overlapped(ctypes.Structure):
            _fields_ = [("a", ctypes.c_void_p), ("b", ctypes.c_void_p), ("offset", ctypes.c_uint64), ("event", w.HANDLE)]

        k = self.k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.CreateFileW.restype = k.CreateEventW.restype = w.HANDLE
        k.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID, w.DWORD, w.DWORD, w.HANDLE]
        k.CreateEventW.argtypes = [w.LPVOID, w.BOOL, w.BOOL, w.LPCWSTR]
        k.DeviceIoControl.argtypes = [w.HANDLE, w.DWORD, w.LPVOID, w.DWORD, w.LPVOID, w.DWORD, w.LPVOID, w.LPVOID]
        k.WaitForSingleObject.argtypes, k.CloseHandle.argtypes = [w.HANDLE, w.DWORD], [w.HANDLE]
        h = k.CreateFileW(path, 0x80000000, 0x7, None, 3, 0x40000000, None)      # GENERIC_READ, share all, OPEN_EXISTING, OVERLAPPED
        if h is None or h == w.HANDLE(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        self.guard, self.event = h, k.CreateEventW(None, True, False, None)
        # version 1, 12 bytes, level READ + HANDLE, flag REQUEST. Windows writes into `over` and `answer` until the end: keep them.
        self.over, self.answer = Overlapped(event=self.event), ctypes.create_string_buffer(24)
        ask = (w.DWORD * 3)(1 | 12 << 16, 3, 1)
        done = k.DeviceIoControl(h, 0x90240, ask, 12, self.answer, 24, None, ctypes.byref(self.over))
        if done or ctypes.get_last_error() != 997:                    # ERROR_IO_PENDING = it is granted and waits for a break
            code = ctypes.get_last_error()
            k.CloseHandle(h), k.CloseHandle(self.event)
            self.guard = None
            raise OSError(f"no oplock, error {code}")

    def wanted(self) -> bool:
        return self.guard is not None and self.k.WaitForSingleObject(self.event, 0) == 0

    def _end(self) -> None:
        if self.guard is not None:
            self.k.CloseHandle(self.guard)
            self.guard = None
            if self.k.WaitForSingleObject(self.event, 5000) != 0:     # the request ends with its handle; only then free its memory
                KEEP.append((self.over, self.answer, self.event))
            else:
                self.k.CloseHandle(self.event)

    def __enter__(self):
        return self

    def __exit__(self, *_a) -> None:
        with LOCK:
            HELD.remove(self)
            try:
                self.f.close()
            finally:
                self._end()


def replace_works(folder: str) -> bool:
    """Can a file be replaced while YieldingFile holds it: is the reader told, and does the replace succeed after the close?
    On this disk, now."""
    a, b = os.path.join(folder, f"_probe_{os.getpid()}"), os.path.join(folder, f"_probe_{os.getpid()}.new")
    try:
        for p, x in ((a, b"old" * 100_000), (b, b"new")):
            with open(p, "wb") as fh:
                fh.write(x)
        failed = []

        def other():
            try:
                os.replace(b, a)
            except OSError as e:
                failed.append(e)
        t = threading.Thread(target=other, daemon=True)
        with YieldingFile(a) as y:
            if y.f.read(3) != b"old" or y.wanted():
                return False
            t.start()
            end = time.time() + 5
            while not y.wanted() and t.is_alive() and time.time() < end:
                time.sleep(0.01)
            if not y.wanted() or not t.is_alive():
                return False
        t.join(5)
        with open(a, "rb") as fh:
            return not t.is_alive() and not failed and fh.read() == b"new"
    except OSError:
        return False
    finally:
        for p in (a, b):
            with contextlib.suppress(FileNotFoundError):
                os.remove(p)


def why_not(path: str, names: dict, now: float) -> str:
    """Why this file is left out now, or ''. names: {file name: mtime} of its folder, listed just before."""
    tid = os.path.basename(path)[:-len(".parquet")]
    ok, why = pub.finished_cbs_nl(os.path.dirname(path), tid, set(names))
    if not ok:
        return why
    if any(n.startswith(tid + ".part") and now - t < YOUNG_S for n, t in names.items()):
        return "young part files"
    return "younger than 6 hours" if now - names.get(os.path.basename(path), now) < YOUNG_S else ""


@contextlib.contextmanager
def one_copy(path: str, box: str | None):
    """The path to compute on: a private copy that is deleted afterwards, or without `box` the file itself."""
    if not box:
        yield path
        return
    why = why_not(path, {e.name: e.stat().st_mtime for e in os.scandir(os.path.dirname(path)) if e.is_file()}, time.time())
    if why:
        raise Skip(why)
    dst = os.path.join(box, os.path.basename(path))
    try:
        try:
            src = YieldingFile(path)
        except OSError as e:                                          # the crawler has it, or it is gone
            raise Skip(f"it could not be opened ({type(e).__name__})") from e
        with src:
            st = os.fstat(src.f.fileno())
            with open(dst, "wb") as out:
                while part := src.f.read(4 << 20):
                    if src.wanted():
                        raise Skip("another process wanted to replace it while it was copied")
                    out.write(part)
        if os.path.getsize(dst) != st.st_size:
            raise Skip("the copy has another size")
        os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))
        yield dst
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.remove(dst)


def stop_wanted() -> str:
    """What asks this program to end, or ''."""
    return next((p for p in STOP_FILES if os.path.exists(p)), "") or ("the backup window" if pub.in_backup_window(pub.now_utc()) else "")


def on_live_disk(path: str) -> bool:
    return os.path.normcase(os.path.splitdrive(os.path.abspath(path))[0]) == os.path.normcase(os.path.splitdrive(pub.LIVE_DATA)[0])


def watch_stop() -> None:
    """End the whole process within a quarter of a second of a stop file: the calculation of one large table takes minutes. Each
    report line is flushed when its table is done, and a copy that is left is deleted by the next run. It also ends the process when
    another one waits longer than GIVE_WAY_S to replace the file that we hold: the end of a process closes its files."""
    def held_too_long(since: list) -> str:
        if not LOCK.acquire(timeout=GIVE_WAY_S):
            return "the close of a file of the store hangs"
        try:
            waits = any(y.wanted() for y in HELD)
        finally:
            LOCK.release()
        since[:] = (since or [time.monotonic()]) if waits else []
        return "another process waits for a file that we hold" if since and time.monotonic() - since[0] > GIVE_WAY_S else ""

    def look():
        since: list = []
        while True:
            p = stop_wanted() or held_too_long(since)
            if p:
                try:
                    print(f"ENDED: {p}", flush=True)
                finally:                                              # also when nobody reads the output any more
                    os._exit(STOPPED)
            time.sleep(0.25)
    threading.Thread(target=look, daemon=True).start()


def below_normal() -> None:
    if os.name == "nt":
        import ctypes                                                 # noqa: PLC0415
        k = ctypes.WinDLL("kernel32")
        k.GetCurrentProcess.restype = ctypes.c_void_p
        if not k.SetPriorityClass(ctypes.c_void_p(k.GetCurrentProcess()), 0x4000):
            raise SystemExit("REFUSING: the priority could not be lowered")


class Titles(dict):
    """A saved period list, in the form that the crawler's rules read."""
    failed = False
    table_id = ""


def read_list(folder: str, tid: str) -> Titles | None:
    try:
        with open(os.path.join(folder, f"{tid}.json"), encoding="utf-8") as fh:
            rows = json.load(fh).get("value") or []
    except (OSError, ValueError, AttributeError):
        return None
    out = Titles({str(r["Key"]).strip(): r.get("Title") for r in rows if r.get("Key") is not None})
    out.table_id = tid
    return out or None


def make_plain(lists: str, out: str) -> dict:
    """{family: [tables]}. A table without a list or without one dated period is named, not guessed."""
    tables, without = {}, []
    for name in sorted(os.listdir(lists)):
        if not name.endswith(".json"):
            continue
        tid = name[:-5]
        titles = read_list(lists, tid)
        fams = cbs.period_families(titles) if titles else []
        if fams:
            tables.setdefault(fams[0], []).append(tid)
        else:
            without.append(tid)
    doc = {"what": "cbs_nl: the frequency of each table whose key has no mark (jobs/ingest_cbs_nl.py plain_family). Made from CBS's "
                   "period lists of 2026-12-23 with tools/cbs_period_marks.py plain. Never change the entry of a table that is held: "
                   "its key would get another meaning.",
           "tables": {f: tables[f] for f in cbs.PERIOD_TYPES if f in tables}}
    text = json.dumps(doc, indent=1)
    with open(out + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text + "\n")
    os.replace(out + ".tmp", out)
    return {"tables": {f: len(v) for f, v in doc["tables"].items()}, "without": without}


def dates_of(titles: Titles) -> dict:
    """{date: family} of a period list. CannotMark when a date belongs to two frequencies."""
    out = {}
    for code in titles:
        d, tag = cbs.resolve_period(code, titles)
        fam = cbs.period_family(code, d, tag, titles)
        if fam and out.setdefault(d, fam) != fam:
            raise CannotMark(f"{d} belongs to {out[d]} and to {fam}")
    return out


def _last_part(titles: Titles, dates: dict, plain_fams: set) -> dict:
    """{family: its dates that are the last part of a year}, for the families that have such a part."""
    first = {"MM": (12, 1), "KW": (10, 1), "HJ": (7, 1)}
    return {f: {d for d, x in dates.items() if x == f and (d.month, d.day) == first[f]} for f in plain_fams if f in first}


def chunks(f, n: int):
    """The rows of a parquet file in tables of exactly n rows (the last one smaller), whatever its row groups are."""
    import pyarrow as pa                                              # noqa: PLC0415
    rest = f.schema_arrow.empty_table()
    for b in f.iter_batches(batch_size=n):
        rest = pa.concat_tables([rest, pa.Table.from_batches([b], schema=f.schema_arrow)])
        while rest.num_rows >= n:
            yield rest.slice(0, n)
            rest = rest.slice(n)
    if rest.num_rows:
        yield rest


def mark(src: str, dst: str, tid: str, titles: Titles, listed: dict) -> dict:
    """Write the marked copy of one table and prove it. {"rows", "marked": {family: rows}}; CannotMark and no file otherwise."""
    import pyarrow.parquet as pq                                      # noqa: PLC0415
    with pq.ParquetFile(src) as f:                                    # closed on every way out: the copy is deleted afterwards
        return _mark(f, src, dst, tid, titles, listed)


def _mark(f, src: str, dst: str, tid: str, titles: Titles, listed: dict) -> dict:
    import pyarrow as pa                                              # noqa: PLC0415
    import pyarrow.compute as pc                                      # noqa: PLC0415
    import pyarrow.parquet as pq                                      # noqa: PLC0415
    if tid in listed and pub.file_rule(src) < pub.load_made_up()["rule"]:
        raise CannotMark("the file has known wrong dates")
    if cbs.held_plain_family(src):
        raise CannotMark("the file names its frequency without a mark already")
    dates = dates_of(titles)
    fams = cbs.period_families(titles)
    if len(fams) < 2:
        raise CannotMark("one frequency only")
    plain = cbs.plain_family(tid, src, fams)

    def bare(keys):
        """Rows without any mark of their period: the ones that the rule is about."""
        return pc.invert(pc.or_(pc.match_substring(keys, ":period_"), pc.match_substring(keys, cbs.SE_TAG)))
    found: dict = {}
    if f.schema_arrow.names != pub.COLUMNS:
        raise CannotMark(f"columns {f.schema_arrow.names}")
    for b in f.iter_batches(columns=["series_key", "obs_date"], batch_size=1 << 20):
        keys = b.column(0)
        if keys.null_count or pc.any(pc.match_substring(keys, MARK)).as_py():
            raise CannotMark("an empty key, or a mark of a frequency already")
        for c in pc.value_counts(b.column(1).filter(bare(keys))).to_pylist():
            found[c["values"]] = found.get(c["values"], 0) + c["counts"]
    strange = sorted((str(d) for d in found if d not in dates))
    if strange:
        raise CannotMark(f"{sum(n for d, n in found.items() if d not in dates):,} rows on {len(strange)} dates that CBS's list does not "
                         f"give: {', '.join(strange[:5])}")
    if len({dates[d] for d in found}) < 2:
        raise CannotMark("the file holds one frequency only")
    for fam, last in _last_part(titles, dates, {dates[d] for d in found}).items():
        if last and not last & set(found):
            raise CannotMark(f"no row on the date of the last {fam} of a year: it may stand on 31 December")
    marked: dict = {}
    tmp = dst + ".tmp"
    meta = {**(f.schema_arrow.metadata or {}), b"cbs_plain_period": plain.encode(),
            b"cbs_marked_from_dates": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").encode()}
    others = {fam: pa.array([d for d, x in dates.items() if x == fam], pa.date32()) for fam in fams if fam != plain}
    with pq.ParquetWriter(tmp, f.schema_arrow.with_metadata(meta), compression="zstd") as w:
        for b in f.iter_batches(batch_size=1 << 20):
            keys, d = b.column(0), b.column(1)
            free = bare(keys)
            for fam, days in others.items():
                here = pc.and_(free, pc.fill_null(pc.is_in(d, value_set=days), False))
                n = pc.sum(here.cast("int64")).as_py() or 0
                if n:
                    marked[fam] = marked.get(fam, 0) + n
                    keys = pc.if_else(here, pc.replace_substring_regex(keys, r":([^:]*)$", rf"{MARK}{fam}:\1"), keys)
            w.write_table(pa.Table.from_arrays([keys, d, b.column(2)], schema=f.schema_arrow))
    f.close()
    want = {fam: sum(n for d, n in found.items() if dates[d] == fam) for fam in others}
    with pq.ParquetFile(src) as a, pq.ParquetFile(tmp) as z:
        rows = _prove(a, z, tid, tmp, marked, want)
    shutil.copystat(src, tmp)            # the crawler and the publish tool read the age of the file: the data are as old as before
    os.replace(tmp, dst)
    return {"rows": rows, "marked": marked, "plain": plain}


def _prove(a, z, tid: str, tmp: str, marked: dict, want: dict) -> int:
    """The rows of the copy z are those of the source a, but for the marks, and each frequency has the rows it must have."""
    import pyarrow.compute as pc                                      # noqa: PLC0415
    rows, seen = 0, {}
    for x, y in zip(chunks(a, 1 << 18), chunks(z, 1 << 18), strict=True):
        clean = pc.replace_substring_regex(y.column(0), MARK + "[^:]*", "")
        if x.num_rows != y.num_rows or not (x.column(0).equals(clean) and x.column(1).equals(y.column(1))
                                            and pc.all(pc.or_(pc.fill_null(pc.equal(x.column(2), y.column(2)), False), pc.and_(
                                                pc.is_null(x.column(2), nan_is_null=True), pc.is_null(y.column(2), nan_is_null=True)))).as_py()):
            raise RuntimeError(f"{tid}: the copy differs from its source - {tmp} is left for a look")
        rows += x.num_rows
        for fam in want:
            seen[fam] = seen.get(fam, 0) + (pc.sum(pc.match_substring(y.column(0), f"{MARK}{fam}:").cast("int64")).as_py() or 0)
    if rows != a.metadata.num_rows or rows != z.metadata.num_rows or seen != {k: want[k] for k in seen} or marked != {k: n for k, n in want.items() if n}:
        raise RuntimeError(f"{tid}: the counts differ (rows {rows}, marked {marked}, expected {want}) - {tmp} is left for a look")
    return rows


def tables_of(a) -> list:
    """[(table, path, bytes)], the smallest file first."""
    only = {x.strip() for x in (a.only or "").split(",") if x.strip()}
    out = []
    for e in os.scandir(a.folder):
        if e.is_file() and e.name.endswith(".parquet") and ".part" not in e.name and (not only or e.name[:-8] in only):
            out.append((e.stat().st_size, e.name[:-8], e.path))
    return [(t, p, s) for s, t, p in sorted(out)]


def done_before(path: str) -> set:
    if not os.path.exists(path):
        return set()
    with open(path, encoding="utf-8") as fh:
        return {ln.split("\t")[0] for ln in fh}


def write_skipped(report: str, skipped: dict) -> None:
    path = report + ".skipped.tsv"
    with open(path + ".tmp", "w", encoding="utf-8") as fh:            # whole or not at all: the watch can end the run here
        fh.writelines(f"{t}\t{why}\n" for t, why in skipped.items())
    os.replace(path + ".tmp", path)


def no_time_left(end: float, skipped: dict) -> bool:
    """The time is over: every table that is still "not reached" gets that reason."""
    if time.time() <= end:
        return False
    skipped.update({t: "no time left" for t, why in skipped.items() if why == "not reached"})
    return True


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("what", choices=("plain", "selftest", "count", "mark"))
    ap.add_argument("--copy-to", help="an own folder for one copy at a time; needed for the live store")
    ap.add_argument("--lists")
    ap.add_argument("--folder")
    ap.add_argument("--out")
    ap.add_argument("--only")
    ap.add_argument("--max-hours", type=float, default=2.0)
    ap.add_argument("--max-rows", type=int, default=0, help="count: leave tables with more rows out")
    ap.add_argument("--max-mb", type=float, default=0, help="leave larger files out, before they are copied")
    ap.add_argument("--mem-gb", type=int, default=16)
    ap.add_argument("--threads", type=int, default=8)
    a = ap.parse_args(argv)
    if a.what == "plain":
        r = make_plain(a.lists, a.out or cbs.PLAIN_FILE)
        print(json.dumps(r["tables"]), f"without a dated period: {len(r['without'])} {' '.join(r['without'][:40])}")
        return 0
    if a.what == "selftest":
        if not a.copy_to or on_live_disk(a.copy_to):
            ap.error("--copy-to is needed, and it must be on another disk than the live store")
        os.makedirs(a.copy_to, exist_ok=True)
        ok = replace_works(a.copy_to)
        print("a file can be replaced while it is read: " + ("YES" if ok else "NO"))
        return 0 if ok else 1
    if not a.folder or not a.out or (a.what == "mark" and not a.lists):
        ap.error("--folder and --out are needed, and --lists for mark")
    end, bad, box, skipped = time.time() + a.max_hours * 3600, 0, None, {}
    if on_live_disk(a.out) or a.copy_to and on_live_disk(a.copy_to):
        ap.error("--copy-to and --out must be on another disk than the live store")
    if on_live_disk(a.folder) and not a.copy_to:
        ap.error("the live store is read with --copy-to only")
    if a.what == "mark" and os.path.abspath(a.out) == os.path.abspath(a.folder):
        ap.error("--out must be another folder: the source files are never changed")
    if stop_wanted():
        print(f"NOT STARTED: {stop_wanted()}")
        return STOPPED
    below_normal()
    watch_stop()
    if a.copy_to:
        box = os.path.join(a.copy_to, "cbs_period_marks_one")
        shutil.rmtree(box, ignore_errors=True)
        os.makedirs(box)
        if not replace_works(box):
            print("REFUSING: on this disk a file cannot be replaced while it is read")
            return 1

    def look_at_size(size: int) -> None:
        if a.max_mb and size > a.max_mb * 1e6:
            raise Skip(f"over {a.max_mb:g} MB")
    if a.what == "count":
        import pyarrow.parquet as pq                                  # noqa: PLC0415
        done = done_before(a.out)
        todo = [x for x in tables_of(a) if x[0] not in done]
        skipped = {t: "not reached" for t, _p, _s in todo}
        write_skipped(a.out, skipped)
        con, spill = pub._duck(box or os.path.dirname(os.path.abspath(a.out)), a.mem_gb, a.threads)
        try:
            with open(a.out, "a", encoding="utf-8") as fh:
                for tid, path, size in todo:
                    if no_time_left(end, skipped):
                        break
                    try:
                        look_at_size(size)
                        with one_copy(path, box) as f:
                            with pq.ParquetFile(f) as g:
                                rows = g.metadata.num_rows
                            if a.max_rows and rows > a.max_rows:
                                raise Skip(f"{rows} rows, over the limit of {a.max_rows}")
                            st = os.stat(f)                           # size and time are those of the source
                            n = pub.doubled(con, f)
                    except Skip as e:
                        skipped[tid] = str(e)
                        write_skipped(a.out, skipped)
                        continue
                    fh.write(f"{tid}\t{rows}\t{n}\t{st.st_size}\t{st.st_mtime_ns}\n")
                    fh.flush()
                    del skipped[tid]
                    bad += bool(n)
        finally:
            con.close()
            shutil.rmtree(spill, ignore_errors=True)
        write_skipped(a.out, skipped)
        print(f"files with doubled rows in this run: {bad}; skipped: {len(skipped)}; list: {a.out}")
        return 0
    os.makedirs(a.out, exist_ok=True)
    report, listed = os.path.join(a.out, "_marks.tsv"), pub.load_made_up()["tables"]
    done, ok = done_before(report), 0
    todo = [x for x in tables_of(a) if x[0] not in done]
    skipped = {t: "not reached" for t, _p, _s in todo}
    write_skipped(report, skipped)
    with open(report, "a", encoding="utf-8") as fh:
        for tid, path, size in todo:
            if no_time_left(end, skipped):
                break
            mtime = 0
            titles = read_list(a.lists, tid)
            if titles is not None and len(cbs.period_families(titles)) < 2:
                del skipped[tid]                                      # one frequency: no mark is needed
                continue
            try:
                if titles is None:
                    raise CannotMark("no period list")
                look_at_size(size)
                with one_copy(path, box) as f:
                    size, mtime = os.path.getsize(f), os.stat(f).st_mtime_ns          # of the bytes that are read
                    r = mark(f, os.path.join(a.out, f"{tid}.parquet"), tid, titles, listed)
                line, ok = f"MARKED\t{r['rows']}\t{r['plain']}\t{json.dumps(r['marked'])}", ok + 1
            except CannotMark as e:
                line, bad = f"CRAWL AGAIN\t{e}", bad + 1
            except Skip as e:
                skipped[tid] = str(e)
                write_skipped(report, skipped)
                continue
            fh.write(f"{tid}\t{size}\t{mtime}\t{line}\n")
            fh.flush()
            del skipped[tid]
    write_skipped(report, skipped)
    print(f"marked {ok}, to crawl again {bad}, skipped {len(skipped)}; list: {report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
