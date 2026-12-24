"""The first and last date of EVERY served CSV, read from the workstation's own blob store. Writes a plan, no catalogue.

WHY (F7, T0 step S11). Until T0 nothing refreshes start_date and end_date in the catalogue. After the final series/ copy
of S11 every served CSV is on this machine, so the true dates of all of them can be read without R2.

    python tools/selfhost/sweep_catalogue_dates.py sample --out DIR --n 20000     # files a second, and the time for all
    python tools/selfhost/sweep_catalogue_dates.py read   --out DIR               # every series; stop and start freely
    python tools/selfhost/sweep_catalogue_dates.py plan   --out DIR               # DIR/plan.tsv and DIR/summary.json
    python tools/selfhost/sweep_catalogue_dates.py fresh  --out DIR               # did a file change after the read?
    then: python tools/repair_catalogue_dates.py --plan DIR/plan.tsv (its dry run, a review, --apply)

WHAT IS NOT KEPT. A change of core/coverage_dates.py throws the whole memory away (`read`), and `plan` and `fresh` refuse
it. A file that could not be read is named in the plan and opened again by each `read`; a memory error stops the run.
The store must stand still: when its index changes during `read` or `fresh`, they say NOT DONE and exit 1.
MEMORY. The files that are held at one time are at most --budget-mb together, plus one file that is larger than one
process's share of it: such files are read one at a time over all processes.

READ TWICE. DIR/dates.db keeps the etag of each file it read. A second `read` asks the store's index for each etag and
opens only the files that changed. So the long run can be done days before T0, and S11 pays for the changed files only.
A later `read` also says how many series are NEW to it: those catalogued since the catalogue (or the copy) of the last
complete one. `plan` counts, for each source, how the dates move, and the files with no known value
column (named in DIR/no_value_column.txt): their dates count rows that can be empty. Run `fresh` just
before the repair is applied: exit 1 means `read` and `plan` again, because a newer file would get an older date.

AN OWED CSV is older than our data, and so are its dates. `plan --leave-out FILE` takes a list of ids (one full public id
on a line): their rows stand in the plan as "left out by the list", the repair never writes them, and their count for each
source is in the output, in summary.json and in the receipt of the repair. An id of the list that is no series of this
plan is named, because it leaves nothing out (not for the sources that this sweep never reads, see below). When their
CSVs are made: `read` again, and `plan` without the list.

It stops (exit 3) between two pages while a desktop pass runs (logs/local_heavy.lock); run it again to go on.

READ-ONLY on the store and the catalogue: the index is opened mode=ro, never through BlobStore, whose constructor opens
a write connection. The sources of the licence gate, and the series that are closed one by one
(SERIES_CARVEOUTS), are left out and are not named or counted here. The sources whose
dates have their own writer (DATA_THROUGH_FROM_D1: sec_edgar) are left out too.
"""
from __future__ import annotations

import argparse
import collections
import concurrent.futures as cf
import contextlib
import datetime as dt
import hashlib
import json
import multiprocessing as mp
import os
import random
import sqlite3
import sys
import threading
import time
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path, coverage_dates               # noqa: E402
from core import gen_denylist                               # noqa: E402
from core.sync_state_d1 import DATA_THROUGH_FROM_D1         # noqa: E402
from tools.repair_catalogue_dates import HEADER, LEFT_OUT, move, pass_runs  # noqa: E402

PAGE, BATCH, THREADS = 20_000, 200, 8
NO_CSV = "no CSV in the store"
UNREAD = "unreadable:"                                       # before the etag: open the file again
_w = {}


def _index(root: str) -> sqlite3.Connection:
    p = os.path.join(root, "index.db")
    if not os.path.exists(p):
        raise SystemExit(f"no blob store at {root}")
    wal = p + "-wal"                                         # immutable=1 does not see a write-ahead log
    quiet = not os.path.exists(wal) or os.path.getsize(wal) == 0
    return sqlite3.connect(f"file:{p}?mode=ro{'&immutable=1' if quiet else ''}", uri=True, timeout=60,
                           check_same_thread=False)  # plain-open: the blob store's index.db, mode=ro


def _stamp(root: str) -> list:
    """Size, time and first bytes of the index and of its write-ahead log. An empty log is the same as none."""
    out = []
    for name, head in (("index.db", 100), ("index.db-wal", 32)):
        p = os.path.join(root, name)
        try:
            st = os.stat(p)
            if st.st_size:
                with open(p, "rb") as fh:
                    out.append((st.st_size, st.st_mtime_ns, fh.read(head)))
                continue
        except FileNotFoundError:
            pass
        out.append(None)
    return out


def _still(root: str, stamp: list) -> bool:
    if _stamp(root) == stamp:
        return True
    print("NOT DONE: the index of the store changed during this run. Stop what writes to the store, then run it again.",
          flush=True)
    return False


def _code() -> str:
    """sha256 of the code that makes the dates."""
    with open(coverage_dates.__file__, "rb") as fh:
        return hashlib.sha256(fh.read().replace(b"\r\n", b"\n")).hexdigest()


def _open_series():
    """series_id -> may this tool read and name it?"""
    gate, own = gen_denylist.committed_gate(), set(DATA_THROUGH_FROM_D1)
    closed = {(s, c) for s, codes in gen_denylist.required_carveouts(gen_denylist._read_out()).items() for c in codes}

    def ok(sid: str) -> bool:
        p = sid.split(":")
        return p[0].lower() not in gate and p[0] not in own and (p[0], p[1] if len(p) > 1 else "") not in closed
    return ok


@contextlib.contextmanager
def _room(size: int):
    """Hold `size` bytes of this process's share; a file larger than the share waits for its turn over all processes."""
    if size > _w["share"]:
        with _w["large"]:
            yield
        return
    with _w["cond"]:
        _w["cond"].wait_for(lambda: _w["held"] + size <= _w["share"])
        _w["held"] += size
    try:
        yield
    finally:
        with _w["cond"]:
            _w["held"] -= size
            _w["cond"].notify_all()


def _start(root: str, share: int, large) -> None:
    import psutil                                                        # noqa: PLC0415
    if os.name == "nt":
        psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    _w.update(root=root, index=_index(root), share=share, large=large, held=0, cond=threading.Condition())


def _read(sid: str, sha: str) -> tuple:
    """(first, last, why, has a value column, bytes). A file that cannot be opened raises: the run stops."""
    known = 1
    with open(os.path.join(_w["root"], "objects", sha[:2], sha), "rb") as fh:
        size = os.fstat(fh.fileno()).st_size
        with _room(size):
            body = fh.read()
            try:
                known = int(coverage_dates.value_column(coverage_dates.header(body), sid) is not None)
                lo, hi, why = coverage_dates.span(body, coverage_dates.TIME_IN_KEY.get(sid.split(":", 1)[0]), sid)
            except MemoryError:                                          # says nothing about the file: stop
                raise
            except Exception as e:                                       # noqa: BLE001 - counted in the plan
                lo, hi, why = None, None, f"{coverage_dates.UNREADABLE} ({type(e).__name__})"
            del body
    return lo, hi, why, known, size


def _find(known: dict) -> tuple:
    """{series_id: etag we have} -> ({series_id: (sha256, etag)} in the store, [ids: file new, changed or gone])."""
    keys = {f"series/{urllib.parse.quote(s, safe='')}.csv": s for s in known}
    marks = ",".join("?" * len(keys))
    found = {keys[k]: (sha, etag) for k, sha, etag in _w["index"].execute(
        f"SELECT key, sha256, etag FROM blobs WHERE key IN ({marks})", list(keys))}
    return found, [s for s in known if known[s] != (found[s][1] if s in found else "")]


def _stale(known: dict) -> list:
    return _find({s: e and e.removeprefix(UNREAD) for s, e in known.items()})[1]


def _batch(known: dict) -> tuple:
    """-> ([(series_id, etag, first, last, why, has a value column)] of what `_find` names, files opened, bytes,
    the largest file, the peak memory of this process)."""
    import psutil                                                        # noqa: PLC0415
    found, stale = _find(known)
    todo = [s for s in stale if s in found]
    out = [(s, "", None, None, NO_CSV, 1) for s in stale if s not in found]
    with cf.ThreadPoolExecutor(THREADS) as ex:
        got = list(ex.map(lambda s: _read(s, found[s][0]), todo))
    out += [(s, UNREAD * (g[2] or "").startswith(coverage_dates.UNREADABLE) + found[s][1], *g[:4])
            for s, g in zip(todo, got)]
    m = psutil.Process().memory_info()
    return out, len(todo), sum(g[4] for g in got), max((g[4] for g in got), default=0), getattr(m, "peak_wset", m.rss)


def _dates_db(folder: str, renew: bool = False) -> sqlite3.Connection:
    os.makedirs(folder, exist_ok=True)
    con = sqlite3.connect(os.path.join(folder, "dates.db"))  # plain-open: this tool's own memory under --out
    con.execute("CREATE TABLE IF NOT EXISTS code(sha256 TEXT NOT NULL)")
    was, now = con.execute("SELECT sha256 FROM code").fetchone(), _code()
    if was and was[0] != now:
        if not renew:
            con.close()
            raise SystemExit("REFUSING: core/coverage_dates.py changed after the read; run `read` again")
        print("core/coverage_dates.py changed: every date in the memory is thrown away", flush=True)
        con.execute("DROP TABLE IF EXISTS dates")
        con.execute("DELETE FROM code")
        con.execute("PRAGMA user_version=0")
        was = None
    con.execute("CREATE TABLE IF NOT EXISTS dates(series_id TEXT PRIMARY KEY, etag TEXT NOT NULL, start_date TEXT, "
                "end_date TEXT, why TEXT, value_column INTEGER NOT NULL) WITHOUT ROWID")
    if not was:
        con.execute("INSERT INTO code VALUES (?)", (now,))
    con.commit()
    return con


def _pages(cat, sources=None):
    """Lists of series ids in primary-key order, without the sources that this sweep leaves out."""
    ok, last = _open_series(), ""
    while True:
        rows = [r[0] for r in cat.execute("SELECT series_id FROM series WHERE series_id > ? ORDER BY series_id LIMIT ?",
                                          (last, PAGE))]
        if not rows:
            return
        last = rows[-1]
        keep = [s for s in rows if ok(s) and (not sources or s.split(":", 1)[0] in sources)]
        if keep:
            yield keep


def _sample(cat, n: int, seed: int):
    top = cat.execute("SELECT MAX(rowid) FROM series").fetchone()[0]
    ok, ids = _open_series(), []
    for r in sorted(random.Random(seed).sample(range(1, top + 1), min(n, top))):
        row = cat.execute("SELECT series_id FROM series WHERE rowid=?", (r,)).fetchone()
        if row and ok(row[0]):
            ids.append(row[0])
    random.Random(seed).shuffle(ids)
    return [ids[i:i + PAGE] for i in range(0, len(ids), PAGE)], top


def _known(dates, ids: list) -> list:
    """[{series_id: etag we have, None when we never read it}], in batches."""
    out = []
    for i in range(0, len(ids), BATCH):
        part = ids[i:i + BATCH]
        marks = ",".join("?" * len(part))
        have = dict(dates.execute(f"SELECT series_id, etag FROM dates WHERE series_id IN ({marks})", part))
        out.append({s: have.get(s) for s in part})
    return out


def read(a, pages, total=None) -> int:
    dates = _dates_db(a.out, renew=True)
    was_complete = dates.execute("PRAGMA user_version").fetchone()[0]    # 1: a read of every source came to its end
    new = collections.Counter()
    n = opened = size = largest = peak = 0
    t0 = time.monotonic()
    share, stamp = a.budget_mb * 1_000_000 // a.procs, _stamp(a.store)
    if a.procs > 1:
        ctx = mp.get_context("spawn")
        pool = ctx.Pool(a.procs, _start, (a.store, share, ctx.Lock()))
        run = pool.imap_unordered
    else:
        pool, run = None, map
        _start(a.store, share, threading.Lock())
    try:
        for ids in pages:
            if pass_runs():
                print(f"STOPPED after {n:,} series: a desktop pass runs. Run it again to go on.", flush=True)
                return 3
            known = _known(dates, ids)
            new.update(s.split(":", 1)[0] for k in known for s, e in k.items() if e is None)
            for rows, files, nbytes, big, mem in run(_batch, known):
                dates.executemany("INSERT OR REPLACE INTO dates VALUES (?,?,?,?,?,?)", rows)
                opened, size, largest, peak = opened + files, size + nbytes, max(largest, big), max(peak, mem)
            dates.commit()
            if not _still(a.store, stamp):
                return 1
            n += len(ids)
            s = time.monotonic() - t0
            print(f"{n:,} series, {opened:,} files read, {size / 1e6:,.0f} MB, {n / s:,.0f} series/s, last {ids[-1][:60]}",
                  flush=True)
        bad = dates.execute("SELECT COUNT(*) FROM dates WHERE substr(etag, 1, ?)=?", (len(UNREAD), UNREAD)).fetchone()[0]
        if not total and not a.source:
            dates.execute("PRAGMA user_version=1")
            dates.commit()
    finally:
        if pool:
            pool.terminate()
        dates.close()
    s = time.monotonic() - t0
    print(f"largest file {largest / 1e6:,.1f} MB; most memory of one process {peak / 1e6:,.0f} MB; "
          f"{bad:,} files could not be read and are opened again by the next `read`")
    if total:
        print(f"SAMPLE: {n:,} series in {s:,.0f} s with {a.procs} processes, {opened:,} files opened. At this rate all "
              f"{total:,} rows take {total / (n / s) / 3600:.1f} h. Files already in the disk cache make it look faster.")
    if was_complete:
        print(f"NEW since the last complete read in {a.out}: {sum(new.values()):,} series {dict(new)}")
    print("DONE", flush=True)
    return 0


def fresh(a, cat) -> int:
    """Opens no file: compares the etags of the read with the store's index as it is now."""
    dates = _dates_db(a.out)
    stamp = _stamp(a.store)
    _w["index"] = _index(a.store)
    n, stale = 0, collections.Counter()
    for ids in _pages(cat, a.source):
        n += len(ids)
        for known in _known(dates, ids):
            stale.update(s.split(":", 1)[0] for s in _stale(known))
    dates.close()
    if not _still(a.store, stamp):
        return 1
    print(f"{n:,} series: {sum(stale.values()):,} new, changed or gone since the read {dict(stale)}")
    print("read and plan again" if stale else "FRESH: every date is that of the present file")
    return 1 if stale else 0


def _ids(path: str) -> tuple:
    """(set of the series ids in the file, sha256 of the file). A file that names nothing is an error, not an empty list."""
    try:
        with open(path, "rb") as fh:
            body = fh.read()
        lines = [ln.rstrip("\r") for ln in body.decode("utf-8-sig").split("\n")]
    except (OSError, UnicodeDecodeError) as e:
        raise SystemExit(f"REFUSING: the list {path} cannot be read ({type(e).__name__})") from None
    for n, ln in enumerate(lines, 1):
        if ln and not all(ln.partition(":")):
            raise SystemExit(f"REFUSING: line {n} of the list {path} is not a full public id (source:series)")
    ids = {ln for ln in lines if ln}
    if not ids:
        raise SystemExit(f"REFUSING: the list {path} is empty")
    return ids, hashlib.sha256(body).hexdigest()


def plan(a, cat) -> int:
    out_ids, out_sha = _ids(a.leave_out) if a.leave_out is not None else (set(), None)
    missing = set(out_ids)
    dates, named = _dates_db(a.out), coverage_dates.named_defects()
    today = dt.datetime.now(dt.timezone.utc).date()
    counts, no_column = collections.defaultdict(collections.Counter), collections.Counter()
    moved = collections.defaultdict(collections.Counter)
    tmp = os.path.join(a.out, "plan.tsv.part")
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh, \
            open(os.path.join(a.out, "no_value_column.txt"), "w", encoding="utf-8", newline="\n") as names:
        fh.write(HEADER + "\n")
        for ids in _pages(cat, a.source):
            span = (ids[0], ids[-1])
            old = {s: (x, y) for s, x, y in cat.execute(
                "SELECT series_id, start_date, end_date FROM series WHERE series_id BETWEEN ? AND ?", span)}
            got = {s: (x, y, w, v) for s, x, y, w, v in dates.execute(
                "SELECT series_id, start_date, end_date, why, value_column FROM dates "
                "WHERE series_id BETWEEN ? AND ?", span)}
            for sid in ids:
                lo, hi, why, column = got.get(sid, (None, None, "NOT READ", 1))
                if not column:
                    no_column[sid.split(":", 1)[0]] += 1
                    names.write(sid + "\n")
                if sid in out_ids:
                    why = LEFT_OUT
                    missing.discard(sid)
                if not why and sid in named:
                    why = coverage_dates.NAMED
                if not why and (lo, hi) == old[sid]:
                    why = "already right"
                why = why or coverage_dates.refusal((lo, hi), old[sid], today) or "change"
                counts[sid.split(":", 1)[0]][why] += 1
                if why == "change":
                    moved[sid.split(":", 1)[0]].update(move(old[sid], (lo, hi)))
                if why != "already right":
                    fh.write("\t".join([sid, *(v or "" for v in (*old[sid], lo, hi)), why]) + "\n")
    os.replace(tmp, os.path.join(a.out, "plan.tsv"))
    with open(os.path.join(a.out, "plan.tsv"), "rb") as fh:
        sha = hashlib.file_digest(fh, "sha256").hexdigest()
    all_ = sum(counts.values(), collections.Counter())
    left = {s: c[LEFT_OUT] for s, c in sorted(counts.items()) if c[LEFT_OUT]}
    ok = _open_series()
    missing = sorted(s for s in missing if ok(s))
    with open(os.path.join(a.out, "summary.json"), "w", encoding="utf-8") as fh:
        json.dump({"total": all_, "sources": counts, "moves": moved, "date_code_sha256": _code(), "files with no known value column": no_column, "plan_sha256": sha,
                   "left out": {"count": sum(left.values()), "sources": left, "list_sha256": out_sha,
                                "in the list but no series of this plan": missing},
                   "made_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                   "catalogue": a.catalog or catalog_path.catalog_path(), "store": a.store}, fh, indent=1, sort_keys=True)
    print(json.dumps(all_, indent=1))
    for source, c in sorted(moved.items()):
        print(f"  {source}: {dict(c)}")
    print(f"files with no known value column (their dates count empty rows too): {sum(no_column.values()):,} "
          f"{dict(no_column)}\nplan.tsv sha256 {sha}")
    print(f"{LEFT_OUT}: {sum(left.values()):,} series {left}")
    if missing:
        print(f"LOOK: {len(missing):,} ids of the list are no series of this plan, so they leave nothing out: "
              f"{missing[:20]}{' ... all are in summary.json' if len(missing) > 20 else ''}")
    dates.close()
    if all_["NOT READ"]:
        print(f"NOT COMPLETE: {all_['NOT READ']:,} series were not read; run `read` to its end first")
        return 1
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("what", choices=("sample", "read", "plan", "fresh"))
    ap.add_argument("--out", required=True)
    ap.add_argument("--store", help="default: the store that the origin serves")
    ap.add_argument("--catalog", help="a copy of the catalogue, before T0 only (default: the one of this process)")
    ap.add_argument("--source", action="append", help="read, plan: only this source (repeat it for more)")
    ap.add_argument("--leave-out", metavar="FILE", help="plan: a file of series ids whose dates stay as they are")
    ap.add_argument("--procs", type=int, default=6)
    ap.add_argument("--budget-mb", type=int, default=2_000, help="bytes of files held at one time, all processes")
    ap.add_argument("--n", type=int, default=20_000)
    ap.add_argument("--seed", type=int, default=20261223)
    a = ap.parse_args(argv)
    if a.leave_out is not None and a.what != "plan":
        ap.error("--leave-out is an option of `plan`")
    if a.store is None:
        from updater.blob import SELFHOST_BLOB_ROOT                      # noqa: PLC0415
        a.store = SELFHOST_BLOB_ROOT
    cat = catalog_path.connect_path(a.catalog or catalog_path.catalog_path(), write=False)
    try:
        if a.what == "plan":
            return plan(a, cat)
        if a.what == "fresh":
            return fresh(a, cat)
        if a.what == "sample":
            pages, top = _sample(cat, a.n, a.seed)
            return read(a, pages, top)
        return read(a, _pages(cat, a.source))
    finally:
        cat.close()


if __name__ == "__main__":
    sys.exit(main())
