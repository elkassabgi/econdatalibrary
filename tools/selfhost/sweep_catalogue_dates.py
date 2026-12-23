"""The first and last date of EVERY served CSV, read from the workstation's own blob store. Writes a plan, no catalogue.

WHY (F7, T0 step S11). Until T0 nothing refreshes start_date and end_date in the catalogue. After the final series/ copy
of S11 every served CSV is on this machine, so the true dates of all of them can be read without R2.

    python tools/selfhost/sweep_catalogue_dates.py sample --out DIR --n 20000     # files a second, and the time for all
    python tools/selfhost/sweep_catalogue_dates.py read   --out DIR               # every series; stop and start freely
    python tools/selfhost/sweep_catalogue_dates.py plan   --out DIR               # DIR/plan.tsv and DIR/summary.json
    python tools/selfhost/sweep_catalogue_dates.py fresh  --out DIR               # did a file change after the read?
    then: python tools/repair_catalogue_dates.py --plan DIR/plan.tsv (its dry run, a review, --apply)

READ TWICE. DIR/dates.db keeps the etag of each file it read. A second `read` asks the store's index for each etag and
opens only the files that changed. So the long run can be done days before T0, and S11 pays for the changed files only.
A later `read` also says how many series are NEW to it: those catalogued since the catalogue (or the copy) of the last
complete one. `plan` counts the files with no known value column: their dates count rows that can be empty. Run `fresh` just
before the repair is applied: exit 1 means `read` and `plan` again, because a newer file would get an older date.
It stops (exit 3) between two pages while a desktop pass runs (logs/local_heavy.lock); run it again to go on.

READ-ONLY on the store and the catalogue: the index is opened mode=ro, never through BlobStore, whose constructor opens
a write connection. The sources of the licence gate are left out and are not named or counted here. The sources whose
dates have their own writer (DATA_THROUGH_FROM_D1: sec_edgar) are left out too.
"""
from __future__ import annotations

import argparse
import collections
import concurrent.futures as cf
import datetime as dt
import hashlib
import json
import multiprocessing as mp
import os
import random
import sqlite3
import sys
import time
import urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalog_path, coverage_dates               # noqa: E402
from core.gen_denylist import committed_gate                # noqa: E402
from core.sync_state_d1 import DATA_THROUGH_FROM_D1         # noqa: E402
from tools.repair_catalogue_dates import HEADER, pass_runs  # noqa: E402

PAGE, BATCH, THREADS = 20_000, 200, 8
NO_CSV = "no CSV in the store"
_w = {}


def _index(root: str) -> sqlite3.Connection:
    p = os.path.join(root, "index.db")
    if not os.path.exists(p):
        raise SystemExit(f"no blob store at {root}")
    wal = p + "-wal"                                         # immutable=1 does not see a write-ahead log
    quiet = not os.path.exists(wal) or os.path.getsize(wal) == 0
    return sqlite3.connect(f"file:{p}?mode=ro{'&immutable=1' if quiet else ''}", uri=True, timeout=60,
                           check_same_thread=False)


def _start(root: str) -> None:
    import psutil                                                        # noqa: PLC0415
    if os.name == "nt":
        psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    _w["root"], _w["index"] = root, _index(root)


def _read(sid: str, sha: str) -> tuple:
    """(first, last, why, has a value column, bytes). A file that cannot be opened raises: the run stops."""
    with open(os.path.join(_w["root"], "objects", sha[:2], sha), "rb") as fh:
        body = fh.read()
    known = 1
    try:
        known = int(coverage_dates.value_column(coverage_dates.header(body), sid) is not None)
        lo, hi, why = coverage_dates.span(body, coverage_dates.TIME_IN_KEY.get(sid.split(":", 1)[0]), sid)
    except Exception as e:                                               # noqa: BLE001 - counted in the plan
        lo, hi, why = None, None, f"{coverage_dates.UNREADABLE} ({type(e).__name__})"
    return lo, hi, why, known, len(body)


def _find(known: dict) -> tuple:
    """{series_id: etag we have} -> ({series_id: (sha256, etag)} in the store, [ids: file new, changed or gone])."""
    keys = {f"series/{urllib.parse.quote(s, safe='')}.csv": s for s in known}
    marks = ",".join("?" * len(keys))
    found = {keys[k]: (sha, etag) for k, sha, etag in _w["index"].execute(
        f"SELECT key, sha256, etag FROM blobs WHERE key IN ({marks})", list(keys))}
    return found, [s for s in known if known[s] != (found[s][1] if s in found else "")]


def _stale(known: dict) -> list:
    return _find(known)[1]


def _batch(known: dict) -> tuple:
    """-> ([(series_id, etag, first, last, why, has a value column)] of what `_find` names, files opened, bytes)."""
    found, stale = _find(known)
    todo = [s for s in stale if s in found]
    out = [(s, "", None, None, NO_CSV, 1) for s in stale if s not in found]
    with cf.ThreadPoolExecutor(THREADS) as ex:
        got = list(ex.map(lambda s: _read(s, found[s][0]), todo))
    out += [(s, found[s][1], *g[:4]) for s, g in zip(todo, got)]
    return out, len(todo), sum(g[4] for g in got)


def _dates_db(folder: str) -> sqlite3.Connection:
    os.makedirs(folder, exist_ok=True)
    con = sqlite3.connect(os.path.join(folder, "dates.db"))
    con.execute("CREATE TABLE IF NOT EXISTS dates(series_id TEXT PRIMARY KEY, etag TEXT NOT NULL, start_date TEXT, "
                "end_date TEXT, why TEXT, value_column INTEGER NOT NULL) WITHOUT ROWID")
    return con


def _pages(cat, sources=None):
    """Lists of series ids in primary-key order, without the sources that this sweep leaves out."""
    gate, own, last = committed_gate(), set(DATA_THROUGH_FROM_D1), ""
    while True:
        rows = [r[0] for r in cat.execute("SELECT series_id FROM series WHERE series_id > ? ORDER BY series_id LIMIT ?",
                                          (last, PAGE))]
        if not rows:
            return
        last = rows[-1]
        keep = [s for s in rows if (p := s.split(":", 1)[0]).lower() not in gate and p not in own
                and (not sources or p in sources)]
        if keep:
            yield keep


def _sample(cat, n: int, seed: int):
    top = cat.execute("SELECT MAX(rowid) FROM series").fetchone()[0]
    gate, own = committed_gate(), set(DATA_THROUGH_FROM_D1)
    ids = []
    for r in sorted(random.Random(seed).sample(range(1, top + 1), min(n, top))):
        row = cat.execute("SELECT series_id FROM series WHERE rowid=?", (r,)).fetchone()
        if row and (p := row[0].split(":", 1)[0]).lower() not in gate and p not in own:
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
    dates = _dates_db(a.out)
    was_complete = dates.execute("PRAGMA user_version").fetchone()[0]    # 1: a read of every source came to its end
    new = collections.Counter()
    n = opened = size = 0
    t0 = time.monotonic()
    if a.procs > 1:
        pool = mp.get_context("spawn").Pool(a.procs, _start, (a.store,))
        run = pool.imap_unordered
    else:
        pool, run = None, map
        _start(a.store)
    try:
        for ids in pages:
            if pass_runs():
                print(f"STOPPED after {n:,} series: a desktop pass runs. Run it again to go on.", flush=True)
                return 3
            known = _known(dates, ids)
            new.update(s.split(":", 1)[0] for k in known for s, e in k.items() if e is None)
            for rows, files, nbytes in run(_batch, known):
                dates.executemany("INSERT OR REPLACE INTO dates VALUES (?,?,?,?,?,?)", rows)
                opened, size = opened + files, size + nbytes
            dates.commit()
            n += len(ids)
            s = time.monotonic() - t0
            print(f"{n:,} series, {opened:,} files read, {size / 1e6:,.0f} MB, {n / s:,.0f} series/s, last {ids[-1][:60]}",
                  flush=True)
        if not total and not a.source:
            dates.execute("PRAGMA user_version=1")
            dates.commit()
    finally:
        if pool:
            pool.terminate()
        dates.close()
    s = time.monotonic() - t0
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
    _w["index"] = _index(a.store)
    n, stale = 0, collections.Counter()
    for ids in _pages(cat, a.source):
        n += len(ids)
        for known in _known(dates, ids):
            stale.update(s.split(":", 1)[0] for s in _stale(known))
    dates.close()
    print(f"{n:,} series: {sum(stale.values()):,} new, changed or gone since the read {dict(stale)}")
    print("read and plan again" if stale else "FRESH: every date is that of the present file")
    return 1 if stale else 0


def plan(a, cat) -> int:
    dates, named = _dates_db(a.out), coverage_dates.named_defects()
    today = dt.datetime.now(dt.timezone.utc).date()
    counts, no_column = collections.defaultdict(collections.Counter), collections.Counter()
    tmp = os.path.join(a.out, "plan.tsv.part")
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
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
                no_column[sid.split(":", 1)[0]] += not column
                if not why and sid in named:
                    why = coverage_dates.NAMED
                if not why and (lo, hi) == old[sid]:
                    why = "already right"
                why = why or coverage_dates.refusal((lo, hi), old[sid], today) or "change"
                counts[sid.split(":", 1)[0]][why] += 1
                if why != "already right":
                    fh.write("\t".join([sid, *(v or "" for v in (*old[sid], lo, hi)), why]) + "\n")
    os.replace(tmp, os.path.join(a.out, "plan.tsv"))
    with open(os.path.join(a.out, "plan.tsv"), "rb") as fh:
        sha = hashlib.file_digest(fh, "sha256").hexdigest()
    no_column = +no_column
    all_ = sum(counts.values(), collections.Counter())
    with open(os.path.join(a.out, "summary.json"), "w", encoding="utf-8") as fh:
        json.dump({"total": all_, "sources": counts, "files with no known value column": no_column, "plan_sha256": sha,
                   "made_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                   "catalogue": a.catalog or catalog_path.catalog_path(), "store": a.store}, fh, indent=1, sort_keys=True)
    print(json.dumps(all_, indent=1))
    print(f"files with no known value column (their dates count empty rows too): {sum(no_column.values()):,} "
          f"{dict(no_column)}\nplan.tsv sha256 {sha}")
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
    ap.add_argument("--procs", type=int, default=6)
    ap.add_argument("--n", type=int, default=20_000)
    ap.add_argument("--seed", type=int, default=20261223)
    a = ap.parse_args(argv)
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
