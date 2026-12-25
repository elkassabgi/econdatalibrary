"""Make and send the files by year of the tables that are too large for one public file (core/year_files.py).

    python tools/year_files.py --round --apply --max-hours 2      # tools/run_local_heavy.ps1 starts this after each pass
    python tools/year_files.py --round                            # say what is owed; nothing is built
    python tools/year_files.py --id eurostat:migr_asyrescra       # build and check one table; nothing is sent

WHICH TABLES: configs/year_files.json. A table enters that file by a decision, because its form changes for the users: a
table that has a public file needs an entry in Source Changes first.

WHEN A TABLE IS OWED: its store file is not the one that its list was made from (md5 in the list). There is no debt to book
and none to clear, so a killed run or a lost state cannot forget a table. The oldest store file goes first.

A ROUND, for each owed table: build and check in <work> without a lock; then, under the writer lock of the machine, send the
new files, read them back, write the list, set the mark in the catalogue, and remove files that no living list names. The
store file must be the same before and after the build. One table that fails does not stop the others.

ONLY AFTER THE SWITCH: the round belongs to the server that owns the store. Before it, --apply does nothing.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shutil
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import catalog_path, csv_proof, cutover, year_files as yf  # noqa: E402
from tools import publish_local_crawl as plc  # noqa: E402
from updater import catalogue_marks, writer_lock  # noqa: E402

WORK = writer_lock.YEAR_FILES_WORK
FREE_GB = 50                           # free space that a build leaves on the disk of <work>
SEND_BYTES_S = 10e6                    # sending and reading back; slower than any disk here. It only sizes the time asked for


def source_of(series_id: str) -> tuple:
    """(paths, argument of read_parquet, key column, where) of the store file of the table."""
    from core.derive_csv import resolved_paths, whole_file_source      # noqa: PLC0415
    res, src, key, where = whole_file_source(series_id)
    return resolved_paths(res), src, key, where


class Md5s:
    """The md5 of the store files of each table, read again only when a name, a size or a time changed."""

    def __init__(self, path: str):
        self.path, self.known = path, plc.read_json(path)

    def of(self, sid: str, paths: list) -> str:
        now = yf.fingerprint(paths)
        if (self.known.get(sid) or [None])[0] != now:
            self.known[sid] = [now, yf.digest(paths)]
            plc.write_json(self.path, self.known)
        return self.known[sid][1]


def connect(spill: str):
    import duckdb                                                      # noqa: PLC0415
    os.makedirs(spill, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='6GB'")
    con.execute("PRAGMA threads=4")
    con.execute("SET preserve_insertion_order=false")
    con.execute(f"SET temp_directory={yf._q(spill)}")
    return con


def make(sid: str, work: str) -> tuple:
    """Build one table in an empty folder of <work>. Returns (folder, files, md5 of the store file, its fingerprint)."""
    paths, src, key, where = source_of(sid)
    size = sum(os.path.getsize(p) for p in paths)
    folder = os.path.join(work, "build")
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    free = shutil.disk_usage(folder).free
    if free < 20 * size + FREE_GB * 1e9:                               # the split, one file as text, its sort, the packed files
        raise yf.NotRight(f"{free / 1e9:.0f} GB are free for {work}: not enough for a store file of {size / 1e9:.1f} GB")
    before = yf.fingerprint(paths)
    md5 = yf.digest(paths)
    con = connect(os.path.join(folder, "spill"))
    try:
        files = yf.build(con, src, key, where, folder)
    finally:
        con.close()
    if yf.fingerprint(paths) != before:
        raise yf.NotRight("the store file changed during the build; the next round makes it again")
    return folder, files, md5, before


def _new_row(row: "tuple | None", sid: str, doc: dict) -> "tuple | None":
    """The new (metadata, start_date, end_date) of the catalogue row, or None when it says already what the list says."""
    if row is None:
        raise yf.NotRight(f"{sid} is not in the catalogue")
    meta = json.loads(row[0]) if row[0] else {}
    if not isinstance(meta, dict):
        raise yf.NotRight(f"{sid}: its metadata are not an object")
    if meta.get("year_files") is True and (row[1], row[2]) == (doc["value_start"], doc["value_end"]):
        return None
    return json.dumps({**meta, "year_files": True}, ensure_ascii=False), doc["value_start"], doc["value_end"]


def _read(path: str, sid: str) -> "tuple | None":
    con = catalog_path.connect_path(path, write=False, timeout=30.0)
    try:
        return con.execute("SELECT metadata, start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
    finally:
        con.close()


def refuse_unknown(path: str, sid: str) -> None:
    """A table without a catalogue row was taken out: nothing of it is built or sent again."""
    if _read(path, sid) is None:
        raise yf.NotRight(f"{sid} is not in the catalogue")


def marked(path: str, sid: str, doc: dict) -> bool:
    return _new_row(_read(path, sid), sid, doc) is None


def set_mark(path: str, sid: str, doc: dict) -> bool:
    """The mark `year_files` and the dates of the list, in the catalogue row. The other metadata stay. True = it changed.
    updater/catalogue_marks.py opens the catalogue for write, under the writer lock."""
    return catalogue_marks.write_row(path, sid, lambda row: _new_row(row, sid, doc))


def finish(store, sid: str, doc: dict, catalogue: str) -> None:
    """After the list is there: the mark, then the files that nobody can ask for any more. A mark without a list gives a 502."""
    changed, old = set_mark(catalogue, sid, doc), yf.not_needed(store, sid, plc.now_utc())
    for k in old:
        store.delete(k)
    print(f"{sid}: the catalogue row {'has the mark and the dates now' if changed else 'is as before'}; "
          f"{len(old)} old object(s) removed", flush=True)


def send(store, sid: str, folder: str, files: list, md5: str, exception: "str | None", catalogue: str) -> None:
    from core.derive_csv import _put_gzip_file_with_backoff            # noqa: PLC0415
    refuse_unknown(catalogue, sid)           # asked again, under the lock: the build takes long, and a removal can come in that time
    doc = yf.publish(store, sid, files, folder, plc.now_utc(), store_md5=md5, exception=exception, put=_put_gzip_file_with_backoff)
    finish(store, sid, doc, catalogue)


def one_round(a, store, gate, catalogue: str, todo: dict, deadline: float) -> int:
    md5s, before = Md5s(os.path.join(a.work, "md5.json")), plc.read_json(os.path.join(a.work, "status.json")).get("tables", {})
    status = {"measured_utc": plc.now_utc().isoformat(timespec="seconds"), "tables": {}}
    owed = []

    def failed(s: dict, e: BaseException) -> None:
        s.update(state="failed", why=f"{type(e).__name__}: {str(e)[:300]}")

    for sid, t in todo.items():
        s = status["tables"][sid] = {}
        try:
            refuse_unknown(catalogue, sid)
            paths = source_of(sid)[0]
            since = max(os.stat(p).st_mtime for p in paths)
            s.update(state="owed", since=dt.datetime.fromtimestamp(since, dt.timezone.utc).isoformat(timespec="seconds"))
            was = before.get(sid) or {}
            if was.get("state") in ("owed", "failed") and was.get("since"):
                s["since"] = min(s["since"], was["since"])             # a store file that changes each day must not set the time back
            doc = yf.read_list(store, sid)
            s.update(rows=(doc or {}).get("rows"), version=(doc or {}).get("version"))
            if not doc or doc.get("store_md5") != md5s.of(sid, paths) or doc.get("exception") != t.get("exception"):
                owed.append((s["since"], sid))
                continue
            s.update(state="current")
            if a.apply and (not marked(catalogue, sid, doc) or yf.not_needed(store, sid, plc.now_utc())):
                with gate.writing(60), catalog_path.write_session():   # another writer of the row can take the mark away
                    finish(store, sid, doc, catalogue)
        except plc.NotNow as e:                                        # its files are there; the row or the old files wait
            s.update(state="not marked", held=str(e)[:200])
        except (Exception, SystemExit) as e:                           # noqa: BLE001 - one table does not stop the others
            failed(s, e)
    for _since, sid in sorted(owed):
        s = status["tables"][sid]
        stop = plc.wait_until_free(deadline, os.path.join(a.work, "STOP"), gate.hours) if a.apply else "nothing was built (no --apply)"
        if stop:
            s["held"] = stop
            continue
        print(f"{sid}: owed since {s['since']}", flush=True)
        try:
            csv_proof.refuse_missing_for(sid, yf.BUCKET)               # before a long build; yf.publish asks again before the upload
            folder, files, md5, seen = make(sid, a.work)
            with gate.writing(60 + 2 * sum(f["bytes"] for f in files) / SEND_BYTES_S), catalog_path.write_session():
                if yf.fingerprint(source_of(sid)[0]) != seen:          # a pass can replace it while this waits for the lock
                    raise plc.NotNow("the store file changed after the build; the next round makes the files again")
                send(store, sid, folder, files, md5, todo[sid].get("exception"), catalogue)
            s.update(state="current", rows=sum(f["rows"] for f in files), sent=plc.now_utc().isoformat(timespec="seconds"))
        except plc.NotNow as e:                                        # built, not sent: the next round makes it again
            s["held"] = str(e)[:200]
        except (Exception, SystemExit) as e:                           # noqa: BLE001
            failed(s, e)
        finally:
            shutil.rmtree(os.path.join(a.work, "build"), ignore_errors=True)
    if a.apply:
        plc.write_json(os.path.join(a.work, "status.json"), status)
    for sid, s in status["tables"].items():
        print(f"{sid}: {s['state']}" + "".join(f"; {k} {s[k]}" for k in ("since", "held", "why") if s.get(k)), flush=True)
    return 1 if any(s["state"] == "failed" for s in status["tables"].values()) else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--round", action="store_true", help="all tables of configs/year_files.json")
    ap.add_argument("--id", help="build and check this one table; its files stay in <work>/build")
    ap.add_argument("--apply", action="store_true", help="with --round: build, send and mark")
    ap.add_argument("--max-hours", type=float, default=2.0, help="no table begins after this time")
    ap.add_argument("--work", default=WORK)
    a = ap.parse_args(argv)
    if bool(a.round) == bool(a.id) or (a.id and a.apply):
        ap.error("give --round, or --id without --apply")
    todo, cut = yf.tables(), cutover.is_cut_over()
    if a.apply and not cut:
        print("nothing to do: the files by year are made by the server that owns the store, after the switch")
        return 0
    os.makedirs(a.work, exist_ok=True)
    writer_lock.hold("year_files", "tools/year_files.py")
    plc.hang_limit(a.max_hours * 3600 + plc.HANG_GRACE_S)              # a build that hangs would keep the lock from each later round
    try:
        import psutil                                                  # noqa: PLC0415
        if os.name == "nt":
            psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    except Exception as e:                                             # noqa: BLE001
        print(f"priority not lowered ({type(e).__name__})")
    if a.id:
        _folder, files, md5, _seen = make(a.id, a.work)
        print(f"{a.id}: {len(files)} files, {sum(f['rows'] for f in files):,} rows, store file {md5}; not sent")
        return 0
    from updater import blob                                           # noqa: PLC0415
    if a.apply:
        blob.refuse_unless_live_checkout("tools/year_files.py")
    until = time.time() + a.max_hours * 3600
    gate = plc.Gate(cut, plc.Hours(plc.HOURS_FILE) if a.apply else None, until)
    return one_round(a, blob.csv_store(), gate, catalog_path.catalog_path(), todo, until)


if __name__ == "__main__":
    sys.exit(main())
