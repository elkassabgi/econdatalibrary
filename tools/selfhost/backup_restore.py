"""Backup, restore and restore PROOF for the self-hosted econ service (T0 plan item B7; S7c is its first live run).

WHAT A BACKUP SET HOLDS (one folder, <root>/set-<UTC stamp>-<kind>/):
  catalogue.sqlite    the catalogue build
  state.sqlite        the updater's state database
  blob_index.sqlite   the blob store's index: the ONLY place that maps a key to its content file
  extra_<name>.sqlite any other SQLite database given with --extra (for example a user database kept on this
                      machine). The self-hosted origin itself holds NO user data: wrangler.origin.toml has no USERS
                      binding; accounts, keys and page views stay in the family's cloud database at the edge.
  files/              the statcan lane's three sidecars, the licence-removal log and, on request, the statcan parquets
  files/value_check.* the record of the daily value check (updater/value_check.py). After the cutover the folder
                      value_check beside state.db is its only copy, and without it no lost value is seen. restore puts
                      the files back under their own names in files/value_check/. When the folder or one of the two
                      files that must be there is missing, the backup is still made; it says so loudly, and status is
                      an alarm until a set has them. (baseline.prev is there only after the second saved check.)
  files/<kind>.<source>.*  single files of the parquet store that nobody can make again exactly, by fixed name
                      (STORE_FILES): publisher_list = the publisher's list of tables that a source was read from;
                      split_map = the recorded choice that cuts a table into its public parts, without which no CSV of a
                      part can be made; shard_parents = the parents of the parts of a table. restore puts each back as
                      files/clean_full/<source>/<its own name>. One that is missing, damaged or empty is not in the set;
                      it is loud like an entry of the next two folders that cannot be saved (left_out, an alarm).
  files/superseded.*  the replaced editions that later builds keep in <data>/_superseded/ (not served), and
  files/unrecorded.*  the notes of passes that died, in unrecorded/ beside state.db (updater/unrecorded.py). A run writes
                      state and notes under the writer lock, so with --live after the cutover both are of one moment.
                      Of these two folders each file is in the set, numbered. The manifest has its sha256 and its path;
                      restore puts it back under that path in files/_superseded/ and files/unrecorded/. No such folder,
                      or an empty one, is normal: nothing is said. (Only when the last set had replaced editions and
                      now there are none, one line says so: nothing deletes them.) An entry that cannot be saved
                      (it cannot be read, it is a link) does not cost the night its databases: the set is made
                      without it, the manifest names it (left_out), the run says so loudly, status is an alarm
                      until a set has every file, and restore names what the set lacks.
  manifest.json       size, sha256, row counts and times of each file. Written last: no manifest = no backup.
It does NOT hold the blob store's content files (objects/, content-addressed, never changed after they are written)
or the rest of the parquet store. The off-machine backup copies those as plain files.

HOW IT STAYS CONSISTENT WHILE THE SERVICE RUNS
  * SQLite backup API from ONE read transaction per database - never a file copy (R1176, R1306). The rows of
    each copy are counted against the source inside that same transaction.
  * --live holds the machine's writer lock while the sources are read, so the databases belong together.
    Readers (the origin, the blob sidecar) are not stopped. The checks run after the lock is released.
  * ORDER (plan ruling t): the removal log and the lane sidecars, the statcan parquets, the databases, the blob
    index LAST. An older lane state repeats work; a newer one would hide a file that the restore does not have.

SAFE STOPS. Low disk space, the end time and any error stop the run; only the folder this run made is removed.
A folder is named set-... only when it is complete. Each run adds one line (OK, SKIPPED or FAILED) to
<root>/backup_log.jsonl. Exit codes: 0 good, 1 failed, 2 refused, 3 skipped (a skipped night is an alarm),
4 restored, but licence removals after the backup are pending or were not checked: do not serve it yet.

WHICH SETS COUNT. Only a set made with --live is a night: status and the retention (7 nights, then 4 weeks, and each
pinned set) look at nothing else. A run without --live makes a set of the kind 'copy'; a person removes it. A damaged
set never takes the place of a good one; status names it.

status --json prints one line for another program: ok, newest_utc, good, damaged, last_run {utc, result} and alarms.
It never holds a folder, a set name or a path. What was not read is null, not 0. The alarm codes are fixed: no_set,
too_old, damaged, future, value_check_missing, files_left_out, last_run_not_ok, not_removed, not_configured,
folder_unreadable, log_unreadable. The exit codes are those of status.

PURGES. A source that is removed lives in these places of a set too: the databases, the two folders above
(files/_superseded/ and files/unrecorded/ of a restore), files/clean_full/<source>/ and the value check's record. A later
set does not ask for its files of STORE_FILES: the removal log names the source and its folder is gone (_retired). A removal
before the cutover writes no log: take its lines out of STORE_FILES by hand, or each later set has the alarm. The live _superseded/<source>/ and
the source's notes in unrecorded/ belong on the list of places that a purge clears. <STATE_DIR>/_superseded (old state
files of updater/run.py) is another folder and is not in a set.

RULE FOR BlobStore.gc(). A set holds the blob index, not the content files. gc() removes a content file that no key names
any more, after 24 hours by default. Nothing runs gc() today. Before anyone does, its grace must be longer than the age
of the OLDEST kept set (pinned ones too), or old sets name files that are gone.

WHERE THE SETS GO is private to the machine and is NOT in this public code: the environment variable
ECON_BACKUP_ROOT names <root>. It has no default; backup and status stop with a message when it is not set.

  python -I -B tools/selfhost/backup_restore.py backup  --live --kind nightly --end-by HH:MM
  python -I -B tools/selfhost/backup_restore.py status
  python -I -B tools/selfhost/backup_restore.py restore --set <a set> --into <an empty folder>
  python -B    tools/selfhost/backup_restore.py prove   --live --objects <the content files> \\
                                                        --restored <the restored folder> --work <an empty folder>
The first three need the standard library only. prove builds the service's copies as the swap does and needs PyYAML too.
Messages never print a series id or a source name (withheld data): a difference is named by its number.
"""
from __future__ import annotations

import argparse
import ast
import contextlib
import datetime as dt
import hashlib
import http.client
import json
import os
import random
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
sys.path.insert(0, REPO)

import blob_sidecar  # noqa: E402
import origin_copies  # noqa: E402
import statcan_lost_cubes  # noqa: E402
import swap  # noqa: E402
from blobstore import BlobStore  # noqa: E402
from core import catalog_path, cutover, licence_targets  # noqa: E402

TOOL = "econ-backup-restore/1"
ROOT_SETTING = "ECON_BACKUP_ROOT"
GB = 1 << 30
STEP_PAGES = 16_384                          # 64 MB of 4 KB pages between two looks at the disk and the clock
KEEP_NIGHTLY, KEEP_WEEKLY = 7, 4
SIDECARS = ("_lane_state.json", "_lane_progress.json", "_catalogue_debt.json")
# The value check's record: its file names (updater/value_check.py), and those that every record has.
VALUE_CHECK = ("baseline.json.gz", "baseline.prev.json.gz", "latest.json")
VALUE_CHECK_NEEDED = ("baseline.json.gz", "latest.json")
VALUE_CHECK_IN_SET = "value_check."          # flat in files/, because a set has no deeper folder
# Folders that are saved with every file in them: role -> the folder's name in a restore. In the set a file is
# files/<role>.<number>, and the manifest has its path in the folder.
FOLDERS = {"superseded": "_superseded", "unrecorded": "unrecorded"}
# THE ONE LIST of the single files of <data>/clean_full/ that a set holds: (kind, source, file name), .json or .parquet.
# One more file is one more line. A kind is a word of a-z and _ that is no key of FOLDERS.
STORE_FILES = (
    *(("publisher_list", s, "_catalog.json") for s in ("bfs", "cso", "dst", "ecb", "hagstofa", "ksh_stadat", "scb", "ssb",
                                                       "stat_estonia", "stat_latvia", "stat_slovenia", "statfin")),
    ("publisher_list", "treasury", "_treasury_catalog_final.json"),
    *(("split_map", s, "_split_map.json") for s in ("census", "ilostat", "istat", "statcan")),
    ("shard_parents", "defillama", "tvl_protocol_shard_parents.parquet"),
)
STORE_FILE_AT = {f"files/{kind}.{s}{os.path.splitext(n)[1]}": (kind, s, n) for kind, s, n in STORE_FILES}
LEFT_OUT = "THE SET DOES NOT HOLD EVERY FILE THAT IT SHOULD HOLD"
NUMBERED = re.compile(rf"files/({'|'.join(FOLDERS)})\.\d+")
SET_NAME = re.compile(r"^set-(\d{8}T\d{6}Z)-(nightly|pinned|copy)$")
PARTIAL, EXPIRED = ".partial", ".expired"
LOG, RESTORED, RESTORING = "backup_log.jsonl", "RESTORED.json", "RESTORE_RUNNING"
CLEAN = "none since the backup"
CHUNK = 8 << 20
TICK_OPS = 100_000                           # SQLite steps between two looks during a count or a quick_check
MANIFEST = "manifest.json"
CATALOGUE, STATE, INDEX = "catalogue.sqlite", "state.sqlite", "blob_index.sqlite"
# Backup + checks, MB of source per second, all steps together. Only used to refuse a run that cannot end in time.
# AN ASSUMPTION, not a measurement yet; --rate-mb-s overrides it.
DEFAULT_RATE_MB_S = 60.0


class Refused(RuntimeError):
    """Nothing was written (exit 2)."""


class Skipped(RuntimeError):
    """No backup this time: the lock, the clock or the disk (exit 3)."""


class Failed(RuntimeError):
    """A check did not hold (exit 1)."""


class Unreadable(OSError):
    """The SOURCE of a copy could not be opened or read. An error of the target stays a plain OSError."""


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def free_bytes(path: str) -> int:
    return shutil.disk_usage(path).free


def blob_store_root() -> str:
    """updater.blob.SELFHOST_BLOB_ROOT. That module needs pyarrow, and `python -I` (the nightly runner) does not see
    a package in the user's own package folder. A backup needs no parquet, so the constant is read from the text then."""
    try:
        from updater import blob                                                   # noqa: PLC0415
        return blob.SELFHOST_BLOB_ROOT
    except ModuleNotFoundError as e:
        if (e.name or "").split(".")[0] != "pyarrow":
            raise
    with open(os.path.join(REPO, "updater", "blob.py"), encoding="utf-8") as fh:
        body = ast.parse(fh.read()).body
    (value,) = [ast.literal_eval(n.value) for n in body if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "SELFHOST_BLOB_ROOT" for t in n.targets)]
    return value


def live_roots() -> tuple[str, ...]:
    return (os.path.dirname(catalog_path.BUILD_PATH), os.path.dirname(os.path.dirname(catalog_path.LOCK_PATH)),
            os.path.dirname(blob_store_root()))


def not_live(path: str, what: str) -> str:
    """`path` when it is outside every live folder; refuses otherwise. A link that leads INTO a live folder is
    refused. Not seen: when a live folder, or any folder below it, is itself a link, the path of its target passes.
    Then a restore could make new files in a new or empty folder there; it still never writes over a file."""
    bad = statcan_lost_cubes.refused(path, live_roots())
    if bad:
        raise Refused(f"{what}: {bad}")
    return os.path.abspath(path)


def existing_parent(path: str) -> str:
    """The nearest folder above (or at) `path` that exists: where its free space is measured."""
    p = os.path.abspath(path)
    while not os.path.isdir(p):
        up = os.path.dirname(p)
        if up == p:
            raise Refused(f"there is no drive or folder for {path}")
        p = up
    return p


def backup_root() -> str:
    """The folder of the backup sets, from the machine's own setting only. Never a guess and never a default."""
    root = os.environ.get(ROOT_SETTING, "").strip()
    if not root:
        raise Refused(f"the setting {ROOT_SETTING} is not set: it must name the folder of the backup sets. This public "
                      "code has no default for it. Set it in the environment of this command and start again")
    if not os.path.isabs(root):
        raise Refused(f"the setting {ROOT_SETTING} must be a full path")
    return root


# ---- files ------------------------------------------------------------------------------------------------
def _chunks(path: str, whole: bool):
    """The bytes of a file. `whole`: read in one step, and the file is CLOSED before anything is done with them."""
    try:
        with open(path, "rb") as fh:
            if not whole:
                while buf := fh.read(CHUNK):
                    yield buf
                return
            buf = fh.read()
    except OSError as e:
        raise Unreadable(f"{type(e).__name__}: {e}") from e
    yield buf


def copy_hashed(src: str, dst: str, tick, whole: bool = False) -> tuple[int, str]:
    """Copy one plain file; (bytes, sha256 of what was read). dst must not exist. Give `whole` for a file that a
    running writer replaces: on Windows nobody can replace a file while someone has it open, whatever the share mode,
    and the statcan lane tries for about 6 s only (updater/blob.py write_bytes_atomic)."""
    h, n = hashlib.sha256(), 0
    with open(dst, "xb") as fo:
        for buf in _chunks(src, whole):
            h.update(buf)
            fo.write(buf)
            n += len(buf)
            tick()
        fo.flush()
        os.fsync(fo.fileno())
    return n, h.hexdigest()


def sha256_file(path: str, tick=lambda: None) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while buf := fh.read(CHUNK):
            h.update(buf)
            tick()
    return h.hexdigest()


def write_json(path: str, value) -> None:
    with open(path, "x", encoding="utf-8", newline="\n") as fh:
        json.dump(value, fh, indent=1)
        fh.flush()
        os.fsync(fh.fileno())


def remove_made(folder: str) -> None:
    """Remove a folder THIS run made."""
    shutil.rmtree(folder, ignore_errors=True)
    if os.path.exists(folder):
        print(f"WARNING: could not remove {folder}; it is not a backup. Remove it by hand.", flush=True)


# ---- one database -----------------------------------------------------------------------------------------
def _ro(path: str) -> sqlite3.Connection:
    return origin_copies._ro(path)


def table_counts(con: sqlite3.Connection) -> dict[str, int]:
    """Rows of every ordinary table (not a virtual table's shadow tables: quick_check covers those pages)."""
    names = [r[1] for r in con.execute("PRAGMA main.table_list") if r[2] == "table" and not r[1].startswith("sqlite_")]
    return {n: con.execute('SELECT COUNT(*) FROM "%s"' % n.replace('"', '""')).fetchone()[0] for n in sorted(names)}


@contextlib.contextmanager
def ticking(con: sqlite3.Connection, tick):
    """Look at the clock and the disk during a long statement (a count, quick_check). sqlite3 swallows an exception
    of its progress handler and reports 'interrupted', so the real reason is raised here. quick_check can give the
    interrupt back as a row of text and end normally: that is a stop too."""
    stop: list[BaseException] = []

    def look() -> int:
        try:
            tick()
        except BaseException as e:                       # noqa: BLE001 - raised again below
            stop.append(e)
            return 1
        return 0
    con.set_progress_handler(look, TICK_OPS)
    try:
        yield
        if stop:
            raise stop[0]
    except sqlite3.OperationalError:
        if stop:
            raise stop[0] from None
        raise
    finally:
        con.set_progress_handler(None, 0)


def snapshot(src: sqlite3.Connection, dst_path: str, tick) -> dict[str, int]:
    """Copy one database through the backup API and return the source's row counts, both from ONE read
    transaction: a writer that commits meanwhile changes neither."""
    src.isolation_level = None
    src.execute("BEGIN")
    try:
        with ticking(src, tick):
            counts = table_counts(src)                   # the first read fixes the snapshot
        if not counts:
            raise Failed(f"{os.path.basename(dst_path)}: the source has no table")
        dst = sqlite3.connect(dst_path)  # plain-open: a new file of this backup, never the catalogue
        try:
            dst.execute("PRAGMA synchronous=OFF")        # one fsync at the end; a torn copy never gets a manifest
            dst.execute("PRAGMA journal_mode=OFF")
            src.backup(dst, pages=STEP_PAGES, progress=lambda *_: tick())
            # a WAL source gives a WAL header: make the copy ONE plain file with no -wal or -shm beside it
            mode = dst.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            if mode.lower() != "delete":
                raise Failed(f"{os.path.basename(dst_path)}: journal_mode stayed {mode!r}")
        finally:
            dst.close()
    finally:
        src.execute("ROLLBACK")
    with open(dst_path, "r+b") as fh:
        os.fsync(fh.fileno())
    return counts


def check_database(path: str, counts: dict[str, int], tick=lambda: None) -> None:
    """quick_check, and the row counts of the source. Read-only and immutable: leaves no side file."""
    name = os.path.basename(path)
    con = sqlite3.connect(_immutable(path), uri=True)  # plain-open: a finished backup or restored copy, read-only
    try:
        try:
            with ticking(con, tick):
                qc = con.execute("PRAGMA quick_check(1)").fetchone()[0]
                got = table_counts(con) if qc == "ok" else {}
        except sqlite3.DatabaseError as e:
            raise Failed(f"{name}: SQLite cannot read it ({e})") from None
    finally:
        con.close()
    if qc != "ok":
        raise Failed(f"{name}: quick_check does not say ok")
    if got != counts:
        bad = sorted(t for t in got.keys() | counts.keys() if got.get(t) != counts.get(t))
        raise Failed(f"{name}: row counts differ from the source in table(s) {bad}")


def _immutable(path: str) -> str:
    import pathlib                                                                 # noqa: PLC0415
    return pathlib.Path(path).resolve().as_uri() + "?mode=ro&immutable=1"


# ---- backup -----------------------------------------------------------------------------------------------
def live_sources() -> dict:
    """The machine's own places, from the constants the service uses."""
    return {"catalogue": catalog_path.BUILD_PATH, "state": os.path.join(catalog_path.LIVE_STATE_DIR, "state.db"),
            "index": os.path.join(blob_store_root(), "index.db"),
            "statcan": os.path.join(os.path.dirname(catalog_path.BUILD_PATH), "clean_full", "statcan"),
            "store": os.path.join(os.path.dirname(catalog_path.BUILD_PATH), "clean_full"),
            "value_check": os.path.join(catalog_path.LIVE_STATE_DIR, "value_check"),
            "superseded": os.path.join(os.path.dirname(catalog_path.BUILD_PATH), "_superseded"),
            "unrecorded": os.path.join(catalog_path.LIVE_STATE_DIR, "unrecorded"),
            "removal_log": os.path.join(catalog_path.LIVE_STATE_DIR, licence_targets.REMOVAL_LOG)}


def writers_are_held(writers_stopped: bool) -> None:
    if not cutover.is_cut_over() and not writers_stopped:
        raise Refused("before the cutover the old writers do not take the writer lock, so it proves nothing: stop "
                      "them first and then add --writers-stopped (plan step S7c)")


@contextlib.contextmanager
def waiting_writer_lock(until: float, poll: float = 5.0):
    """The machine's writer lock, waited for until time.monotonic() == `until`. While it waits, the <lock>.want
    marker asks the statcan lane to leave the lock free (jobs/statcan_selfhost_lane.py)."""
    want, held = catalog_path.LOCK_PATH + ".want", None
    try:
        while held is None:
            lock = catalog_path.writer_lock()
            try:
                lock.__enter__()
                held = lock
            except cutover.WriterLockHeld:
                if time.monotonic() >= until:
                    raise Skipped("the writer lock stayed held by another process; nothing was copied") from None
                with open(want, "w", encoding="utf-8", newline="\n") as fh:
                    fh.write(f"backup_restore pid {os.getpid()} {utcnow().isoformat(timespec='seconds')}")
                time.sleep(max(0.0, min(poll, until - time.monotonic())))
            except cutover.CutoverRefused as e:             # not the live checkout, for one: no wait ends that
                raise Failed(str(e)) from None
        _forget(want)
        yield
    finally:
        _forget(want)
        if held is not None:
            held.__exit__(None, None, None)


def _forget(path: str) -> None:
    with contextlib.suppress(FileNotFoundError):
        os.remove(path)


def _db_bytes(path: str) -> int:
    """The database file plus its -wal (pages a checkpoint has not moved yet)."""
    return os.path.getsize(path) + (os.path.getsize(path + "-wal") if os.path.exists(path + "-wal") else 0)


def end_time(hhmm: str | None, now: dt.datetime | None = None) -> dt.datetime | None:
    """The next local HH:MM, as an aware time."""
    if not hhmm:
        return None
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", hhmm):
        raise Refused(f"--end-by must be HH:MM (local time), not {hhmm!r}")
    now = now or dt.datetime.now()
    end = now.replace(hour=int(hhmm[:2]), minute=int(hhmm[3:]), second=0, microsecond=0)
    return (end if end > now else end + dt.timedelta(days=1)).astimezone()


def backup(*, root: str, sources: dict, kind: str = "nightly", live: bool = False, writers_stopped: bool = False,
           end: dt.datetime | None = None, lock_wait: float = 14_400.0, min_free: int = 50 * GB,
           rate_mb_s: float = DEFAULT_RATE_MB_S, parquets: bool = False, log=print) -> str:
    """Make one backup set; returns its folder. `sources`: catalogue, state, index, and optionally statcan (the
    folder of the lane's files), store (the folder that has a folder for each source: STORE_FILES), value_check (the
    folder of its record), superseded (the folder of the replaced editions), unrecorded (the folder of the notes of dead
    passes), removal_log and extra {name: path}."""
    root = not_live(root, "the backup folder")
    if live:
        writers_are_held(writers_stopped)
        if parquets and not writers_stopped:
            raise Refused("the statcan parquets are large, and the statcan lane cannot replace a file while this reads "
                          "it: stop the lane first and then add --writers-stopped")
    else:
        for role in ("catalogue", "state", "index", "statcan", "store", "value_check", *FOLDERS, "removal_log"):
            if sources.get(role):
                not_live(sources[role], f"{role} (use --live for the live service)")
    extra = sources.get("extra") or {}
    for name in extra:
        if not re.fullmatch(r"[a-z0-9_]{1,32}", name):
            raise Refused(f"--extra name {name!r}: use a-z, 0-9 and _")
        not_live(extra[name], f"extra {name}")
    dbs = [("catalogue", CATALOGUE, sources["catalogue"]), ("state", STATE, sources["state"]),
           *((f"extra {n}", f"extra_{n}.sqlite", p) for n, p in sorted(extra.items())),
           ("blob index", INDEX, sources["index"])]                            # LAST (ruling t)
    for role, _n, path in dbs:
        if not os.path.isfile(path):
            raise Refused(f"{role}: no file at {path}")
    os.makedirs(root, exist_ok=True)
    started = time.monotonic()
    kind = kind if live else "copy"                       # never counts as a night of the live service
    final = partial = ""
    made = False
    outcome = {"utc": utcnow().isoformat(timespec="seconds"), "kind": kind, "live": live}
    try:
        with swap.swap_lock(root, os.path.join(root, "backup.lock")):          # one backup at a time
            remove_stale_partials(root, log)
            remove_expired(root, [], log)                 # what an earlier run left; a failure is told at the end
            final = os.path.join(root, f"set-{free_stamp(root)}-{kind}")
            partial = final + PARTIAL
            plain = _plain_files(sources, parquets)
            need = sum(_db_bytes(p) for _r, _n, p in dbs) + sum(os.path.getsize(p) for _n, p in plain)
            need += sum(size for role in FOLDERS for _n, _p, size in every_file(sources.get(role))[0])
            need += sum(os.path.getsize(p) for _n, _k, _r, p in _store_files(sources) if os.path.isfile(p))
            free = free_bytes(root)
            log(f"to copy {need / GB:.2f} GB; free {free / GB:.1f} GB; {min_free / GB:.0f} GB must stay free")
            if free - need < min_free:
                raise Skipped(f"low disk space: {free / GB:.1f} GB free, the set needs {need / GB:.1f} GB and "
                              f"{min_free / GB:.0f} GB must stay free. Nothing was copied")
            work_s = need / (rate_mb_s * 1e6)
            stop_at = None if end is None else started + (end - utcnow()).total_seconds()
            if stop_at is not None and time.monotonic() + work_s > stop_at:
                raise Skipped(f"about {work_s / 60:.0f} min of work does not end before {end:%Y-%m-%d %H:%M %Z}")

            def tick() -> None:
                if stop_at is not None and time.monotonic() > stop_at:
                    raise Skipped(f"the end time {end:%H:%M} came before the backup was complete")
                if free_bytes(root) < min_free:
                    raise Skipped(f"low disk space during the backup: less than {min_free / GB:.0f} GB free")

            until = started + lock_wait
            if stop_at is not None:
                until = min(until, stop_at - work_s)
            files, left_out = [], {}
            last = sets(root)[:1] if live else []
            had = bool(last) and any(f["name"].startswith("files/superseded.") for f in read_manifest(last[0])["files"])
            with (waiting_writer_lock(until) if live else contextlib.nullcontext()):
                locked = time.monotonic()
                for role, _n, path in dbs:
                    if catalog_path.journal_is_hot(path + "-journal"):
                        raise Failed(f"{role}: a transaction was cut off or is running ({path}-journal is hot). Never "
                                     "delete or copy that journal; let its writer end, or take the writer lock to "
                                     "recover it, and start again")
                os.makedirs(partial)
                made = True
                os.makedirs(os.path.join(partial, "files"))
                for name, path in plain:
                    n, sha = copy_hashed(path, os.path.join(partial, "files", name), tick,
                                         whole=not name.endswith(".parquet"))
                    files.append({"name": f"files/{name}", "bytes": n, "sha256": sha})
                for name, what, rel, path in _store_files(sources):
                    copy = os.path.join(partial, *name.split("/"))
                    try:
                        n, sha = copy_hashed(path, copy, tick, whole=True)
                        why = content_fault(copy)        # of the copy: the file itself can change in between
                    except Unreadable as e:              # as below: only the source, never the backup disk
                        why = "missing" if isinstance(e.__cause__, FileNotFoundError) else type(e.__cause__).__name__
                    if why:
                        _forget(copy)
                        left_out.setdefault(what, []).append({"path": rel, "why": why})
                    else:
                        files.append({"name": name, "bytes": n, "sha256": sha})
                # Listed again: the wait for the lock can be hours, and each file that is there now belongs in the set.
                for role in FOLDERS:
                    found, bad = every_file(sources.get(role))
                    if role == "superseded" and had and not found and not bad:
                        log("ATTENTION: the last set has replaced editions (_superseded), and now there are none. Nothing "
                            "deletes them: look where they are before the older sets expire")
                    for i, (rel, path, _s) in enumerate(found, 1):
                        name = f"files/{role}.{i:06d}"
                        copy = os.path.join(partial, *name.split("/"))
                        try:
                            n, sha = copy_hashed(path, copy, tick)
                        except Unreadable as e:          # only the source: a fault of the backup disk fails the run
                            _forget(copy)
                            bad.append({"path": rel, "why": type(e.__cause__).__name__})
                            continue
                        files.append({"name": name, "path": rel, "bytes": n, "sha256": sha})
                    if bad:
                        left_out[role] = bad
                for role, name, path in dbs:
                    t0 = time.monotonic()
                    src = (catalog_path.connect_path(path, write=False, timeout=120)
                           if live and role == "catalogue" else _ro(path))
                    try:
                        counts = snapshot(src, os.path.join(partial, name), tick)
                    finally:
                        src.close()
                    files.append({"name": name, "counts": counts, "copy_s": round(time.monotonic() - t0, 1)})
                    log(f"copied {role} in {files[-1]['copy_s']} s")
                locked = time.monotonic() - locked
            for f in files:                              # the lock is free: only this run's files are read now
                if ("path" in f or f["name"] in STORE_FILE_AT) and sha256_file(os.path.join(partial, *f["name"].split("/")), tick) != f["sha256"]:
                    raise Failed(f"{f['name']}: the copy reads back differently: check the disk")
                if "counts" in f:
                    t0 = time.monotonic()
                    p = os.path.join(partial, f["name"])
                    tick()
                    check_database(p, f["counts"], tick)
                    f["bytes"], f["sha256"] = os.path.getsize(p), sha256_file(p, tick)
                    f["check_s"] = round(time.monotonic() - t0, 1)
                    log(f"checked {f['name']} in {f['check_s']} s")
            total = sum(f["bytes"] for f in files)
            seconds = time.monotonic() - started
            write_json(os.path.join(partial, MANIFEST), {
                "tool": TOOL, "kind": kind, "started_utc": outcome["utc"], "live": live, "files": files, "left_out": left_out,
                "bytes": total, "seconds": round(seconds, 1), "lock_seconds": round(locked, 1)})
            os.rename(partial, final)
            made = False
            outcome.update(result="OK", set=os.path.basename(final), bytes=total, seconds=round(seconds, 1))
            log(f"OK {final}: {total / GB:.2f} GB in {seconds:.0f} s (sources read for {locked:.0f} s)")
            if left_out:                                 # the counts only: the manifest has the names
                outcome["left_out"] = {k: len(v) for k, v in left_out.items()}
                log(f"ATTENTION: {LEFT_OUT}: {outcome['left_out']}. The manifest names each one (left_out)")
            missing = value_check_missing(files) if live or sources.get("value_check") else []
            if missing:
                outcome["value_check_missing"] = missing
                log(f"ATTENTION: THE RECORD OF THE VALUE CHECK IS NOT IN THIS BACKUP: {', '.join(missing)} is not in "
                    f"{sources.get('value_check')}. After the cutover that folder is the only copy. Find out why before "
                    "the older sets that still have it expire")
            not_removed = remove_expired(root, expired(root, keep=final), log)
            if not_removed:
                outcome["not_removed"] = not_removed
                raise Failed(f"the backup {os.path.basename(final)} is good, but expired sets could not be removed and "
                             f"still use the disk (the next run tries again): {not_removed}")
        return final
    except swap.SwapRefused:
        outcome.update(result="SKIPPED", why="another backup is running")
        raise Skipped("another backup is running in this folder") from None
    except BaseException as e:
        if outcome.get("result") != "OK":
            outcome.update(result="SKIPPED" if isinstance(e, Skipped) else "FAILED", why=f"{type(e).__name__}: {e}")
        raise
    finally:
        if made:
            remove_made(partial)
        append_log(root, outcome)


def _plain_files(sources: dict, parquets: bool) -> list[tuple[str, str]]:
    """(name in files/, path) in the order of ruling t. A sidecar that does not exist is left out: a store that
    was never served by the lane has none."""
    out = []
    if sources.get("removal_log") and os.path.exists(sources["removal_log"]):
        out.append((licence_targets.REMOVAL_LOG, sources["removal_log"]))
    record = sources.get("value_check")
    if record:
        out += [(VALUE_CHECK_IN_SET + n, os.path.join(record, n)) for n in VALUE_CHECK
                if os.path.exists(os.path.join(record, n))]
    folder = sources.get("statcan")
    if folder and os.path.isdir(folder):
        out += [(n, os.path.join(folder, n)) for n in SIDECARS if os.path.exists(os.path.join(folder, n))]
        if parquets:
            out += [(e.name, e.path) for e in sorted(os.scandir(folder), key=lambda e: e.name)
                    if e.is_file() and e.name.endswith(".parquet")]
    elif parquets:
        raise Refused("--statcan-parquets needs the statcan folder")
    return out


def _retired(sources: dict) -> set[str]:
    """The sources that a person removed: the removal log says so AND the source has no folder in the store any more. With a
    folder it was not removed to its end, or it came back; then its files are asked for as always. A log that cannot be read
    removes nothing from the list, so a missing file stays loud."""
    try:
        gone = licence_targets.retired_sources(sources.get("removal_log") or "")
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return set()
    return {s for s in gone if not os.path.lexists(os.path.join(sources["store"], s))}


def _store_files(sources: dict) -> list[tuple[str, str, str, str]]:
    """(name in the set, kind, <source>/<file name>, full path) of each of STORE_FILES, without the retired sources. None when
    no store was given."""
    store = sources.get("store")
    gone = _retired(sources) if store else set()
    return [(name, kind, f"{s}/{n}", os.path.join(store, s, n)) for name, (kind, s, n) in STORE_FILE_AT.items()
            if store and s not in gone]


def content_fault(path: str) -> str | None:
    """None for a .json or .parquet file that is whole and has something in it. A file that was cut off, or that was only
    made, is no copy worth having, and in a restore it would take the place of a good one."""
    with open(path, "rb") as fh:
        raw = fh.read()
    if not raw.strip():
        return "empty"
    if path.endswith(".parquet"):                        # both ends, and the footer lies inside the file
        whole = raw[:4] == raw[-4:] == b"PAR1" and 0 < int.from_bytes(raw[-8:-4], "little") <= len(raw) - 12
        return None if whole else "damaged: no whole parquet file"
    try:
        return None if json.loads(raw) else "empty"
    except (ValueError, RecursionError):
        return "damaged: no JSON"


def every_file(folder: str | None) -> tuple[list[tuple[str, str, int]], list[dict]]:
    """((path in the folder with /, full path, bytes) of EVERY file at any depth, in one fixed order; {path, why} of each
    entry that is not in that list: a path that ends with / is a folder with all that is in it, and "/" is the whole
    folder). Two empty lists when the folder is not there."""
    out, bad = [], []

    def walk(at: str, rel: str) -> None:
        try:
            entries = [(e, e.stat(follow_symlinks=False)) for e in sorted(os.scandir(at), key=lambda e: e.name)]
        except OSError as e:
            bad.append({"path": rel or "/", "why": type(e).__name__})
            return
        for e, st in entries:
            if stat.S_ISLNK(st.st_mode) or getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                bad.append({"path": rel + e.name, "why": "a link"})
            elif stat.S_ISDIR(st.st_mode):
                walk(e.path, f"{rel}{e.name}/")
            elif stat.S_ISREG(st.st_mode) and plain_path(rel + e.name):
                out.append((rel + e.name, e.path, st.st_size))
            else:
                bad.append({"path": rel + e.name, "why": "a name or kind that a restore cannot put back"})
    if folder and os.path.lexists(folder):
        walk(folder, "")
    return out, bad


def plain_path(path) -> bool:
    """A path with / that stays below its folder and that Windows gives back unchanged."""
    return isinstance(path, str) and all(re.fullmatch(r'[^\\/:*?"<>|\x00-\x1f]*[^\\/:*?"<>|\x00-\x1f. ]', p)
                                         for p in path.split("/"))


def value_check_missing(files: list[dict]) -> list[str]:
    """The files of the value check's record that every record has and that this set (its manifest's files) lacks."""
    have = {f["name"] for f in files}
    return [n for n in VALUE_CHECK_NEEDED if f"files/{VALUE_CHECK_IN_SET}{n}" not in have]


def append_log(root: str, line: dict) -> None:
    """One JSON line. A line that a killed run left half written is closed first, so it cannot spoil this one."""
    with open(os.path.join(root, LOG), "a+b") as fh:
        torn = False
        if fh.seek(0, os.SEEK_END):
            fh.seek(-1, os.SEEK_END)
            torn = fh.read(1) != b"\n"
        fh.write((b"\n" if torn else b"") + json.dumps(line).encode() + b"\n")
        fh.flush()
        os.fsync(fh.fileno())


def free_stamp(root: str) -> str:
    """This second, when no folder of the tool has it yet; else the next free one."""
    while True:
        stamp = utcnow().strftime("%Y%m%dT%H%M%SZ")
        if not any(d.startswith(f"set-{stamp}-") for d in os.listdir(root)):
            return stamp
        time.sleep(0.2)


def remove_stale_partials(root: str, log=print) -> None:
    """A killed run leaves <set>.partial. The caller holds the backup lock, so no run is using it."""
    for d in sorted(os.listdir(root)):
        if d.endswith(PARTIAL) and SET_NAME.match(d[:-len(PARTIAL)]):
            log(f"removing {d}: a backup that was cut off")
            remove_made(os.path.join(root, d))


# ---- retention -------------------------------------------------------------------------------------------
def read_manifest(folder: str) -> dict:
    try:
        with open(os.path.join(folder, MANIFEST), encoding="utf-8") as fh:
            m = json.load(fh)
        names = [f["name"] for f in m["files"]]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise Refused(f"{folder} is not a complete backup set (manifest: {type(e).__name__})") from None
    if m.get("tool") != TOOL:
        raise Refused(f"{folder} was not made by this tool")
    if not {CATALOGUE, STATE, INDEX} <= set(names) or any(not re.fullmatch(r"(files/)?[\w.-]+", n) or ".." in n
                                                            for n in names):
        raise Refused(f"{folder}: the manifest does not name the files of a backup set")
    for f in m["files"]:
        numbered = NUMBERED.fullmatch(f["name"]) is not None
        if numbered != ("path" in f) or numbered and not plain_path(f["path"]):
            raise Refused(f"{folder}: the manifest does not say where {f['name']} belongs")
    return m


def fault(folder: str) -> str | None:
    """Why this folder is not a good set of the live service (None = good): the manifest, and each file it names is
    there with its size. The sha256 is compared by restore, not here: that reads every byte."""
    try:
        m = read_manifest(folder)
        if m.get("live") is not True:
            return "it is not a backup of the live service"
        for f in m["files"]:
            p = os.path.join(folder, *f["name"].split("/"))
            if not os.path.isfile(p):
                return f"{f['name']} is missing"
            if os.path.getsize(p) != f["bytes"]:
                return f"{f['name']} has the wrong size"
        utc_time(m["started_utc"])
    except (Refused, OSError, KeyError, TypeError, ValueError, AttributeError) as e:
        return f"{type(e).__name__}: the manifest or a file cannot be read"
    return None


def survey(root: str) -> tuple[list[str], dict[str, str]]:
    """(the good sets of the live service, newest first; {damaged set: why}). A set made without --live is a 'copy':
    it is never counted, never removed and never an answer to 'is there a backup'."""
    good, bad = [], {}
    for d in sorted(os.listdir(root), reverse=True):
        m = SET_NAME.match(d)
        if m and m.group(2) != "copy":
            why = fault(os.path.join(root, d))
            if why:
                bad[d] = why
            else:
                good.append(os.path.join(root, d))
    return good, bad


def sets(root: str) -> list[str]:
    return survey(root)[0]


def expired(root: str, keep: str | None = None) -> list[str]:
    """Nightly sets past the newest KEEP_NIGHTLY, except the newest of each of the KEEP_WEEKLY ISO weeks before
    them. A pinned set (S7c) and `keep` (the set of this run: a clock that was ahead can make it look old) never
    expire here. A damaged set takes no place of a good one and is left for a person (status is an ALARM)."""
    nightly = [s for s in sets(root) if s.endswith("-nightly")]
    weeks, drop = set(), []
    for s in nightly[KEEP_NIGHTLY:]:
        if s == keep:
            continue
        day = dt.datetime.strptime(SET_NAME.match(os.path.basename(s)).group(1), "%Y%m%dT%H%M%SZ")
        week = day.isocalendar()[:2]
        if week in weeks or len(weeks) >= KEEP_WEEKLY:
            drop.append(s)
        else:
            weeks.add(week)
    return drop


def remove_expired(root: str, drop: list[str], log=print) -> list[str]:
    """Remove the sets in `drop`, and finish each removal that an earlier run could not end. Returns the failures.

    The set is renamed to <set>.expired BEFORE the first delete: a run that is killed, or a file that another program
    holds, leaves a folder that the next run knows. The manifest goes last, because it names what may be deleted: a
    file that it does not name was not made by this tool; it stays, and so does its folder."""
    failed = []
    for s in drop:
        try:
            os.rename(s, s + EXPIRED)
            log(f"removing the expired set {os.path.basename(s)}")
        except OSError as e:
            failed.append(f"{os.path.basename(s)}: {type(e).__name__}")
    for d in sorted(os.listdir(root)):
        if not (d.endswith(EXPIRED) and SET_NAME.match(d[:-len(EXPIRED)])):
            continue
        folder = os.path.join(root, d)
        try:
            if os.path.exists(os.path.join(folder, MANIFEST)):
                for f in read_manifest(folder)["files"]:
                    _forget(os.path.join(folder, *f["name"].split("/")))
                os.remove(os.path.join(folder, MANIFEST))
            for sub in (os.path.join(folder, "files"), folder):
                with contextlib.suppress(OSError):       # not empty (a file of someone else), or gone already
                    os.rmdir(sub)
        except (OSError, Refused) as e:
            failed.append(f"{d}: {type(e).__name__}")
    return failed


def utc_time(text) -> dt.datetime:
    """A stored time as an aware UTC time; ValueError for anything else."""
    if not isinstance(text, str):
        raise ValueError("not a time")
    when = dt.datetime.fromisoformat(text)
    if when.tzinfo is None:
        raise ValueError("a time without a zone")
    return when.astimezone(dt.timezone.utc)


def last_live_line(root: str) -> dict | None:
    """The log line of the last --live run (a copy made by hand says nothing about the nights). None: there is none.
    ValueError: a line that cannot be read, so the last run is not known to be good."""
    try:
        with open(os.path.join(root, LOG), encoding="utf-8", errors="replace") as fh:
            lines = fh.read().splitlines()
    except FileNotFoundError:
        return None
    for text in reversed(lines):
        try:
            line = json.loads(text)
            if line["live"]:
                if line["result"] not in ("OK", "SKIPPED", "FAILED"):
                    raise ValueError("no such result")
                return {**line, "utc": utc_time(line["utc"]).isoformat(timespec="seconds")}
        except (ValueError, KeyError, TypeError):
            raise ValueError("the last line of the log is damaged") from None
    return None


def examine(root: str, max_age_hours: float) -> tuple[dict, list[tuple[str, str]], str]:
    """(the public facts of `status --json`, the alarms as (code, text for this machine), the newest set's name). The
    facts hold numbers, times and fixed words only - never a set name, a folder or a path. What was not read is null
    and gives only its own code: a 0 or a second alarm would be a claim that nobody measured."""
    try:
        good, bad = survey(root)
    except OSError as e:
        text = f"the backup folder cannot be read ({type(e).__name__})"
        return not_measured("folder_unreadable"), [("folder_unreadable", text)], ""
    last, newest, name = None, None, ""
    alarms = [("damaged", f"the set {d} is damaged: {why}") for d, why in bad.items()]
    if good:
        m = read_manifest(good[0])
        name, newest = os.path.basename(good[0]), utc_time(m["started_utc"])
        missing = value_check_missing(m["files"])
        if missing:
            alarms.append(("value_check_missing", "the newest set does not hold the record of the value check: "
                                                  f"{', '.join(missing)}"))
        if m.get("left_out"):
            alarms.append(("files_left_out", f"the newest set: {LEFT_OUT} (left_out in its manifest)"))
        age = (utcnow() - newest).total_seconds() / 3600
        if age < 0:
            alarms.append(("future", "the newest set is from the future: a clock was or is wrong, its age is not known"))
        elif not age <= max_age_hours:
            alarms.append(("too_old", f"the newest set is older than {max_age_hours:.0f} h"))
    else:
        alarms.append(("no_set", "there is no complete backup set of the live service"))
    try:
        last = last_live_line(root)
        if not last or last["result"] != "OK":
            alarms.append(("last_run_not_ok", "the last run did not make a backup"))
        elif last.get("not_removed"):
            alarms.append(("not_removed", "expired sets could not be removed and still use the disk: "
                                          f"{last['not_removed']}"))
    except (OSError, ValueError) as e:
        alarms.append(("log_unreadable", f"the log cannot be read, so the last run is not known ({type(e).__name__})"))
    facts = {"ok": not alarms, "newest_utc": newest.isoformat(timespec="seconds") if newest else None,
             "good": len(good), "damaged": len(bad),
             "last_run": {"utc": last["utc"], "result": last["result"]} if last else None,
             "alarms": sorted({code for code, _text in alarms})}
    return facts, alarms, name


def not_measured(code: str) -> dict:
    return {"ok": False, "newest_utc": None, "good": None, "damaged": None, "last_run": None, "alarms": [code]}


def status(root: str, max_age_hours: float, log=print) -> bool:
    """True when the newest set is good and young enough, no set is damaged and the last run ended OK."""
    facts, alarms, name = examine(root, max_age_hours)
    if facts["last_run"]:
        log(f"last run {facts['last_run']['utc']}: {facts['last_run']['result']}")
    if facts["newest_utc"]:
        log(f"newest complete set: {name}, started {facts['newest_utc']}; {facts['good']} set(s)")
    for _code, text in alarms:
        log(f"ALARM: {text}")
    return facts["ok"]


def status_json(max_age_hours: float) -> int:
    """One JSON line on standard output and nothing else, whatever goes wrong. An error gives a code, not its text:
    the text of an error can hold a path."""
    try:
        root = backup_root()
    except Refused:
        print(json.dumps(not_measured("not_configured")), flush=True)
        return 2
    try:
        facts, _alarms, _name = examine(root, max_age_hours)
    except Exception:                                    # noqa: BLE001 - the reader needs a line, not a traceback
        facts = not_measured("folder_unreadable")
    print(json.dumps(facts), flush=True)
    return 0 if facts["ok"] else 1


# ---- restore ---------------------------------------------------------------------------------------------
def restored_path(into: str, name: str, path: str | None = None) -> str:
    """Where a file of the set goes: the blob index gets the name and folder a blob store root has, the value check's
    record the folder and the names that updater/value_check.py reads, a file of STORE_FILES its source's folder and its
    own name, and a numbered file its own path in its folder."""
    if path is not None:
        return os.path.join(into, "files", FOLDERS[NUMBERED.fullmatch(name).group(1)], *path.split("/"))
    if name in STORE_FILE_AT:
        return os.path.join(into, "files", "clean_full", *STORE_FILE_AT[name][1:])
    record = f"files/{VALUE_CHECK_IN_SET}"
    if name.startswith(record):
        return os.path.join(into, "files", "value_check", name[len(record):])
    return os.path.join(into, "blobs", "index.db") if name == INDEX else os.path.join(into, *name.split("/"))


def restore(*, set_dir: str, into: str, removal_log: str | None = None, min_free: int = 50 * GB, log=print) -> str:
    """Restore a set into an EMPTY folder and check every byte. Returns the state of the licence removals: 'none
    since the backup', 'PENDING' or 'NOT CHECKED'. The live service's folders are refused: putting a checked restore
    in place is a named step of a person."""
    into = not_live(into, "--into")
    m = read_manifest(set_dir)
    if os.path.lexists(into) and (not os.path.isdir(into) or os.listdir(into)):
        raise Refused(f"{into} is not an empty folder: a restore never writes over anything")
    free = free_bytes(existing_parent(into))
    if free - m["bytes"] < min_free:
        raise Skipped(f"low disk space: {free / GB:.1f} GB free, the restore needs {m['bytes'] / GB:.1f} GB and "
                      f"{min_free / GB:.0f} GB must stay free. Nothing was copied")
    t0 = time.monotonic()
    existed = os.path.isdir(into)
    os.makedirs(into, exist_ok=True)
    # The right to clean this folder up: one restore can make this file, and only while the folder is empty. It
    # goes when the restore is complete, so a folder that still has it was cut off.
    running = os.path.join(into, RESTORING)
    try:
        open(running, "x").close()
    except FileExistsError:
        raise Refused(f"another restore uses {into}, or one was cut off there") from None
    if os.listdir(into) != [RESTORING]:
        os.remove(running)
        raise Refused(f"{into} is not an empty folder: a restore never writes over anything")

    def tick() -> None:
        if free_bytes(into) < min_free:
            raise Skipped(f"low disk space during the restore: less than {min_free / GB:.0f} GB free")
    try:
        for f in m["files"]:
            src, dst = os.path.join(set_dir, *f["name"].split("/")), restored_path(into, f["name"], f.get("path"))
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            if not os.path.isfile(src):
                raise Failed(f"{f['name']} is missing from the set: the backup is damaged. Use another set")
            n, sha = copy_hashed(src, dst, tick)
            if (n, sha) != (f["bytes"], f["sha256"]):
                raise Failed(f"{f['name']} is not the file that was backed up ({n:,} bytes, {f['bytes']:,} expected; "
                             "sha256 compared): the backup is damaged. Use another set")
            if sha256_file(dst, tick) != sha:
                raise Failed(f"{f['name']}: the restored file reads back differently: check the disk")
            if "counts" in f:
                check_database(dst, f["counts"], tick)
            log(f"restored {f['name']}")
        removals = _removals_since(set_dir, m, removal_log)
        write_json(os.path.join(into, RESTORED), {
            "tool": TOOL, "set": os.path.abspath(set_dir), "backup_started_utc": m["started_utc"],
            "restored_utc": utcnow().isoformat(timespec="seconds"), "seconds": round(time.monotonic() - t0, 1),
            "licence_removals": removals})
        os.remove(running)
    except BaseException:
        remove_made(into)
        if existed:
            os.makedirs(into, exist_ok=True)
        raise
    log(f"OK restored {m['bytes'] / GB:.2f} GB into {into} in {time.monotonic() - t0:.0f} s")
    if m.get("left_out"):
        log(f"ATTENTION: {LEFT_OUT}. An older set can have them. Missing: {json.dumps(m['left_out'])}")
    missing = value_check_missing(m["files"])
    if missing:
        log(f"ATTENTION: THIS SET DOES NOT HOLD THE RECORD OF THE VALUE CHECK: {', '.join(missing)}. Without it no lost "
            "value is seen. Take it from an older set, or start a new record on purpose (updater/value_check.py)")
    log(f"licence removals after this backup: {removals}")
    if removals != CLEAN:
        log("DO NOT SERVE this restore before each line that the live licence-removal log has and "
            f"files/{licence_targets.REMOVAL_LOG} does not have is applied again: the backup still holds that data")
        log("Clear files/_superseded/ and files/unrecorded/ of the same sources too: they can hold rows and series ids of a "
            "removed source, and the steps for the databases do not reach them")
    if removals == "NOT CHECKED":
        log("The live log was not given or is not there, so nobody knows whether something was removed. A person must "
            "find that out first (the log does not exist before the first removal after the cutover)")
    return removals


def _removals_since(set_dir: str, m: dict, current: str | None) -> str:
    """A log that is not there is never a clean answer: the path can be wrong and the disk can be lost."""
    if current is None or not os.path.isfile(current):
        return "NOT CHECKED"
    old = b""
    if any(f["name"] == f"files/{licence_targets.REMOVAL_LOG}" for f in m["files"]):
        with open(os.path.join(set_dir, "files", licence_targets.REMOVAL_LOG), "rb") as fh:
            old = fh.read()
    with open(current, "rb") as fh:
        return CLEAN if fh.read() == old else "PENDING"


# ---- the proof -------------------------------------------------------------------------------------------
class ReadOnlyBlobs(BlobStore):
    """A blob index read with mode=ro over a folder of content files. BlobStore's own constructor opens the index
    for writing; this one never does."""

    def __init__(self, index: str, objects: str):           # noqa: super not called on purpose
        self.index, self.objects, self._local = os.path.abspath(index), os.path.abspath(objects), threading.local()

    def _path(self, sha: str) -> str:
        return os.path.join(self.objects, sha[:2], sha)


def csv_key(sid: str) -> str:
    return "series/" + urllib.parse.quote(sid, safe="-_.!~*'()") + ".csv"         # JavaScript's encodeURIComponent


def pick_ids(catalogue: str, extra_random: int, seed: int) -> list[str]:
    """One series of each source, and `extra_random` more from anywhere in the catalogue."""
    con = _ro(catalogue)
    try:
        ids = []
        for (src,) in con.execute("SELECT source_id FROM source ORDER BY source_id").fetchall():
            row = con.execute("SELECT series_id FROM series WHERE source_id=? LIMIT 1", (src,)).fetchone()
            ids += [row[0]] if row else []
        lo, hi = con.execute("SELECT MIN(rowid), MAX(rowid) FROM series").fetchone()
        rnd = random.Random(seed)
        for _ in range(extra_random if hi is not None else 0):
            ids.append(con.execute("SELECT series_id FROM series WHERE rowid>=? ORDER BY rowid LIMIT 1",
                                   (rnd.randint(lo, hi),)).fetchone()[0])
    finally:
        con.close()
    return list(dict.fromkeys(ids))


@contextlib.contextmanager
def service(name: str, *, catalogue: str, state: str, index: str, objects: str, work: str, deps: str, now_ms: int,
            lock=None):
    """The real origin worker over one set of stores, on two loopback ports of its own. Yields ask(path)."""
    out = os.path.join(work, name)
    os.makedirs(out)
    origin_copies.build(catalogue, out, lock=lock, state_db=state)
    srv = blob_sidecar.http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), blob_sidecar.make_handler(ReadOnlyBlobs(index, objects)))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    secret, proc = secrets.token_hex(16), None
    err_path = os.path.join(out, "node.log")
    try:
        with open(err_path, "wb") as err:
            proc = subprocess.Popen(
                ["node", "--no-warnings", os.path.join(HERE, "origin_node.mjs"),
                 "--src", os.path.join(swap.WORKER_DIR, "src"), "--deps", deps,
                 "--primary", os.path.join(out, "primary.sqlite"), "--climate", os.path.join(out, "climate.sqlite"),
                 "--sidecar", f"http://127.0.0.1:{srv.server_address[1]}", "--now", str(now_ms)],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=err, text=True,
                env={**os.environ, "B7_SECRET": secret})
        line = proc.stdout.readline().strip()
        if not line.startswith("PORT="):
            proc.wait(30)
            raise Failed(f"the {name} service did not start; see {err_path}")
        port = int(line[5:])

        def ask(path: str) -> tuple[int, dict, bytes]:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=300)
            try:
                c.request("GET", path, headers={swap.SECRET_HEADER: secret})
                r = c.getresponse()
                headers: dict[str, tuple] = {}           # a header can come twice: every value counts
                for k, v in r.getheaders():
                    if k.lower() not in ("date", "connection", "keep-alive"):      # of the hop, not of the answer
                        headers[k.lower()] = (*headers.get(k.lower(), ()), v)
                return r.status, headers, r.read()
            finally:
                c.close()
        yield ask
    finally:
        if proc is not None:
            proc.kill()
            proc.wait()
            proc.stdout.close()
        srv.shutdown()
        srv.server_close()


def check_object(store: ReadOnlyBlobs, key: str, full: bool = True) -> str | None:
    """None when the file of `key` is what the index says; else what is wrong."""
    meta = store.head(key)
    if meta is None:
        return "no such key"
    try:
        if os.path.getsize(meta["path"]) != meta["size"]:
            return "wrong size"
        if full and sha256_file(meta["path"]) != meta["sha256"]:
            return "wrong content"
    except OSError:
        return "file missing"
    return None


def what_differs(x: tuple[int, dict, bytes], y: tuple[int, dict, bytes]) -> str:
    """Every part of two unequal answers that differs. Longer data changes the content-length header too, so to name
    only the first part would hide that the data itself differs. Header NAMES only: a value can hold a series id."""
    if x[0] != y[0]:
        return f"status differs (original {x[0]}, restored {y[0]})"
    names = sorted(k for k in x[1].keys() | y[1].keys() if x[1].get(k) != y[1].get(k))
    parts = [*(["data"] if x[2] != y[2] else []), *([f"headers ({', '.join(names)})"] if names else [])]
    return f"{' and '.join(parts)} differ (status {x[0]} in both)"


def prove(*, original: dict, restored: dict, ids: list[str], work: str, deps: str, object_sample: int = 1000,
          seed: int = 7, min_free: int = 50 * GB, live: bool = False, log=print) -> dict:
    """Ask the original and the restored service the same questions and compare status, headers and bytes. Raises
    Failed on any difference, on a damaged content file, or when too little was served to prove anything.

    The content files may be the live ones: they never change and are only read. A live DATABASE is read only with
    `live`, mode=ro, under the writer lock - and only a service that was not written since the backup can match."""
    for side, s in (("original", original), ("restored", restored)):
        for role in ("catalogue", "state", "index"):
            if not (live and side == "original"):
                not_live(s[role], f"{side} {role}")
    work = not_live(work, "--work")
    if not ids:
        raise Failed("no series ids to compare: this proves nothing")
    if not os.path.isfile(os.path.join(deps, "fflate", "package.json")):
        raise Refused(f"no fflate in {deps}: give the worker's installed node_modules folder with --deps")
    if os.path.lexists(work) and (not os.path.isdir(work) or os.listdir(work)):
        raise Refused(f"{work} is not an empty folder")
    # 2.0 x the catalogue for each side: the measured peak of origin_copies.build is 1.76 x (R1185)
    need = int(2.0 * (os.path.getsize(original["catalogue"]) + os.path.getsize(restored["catalogue"])))
    if free_bytes(existing_parent(work)) - need < min_free:
        raise Skipped(f"low disk space: the proof needs {need / GB:.1f} GB of work space and {min_free / GB:.0f} GB must "
                      "stay free")
    os.makedirs(work, exist_ok=True)
    now_ms = int(time.time() * 1000)
    diffs, served = [], {}
    quote = urllib.parse.quote
    asks = [("sources", 0, "/v1/sources"), ("last-updates", 0, "/v1/last-updates"), ("stats", 0, "/v1/stats"),
            ("catalog", 0, "/v1/catalog?limit=50")]
    for i, sid in enumerate(ids, 1):
        asks += [("metadata", i, f"/v1/series/{quote(sid, safe='')}.metadata.json"),
                 ("csv", i, f"/v1/series/{quote(sid, safe='')}.csv"),
                 ("search", i, f"/v1/catalog?limit=5&q={quote(sid, safe='')}")]
    try:
        kw = {"work": work, "deps": deps, "now_ms": now_ms}
        lock = (lambda: waiting_writer_lock(time.monotonic() + 3600)) if live else None
        with service("original", **original, **kw, lock=lock) as a, service("restored", **restored, **kw) as b:
            log(f"both services answer; {len(asks)} questions for {len(ids)} ids")
            for route, i, path in asks:
                x, y = a(path), b(path)
                served.setdefault(route, {}).setdefault(str(x[0]), 0)
                served[route][str(x[0])] += 1
                if x != y:
                    diffs.append(f"{route} {f'id #{i}' if i else '(asked once)'}: {what_differs(x, y)}")
        log(f"answers of the original by route and status: {json.dumps(served)}")
        # Both sides read the same content files, so a damaged one gives the same wrong answer twice. Only the
        # hash in the index can see it.
        store = ReadOnlyBlobs(restored["index"], restored["objects"])
        checked = 0
        for i, sid in enumerate(ids, 1):
            bad = check_object(store, csv_key(sid))
            if bad == "no such key":
                continue                                 # compared above: both sides must say the same
            checked += 1
            if bad:
                diffs.append(f"content file of id #{i}: {bad}")
        rnd, con = random.Random(seed), store._r()
        hi = con.execute("SELECT MAX(rowid) FROM blobs").fetchone()[0] or 0
        sampled = 0
        for n in range(object_sample if hi else 0):
            key = con.execute("SELECT key FROM blobs WHERE rowid>=? ORDER BY rowid LIMIT 1", (rnd.randint(1, hi),)).fetchone()
            bad = check_object(store, key[0], full=False)
            sampled += 1
            if bad:
                diffs.append(f"content file of sampled key #{n + 1}: {bad}")
        con.close()
    finally:
        remove_made(work)
    result = {"ids": len(ids), "questions": len(asks), "served": served, "content_files_hashed": checked,
              "content_files_sampled": sampled, "differences": len(diffs)}
    for d in diffs[:20]:
        log(f"DIFFERENT {d}")
    if diffs:
        raise Failed(f"NOT PROVEN: {len(diffs)} difference(s) in {json.dumps(result)}")
    for route in ("sources", "last-updates", "metadata", "csv"):
        if not served.get(route, {}).get("200"):
            raise Failed(f"NOT PROVEN: the original answered no {route} question with 200")
    if not checked:
        raise Failed("NOT PROVEN: no content file was hashed")
    log(f"PROVEN: the restored service gives the same answers. {json.dumps(result)}")
    return result


# ---- command line ----------------------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backup")
    b.add_argument("--kind", choices=("nightly", "pinned"), default="nightly", help="with --live: pinned (S7c) never expires")
    b.add_argument("--live", action="store_true", help="back up this machine's live service, under the writer lock")
    b.add_argument("--writers-stopped", action="store_true", help="you stopped the old writers (before the cutover) "
                   "or the statcan lane (after it, for --statcan-parquets)")
    for n in ("catalogue", "state", "index", "statcan", "store", "value-check", *FOLDERS, "removal-log"):
        b.add_argument(f"--{n}", help="a COPY (not with --live)")
    b.add_argument("--extra", action="append", default=[], metavar="NAME=PATH", help="one more SQLite database")
    b.add_argument("--statcan-parquets", action="store_true", help="also copy the statcan parquets (large); with --live the lane "
                   "must be stopped")
    b.add_argument("--end-by", help="HH:MM local: the backup must be complete by then")
    b.add_argument("--lock-wait", type=float, default=14_400.0, help="seconds to wait for the writer lock")
    b.add_argument("--rate-mb-s", type=float, default=DEFAULT_RATE_MB_S)
    s = sub.add_parser("status")
    s.add_argument("--max-age-hours", type=float, default=30.0)
    s.add_argument("--json", action="store_true", help="one JSON line without any folder, set name or path")
    r = sub.add_parser("restore")
    r.add_argument("--set", required=True)
    r.add_argument("--into", required=True)
    r.add_argument("--removal-log", help="the live licence-removal log (read only), to see removals after the backup")
    p = sub.add_parser("prove")
    p.add_argument("--live", action="store_true", help="the original is this machine's live service")
    p.add_argument("--writers-stopped", action="store_true", help="before the cutover only: the old writers are stopped")
    for n in ("catalogue", "state", "index"):
        p.add_argument(f"--{n}", help="of the original: a COPY (not with --live)")
    p.add_argument("--objects", required=True, help="the content files (only read; the live folder is allowed)")
    p.add_argument("--restored", required=True, help="the folder that restore made")
    p.add_argument("--restored-objects", help="content files of the restored store (default: --objects)")
    p.add_argument("--work", required=True)
    p.add_argument("--deps", default=os.path.join(swap.WORKER_DIR, "node_modules"))
    p.add_argument("--ids", help="a text file, one series id on each line (default: one of each source + --random)")
    p.add_argument("--random", type=int, default=200)
    p.add_argument("--object-sample", type=int, default=1000)
    p.add_argument("--seed", type=int, default=7)
    for x in (b, r, p):
        x.add_argument("--min-free-gb", type=float, default=50.0)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "backup":
            given = {k: getattr(a, k) for k in ("catalogue", "state", "index", "statcan", "store", "value_check",
                                                *FOLDERS, "removal_log") if getattr(a, k)}
            if a.live and given:
                raise Refused("--live uses the live places only: do not give a path with it")
            if not a.live and not {"catalogue", "state", "index"} <= given.keys():
                raise Refused("give --catalogue, --state and --index, or --live")
            if any("=" not in e for e in a.extra):
                raise Refused("--extra must be NAME=PATH")
            src = {**(live_sources() if a.live else given), "extra": dict(e.split("=", 1) for e in a.extra)}
            backup(root=backup_root(), sources=src, kind=a.kind, live=a.live, writers_stopped=a.writers_stopped,
                   end=end_time(a.end_by), lock_wait=a.lock_wait, min_free=int(a.min_free_gb * GB),
                   rate_mb_s=a.rate_mb_s, parquets=a.statcan_parquets)
            return 0
        if a.cmd == "status":
            if a.json:
                return status_json(a.max_age_hours)
            return 0 if status(backup_root(), a.max_age_hours) else 1
        if a.cmd == "restore":
            got = restore(set_dir=a.set, into=a.into, removal_log=a.removal_log, min_free=int(a.min_free_gb * GB))
            return 0 if got == CLEAN else 4
        if not os.path.isfile(os.path.join(a.restored, RESTORED)) or os.path.exists(os.path.join(a.restored, RESTORING)):
            raise Refused(f"{a.restored} is not a complete restore: {RESTORED} is missing, or the restore was cut off")
        given = {k: getattr(a, k) for k in ("catalogue", "state", "index") if getattr(a, k)}
        if a.live and given:
            raise Refused("--live uses the live places only: do not give a path with it")
        if not a.live and len(given) != 3:
            raise Refused("give --catalogue, --state and --index of the original, or --live")
        if a.live:
            writers_are_held(a.writers_stopped)
            given = {k: live_sources()[k] for k in ("catalogue", "state", "index")}
        original = {**given, "objects": a.objects}
        restored = {"catalogue": restored_path(a.restored, CATALOGUE), "state": restored_path(a.restored, STATE),
                    "index": restored_path(a.restored, INDEX), "objects": a.restored_objects or a.objects}
        for side in ((restored,) if a.live else (original, restored)):      # before pick_ids opens one
            for role in ("catalogue", "state", "index"):
                not_live(side[role], role)
        if a.ids:
            with open(a.ids, encoding="utf-8") as fh:
                ids = [x for x in (line.strip() for line in fh) if x]
        else:
            ids = pick_ids(original["catalogue"], a.random, a.seed)
        prove(original=original, restored=restored, ids=ids, work=a.work, deps=a.deps, object_sample=a.object_sample,
              seed=a.seed, min_free=int(a.min_free_gb * GB), live=a.live)
        return 0
    except (Refused, Skipped, Failed, cutover.CutoverRefused, sqlite3.Error, OSError, RuntimeError) as e:
        code = 2 if isinstance(e, (Refused, cutover.CutoverRefused)) else 3 if isinstance(e, Skipped) else 1
        print(f"{ {1: 'FAILED', 2: 'REFUSED', 3: 'SKIPPED'}[code] }: {e}", flush=True)
        return code


if __name__ == "__main__":
    raise SystemExit(main())
