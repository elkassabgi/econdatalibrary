"""What a pass has stored and not yet recorded, so that a pass that dies does not leave an old CSV behind.

WHY (2026-12-24). A pass stores the new values first, makes the CSVs after that and records the unit last. A pass that
ended in between (the hard stop, a loss of power, an error of the fetcher after its first merge) left new values, old CSVs
and no record. The next merge finds the same values stored, so nothing "changed", and the old CSV stayed until the
publisher changed the series again.

HOW. merge writes a line here BEFORE it puts a changed file in place: the file, and the names of the series that change.
orchestrate.run_once removes the note after it has recorded the unit, and only if the CSV step was not lost. A note that is
there when the unit's turn begins is of a pass that died: its series go to csv_retry_queue, or, if their names are not known,
the source owes a full re-derive (_book_dead_pass), and the note is removed after that.

ONE NOTE FOR A TURN OF A UNIT, <source>__<unit>__<turn>-<part>.jsonl. The turn is in the name, so that two runs that work the
same unit on R2 never write one object; the reader takes all notes of the unit. An object of R2 cannot be added to, so it is
sent again with each line; after PART_BYTES the next part begins, or the bytes would grow with the square. JSON lines: {"file": ..., "keys": [...] or null}.
null = not known: a file that is new or replaced as a whole, or more than NAMES_MAX names. A last line that is cut was being
written when the process died, before its file was put in place: it says nothing.

WHERE. Beside state.db: <STATE_DIR>/unrecorded/. When the store is on R2, on R2 (_aqueduct/unrecorded/): the disk of a cloud
runner is thrown away, and a pass on the workstation writes the same store. Never in a store folder: the copy tools list
those. A note holds nothing that is true only on R2 or only on one machine (the file's name starts at the store's root), so a
note of R2 that is copied to <STATE_DIR>/unrecorded/ under the same name is read there like one that was written there.

THE NOTE IS REMOVED ONLY WHEN THE STATE IS ON THE DISK (state.commits_to_disk): the queue rows that take its place must
survive a loss of power too. If that flush fails, the note stays, and the next turn makes the same CSVs again.

TWO RUNS AT ONE TIME, on R2 only: the lease is in the state.db of each machine, so a second run could read the note of a run
that still lives, make the CSV from the old file and remove the note. So a note of R2 is read only LIVE_H hours after its
last write; no unit works that long. A local note has no such wait, because all runs of that machine share one lease.

ON R2 A RECORD COUNTS ONLY WHEN state.db IS SAVED. The state goes to R2 at the end of the run, and that save can be refused
(another writer won): then all records of the run are gone. So on R2 a note that is paid is only put on a list on this
machine, and updater.run.push_state removes it after the state was saved (state_saved). A note of another run that got more
lines after we read it stays.

NOT FOR a source that keeps a mark of its own (OWN_MARK, and every fetcher that opens an OwedMark or a CsvPending: those call
own_mark()). A note of a source that is paused or retired is not read, because the source has no turn. It is no debt and
colours nothing; when the source comes back, it is read then."""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import threading
import uuid
from urllib.parse import quote, unquote

from . import blob, config
from .errors import TransientError
from .state import commits_to_disk

NAMES_MAX = 50_000                           # as the cursors of one pass (_common.CURSOR_CAP); above it the note names files only
R2_PREFIX = "_aqueduct/unrecorded/"
PART_BYTES = 16_384                          # R2: a part that is longer than this gets no more lines
LIVE_H = 12.0                                # R2: a note that was written less than so many hours ago can be of a living run
TURNS = 2                                    # after so many turns of its source a note must be gone (mail_lines)
# their marks are read by the fetcher itself, or by the statcan lane. The unctad sources share _unctad.py
OWN_MARK = frozenset(("bea", "census", "fhfa", "imf_imts_direct", "insee_melodi", "oecd", "statcan", "usda", "wid"))
_LOCK = threading.Lock()                     # a fetcher can merge from more than one thread
_now: dict = {}                              # the unit in work; {} = no note is kept
_there: "list | None" = None                 # on R2: the notes that may be read at the start of the pass, so that a unit costs no list request
_count = dict.fromkeys(("changed", "written", "removed", "paid"), 0)


def _folder() -> str:
    return os.path.join(config.STATE_DIR, "unrecorded")


def _path(name: str) -> str:
    return os.path.join(_folder(), name)


def _paid_list() -> str:
    return _path("paid_on_r2.txt")


def unit_of(name: str) -> "tuple | None":
    """(source, unit) of a note's name, None for another file."""
    if not name.endswith(".jsonl"):
        return None
    source, sep, unit = name[:-len(".jsonl")].rpartition("__")[0].partition("__")
    return (unquote(source), unquote(unit)) if sep else None


def _listed() -> list:
    """[(name, last write as a UTC datetime)] of the notes that are there now."""
    r2 = blob._r2_routed()
    if r2 is not None:
        found = [(k[len(R2_PREFIX):], t) for k, t in r2.list_modified(R2_PREFIX)]
    else:
        found = [(n, dt.datetime.fromtimestamp(os.path.getmtime(_path(n)), dt.timezone.utc))
                 for n in (sorted(os.listdir(_folder())) if os.path.isdir(_folder()) else [])]
    return [(n, t) for n, t in found if unit_of(n)]


def _wait_h() -> float:
    return 0.0 if blob._r2_routed() is None else LIVE_H


def _notes_of(source_id: str, unit_id: str) -> list:
    global _there
    if blob._r2_routed() is None:
        names = [n for n, _t in _listed()]
    else:
        if _there is None:
            old = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=LIVE_H)
            _there = [n for n, t in _listed() if t < old]
        names = _there
    return [n for n in names if unit_of(n) == (source_id, str(unit_id))]


def _in_store(path: str) -> str:
    """The file's name from the store's root on: 'clean_full/<source>/<file>', the same on each machine."""
    p, root = (os.path.abspath(x).replace("\\", "/") for x in (path, os.path.dirname(os.path.abspath(config.DATA_ROOT))))
    return p[len(root) + 1:] if p.lower().startswith(root.lower() + "/") else p.rsplit("/data/", 1)[-1]


def keeps_own_mark(source_id: str) -> bool:
    return source_id in OWN_MARK or source_id.startswith("unctad_")


# ---- one pass -----------------------------------------------------------------------------------------------------

def pass_begins() -> None:
    global _there
    _there = None
    _count.update(dict.fromkeys(_count, 0))


def summary() -> str:
    """One line at the end of a pass."""
    try:
        left = f"{len(_listed()):,}"
    except Exception as e:                                                   # noqa: BLE001 - a line in the log
        left = f"unknown ({type(e).__name__})"
    return (f"store files changed {_count['changed']:,}, note lines written {_count['written']:,}, notes removed "
            f"{_count['removed']:,}, to remove when the state is saved {_count['paid']:,}, notes there now {left}")


# ---- one unit -----------------------------------------------------------------------------------------------------

def begin(source_id: str, unit_id: str) -> None:
    """Start of one unit's run, after the old notes of it were booked (booked())."""
    with _LOCK:
        _now.clear()
        if not keeps_own_mark(source_id):
            _now.update(turn=f"{quote(source_id, safe='')}__{quote(str(unit_id), safe='')}__{uuid.uuid4().hex[:12]}",
                        part=b"", notes=[], names=0, files=set())


def own_mark() -> None:
    """The fetcher in work keeps a mark of its own: no second debt from here."""
    with _LOCK:
        _now.clear()


def before_write(path: str, changes: "dict | None") -> None:
    """Before a store file is put in place. changes: merge's count for this file, None = not known. Raises TransientError
    when the note cannot be stored: then nothing may be written, or a death after it would leave no trace."""
    if changes is not None and changes["all_named"] and not (changes["revised_rows"] or changes["revised"] or changes["added"]):
        return
    keys = sorted(changes["revised"] | changes["added"], key=str) if changes is not None and changes["all_named"] else None
    file = _in_store(str(path))
    with _LOCK:
        _count["changed"] += 1
        if not _now or file in _now["files"]:            # a file that is in the note without names needs no second line
            return
        if keys is not None and _now["names"] + len(keys) > NAMES_MAX:
            keys = None
        line = (json.dumps({"file": file, "keys": keys}, ensure_ascii=False, default=str) + "\n").encode("utf-8")
        r2 = blob._r2_routed()
        new = not _now["notes"] or (r2 is not None and len(_now["part"]) > PART_BYTES)
        name = f"{_now['turn']}-{len(_now['notes'])}.jsonl" if new else _now["notes"][-1]
        part = line if new else _now["part"] + line
        try:
            if r2 is not None:
                r2.put_atomic(R2_PREFIX + name, part)
            else:
                os.makedirs(_folder(), exist_ok=True)
                with open(_path(name), "ab") as f:
                    f.write(line)
                    f.flush()
                    os.fsync(f.fileno())
        except Exception as e:                                               # noqa: BLE001
            raise TransientError(f"the note of what this pass stores could not be written ({type(e).__name__}) - "
                                 f"{file} is not replaced") from e
        _count["written"] += 1
        if new:
            _now["notes"].append(name)
        _now["part"] = part if r2 is not None else b""
        if keys is None:
            _now["files"].add(file)
        else:
            _now["names"] += len(keys)


def end(recorded: bool) -> None:
    """The unit's turn is over. recorded: its record is written and its CSV step was not lost, so nothing is owed. Else the
    note stays for the next turn."""
    with _LOCK:
        if recorded and _now.get("notes"):
            _settle([(n, "") for n in _now["notes"]])
        _now.clear()


def _settle(notes) -> None:
    """The debt of these notes [(name, etag)] is in state.db, or paid. On R2 they stay until that state is saved. A fault of
    the disk raises nothing: the unit is recorded already, and a note that stays only makes its CSVs once more."""
    try:
        if blob._r2_routed() is None:
            commits_to_disk(config.STATE_DB)
            for name, _etag in notes:
                os.remove(_path(name))
                _count["removed"] += 1
            return
        os.makedirs(_folder(), exist_ok=True)
        with open(_paid_list(), "a", encoding="utf-8") as f:
            f.writelines(f"{name}\t{etag}\n" for name, etag in notes)
        _count["paid"] += len(notes)
    except OSError as e:
        print(f"[unrecorded] of {len(notes)} note(s) some or all stay ({type(e).__name__}): the next turn makes these CSVs "
              f"once more", flush=True)


def read(source_id: str, unit_id: str) -> "dict | None":
    """The notes of passes that died: {"files": sorted names, "keys": {(file, key)}, "all_named": bool, "notes": for
    booked()}, or None."""
    if keeps_own_mark(source_id):
        return None
    r2, files, keys, named, notes = blob._r2_routed(), set(), set(), True, []
    for name in _notes_of(source_id, unit_id):
        etag = ""
        if r2 is None:
            with open(_path(name), "rb") as f:
                raw = f.read()
        else:
            etag = r2.etag(R2_PREFIX + name)             # before the read: a line that comes after it changes the etag
            raw = r2.get(R2_PREFIX + name)
            if raw is None:                              # its own run has paid it since our list
                continue
        notes.append((name, etag))
        for line in raw.decode("utf-8", "replace").split("\n")[:-1]:         # after the last newline: cut or empty
            if not line.strip():
                continue
            try:
                d = json.loads(line)
                files.add(str(d["file"]))
                if d["keys"] is None:
                    named = False
                else:
                    keys.update((str(d["file"]), str(k)) for k in d["keys"])
            except (ValueError, KeyError, TypeError):
                named = False                                                # damaged: the series are not known
    if not notes:
        return None
    return {"files": sorted(files), "keys": keys, "all_named": named, "notes": notes}


def booked(dead: dict) -> None:
    """The debt that read() returned is in state.db."""
    with _LOCK:
        _settle(dead["notes"])


# ---- the state on R2 (updater/run.py) -----------------------------------------------------------------------------

def state_saved(r2) -> None:
    """state.db is on R2: remove the notes that this run paid. A note of another run (it has an etag here) that changed
    since we read it stays."""
    try:
        with open(_paid_list(), encoding="utf-8") as f:
            paid = dict(x.rstrip("\n").split("\t") for x in f if x.endswith("\n"))
    except FileNotFoundError:
        return
    gone = 0
    for name, etag in paid.items():
        if not etag or r2.etag(R2_PREFIX + name) == etag:
            r2.delete(R2_PREFIX + name)
            gone += 1
    os.remove(_paid_list())
    print(f"[push-state] notes of paid passes: {gone} removed, {len(paid) - gone} changed since and kept")


def state_replaced() -> None:
    """state.db was fetched again: what an earlier run on this machine recorded and did not save is not in it."""
    try:
        os.remove(_paid_list())
    except FileNotFoundError:
        pass


# ---- the daily mail -----------------------------------------------------------------------------------------------

def mail_lines(state_path: str) -> tuple:
    """(for the red box, for the list) of the daily mail. Red: the source had TURNS turns or more since the note could be
    read (_wait_h), and each of them should have read it. No such turn: one that did not get the lease, one that a window
    stopped, and one whose question to the publisher failed ('detect:', orchestrate). The others only wait for a turn, also
    those of a paused source."""
    notes: dict = {}
    for n, t in _listed():
        notes[unit_of(n)] = min(t, notes.get(unit_of(n), t))
    if not notes:
        return [], []
    red, wait = [], []
    con = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True, timeout=30)  # plain-open: the updater's state.db, read-only
    try:
        for (s, u), t in sorted(notes.items()):
            n = con.execute("SELECT COUNT(*) FROM runs WHERE source_id=? AND unit_id=? AND ts_utc>? "
                            "AND status NOT IN ('locked', 'window_stopped') AND COALESCE(note, '') NOT LIKE 'detect:%'",
                            (s, u, (t + dt.timedelta(hours=_wait_h())).strftime("%Y-%m-%dT%H:%M:%S+00:00"))).fetchone()[0]
            (red if n >= TURNS else wait).append(f"{s}/{u}: since {t:%Y-%m-%d %H:%M}Z, {n} turn(s) of the source after that")
    finally:
        con.close()
    if red:
        red.insert(0, "A PASS STORED NEW VALUES AND ITS CSVs ARE NOT BOOKED. The next turn of the source should have done "
                      "that. Read the source's run log.")
    if wait:
        wait = ["Passes that ended before their CSVs were made; the next turn of the source books them:",
                *("  " + x for x in wait), ""]
    return red, wait
