"""What a pass has stored and not yet recorded, so that a pass that dies does not leave an old CSV behind.

WHY (2026-12-24). A pass stores the new values first, makes the CSVs after that and records the unit last. A pass that
ended in between (the hard stop, a loss of power, an error of the fetcher after its first merge) left new values, old CSVs
and no record. The next merge finds the same values stored, so nothing "changed", and the old CSV stayed until the
publisher changed the series again.

HOW. merge writes a line here BEFORE it puts a changed file in place: the file, and the names of the series that change.
orchestrate.run_once removes the note after it has recorded the unit, and only if the CSV step was not lost. A note that is
there when the unit's turn begins is of a pass that died: its series go to csv_retry_queue, or, if their names are not known,
the source owes a full re-derive (_book_dead_pass), and the note is removed after that.

ONE NOTE FOR A SOURCE AND UNIT, JSON lines: {"file": ..., "keys": [...] or null}. null = not known: a file that is new or
replaced as a whole, or more than NAMES_MAX names. A last line that is cut was being written when the process died, before
its file was put in place: it says nothing.

WHERE. Beside state.db: <STATE_DIR>/unrecorded/. When the store is on R2, on R2 (_aqueduct/unrecorded/): the disk of a cloud
runner is thrown away, and a pass on the workstation writes the same store. Never in a store folder: the copy tools list
those.

NOT FOR a source that keeps a mark of its own (OWN_MARK, and every fetcher that opens an OwedMark or a CsvPending: those call
own_mark()). A note of a source that is paused or retired is not read, because the source has no turn. It is no debt and
colours nothing; when the source comes back, it is read then."""
from __future__ import annotations

import json
import os
import threading
from urllib.parse import quote

from . import blob, config
from .errors import TransientError

NAMES_MAX = 50_000                           # as the cursors of one pass (_common.CURSOR_CAP); above it the note names files only
R2_PREFIX = "_aqueduct/unrecorded/"
# their marks are read by the fetcher itself, or by the statcan lane. The unctad sources share _unctad.py
OWN_MARK = frozenset(("bea", "census", "fhfa", "imf_imts_direct", "insee_melodi", "oecd", "statcan", "usda", "wid"))
_LOCK = threading.Lock()                     # a fetcher can merge from more than one thread
_now: dict = {}                              # the unit in work: name, lines, names, files; {} = no note is kept


def _name(source_id: str, unit_id: str) -> str:
    return f"{quote(source_id, safe='')}__{quote(str(unit_id), safe='')}.jsonl"


def _path(name: str) -> str:
    return os.path.join(config.STATE_DIR, "unrecorded", name)


def _get(name: str) -> "bytes | None":
    r2 = blob._r2_routed()
    if r2 is not None:
        return r2.get(R2_PREFIX + name)
    try:
        with open(_path(name), "rb") as f:
            return f.read()
    except FileNotFoundError:
        return None


def _remove(name: str) -> None:
    r2 = blob._r2_routed()
    if r2 is not None:
        r2.delete(R2_PREFIX + name)
        return
    try:
        os.remove(_path(name))
    except FileNotFoundError:
        pass


def keeps_own_mark(source_id: str) -> bool:
    return source_id in OWN_MARK or source_id.startswith("unctad_")


def begin(source_id: str, unit_id: str) -> None:
    """Start of one unit's run, after an old note of it was read and removed."""
    with _LOCK:
        _now.clear()
        if not keeps_own_mark(source_id):
            _now.update(name=_name(source_id, unit_id), lines=[], names=0, files=set())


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
    file = str(path).replace("\\", "/").rsplit("/data/", 1)[-1]
    with _LOCK:
        if not _now or file in _now["files"]:            # a file that is in the note without names needs no second line
            return
        if keys is not None and _now["names"] + len(keys) > NAMES_MAX:
            keys = None
        line = json.dumps({"file": file, "keys": keys}, ensure_ascii=False, default=str) + "\n"
        try:
            r2 = blob._r2_routed()
            if r2 is not None:
                r2.put_atomic(R2_PREFIX + _now["name"], "".join([*_now["lines"], line]).encode("utf-8"))
            else:
                p = _path(_now["name"])
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "ab") as f:
                    f.write(line.encode("utf-8"))
                    f.flush()
                    os.fsync(f.fileno())
        except Exception as e:                                               # noqa: BLE001
            raise TransientError(f"the note of what this pass stores could not be written ({type(e).__name__}) - "
                                 f"{file} is not replaced") from e
        _now["lines"].append(line)
        if keys is None:
            _now["files"].add(file)
        else:
            _now["names"] += len(keys)


def end(recorded: bool) -> None:
    """The unit's turn is over. recorded: its record is written and its CSV step was not lost, so nothing is owed. Else the
    note stays for the next turn."""
    with _LOCK:
        if recorded and _now.get("lines"):
            _remove(_now["name"])
        _now.clear()


def read(source_id: str, unit_id: str) -> "dict | None":
    """The note of a pass that died: {"files": sorted names, "keys": {(file, key)}, "all_named": bool}, or None."""
    if keeps_own_mark(source_id):
        return None
    raw = _get(_name(source_id, unit_id))
    if raw is None:
        return None
    lines = raw.decode("utf-8", "replace").split("\n")
    files, keys, named = set(), set(), True
    for line in lines[:-1]:                                                  # what follows the last newline is cut or empty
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
            named = False                                                    # damaged: the series are not known
    return {"files": sorted(files), "keys": keys, "all_named": named}


def drop(source_id: str, unit_id: str) -> None:
    _remove(_name(source_id, unit_id))
