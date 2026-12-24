"""Where the files of a crawler go and where they wait for the store: one answer for the crawlers, the updater and the mail.

A crawler used to write into the store's local folder. After the switch to the self-hosted store (core/cutover.py) that
folder is what users get, so a crawler writes into a waiting folder on the same volume and outside the store, and only a
program that checks a file takes it into the store.

A source changes over some days before the switch, when tools/crawl_waiting.py writes PREPARED into its waiting folder (last,
after the crawler's notes). The flag of the switch is the second lock. There is no environment value: the programs are started
in different ways, and one that did not get the value would write into the store without a word. A mark or a flag that cannot
be read counts as there."""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import sys

from core import cutover

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DATA = os.path.join(_ROOT, "data")
LOGS = os.path.join(_ROOT, "logs")
STORE_ROOT = os.path.join(_DATA, "clean_full")
WAITING_ROOT = os.path.join(_DATA, "_waiting")           # never below STORE_ROOT: a listing of the store must not find it
PREPARED = "_prepared.json"
PREPARING = "_preparing.json"                            # `prepare` writes it first and removes it last
JOBS = {"istat": "istat_sliced", "cbs_nl": "cbs_nl", "gus_dbw": "gus_dbw"}      # source: its name in RELAUNCH_GUARD.ps1
EXIT_NOT_PREPARED = 4
REPAIR = "python tools/crawl_waiting.py {} --source {} (this shows what it would do; then the same command with --apply)"
SEND_OPEN = "_send_open.json"                            # the switch was given up: sending to the cloud store is open again


def store_dir(source: str) -> str:
    return os.path.join(STORE_ROOT, source)


def waiting_dir(source: str) -> str:
    return os.path.join(WAITING_ROOT, source)


def prepared(source: str) -> bool:
    try:
        os.stat(os.path.join(waiting_dir(source), PREPARED))
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError:
        return True
    return True


def in_waiting(source: str) -> bool:
    return prepared(source) or cutover.is_cut_over()


def out_dir(source: str) -> str:
    """The folder that the crawler of `source` writes to; its notes are read only from here."""
    return waiting_dir(source) if in_waiting(source) else store_dir(source)


_BEGUN: dict = {}                                        # source: the folder of this process


def not_prepared_mark(source: str) -> str:
    return os.path.join(LOGS, f"{JOBS.get(source, source)}.NOT_PREPARED")


def _is_there(path: str) -> bool:
    try:
        os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError:
        return True
    return True


def state(source: str) -> str:
    """'prepared'; 'cut' (the preparation did not end, so no crawler ever worked there); 'lost' (the folder is there and
    PREPARED is not: a crawler can have worked there, and its marks are the newest that exist); 'none' (no folder)."""
    if prepared(source):
        return "prepared"
    if not _is_there(waiting_dir(source)):
        return "none"
    return "cut" if _is_there(os.path.join(waiting_dir(source), PREPARING)) else "lost"


def not_ready(source: str) -> "tuple[str, str] | None":
    """(why the crawler of `source` must not start, the command that repairs it), or None. With a waiting folder, or after
    the switch, the marks must be the prepared ones. Without them it would begin again with empty marks, or go back into the
    store with old ones."""
    is_now, folder = state(source), waiting_dir(source)
    if is_now == "prepared" or (is_now == "none" and not cutover.is_cut_over()):
        return None
    if is_now == "lost":                                 # never --renew here: it would put the store's old marks over newer ones
        return f"{PREPARED} is not in {folder}; the marks of the crawler there can be newer than the store's", "restore-mark"
    why = "its preparation was cut" if is_now == "cut" else "the switch is made and it was not prepared"
    return f"{folder}: {why}", "prepare --renew"


def begin(source: str) -> str:
    """The folder of this process, asked once at its start. Not ready: a mark for the guard (it does not start a job that
    has one) and for the daily mail, one clear line, exit 4. Nothing was asked and nothing written."""
    fault = not_ready(source)
    if fault:
        line = f"NOT PREPARED: {fault[0]}. Repair: {REPAIR.format(fault[1], source)}"
        try:
            with open(not_prepared_mark(source), "w", encoding="utf-8") as f:
                f.write(line)
        except OSError as e:
            print(f"the mark for the guard could not be written ({type(e).__name__})", flush=True)
        print(line, flush=True)
        sys.exit(EXIT_NOT_PREPARED)
    for old in (not_prepared_mark(source), os.path.join(waiting_dir(source), PREPARING)):
        try:                                             # it is right again; and a crawler works here from now on, so a
            os.remove(old)                               # PREPARED that is lost later is "lost" and never "cut"
        except (FileNotFoundError, NotADirectoryError):
            pass
    _BEGUN[source] = out_dir(source)
    return _BEGUN[source]


class FolderChanged(RuntimeError):
    """The answer of out_dir() is another one than at the start of this process."""


def still(source: str) -> None:
    """Before each final replace. A process that did not begin() (a test, a tool) is not asked."""
    was = _BEGUN.get(source)
    if was is not None and (out_dir(source) != was or not_ready(source)):
        raise FolderChanged(f"{source}: this process writes into {was}, and that is no longer the right folder. Nothing was "
                            f"replaced; start the crawler again")


class StoreIsNewer(RuntimeError):
    """Two different files of one name, and the store's is the younger one: a person must look."""


def held_files(source: str, name: str) -> list:
    """The held files of that name in both folders, the youngest first. READ ONLY."""
    got = []
    for d in (waiting_dir(source), store_dir(source)):
        try:
            got.append((-os.stat(os.path.join(d, name)).st_mtime, len(got), os.path.join(d, name)))
        except (FileNotFoundError, NotADirectoryError):
            pass
    return [p for _t, _i, p in sorted(got)]


def held_file(source: str, name: str) -> "str | None":
    """The ONE held file, for a crawler that rebuilds a file from the held one (cbs_nl, gus_dbw): the waiting one if it is
    there, else the store's. StoreIsNewer stops the work on that one table or area, not the program. istat adds
    periods to the store's file from another program, so it uses held_files()."""
    got = held_files(source, name)
    if len(got) < 2:
        return got[0] if got else None
    waiting = os.path.join(waiting_dir(source), name)
    if got[0] != waiting and not same_content(*got):
        raise StoreIsNewer(f"{source}/{name}: the store's file is younger than the waiting one, and they are not the same")
    return waiting


def same_content(a: str, b: str) -> bool:
    return os.path.getsize(a) == os.path.getsize(b) and sha256(a) == sha256(b)


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def may_send(source: str) -> bool:
    """May a file of `source` go into the served store now? Not between the preparation and the switch: in that time the
    local store and the cloud store must stay equal, because one is proved with the other."""
    return cutover.is_cut_over() or not prepared(source) or os.path.isfile(os.path.join(waiting_dir(source), SEND_OPEN))


def refuse_if_closed(sources, tool: str) -> None:
    """For a tool that writes the cloud store from the local one. `sources` None or empty = all of them."""
    shut = [s for s in sorted(JOBS) if (not sources or s in sources) and not may_send(s)]
    if shut:
        raise SystemExit(f"REFUSED: {tool} would send {', '.join(shut)}. Between the preparation ({closed_since(shut[0])}) and the "
                         f"switch nothing of them is sent, because the local store and the cloud store are proved with each other "
                         f"(tools/crawl_waiting.py). Name the other sources, or see open-sending there")


def closed_since(source: str) -> str:
    """The day since when may_send() is False, for the mail."""
    try:
        t = os.stat(os.path.join(waiting_dir(source), PREPARED)).st_mtime
    except OSError:
        return "an unknown day"
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d")
