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
import os

from core import cutover

_DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
STORE_ROOT = os.path.join(_DATA, "clean_full")
WAITING_ROOT = os.path.join(_DATA, "_waiting")           # never below STORE_ROOT: a listing of the store must not find it
PREPARED = "_prepared.json"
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


def may_send(source: str) -> bool:
    """May a file of `source` go into the served store now? Not between the preparation and the switch: in that time the
    local store and the cloud store must stay equal, because one is proved with the other."""
    return cutover.is_cut_over() or not prepared(source) or os.path.isfile(os.path.join(waiting_dir(source), SEND_OPEN))


def closed_since(source: str) -> str:
    """The day since when may_send() is False, for the mail."""
    try:
        t = os.stat(os.path.join(waiting_dir(source), PREPARED)).st_mtime
    except OSError:
        return "an unknown day"
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%d")
