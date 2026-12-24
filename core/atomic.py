"""One atomic file replacement that survives a reader holding the target open.

WHY THIS EXISTS. On Windows `os.replace(tmp, dest)` raises `PermissionError [WinError 5]` while
another process holds `dest` open - and every tool in this repository that reads a parquet
footer does exactly that. A reviewer demonstrated the collision in both directions on
2026-09-02: a plain read handle and a `pyarrow.ParquetFile` handle each make the writer's
replace fail, while a DuckDB `read_parquet` cursor does not.

The consequence is not theoretical. `catalog_table_grain._date_range` and `derive_one._row_count`
both open footers, and both would be pointed at stores whose crawlers are writing - so
measuring the catalogue could kill the crawl. Today that fear is why the gus_dbw repair cannot
be run at all: its crawler writes continuously, and the 16 areas serving a nine-day-old vintage
stay stale because touching their files might stop the process that maintains them.

A bounded retry removes the whole class. A footer read holds the file for milliseconds, so a
handful of short sleeps clears every real collision, and a genuinely stuck handle still surfaces
as an error rather than being swallowed - which is the half that matters, because a replace that
silently did nothing is how a run reports success having written nothing (R641).

POSIX renames regardless of open handles, so this is a no-op there by construction rather than
by accident.
"""
from __future__ import annotations

import contextlib
import glob
import os
import time
import uuid

# A footer read holds the file for milliseconds. These waits sum to about 3.1 seconds, which is
# three orders of magnitude more than the collision needs and still short enough that a real
# lock - another writer, an antivirus scan that never ends - is reported rather than waited on.
BACKOFF_S = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6)


def to_disk(path: str) -> None:
    """Wait until the bytes of a finished file are on the disk. Call it before the file takes the place of another one:
    the system can write the new name first, and after a loss of power that name then stands for a file of zeros.
    Tried again while another program (a virus scanner) holds the new file."""
    for wait in (*BACKOFF_S, None):
        try:
            with open(path, "rb+") as f:
                os.fsync(f.fileno())
            return
        except PermissionError:
            if wait is None:
                raise
            time.sleep(wait)


def atomic_replace(tmp: str, dest: str, retries: "tuple | None" = None,
                   on_retry=None) -> None:
    """`os.replace(tmp, dest)`, retried while a reader holds `dest` open.

    Raises the last `PermissionError` if every attempt fails, because a replace that quietly
    did not happen is worse than one that failed loudly: the caller goes on to report the new
    data as written. Every other OSError is raised immediately - a missing directory or a
    cross-device link is not going to resolve itself in 3.1 seconds.
    """
    to_disk(tmp)
    waits = BACKOFF_S if retries is None else tuple(retries)
    last = None
    for i, wait in enumerate((*waits, None)):
        try:
            os.replace(tmp, dest)
            return
        except PermissionError as e:                 # a reader holds dest (Windows)
            last = e
            if wait is None:
                break
            if on_retry is not None:
                on_retry(i + 1, wait, e)
            time.sleep(wait)
    raise last


TEMP_SUFFIX = ".replacing.tmp"        # never ".parquet": the listings of a store folder must not see it
LEFTOVER_S = 24 * 3600                # an unfinished file this old is of a run that was killed


def temp_beside(dest: str) -> str:
    """A name in the folder of `dest` for the file that will replace it. Removes what a killed run left for it."""
    for old in glob.glob(glob.escape(dest) + ".*" + TEMP_SUFFIX):
        try:
            if time.time() - os.path.getmtime(old) > LEFTOVER_S:
                os.remove(old)
        except OSError:
            pass
    return f"{dest}.{os.getpid()}.{uuid.uuid4().hex[:8]}{TEMP_SUFFIX}"


@contextlib.contextmanager
def replacing(dest: str):
    """`with replacing(dest) as tmp:` - write the whole file to `tmp`; at the end of the block it takes the place of
    `dest`.

    A run that is cut, or a block that raises, leaves `dest` as it was. A block that leaves no file at `tmp` (nothing
    to write) leaves `dest` as it was too. Close every writer of `tmp` inside the block: Windows moves no open file."""
    tmp = temp_beside(dest)
    try:
        yield tmp
        if os.path.exists(tmp):
            atomic_replace(tmp, dest)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def replaced_after(tmp: str, dest: str) -> int:
    """`atomic_replace`, returning how many retries it took. For callers that log."""
    n = 0

    def count(_attempt, _wait, _e):
        nonlocal n
        n += 1

    atomic_replace(tmp, dest, on_retry=count)
    return n


def write_json(dest: str, obj, **dumps) -> None:
    """Write `obj` as JSON to `dest`. A run that is cut leaves `dest` as it was, never a part of a file."""
    import json                                              # noqa: PLC0415
    tmp = f"{dest}.{os.getpid()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(obj, **dumps))
        atomic_replace(tmp, dest)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def read_json(path: str):
    """The content of a JSON file, or None when it is absent, empty or broken: the caller then makes it again. A list
    that a cut run left half written stopped its source until a person deleted it."""
    import json                                              # noqa: PLC0415
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f) or None
    except (FileNotFoundError, ValueError):
        return None
