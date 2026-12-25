"""Blob (object) accessor — filesystem primitives + the cloud-portable Blob interface.

Two layers live here on purpose (UPDATER_BUILD_PLAN.md §1.1 step 3, §1.3):

1. Module-level path functions (exists / read_table / write_table_atomic /
   row_count): what the ~75 strategy fetchers call against store paths. With
   AQUEDUCT_BACKEND=local they are the original filesystem primitives
   (atomic publish = per-process unique ``.tmp`` + ``os.replace``); with
   AQUEDUCT_BACKEND=r2 they route to the bucket via path→key translation
   (see the Layer-1 banner below) so every fetcher is CI-capable unedited.

2. The Blob interface (``LocalBlob`` / ``R2Blob`` + ``from_env``): a uniform
   ``get/put_atomic/etag/exists`` handle so the SAME invariant-guarded publish
   (merge.merge_and_write) runs against local files at home and R2 objects in
   CI. Backend selection is the env var ``AQUEDUCT_BACKEND``: ``local``
   (default, filesystem) or ``r2`` (boto3 via core.r2_util, bucket
   ``econ-data``). ``cloud`` — the D1-native StateStore of the original design
   — is an explicit v1 non-goal (plan §7) and is rejected loudly rather than
   left half-working.

WHY ``put_atomic`` is a plain PUT on R2: R2 PUTs are atomic per key (plan D-3)
— a reader sees the old object or the new object, never a torn write — so no
temp-key + CopyObject dance is needed. Objects here are well under the 5 GB
single-PUT limit (state.db.zst ~tens of MB, per-source parquet ≤ ~4.6 GB;
giants never publish through CI at all, plan §3.4).
"""
from __future__ import annotations
import errno
import hashlib
import io
import json
import os
import sys
import threading
import time
import shutil
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

from core.atomic import to_disk

from .errors import DefinitiveError, StoreFileUnreadable
from .notes import STORE_UNREADABLE_NOTE

# ---------------------------------------------------------------------------
# Layer 1 — path primitives used directly by the ~75 fetchers.
#
# BACKEND ROUTING (the one choke point that makes every fetcher CI-capable
# without editing any of them): with AQUEDUCT_BACKEND=r2 these four functions
# translate the local store path (…/data/clean_full/<src>/x.parquet) to the R2
# object key (clean_full/<src>/x.parquet) and read/publish against the bucket —
# R2 is the source of truth in CI. Writes ALSO keep the local file at the
# original path: that mirror is what plan §1.1-step-5 needs so $ECONDL_DATA can
# point at the runner scratch store for the CSV derive (bytes already in hand,
# no re-download). With AQUEDUCT_BACKEND=local (default) behavior is
# byte-identical to the original filesystem-only implementation.
# ---------------------------------------------------------------------------


def _r2_routed():
    """The active R2Blob when AQUEDUCT_BACKEND=r2, else None (= local mode)."""
    if os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower() == "r2":
        return from_env("r2")
    return None


def _path_to_key(path: str) -> str:
    """Map a local store path to its R2 object key: everything after the last
    /data/ segment. Refuses loudly on paths outside the store — guessing a key
    could publish data to the wrong object."""
    norm = str(path).replace("\\", "/")
    i = norm.rfind("/data/")
    if i == -1:
        raise ValueError(
            f"cannot derive an R2 key from {path!r}: no /data/ segment. "
            "R2-routed blob helpers only accept store paths (…/data/<tier>/…).")
    return norm[i + len("/data/"):]


def _to_disk(tmp: str) -> None:
    """The bytes of `tmp` are on the disk before it becomes the store file (core.atomic.to_disk). Under r2 the local file is
    only a copy for this run, and nothing waits for it."""
    if _r2_routed() is None:
        to_disk(tmp)


# "NO ROWS" AND "CANNOT BE READ" ARE TWO ANSWERS (2026-12-24). row_count gave 0 for a file that was there and could not be
# read, and every guard of the form `if old_rows and new < old_rows * floor` was then off, just when it was needed.
# stored_rows raises, and a guard asks that. row_count still gives a number, because many callers only add numbers up
# after their merges, and an error there would lose the CSV step of what was merged; but the file is noted here, and
# orchestrate.run_once then puts its name first in the error of the unit, which is no longer ok.
_UNREADABLE: dict = {}


def note_unreadable(path: str, why) -> StoreFileUnreadable:
    """Note the file for the unit in work; returns the error for the caller that must stop."""
    norm = str(path).replace("\\", "/")
    name = norm[norm.rfind("/data/") + len("/data/"):] if "/data/" in norm else norm
    _UNREADABLE[name] = f"{type(why).__name__}: {str(why)[:120]}"
    return StoreFileUnreadable(f"{STORE_UNREADABLE_NOTE}: {name} ({_UNREADABLE[name]}), existing data kept")


def unreadable_reset() -> None:
    _UNREADABLE.clear()


def unreadable_text() -> str:
    """'' or one segment for the error of the unit: the files that could not be read since unreadable_reset."""
    if not _UNREADABLE:
        return ""
    names = sorted(_UNREADABLE)
    more = f" and {len(names) - 10} more" if len(names) > 10 else ""
    return f"{STORE_UNREADABLE_NOTE}: {', '.join(names[:10])}{more} ({_UNREADABLE[names[0]]})".replace(";", ",")


_LOOK_BYTES = 1 << 24


def is_damage(e: BaseException, path: str) -> bool:
    """Does this error of a read say that the file itself is bad? Not: absent, held by another program, too many open
    files, or (under r2) a fault of the connection. pyarrow's own OSError for bad content has no errno, and neither has the
    one for a file of which another program has locked a part: so the file is read once more without pyarrow."""
    if _r2_routed() is not None:
        return isinstance(e, pa.ArrowInvalid)
    if not (isinstance(e, pa.ArrowInvalid) or isinstance(e, OSError) and e.errno in (None, errno.EIO)):
        return False
    try:
        with open(path, "rb", buffering=0) as f:
            while f.read(_LOOK_BYTES):
                pass
    except (PermissionError, FileNotFoundError):
        return False
    except OSError:
        pass
    return True


def exists(path: str) -> bool:
    r2 = _r2_routed()
    if r2 is not None:
        return r2.exists(_path_to_key(path))
    return os.path.exists(path)


def read_table(path: str, columns=None):
    """A stored parquet as an Arrow table, R2-routed. `columns` projects the
    read (same semantics as pq.read_table's columns=) so a fetcher learning each
    series' last obs_date can pull just the two columns it needs. columns=None
    (the default) reads every column, so existing callers are unchanged.

    THIS is the CI-safe read: a raw pq.read_table(path) reads the local path,
    which does not exist on a GitHub runner (AQUEDUCT_BACKEND=r2) even though the
    parquet is in R2 -> the fetcher silently ingests nothing (ledger R36)."""
    r2 = _r2_routed()
    if r2 is not None:
        data = r2.get(_path_to_key(path))
        if data is None:
            raise FileNotFoundError(f"R2 object absent for {path!r}")
        return pq.read_table(io.BytesIO(data), columns=columns)
    # partitioning=None: the FILE's own columns, as the R2 branch gives. By default Arrow adds a
    # column for a folder named period=2013q3, and merge then refuses the source's next write to
    # that file ("new data is missing column(s) ['period']").
    return pq.read_table(path, columns=columns, partitioning=None)


def iter_batches(path: str, columns=None, batch_size: int = 1_000_000):
    """Yield a stored parquet as Arrow RecordBatches, R2-routed like read_table.

    WHY THIS EXISTS (2026-07-30). read_table materialises the WHOLE table, and `columns=`
    only narrows the row WIDTH — it does not bound the peak. statcan's largest cube,
    98100435.parquet, is 962,150,400 rows: reading every column decodes to roughly 67 GB
    on a 16 GB runner, and projecting to the four string columns one caller needs still
    lands near 56 GB. Narrowing a fatal read to a slightly smaller fatal read is not a fix.

    Iterating row groups keeps DECODED memory to one batch. Under the R2 backend the
    object still has to come over the wire in full (~2 GB compressed for that cube), but
    the compressed bytes are the floor, not the ~56 GB decode.

    Use this for any scan whose result is an AGGREGATE (a max, a map, a count) rather than
    the table itself. See tools/audit_cursor_blowup.py, CLASS 2.
    """
    r2 = _r2_routed()
    if r2 is not None:
        data = r2.get(_path_to_key(path))
        if data is None:
            raise FileNotFoundError(f"R2 object absent for {path!r}")
        pf = pq.ParquetFile(io.BytesIO(data))
    else:
        pf = pq.ParquetFile(path)
    for batch in pf.iter_batches(batch_size=batch_size, columns=columns):
        yield batch


def read_schema(path: str):
    """The Arrow schema of a stored parquet, R2-routed like read_table.
    Replaces a raw pq.ParquetFile(path).schema_arrow, which reads a local path
    absent on a CI runner under AQUEDUCT_BACKEND=r2 (ledger R36)."""
    r2 = _r2_routed()
    if r2 is not None:
        data = _r2_footer_buffer(r2, _path_to_key(path))   # the schema is in the footer: tail GETs only
        if data is None:
            raise FileNotFoundError(f"R2 object absent for {path!r}")
        return pq.read_schema(io.BytesIO(data))
    return pq.read_schema(path)


def read_metadata(path: str):
    """The parquet FileMetaData of a stored parquet, R2-routed like read_schema.

    Exists so an aggregate that parquet already knows (a column min/max held in the
    row-group statistics) can be answered from the FOOTER instead of decoding data.
    Locally that is a couple of seeks; there is no decode at any file size.

    Under the R2 backend only the object's TAIL comes over the wire (_r2_footer_buffer: one
    ranged GET, two for a footer over 1 MiB) - before 2026-11-19 the whole object was
    downloaded to read it, which saved the decode but not the GET.
    """
    r2 = _r2_routed()
    if r2 is not None:
        data = _r2_footer_buffer(r2, _path_to_key(path))
        if data is None:
            raise FileNotFoundError(f"R2 object absent for {path!r}")
        return pq.read_metadata(io.BytesIO(data))
    return pq.read_metadata(path)


def refuse_twin_name(path: str) -> None:
    """Raise when the disk has a file at `path` whose name differs only in capital letters.

    R2 keeps "AL.parquet" and "Al.parquet" as two objects. A Windows disk opens the same file for both, so a write of the
    second name would replace or extend the data of the first (WID lists the countries AL and Al, 2026-12-24)."""
    if os.path.exists(path):
        have, name = os.path.basename(os.path.realpath(path)), os.path.basename(path)
        if have != name and have.lower() == name.lower():
            raise DefinitiveError(f"NAME REFUSED: {name} and the stored {have} differ only in capital letters and are one file on "
                                  "this disk; nothing was written")


def write_table_atomic(path: str, table, compression: str = "zstd") -> None:
    refuse_twin_name(path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # Per-process+per-call unique temp name so two concurrent writers (different
    # runners/threads) can never clobber each other's in-progress temp file.
    tmp = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        pq.write_table(table, tmp, compression=compression)
        _to_disk(tmp)
        # RETRY THE REPLACE. os.replace onto an existing file is atomic on POSIX but can fail
        # on Windows with PermissionError(13) whenever anything holds a transient handle on
        # the target - an antivirus scanning the file we just wrote, an indexer, or a reader
        # that has not yet released it. It is a RACE, not a permission problem: the same call
        # succeeds moments later.
        #
        # This is not hypothetical. cepii_gravity streams a 1.25 GB CSV and re-publishes the
        # same parquet every batch, so it performs this replace hundreds of times in one run;
        # on 2026-08-01 it lost the race after 20,000,000 rows and the whole source
        # transient-failed with "Access is denied" having merged nothing. A source that dies
        # 20 million rows in because of a momentary file lock is a source that never finishes.
        #
        # Bounded and loud: six attempts over ~3 s, then the original error propagates. POSIX
        # is unaffected - the first attempt succeeds and the loop costs nothing.
        for attempt in range(6):
            try:
                os.replace(tmp, path)  # atomic publish — readers never see a half-written file
                break
            except PermissionError:
                if attempt == 5:
                    raise
                time.sleep(0.2 * (2 ** attempt))
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
    r2 = _r2_routed()
    if r2 is not None:
        # R2 is the publish target in CI; the local file written above doubles
        # as the scratch-store mirror for the same-run CSV derive ($ECONDL_DATA).
        with open(path, "rb") as fh:
            r2.put_atomic(_path_to_key(path), fh.read())


def list_parquets(dir_path: str, recursive: bool = False) -> list[str]:
    """Sorted parquet names inside a store dir, R2-routed.

    Replaces ``os.listdir(out_dir)`` / ``glob.glob(out_dir/*.parquet)`` in fetchers:
    the local store dir is absent on a CI runner (AQUEDUCT_BACKEND=r2) — a raw
    listdir either trips the fetcher's "source dir missing" DefinitiveError or,
    worse, silently yields zero flows (ledger R36, same class as raw reads).

    Default (``recursive=False``) returns BASENAMES ONLY, so existing callers keep their
    ``os.path.join(out_dir, fn)`` shape and a nested key can never masquerade as a top-level
    flow. That default is deliberate and unchanged.

    ``recursive=True`` returns names RELATIVE to dir_path, so nested layouts come back as
    ``"Regional/CAINC5S.parquet"``. Needed because not every store is flat: bea's 591 files
    live at ``clean_full/bea/<Dataset>/<Table>.parquet``, and a non-recursive listing of that
    directory returns an empty list — indistinguishable from an empty store. The caller still
    joins onto dir_path, and the separator is normalised so a Windows join produces the same
    key an R2 listing did.
    """
    r2 = _r2_routed()
    if r2 is not None:
        prefix = _path_to_key(dir_path).rstrip("/") + "/"
        names = []
        paginator = r2.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=r2.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                name = obj["Key"][len(prefix):]
                if not name or not name.endswith(".parquet"):
                    continue
                if recursive or "/" not in name:
                    names.append(name)
        return sorted(names)
    if not os.path.isdir(dir_path):
        return []
    if not recursive:
        return sorted(f for f in os.listdir(dir_path)
                      if f.endswith(".parquet")
                      and os.path.isfile(os.path.join(dir_path, f)))
    out = []
    for root, _dirs, files in os.walk(dir_path):
        for f in files:
            if f.endswith(".parquet"):
                rel = os.path.relpath(os.path.join(root, f), dir_path)
                out.append(rel.replace(os.sep, "/"))   # match the R2 key spelling
    return sorted(out)


def read_bytes(path: str) -> bytes | None:
    """Raw bytes of a store-adjacent non-parquet sidecar (…/data/<tier>/<src>/_x.json),
    R2-routed like read_table; None when absent. A fetcher that keeps per-survey
    state beside the data (e.g. bls's _vintages.json) must read it through here —
    a plain open(path) sees nothing on a CI runner and the state resets every run."""
    r2 = _r2_routed()
    if r2 is not None:
        return r2.get(_path_to_key(path))
    if not os.path.exists(path):
        return None
    with open(path, "rb") as fh:
        return fh.read()


def write_bytes_atomic(path: str, data: bytes) -> None:
    """Atomic publish of a non-parquet sidecar, R2-routed (tmp + os.replace locally,
    single PUT on R2; the local file doubles as the scratch-store mirror, same
    contract as write_table_atomic)."""
    refuse_twin_name(path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
        _to_disk(tmp)
        # Retried for the Windows transient-handle race exactly as commit_local_file retries it: a
        # reader holding the sidecar open makes os.replace raise PermissionError, and the statcan
        # lane's state write sits between a published merge and the record of it (lane review P1).
        for attempt in range(6):
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                if attempt == 5:
                    raise
                time.sleep(0.2 * (2 ** attempt))
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
    r2 = _r2_routed()
    if r2 is not None:
        r2.put_atomic(_path_to_key(path), data)


def publish_file(path: str) -> int:
    """Publish an ALREADY-WRITTEN local store file to R2 by STREAMING it from disk.

    For the one case write_table_atomic cannot serve: a reused production ingest that
    writes its own parquet with a raw pq.ParquetWriter. Those bytes are already correct
    on disk at the store path — they simply never reached R2, because blob is the only
    writer that knows about R2 (ledger R36). Reading such a file back with pq.read_table
    just to hand the table to write_table_atomic would materialise it whole in RAM;
    fed_board's Z.1 release alone is a ~590MB zip, which is how a CI runner OOMs.

    Returns bytes published, 0 if the file is absent. Under the local backend the file
    is already AT its store path, so this is a no-op that just reports the size.
    """
    if not os.path.exists(path):
        return 0
    r2 = _r2_routed()
    if r2 is not None:
        r2.put_file(_path_to_key(path), path)
    return os.path.getsize(path)


def stored_size(path: str) -> int | None:
    """Byte length of a stored object, R2-routed (one HEAD under r2); None when absent.

    Lets a caller pick a bounded-memory path BEFORE it downloads anything
    (merge.merge_and_write_bounded)."""
    r2 = _r2_routed()
    if r2 is not None:
        return r2.size(_path_to_key(path))
    return os.path.getsize(path) if os.path.exists(path) else None


def _remove_quietly(p: str) -> None:
    try:
        if os.path.exists(p):
            os.remove(p)
    except OSError:
        pass


def local_copy(path: str) -> tuple[str, bool] | None:
    """A local FILE holding the stored parquet, R2-routed like read_table.

    For readers that need a filesystem path rather than bytes — DuckDB's read_parquet in
    merge.merge_and_write_bounded. Returns (local_path, is_temporary), or None when the object
    is absent.

    Under the local backend the store file IS the answer and nothing is copied. Under r2 the
    object is STREAMED to a sibling temp file with boto3's download_file — the same client call
    tools/mirror_sync.py and tools/resync_and_repair.py already make against this bucket — so,
    unlike read_table/get, the compressed bytes never sit in memory whole. The caller removes
    the temp file when is_temporary is True.
    """
    r2 = _r2_routed()
    if r2 is None:
        return (path, False) if os.path.exists(path) else None
    from botocore.exceptions import ClientError
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.src"
    try:
        r2.client.download_file(r2.bucket, _path_to_key(path), tmp)
    except ClientError as e:
        _remove_quietly(tmp)
        if _is_404(e):
            return None
        raise
    except BaseException:
        _remove_quietly(tmp)
        raise
    return tmp, True


# Above this a committed file is uploaded as a streamed multipart (put_file, as publish_file
# does) instead of one PUT of its bytes, so a writer that streamed a table to disk does not
# have to hold a large compressed file in memory just to publish it.
_SINGLE_PUT_MAX_BYTES = 256 * 1024 * 1024


def commit_local_file(tmp_path: str, path: str) -> None:
    """Publish a parquet ALREADY WRITTEN to tmp_path as the store object at path.

    For writers that stream a table to disk rather than materialise it
    (merge.merge_and_write_bounded). Same two steps as write_table_atomic: the atomic local
    replace, retried for the Windows transient-handle race exactly as write_table_atomic retries
    it, then under r2 the same single put_atomic of the file's bytes (so the object keeps a
    single-part ETag). Above _SINGLE_PUT_MAX_BYTES it streams a multipart upload instead.
    """
    refuse_twin_name(path)
    _to_disk(tmp_path)
    for attempt in range(6):
        try:
            os.replace(tmp_path, path)
            break
        except PermissionError:
            if attempt == 5:
                raise
            time.sleep(0.2 * (2 ** attempt))
    r2 = _r2_routed()
    if r2 is not None:
        key = _path_to_key(path)
        if os.path.getsize(path) <= _SINGLE_PUT_MAX_BYTES:
            with open(path, "rb") as fh:
                r2.put_atomic(key, fh.read())
        else:
            r2.put_file(key, path)


# How much of an object's tail the FIRST ranged GET asks for when only its parquet footer is needed.
# The footer is the thrift FileMetaData (one entry per row group x column) plus 8 bytes; a footer larger
# than this costs exactly one more ranged GET, never the object.
_FOOTER_TAIL_BYTES = 1 << 20


def _r2_footer_buffer(r2, key: str) -> bytes | None:
    """Bytes that pq.read_metadata parses to the SAME FileMetaData as the whole object - fetched with
    ranged GETs of the object's tail only. None when the object is absent (as R2Blob.get returns).

    WHY (2026-11-19). row_count used to r2.get() the whole object to read a few KB of footer. For
    unctad_biotrademerch that is 18,834,328,493 bytes, downloaded whole on every pass that admits the
    source (it was budget-skipped in every pass from 11-13 to 11-18), and the 08-30 run died in
    botocore's ResponseStreamingError at 17.3 GB - a count killed by a download it never needed.

    How: a suffix GET of the last _FOOTER_TAIL_BYTES gives the 8-byte trailer (footer length + "PAR1")
    and the object's total size (Content-Range). If the footer is longer than that tail, ONE more GET of
    exactly the footer's bytes, conditional on the first GET's ETag so a replaced object cannot splice
    two versions; a replaced object (412) or one deleted in between restarts the read, at most 3 times.
    A tail response with no ETag cannot make that second GET conditional, so it raises IOError instead.
    After 3 restarts one last suffix GET decides: an object deleted by then gives None (today's answer
    for a deleted object); one still there but changing on every read raises IOError.
    The returned buffer is "PAR1" + footer + trailer: a parquet file with no data pages, whose metadata
    is byte-for-byte the footer pyarrow would parse from the whole object.

    Errors keep today's TYPE: when the tail IS the whole object (an object no bigger than the window -
    including one under 8 bytes) the whole object is returned and pyarrow parses exactly what get() would
    have given it; a tail with bad magic or an impossible footer length is returned as-is, so pyarrow
    raises the same ArrowInvalid it raises on the whole object. Transport errors propagate as before."""
    from botocore.exceptions import ClientError
    for _attempt in range(3):
        got = r2.get_range(key, f"bytes=-{_FOOTER_TAIL_BYTES}")
        if got is None:
            return None
        tail, total, etag = got
        if len(tail) >= total:
            return tail                                    # the whole object: parse exactly what get() gave
        if len(tail) < 8 or tail[-4:] != b"PAR1":
            return tail                                    # not a parquet trailer: pyarrow raises its own error
        need = int.from_bytes(tail[-8:-4], "little") + 8   # footer + length + magic
        if need + 4 > total:
            return tail                                    # footer longer than the file: pyarrow refuses it
        if need > len(tail):
            if not etag:
                raise IOError(f"{key}: the tail GET carried no ETag - the footer GET cannot be conditional")
            try:
                got = r2.get_range(key, f"bytes={total - need}-{total - 1}", if_match=etag)
            except ClientError as e:
                if _is_precondition_failed(e):
                    continue                               # replaced between the two GETs: start over
                raise
            if got is None:
                continue                                   # deleted in between: the next suffix GET says so
            tail = got[0]
            if len(tail) != need:
                raise IOError(f"{key}: ranged GET of the {need}-byte footer returned {len(tail)} bytes")
        return b"PAR1" + tail[-need:]
    if r2.get_range(key, f"bytes=-{_FOOTER_TAIL_BYTES}") is None:
        return None                                        # deleted by now: answer as get() would (0 / FileNotFoundError)
    raise IOError(f"{key}: object changed during 3 footer reads")


def stored_rows(path: str) -> int:
    """Rows of a stored parquet; 0 when there is no such file. RAISES StoreFileUnreadable when the file is there and its
    row count cannot be read: the answer for a guard. Raises the error as it is when the file is not the cause (is_damage)."""
    r2 = _r2_routed()
    if r2 is not None:
        data = _r2_footer_buffer(r2, _path_to_key(path))
        if data is None:
            return 0
        src = io.BytesIO(data)
    elif not os.path.exists(path):
        return 0
    else:
        src = path
    try:
        return pq.read_metadata(src).num_rows
    except FileNotFoundError:                                            # taken away since the question above
        return 0
    except Exception as e:                                               # noqa: BLE001
        if r2 is None and not is_damage(e, path):                              # under r2 the bytes are here already
            raise
        raise note_unreadable(path, e) from e


def row_count(path: str) -> int:
    """stored_rows for a total or a message: 0 also for a file that cannot be read; a damaged one is noted (_UNREADABLE)."""
    try:
        return stored_rows(path)
    except StoreFileUnreadable:
        return 0
    except OSError:
        if _r2_routed() is not None:
            raise                                                        # a fault of the connection, as before
        return 0


# ---------------------------------------------------------------------------
# Layer 2 — the Blob interface (local | r2), selected by AQUEDUCT_BACKEND
# ---------------------------------------------------------------------------

R2_BUCKET = "econ-data"


def _file_range(path: str, byte_range: str, if_match: str | None):
    """A ranged read of a local file with R2Blob.get_range's contract: (body, total_size, version token).
    The token stands in for an ETag (size + mtime); a mismatch with `if_match` raises IOError - the file
    changed between two reads - rather than return bytes from two versions."""
    st = os.stat(path)
    token = f"{st.st_size}:{st.st_mtime_ns}"
    if if_match is not None and if_match != token:
        raise IOError(f"{path}: changed between two ranged reads")
    n = st.st_size
    start, end = _parse_range(n, byte_range)
    if start > end:
        return b"", n, token
    with open(path, "rb") as f:
        f.seek(start)
        return f.read(end - start + 1), n, token


def _parse_range(n: int, byte_range: str) -> tuple[int, int]:
    """(start, end) inclusive of an HTTP byte range against an object of n bytes; start > end = nothing."""
    a, _, b = byte_range.split("=", 1)[1].partition("-")
    if a == "":
        return max(0, n - int(b)), n - 1
    return int(a), min(int(b) if b else n - 1, n - 1)


def bytes_range(data: bytes, byte_range: str):
    """get_range's contract over bytes already in memory - for in-memory Blob twins (test fakes)."""
    start, end = _parse_range(len(data), byte_range)
    return (data[start:end + 1] if start <= end else b""), len(data), None


class LocalBlob:
    """Filesystem Blob. Keys are paths — absolute, or joined onto ``root``.

    ``etag()`` is the md5 hexdigest of the file bytes: the same value a
    single-part S3/R2 PUT reports as its ETag, so compare-and-swap logic can be
    exercised (and unit-tested) with no cloud at all.
    """

    def __init__(self, root: str | None = None):
        self.root = root

    def _path(self, key: str) -> str:
        if self.root and not os.path.isabs(key):
            return os.path.join(self.root, key)
        return key

    def get(self, key: str) -> bytes | None:
        p = self._path(key)
        if not os.path.exists(p):
            return None
        with open(p, "rb") as f:
            return f.read()

    def get_range(self, key: str, byte_range: str, *, if_match: str | None = None):
        """R2Blob.get_range's twin on a file (same return shape, None when absent)."""
        p = self._path(key)
        return _file_range(p, byte_range, if_match) if os.path.exists(p) else None

    def put_atomic(self, key: str, data: bytes, *, plain: bool = False) -> None:   # local files: bytes as given
        p = self._path(key)
        refuse_twin_name(p)
        d = os.path.dirname(p)
        if d:
            os.makedirs(d, exist_ok=True)
        tmp = f"{p}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            with open(tmp, "wb") as f:
                f.write(data)
            if p.endswith(".parquet"):                 # a store file; a CSV can be made again, and there are many of them
                _to_disk(tmp)
            os.replace(tmp, p)  # atomic publish, same guarantee as write_table_atomic
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass

    def put_file(self, key: str, src_path: str) -> None:
        """Stream a file into the store. A no-op when src is already the store path."""
        p = self._path(key)
        if os.path.abspath(p) == os.path.abspath(src_path):
            return
        refuse_twin_name(p)
        d = os.path.dirname(p)
        if d:
            os.makedirs(d, exist_ok=True)
        shutil.copyfile(src_path, p)

    def etag(self, key: str) -> str | None:
        data = self.get(key)
        if data is None:
            return None
        return hashlib.md5(data).hexdigest()

    def exists(self, key: str) -> bool:
        return os.path.exists(self._path(key))


# Extension -> ContentType for R2 PUTs. Only types the Worker actually serves
# raw need an entry; everything else falls back to S3's application/octet-stream.
# text/csv matches core/derive_csv.py's backfill PUTs exactly.
_CONTENT_TYPES = {
    ".csv": "text/csv",
    ".json": "application/json",
}


def _is_404(exc) -> bool:
    """True when a botocore ClientError means 'object does not exist'."""
    resp = getattr(exc, "response", None) or {}
    code = str(resp.get("Error", {}).get("Code", ""))
    status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in ("404", "NoSuchKey", "NotFound") or status == 404


def _is_precondition_failed(exc) -> bool:
    """True when a botocore ClientError means 'the condition of a conditional PUT did not hold'.

    R2 documents one answer for a failed If-Match / If-None-Match on PutObject: HTTP 412 with the S3
    code PreconditionFailed (developers.cloudflare.com/r2/api/error-codes/, R2 code 10031, and
    /r2/api/s3/extensions/ "Conditional operations in PutObject"). ConditionalRequestConflict (409) is
    the code AWS S3 gives a conditional write that raced another one; R2 does not document it, and it
    is treated the same way here because it means the same thing - the write did not happen."""
    resp = getattr(exc, "response", None) or {}
    code = str(resp.get("Error", {}).get("Code", ""))
    status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in ("412", "PreconditionFailed", "ConditionalRequestConflict") or status == 412


# Uploads this process avoided because R2 already held the exact bytes. Read by callers that
# report a total, so the saving is OBSERVED rather than predicted - the counter in
# core/derive_csv.py existed for hours before anything printed it.
#
# LOCKED, because `derive_and_put` runs eight worker threads by default and `x[0] += 1` is a
# read-modify-write, not an atomic operation. The GIL makes a lost increment unlikely rather
# than impossible, and this number is going into a cost report: an undercount would make the
# guard look less effective than it is and argue for the wrong decision. A lock costs nothing
# against an S3 round trip.
SKIPPED_IDENTICAL = [0]
_SKIPPED_LOCK = threading.Lock()

# The metadata key holding the MD5 of the CSV before compression lives in ONE place,
# `core.r2_util.PLAIN_MD5_KEY`, because a second spelling of it here is how the writer and
# the reader drift apart without either of them looking wrong. Nothing here needs the
# literal any more - `_already_holds` delegates the whole comparison.


def _refuse_plain_gzip(key: str, data: bytes) -> None:
    """put_atomic(plain=True) keeps a series CSV UNCOMPRESSED at rest, as the tools that always stored theirs
    plain did before plan step 1 moved them onto the CSV store (R1206). Gzip is not a neutral change for
    them: the worker refuses a date/geo filter on a gzipped object above its decompression-ratio limit
    (4 large flow-grain CSVs measured at 45-66x) and serves a gzipped object without the citation in its
    body. Changing that is a decision of its own, not a side effect of a move. A body that is already gzip
    under plain=True would be served as garbage text/csv (the R560 class), so it is refused."""
    if data[:2] == b"\x1f\x8b":
        raise ValueError(f"{key}: plain=True with a gzip body - it would be stored as text/csv garbage")


def _refuse_not_gzip_file(key: str, path: str) -> None:
    with open(path, "rb") as fh:
        if fh.read(2) != b"\x1f\x8b":
            raise ValueError(f"{key}: put_gzip_file with a file that is not gzip ({path}) - it would be served "
                             f"as compressed garbage or lose its encoding")


def _count_skip() -> None:
    with _SKIPPED_LOCK:
        SKIPPED_IDENTICAL[0] += 1


def _stream_to_file(body, dst_path: str) -> str:
    h = hashlib.md5()                                                 # noqa: S324 - content id
    with open(dst_path, "wb") as fh:
        for chunk in iter(lambda: body.read(8 * 1024 * 1024), b""):
            h.update(chunk)
            fh.write(chunk)
    return h.hexdigest()


class R2Blob:
    """R2-backed Blob. Keys are object keys inside the ``econ-data`` bucket.

    The boto3 client comes from ``core.r2_util.client(write=True)`` — creds
    resolve env-first with ``.env`` fallback, so this works identically on a
    laptop and headless in CI (GitHub secrets arrive as the same R2_* env
    names). The client is built lazily: importing this module never requires
    boto3 or credentials, only actually touching R2 does.
    """

    def __init__(self, bucket: str = R2_BUCKET, pool: int | None = None, write: bool = True):
        self.bucket = bucket
        self.pool = pool            # botocore max_pool_connections for a many-threaded caller; None = default
        self.write = write          # False: the read key (r2_util prefers R2_READ_*) - for a store only read
        self._client = None
        self._client_lock = threading.Lock()

    @property
    def client(self):
        if self._client is None:
            with self._client_lock:     # many threads may touch a new store at once: build ONE client
                if self._client is None:
                    from core import r2_util  # lazy — only R2 runs need boto3 + creds
                    self._client = (r2_util.client(write=self.write, pool=self.pool) if self.pool
                                    else r2_util.client(write=self.write))
        return self._client

    def get(self, key: str) -> bytes | None:
        from botocore.exceptions import ClientError
        try:
            resp = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if _is_404(e):
                return None
            raise
        return resp["Body"].read()

    def get_range(self, key: str, byte_range: str, *, if_match: str | None = None):
        """ONE ranged GET: (body, object_total_size, etag), or None when the object is absent.

        `byte_range` is an HTTP Range value ("bytes=-N" for the last N bytes, "bytes=a-b"). An empty
        object answers a suffix range with 416 (nothing to satisfy it): that is returned as (b"", 0, None),
        the same empty bytes get() returns for it. `if_match` makes the GET conditional on the ETag a
        previous GET saw, so two ranges cannot come from two versions of the object; a mismatch raises
        the ClientError (412) for the caller to decide."""
        from botocore.exceptions import ClientError
        kw = {"Range": byte_range}
        if if_match:
            kw["IfMatch"] = if_match
        try:
            resp = self.client.get_object(Bucket=self.bucket, Key=key, **kw)
        except ClientError as e:
            if _is_404(e):
                return None
            r = getattr(e, "response", None) or {}
            if (str(r.get("Error", {}).get("Code", "")) == "InvalidRange"
                    or r.get("ResponseMetadata", {}).get("HTTPStatusCode") == 416):
                return b"", 0, None
            raise
        crange = resp.get("ContentRange") or ""
        if "/" not in crange:
            # A 200 with no Content-Range: the server sent the WHOLE object. Read it (correct, just not
            # cheap) and say so, rather than return a count from a guess.
            print(f"[blob] WARNING {key}: Range {byte_range!r} ignored, whole object returned", flush=True)
            body = resp["Body"].read()
            return body, len(body), resp.get("ETag")
        body = resp["Body"].read()
        return body, int(crange.rsplit("/", 1)[1]), resp.get("ETag")

    def put_atomic(self, key: str, data: bytes, *, plain: bool = False) -> None:
        # Single PUT — atomic per key on R2 (plan D-3); botocore already retries
        # transient failures (r2_util config: 5 attempts, standard mode).
        # ContentType by extension: the Worker serves series CSVs via plain R2 GET,
        # and core/derive_csv.py's backfill PUTs set text/csv — a re-derived CSV
        # must not silently downgrade to application/octet-stream (A3 handoff note).
        # plain=True: store the bytes as they are (see _refuse_plain_gzip).
        kw = {}
        ct = _CONTENT_TYPES.get(os.path.splitext(key)[1].lower())
        if ct:
            kw["ContentType"] = ct
        if plain:
            _refuse_plain_gzip(key, data)
            if key.startswith("series/") and key.endswith(".csv") and self._already_holds(key, data):
                _count_skip()
                return
            self.client.put_object(Bucket=self.bucket, Key=key, Body=data, **kw)
            return
        # GZIP AT REST, series CSVs ONLY (cost plan 2026-08-18, mirrors
        # core/derive_csv.py's writer): ContentEncoding='gzip' is the marker the
        # worker's reader decompresses on; mtime=0 keeps bytes deterministic for
        # the verifier's byte-compare. Manifests/JSON stay plain — their readers
        # (including this module's own get paths) expect raw bytes.
        is_series_csv = key.startswith("series/") and key.endswith(".csv")
        plain_digest = None
        if is_series_csv:
            # ONE DEFINITION OF HOW A SERIES CSV IS STORED, shared with the tools that write
            # the same key shape. Two implementations is what produced the plain/gzip
            # alternation in the first place, so this deliberately does not re-derive the
            # encoding here.
            from core.r2_util import series_csv_put_args               # noqa: PLC0415
            data, csv_kw, plain_digest = series_csv_put_args(data)
            kw.update(csv_kw)
        # DO NOT RE-UPLOAD BYTES R2 ALREADY HOLDS. Measured 2026-09-02: PutObject on econ-data
        # is 7,686,397 of 10.8 M class-A operations over 24 days - 71% of the only variable
        # line left on a median day - and this path is the one that makes them. The gzip above
        # uses mtime=0 exactly so the bytes are deterministic, so the same data gives the same
        # MD5, which R2 reports as a single-part object's ETag.
        #
        # SERIES CSVs ONLY. Manifests and state files also come through here and something may
        # read their LastModified as a freshness signal; skipping one of those would leave a
        # stale timestamp reading as "not updated". The cost is entirely in the CSVs.
        #
        # Every uncertain case UPLOADS: a multipart ETag is a digest of digests, and an error
        # asking is not evidence of anything.
        if is_series_csv and self._already_holds(key, data, plain_digest):
            _count_skip()
            return
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, **kw)

    def put_if(self, key: str, data: bytes, *, if_match: str | None = None,
               if_none_match: bool = False) -> str | None:
        """ONE conditional PUT of the bytes as given: the write happens only if the condition holds AT THE
        MOMENT R2 COMMITS IT (R2 evaluates If-Match / If-None-Match atomically with the write).

        if_match=<etag>     replace the object only while its ETag is still <etag>;
        if_none_match=True  create the object only if the key does not exist (If-None-Match: *).
        Exactly one of the two must be given.

        Returns the new object's ETag (quotes stripped; "" if the response carries none), or None when R2
        refused the condition - nothing was written. Every other error raises.

        Built for the state store's compare-and-swap (updater/run.py push_state, ledger R1197): a HEAD
        compare followed by a plain PUT leaves the whole VACUUM + zstd time open to another writer, whose
        save the plain PUT then overwrites. Same ContentType rule as put_atomic; no gzip and no
        skip-identical, so a series CSV does not belong here."""
        if (if_match is not None) == bool(if_none_match):
            raise ValueError(f"{key}: put_if needs exactly one of if_match / if_none_match")
        from botocore.exceptions import ClientError
        kw = {}
        ct = _CONTENT_TYPES.get(os.path.splitext(key)[1].lower())
        if ct:
            kw["ContentType"] = ct
        if if_match is not None:
            if not if_match.strip('"'):
                raise ValueError(f"{key}: put_if with an empty if_match")
            kw["IfMatch"] = '"' + if_match.strip('"') + '"'      # an HTTP entity tag is quoted
        else:
            kw["IfNoneMatch"] = "*"
        try:
            resp = self.client.put_object(Bucket=self.bucket, Key=key, Body=data, **kw)
        except ClientError as e:
            if _is_precondition_failed(e):
                return None
            raise
        return ((resp or {}).get("ETag") or "").strip('"')

    def _already_holds(self, key: str, data: bytes, plain_digest: str | None = None) -> bool:
        """True only when R2 provably holds this same CSV. Does exactly ONE head_object.

        Two comparisons, in order of how much they prove:

        1. `x-amz-meta-csvmd5` against the digest of the PRE-COMPRESSION CSV. The durable one -
           the same number on every machine, and the only one that survives the desktop and the
           runners linking different zlib builds.
        2. The ETag against the MD5 of the compressed bytes, for objects written before the
           metadata existed, so the fleet converges instead of re-uploading everything at once.
           It answers correctly when the same compressor wrote the object and stays silent
           otherwise - a false NEGATIVE, one extra upload, never a wrong skip.

        Every uncertain case UPLOADS: a multipart ETag is a digest of digests, an absent object
        has nothing to compare, and an error asking is not evidence of anything.

        THIS USED TO COST TWO HEADS. It asked for the metadata, and when the metadata was
        absent - which is every object in the bucket today, since the guard has never run -
        asked a second time for the ETag. `r2_util.r2_holds_csv` takes both out of one response.
        The single-HEAD version existed for a day in a DUPLICATE copy of this class that Python
        never bound (my commit 8b03b2b94 inserted a second `class R2Blob` above the real one),
        so the saving was reported and never delivered. Ledger R676.
        """
        from core.r2_util import r2_holds_csv                         # noqa: PLC0415
        # An empty digest means the caller had no pre-compression digest to offer (an already
        # gzipped body); r2_holds_csv then falls through to the ETag rather than comparing
        # a real stored digest against "" and calling it a mismatch.
        return r2_holds_csv(self.client, self.bucket, key, plain_digest or "", data)
    def put_file(self, key: str, src_path: str) -> None:
        # upload_file streams and switches to multipart above the threshold, so a
        # multi-GB parquet never has to exist in memory. Same ContentType rule as
        # put_atomic — a CSV must not silently downgrade to octet-stream.
        kw = {}
        ct = _CONTENT_TYPES.get(os.path.splitext(key)[1].lower())
        if ct:
            kw["ContentType"] = ct
        self.client.upload_file(src_path, self.bucket, key,
                                ExtraArgs=kw or None)

    def put_file_if(self, key: str, src_path: str, *, if_match: str | None = None, if_none_match: bool = False,
                    gzip_csv: bool = False, metadata: dict | None = None) -> str | None:
        """put_if for a FILE, streamed: ONE conditional PUT (never multipart, so the ETag is the file's md5).
        gzip_csv=True stores an already-gzipped series CSV with put_gzip_file's markers.
        Returns the new ETag, or None when R2 refused the condition. A None is NOT proof that nothing was
        written: a retry after a lost answer is refused by the ETag of our own first PUT (R1584, R1829) - the
        caller asks etag(key) before it concludes. Refuses a file over R2's 5 GiB single-PUT limit."""
        if (if_match is not None) == bool(if_none_match):
            raise ValueError(f"{key}: put_file_if needs exactly one of if_match / if_none_match")
        if if_match is not None and not if_match.strip('"'):
            raise ValueError(f"{key}: put_file_if with an empty if_match")
        size = os.path.getsize(src_path)
        if size >= 5 * 1024 ** 3:
            raise ValueError(f"{key}: {size:,} B is over the 5 GiB single-PUT limit")
        from botocore.exceptions import ClientError
        kw = {}
        ct = _CONTENT_TYPES.get(os.path.splitext(key)[1].lower())
        if ct:
            kw["ContentType"] = ct
        if gzip_csv:
            _refuse_not_gzip_file(key, src_path)
            kw.update(ContentType="text/csv", ContentEncoding="gzip", Metadata=dict(metadata or {}))
        if if_match is not None:
            kw["IfMatch"] = '"' + if_match.strip('"') + '"'
        else:
            kw["IfNoneMatch"] = "*"
        try:
            with open(src_path, "rb") as fh:
                resp = self.client.put_object(Bucket=self.bucket, Key=key, Body=fh, **kw)
        except ClientError as e:
            if _is_precondition_failed(e):
                return None
            raise
        return ((resp or {}).get("ETag") or "").strip('"')

    def copy_if(self, key: str, dst: str, if_match: str) -> None:
        """Server-side copy of `key` to `dst`, only while `key` still carries `if_match`. CopySource is a dict on
        purpose: a CSV key holds a literal %3A, which the string form decodes."""
        self.client.copy_object(Bucket=self.bucket, Key=dst, CopySource={"Bucket": self.bucket, "Key": key},
                                CopySourceIfMatch='"' + if_match.strip('"') + '"', MetadataDirective="COPY")

    def list_meta(self, prefix: str) -> dict:
        """{key: {"etag", "size", "modified"}} under a prefix, from the listing alone."""
        out = {}
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                out[o["Key"]] = {"etag": o["ETag"].strip('"'), "size": o["Size"], "modified": o["LastModified"]}
        return out

    def download(self, key: str, dst_path: str, if_match: str | None = None) -> str:
        """Stream the stored bytes (no decoding) to a file; returns their md5."""
        kw = {"IfMatch": '"' + if_match.strip('"') + '"'} if if_match else {}
        body = self.client.get_object(Bucket=self.bucket, Key=key, **kw)["Body"]
        return _stream_to_file(body, dst_path)

    def put_gzip_file(self, key: str, src_path: str, metadata: dict | None = None) -> None:
        """Stream an ALREADY-GZIPPED series CSV file as one object marked ContentEncoding gzip - what
        core.derive_csv's streaming derive writes (plan step 1 batch 4). put_file would store it with no
        encoding marker, and the worker would serve the compressed bytes as text/csv (the R560 class), so
        this refuses a file that is not gzip. The file is reopened by every caller's retry."""
        _refuse_not_gzip_file(key, src_path)
        with open(src_path, "rb") as fh:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=fh, Metadata=dict(metadata or {}),
                                   ContentType="text/csv", ContentEncoding="gzip")

    def head_meta(self, key: str) -> dict | None:
        """{ContentLength, ETag, Metadata, ContentEncoding} of a stored object in R2's shape, or None when
        it does not exist - for a caller that judges what it is about to replace (derive_one's shrink
        check). Any error but not-found raises."""
        from botocore.exceptions import ClientError
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if _is_404(e):
                return None
            raise
        return {"ContentLength": resp.get("ContentLength"), "ETag": resp.get("ETag"),
                "Metadata": dict(resp.get("Metadata") or {}), "ContentEncoding": resp.get("ContentEncoding")}

    def etag(self, key: str) -> str | None:
        from botocore.exceptions import ClientError
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if _is_404(e):
                return None
            raise
        return (resp.get("ETag") or "").strip('"') or None

    def size(self, key: str) -> int | None:
        """Stored byte length, or None if the object does not exist.

        Used by push_state's shrink guard: "is what I am about to overwrite
        substantial?" is a question only the remote can answer, and judging the
        local file against fixed thresholds instead got every legitimate seed
        refused (R407 follow-up).
        """
        from botocore.exceptions import ClientError
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if _is_404(e):
                return None
            raise
        return resp.get("ContentLength")

    def exists(self, key: str) -> bool:
        return self.etag(key) is not None

    def list_keys(self, prefix: str) -> list[str]:
        """All keys under a prefix. Used by push_state's backup retention;
        _aqueduct/backups/ holds tens of keys, so no pagination concerns beyond
        what the paginator already handles."""
        keys: list[str] = []
        for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
        return keys

    def list_modified(self, prefix: str) -> list[tuple]:
        """(key, LastModified as a UTC datetime) under a prefix - what a resume that skips the objects its
        own campaign already wrote compares against (tools/derive_csv_bulk.py --skip-newer-than)."""
        out = []
        for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix):
            out += [(o["Key"], o["LastModified"]) for o in page.get("Contents", [])]
        return out

    def delete(self, key: str) -> None:
        """Delete one object. A 404 is already-gone, which is the goal state,
        so no error mapping is needed."""
        self.client.delete_object(Bucket=self.bucket, Key=key)


# ON F:, NOT E: (2026-10-01). Measured during the first bulk import: with the live checkout, the crawlers, the statcan
# lane and the updater's own reads all on E:, E: ran at 1,218% disk time with a queue of 12 and the import fell to
# 5.8-17 objects/s, while F: sat at 5% and a trial there ran 62.6/s. Serving reads from F: also keeps the users' reads
# off the disk the updater writes.
SELFHOST_BLOB_ROOT = r"F:\econ_live\blobs"


def _blobstore_module():
    """tools/selfhost/blobstore.py (tools/ is not a package, so it is loaded by path, once)."""
    import importlib.util                                               # noqa: PLC0415
    mod = sys.modules.get("_econ_selfhost_blobstore")
    if mod is None:
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            "tools", "selfhost", "blobstore.py")
        spec = importlib.util.spec_from_file_location("_econ_selfhost_blobstore", path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules["_econ_selfhost_blobstore"] = mod
        spec.loader.exec_module(mod)
    return mod


_own_store_guard = threading.Lock()
_process_session = None          # the write session a store write entered for this process (see below)
_live_checkout_ok: dict = {}     # input tuple -> monotonic time refuse_unless_live_checkout passed it
_LIVE_CHECK_TTL = 60.0


def _code_root() -> str:
    """The checkout this code runs from (a function, so a test can stand a temporary store in for it)."""
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def refuse_unless_live_checkout(what: str) -> None:
    """After T0 only the LIVE checkout changes what users are served (review R1203 finding 2: a worktree's
    derive published CSVs built from the worktree's parquets). Refused unless this code and every root a
    writer reads through - config.ROOT (ECONDL_ROOT, where derive_csv_bulk reads parquets: R1217 finding 5),
    config.DATA_ROOT, ECONDL_DATA, ECONDL_CATALOG - are the live checkout's, as updater/run.py requires of a
    run. A tool whose FIRST change is not a store write calls this up front (core.licence_targets.Targets),
    so a refusal comes before anything changed (R1217 finding 2). Before T0 nothing."""
    from core import catalog_path, cutover                                # noqa: PLC0415
    if not cutover.is_cut_over():
        return
    from . import config                                                  # noqa: PLC0415
    live = catalog_path.LIVE_STORE_ROOT
    data = os.path.join(live, "data", "clean_full")
    places = (("the code's own checkout", _code_root(), live),
              ("config.ROOT (ECONDL_ROOT)", config.ROOT, live),
              ("config.DATA_ROOT (AQUEDUCT_DATA_ROOT)", config.DATA_ROOT, data),
              ("ECONDL_DATA", os.environ.get("ECONDL_DATA") or data, data),
              ("ECONDL_CATALOG", os.environ.get("ECONDL_CATALOG") or catalog_path.BUILD_PATH,
               catalog_path.BUILD_PATH))
    # 10 realpath calls took ~10 ms per write (R1220 finding 3: a 16-thread derive fell from ~245 to ~150
    # writes/s). A PASSED verdict is kept for exactly these inputs, for at most _LIVE_CHECK_TTL seconds - the
    # strings can stay the same while a junction under them is retargeted (R1222) - and a refusal is never kept.
    import time as _time                                                  # noqa: PLC0415
    passed_at = _live_checkout_ok.get(places)
    if passed_at is not None and _time.monotonic() - passed_at < _LIVE_CHECK_TTL:
        return
    same = lambda x, y: os.path.normcase(os.path.realpath(x)) == os.path.normcase(os.path.realpath(y))  # noqa: E731
    wrong = [f"{name} is {actual}, must be {want}" for name, actual, want in places if not same(actual, want)]
    if wrong:
        raise cutover.NotLiveCheckout(f"refused: {what} changes what users are served, and after T0 only the "
                                      f"live checkout may: " + "; ".join(wrong) + " (R1203)")
    _live_checkout_ok[places] = _time.monotonic()


# STATUS OBJECTS, NOT DATA: written from the live checkout without the single-writer lock, because the lock
# is the updater's for its whole run and the watchdog beats every ~5 minutes (a beat refused for hours would
# read as a dead watchdog). The live-checkout rule still applies; the blob store itself is safe for writers
# in several processes (every write is one BEGIN IMMEDIATE transaction). Nothing a user downloads is here.
_LOCK_FREE_KEYS = frozenset({"_aqueduct/guard_heartbeat.json"})


def _refuse_or_own_store_write(what: str, key: str | None = None) -> None:
    """THE SERVED STORE HAS THE CATALOGUE'S SINGLE-WRITER RULE (review R1203 finding 2). After T0 a write
    is refused outside the live checkout (refuse_unless_live_checkout), and it needs the writer lock
    (core.catalog_path): held already (the updater holds it for its whole run), or taken here for the rest
    of this process - failing at once if another process holds it, so a derive never runs beside the
    updater. Before T0 nothing changes (AQUEDUCT_BACKEND=selfhost is then a deliberate probe)."""
    global _process_session
    from core import catalog_path, cutover                                # noqa: PLC0415
    if not cutover.is_cut_over():
        return
    refuse_unless_live_checkout(what)
    if key in _LOCK_FREE_KEYS:
        return
    with _own_store_guard:                  # one acquisition however many threads write first
        if catalog_path._held is None:
            _process_session = catalog_path.write_session_for_process()
            print(f"[csv-store] took the single-writer lock {catalog_path.LOCK_PATH} for this process", flush=True)


class SelfhostBlob:
    """The self-hosted twin of R2Blob (docs/ECON_SELF_HOSTING_PLAN.md, change 4): the same keys, and the
    same bytes, etag, content encoding and metadata R2Blob would store - written to the local blob store
    the origin serves (tools/selfhost/blobstore.py via the sidecar), not to R2.

    Why "the same": the origin's worker code is unchanged and reads these objects exactly as it read R2's
    (gzip at rest marked by content_encoding, the csvmd5 metadata, a quoted etag for conditional reads),
    and the skip-identical rule keeps working on the same digests. The etag is the MD5 of the stored
    bytes, which is what a single-part R2 PUT reports.

    The store at SELFHOST_BLOB_ROOT must already exist (tools/selfhost/import_from_r2.py builds it); it is
    never created here - a missing store is an error, not a new empty one.
    """

    # the LOGICAL bucket these keys belonged to on R2 - so a tool's --bucket check means the same after T0
    bucket = R2_BUCKET

    def __init__(self, root: str | None = None):
        self.root = root or SELFHOST_BLOB_ROOT
        self._store = None
        self._store_lock = threading.Lock()

    @property
    def store(self):
        if self._store is None:
            with self._store_lock:          # one BlobStore however many threads touch a cold store (R1213)
                if self._store is None:
                    self._store = _blobstore_module().BlobStore(self.root)
        return self._store

    def get(self, key: str) -> bytes | None:
        meta = self.store.head(key)
        if meta is None:
            return None
        with open(meta["path"], "rb") as f:
            return f.read()

    def get_range(self, key: str, byte_range: str, *, if_match: str | None = None):
        """R2Blob.get_range's twin on the stored file (same return shape, None when absent)."""
        meta = self.store.head(key)
        return None if meta is None else _file_range(meta["path"], byte_range, if_match)

    def put_atomic(self, key: str, data: bytes, *, plain: bool = False) -> None:
        _refuse_or_own_store_write(f"put {key}", key)
        # Same rules as R2Blob.put_atomic: ContentType by extension; series CSVs gzip at rest through the
        # ONE shared definition (core.r2_util.series_csv_put_args), unless plain=True (_refuse_plain_gzip);
        # bytes the store already holds are not written again.
        ctype = _CONTENT_TYPES.get(os.path.splitext(key)[1].lower())
        encoding, metadata, plain_digest = None, {}, None
        if plain:
            _refuse_plain_gzip(key, data)
            if key.startswith("series/") and key.endswith(".csv") and self._already_holds(key, data, None):
                _count_skip()
                return
        elif key.startswith("series/") and key.endswith(".csv"):
            from core.r2_util import series_csv_put_args                  # noqa: PLC0415
            data, kw, plain_digest = series_csv_put_args(data)
            ctype = kw.get("ContentType", ctype)
            encoding = kw.get("ContentEncoding")
            metadata = dict(kw.get("Metadata") or {})
            if self._already_holds(key, data, plain_digest):
                _count_skip()
                return
        self.store.put(key, data, etag=hashlib.md5(data).hexdigest(),     # noqa: S324
                       content_encoding=encoding, content_type=ctype, custom_metadata=metadata)

    def put_if(self, key: str, data: bytes, *, if_match: str | None = None,
               if_none_match: bool = False) -> str | None:
        """R2Blob.put_if's twin (AR-339 Part 2 finding 2): ONE conditional write of the bytes as given -
        if_match=<etag> replaces the object only while its etag is still <etag>; if_none_match=True creates it
        only if the key does not exist. Exactly one of the two. The condition is checked inside the blob
        store's write transaction (tools/selfhost/blobstore.py BlobStore.put), so it is atomic with the write.
        Returns the new etag (the MD5 of the bytes, as a single-part R2 PUT reports), or None when the
        condition failed - nothing was written. Same ContentType rule as put_atomic; no gzip, no skip."""
        if (if_match is not None) == bool(if_none_match):
            raise ValueError(f"{key}: put_if needs exactly one of if_match / if_none_match")
        if if_match is not None and not if_match.strip('"'):
            raise ValueError(f"{key}: put_if with an empty if_match")
        _refuse_or_own_store_write(f"put {key}", key)
        etag = hashlib.md5(data).hexdigest()                              # noqa: S324
        try:
            self.store.put(key, data, etag=etag, content_type=_CONTENT_TYPES.get(os.path.splitext(key)[1].lower()),
                           if_match=if_match, if_none_match=bool(if_none_match))
        except _blobstore_module().PreconditionFailed:
            return None
        return etag

    def _already_holds(self, key: str, data: bytes, plain_digest: str | None) -> bool:
        """R2Blob's rule on local metadata: the csvmd5 digest when both sides have one, else the etag
        against the MD5 of the bytes; anything uncertain writes."""
        from core.r2_util import PLAIN_MD5_KEY                           # noqa: PLC0415
        meta = self.store.head(key)
        if meta is None:
            return False
        stored = (meta.get("custom_metadata") or {}).get(PLAIN_MD5_KEY)
        if stored and plain_digest:
            return stored == plain_digest
        tag = meta.get("etag") or ""
        return bool(tag) and "-" not in tag and tag == hashlib.md5(data).hexdigest()   # noqa: S324

    def put_file(self, key: str, src_path: str) -> None:
        _refuse_or_own_store_write(f"put {key}")
        with open(src_path, "rb") as f:
            data = f.read()
        self.store.put(key, data, etag=hashlib.md5(data).hexdigest(),     # noqa: S324
                       content_type=_CONTENT_TYPES.get(os.path.splitext(key)[1].lower()))

    def put_gzip_file(self, key: str, src_path: str, metadata: dict | None = None) -> None:
        """R2Blob.put_gzip_file's twin: the gzip bytes as they are, marked gzip, text/csv, with metadata."""
        _refuse_or_own_store_write(f"put {key}")
        _refuse_not_gzip_file(key, src_path)
        with open(src_path, "rb") as f:
            data = f.read()
        self.store.put(key, data, etag=hashlib.md5(data).hexdigest(),     # noqa: S324
                       content_encoding="gzip", content_type="text/csv", custom_metadata=dict(metadata or {}))

    def copy(self, key: str, dst: str) -> None:
        """R2's copy_object: the same bytes, etag, encoding, type and metadata under `dst` (AR-153). Through the
        write rule like every other write - `self.store.put` directly would skip it (R1217 finding 4)."""
        _refuse_or_own_store_write(f"copy {key} -> {dst}")
        meta = self.store.head(key)
        if meta is None:
            raise FileNotFoundError(f"{key} is not in the store {self.root}")
        self.store.put(dst, self.get(key), etag=meta["etag"], content_encoding=meta["content_encoding"],
                       content_type=meta["content_type"], custom_metadata=meta["custom_metadata"])

    def put_file_if(self, key: str, src_path: str, *, if_match: str | None = None, if_none_match: bool = False,
                    gzip_csv: bool = False, metadata: dict | None = None) -> str | None:
        """R2Blob.put_file_if's twin; the condition is checked inside the store's write transaction (put_if)."""
        if (if_match is not None) == bool(if_none_match):
            raise ValueError(f"{key}: put_file_if needs exactly one of if_match / if_none_match")
        if if_match is not None and not if_match.strip('"'):
            raise ValueError(f"{key}: put_file_if with an empty if_match")
        _refuse_or_own_store_write(f"put {key}", key)
        if gzip_csv:
            _refuse_not_gzip_file(key, src_path)
        with open(src_path, "rb") as f:
            data = f.read()
        etag = hashlib.md5(data).hexdigest()                              # noqa: S324
        try:
            self.store.put(key, data, etag=etag, content_encoding="gzip" if gzip_csv else None,
                           content_type="text/csv" if gzip_csv else _CONTENT_TYPES.get(os.path.splitext(key)[1].lower()),
                           custom_metadata=dict(metadata or {}), if_match=if_match, if_none_match=bool(if_none_match))
        except _blobstore_module().PreconditionFailed:
            return None
        return etag

    def list_meta(self, prefix: str) -> dict:
        """R2Blob.list_meta's twin (one index read per key)."""
        from datetime import datetime                                     # noqa: PLC0415
        out = {}
        for k, t in self.store.list_stored(prefix):
            m = self.store.head(k)
            if m is not None:
                out[k] = {"etag": m["etag"], "size": m["size"], "modified": datetime.fromisoformat(t)}
        return out

    def copy_if(self, key: str, dst: str, if_match: str) -> None:
        """R2Blob.copy_if's twin. The caller holds the writer lock (copy takes it), so the check and the copy
        cannot be separated by another writer."""
        _refuse_or_own_store_write(f"copy {key} -> {dst}")
        if self.etag(key) != if_match.strip('"'):
            raise RuntimeError(f"{key} changed: its etag is not the one expected")
        self.copy(key, dst)

    def download(self, key: str, dst_path: str, if_match: str | None = None) -> str:
        """R2Blob.download's twin."""
        meta = self.store.head(key)
        if meta is None:
            raise FileNotFoundError(key)
        if if_match and meta["etag"] != if_match.strip('"'):
            raise RuntimeError(f"{key} changed: its etag is not the one expected")
        with open(meta["path"], "rb") as body:
            return _stream_to_file(body, dst_path)

    def head_meta(self, key: str) -> dict | None:
        """R2Blob.head_meta's twin, from the store's index (a quoted ETag, as R2 returns it)."""
        meta = self.store.head(key)
        if meta is None:
            return None
        return {"ContentLength": meta["size"], "ETag": f'"{meta["etag"]}"',
                "Metadata": dict(meta.get("custom_metadata") or {}), "ContentEncoding": meta.get("content_encoding")}

    def etag(self, key: str) -> str | None:
        meta = self.store.head(key)
        return meta["etag"] if meta else None

    def size(self, key: str) -> int | None:
        meta = self.store.head(key)
        return meta["size"] if meta else None

    def exists(self, key: str) -> bool:
        return self.store.head(key) is not None

    def list_keys(self, prefix: str) -> list[str]:
        return self.store.list(prefix)

    def count_keys(self, prefix: str) -> int:
        return self.store.count(prefix)

    def list_modified(self, prefix: str) -> list[tuple]:
        """R2Blob.list_modified's twin: the store's stored_utc (R2's LastModified for an imported object,
        import_from_r2 keeps it) as a UTC datetime."""
        from datetime import datetime                                     # noqa: PLC0415
        return [(k, datetime.fromisoformat(t)) for k, t in self.store.list_stored(prefix)]

    def delete(self, key: str) -> None:
        _refuse_or_own_store_write(f"delete {key}")
        self.store.delete(key)


def csv_store(bucket: str | None = None, pool: int | None = None) -> R2Blob | SelfhostBlob:
    """The object store the SERVED series CSVs live in - for the tools that write or list them.

    Series CSVs are never local files: the worker serves them from the object store. So this is the
    self-hosted blob store when AQUEDUCT_BACKEND=selfhost (after T0), and R2 otherwise - where these tools
    have always written (after T0 an R2 client is refused, so a run that forgot the backend fails closed).
    NOT from_env(): its default is LocalBlob, which would have turned a desktop run with no backend set into
    CSVs written to local paths instead of R2. `bucket` (a tool's --bucket) must be the store's."""
    from core import cutover                                              # noqa: PLC0415
    b = os.environ.get("AQUEDUCT_BACKEND", "").strip().lower()
    # THE CUTOVER FLAG decides, not only the environment (review R1200): after T0 the self-hosted store,
    # whatever a shell forgot to set. AQUEDUCT_BACKEND=selfhost before T0 is a deliberate probe of that store.
    selfhost = cutover.is_cut_over() or b == "selfhost"
    store = SelfhostBlob() if selfhost else (R2Blob(pool=pool) if pool else R2Blob())
    if bucket is not None and bucket != store.bucket:
        raise SystemExit(f"--bucket {bucket} is not the CSV store's bucket {store.bucket}")
    if selfhost:
        store.store             # opens it now: a missing store fails here, not after 7 retries per object
    print(f"[csv-store] {'the self-hosted blob store ' + store.root if selfhost else 'R2 ' + store.bucket}",
          flush=True)
    return store


class LocalStoreReader:
    """The parquet stores on this machine, read by their OBJECT KEY (clean_full/<src>/x.parquet) - so a tool
    that listed and read them from R2 reads the same keys after T0. Read-only: it has no put."""
    PREFIX = "clean_full/"

    def __init__(self, data_root: str | None = None):
        from . import config                                              # noqa: PLC0415
        self.data_root = os.path.abspath(data_root or config.DATA_ROOT)   # the clean_full directory

    def _path(self, key: str) -> str:
        # R1206: split on '/' alone let '..\..' (a Windows separator) and 'C:' (a drive) out of the store
        if (not key.startswith(self.PREFIX) or ".." in key.split("/") or "\\" in key or ":" in key
                or "\x00" in key):
            raise ValueError(f"{key!r} is not a parquet-store key ({self.PREFIX}<source>/...)")
        p = os.path.join(self.data_root, *key[len(self.PREFIX):].split("/"))
        root = os.path.normcase(os.path.realpath(self.data_root))
        if os.path.commonpath([root, os.path.normcase(os.path.realpath(p))]) != root:
            raise ValueError(f"{key!r} resolves outside the store {self.data_root}")
        return p

    def list_keys(self, prefix: str) -> list[str]:
        """Every file key under the prefix, sorted. A missing source directory lists nothing - the caller
        decides whether an empty store is an error (the tools here refuse it)."""
        if not prefix.startswith(self.PREFIX) or ".." in prefix.split("/") or "\\" in prefix or ":" in prefix:
            raise ValueError(f"{prefix!r} is not a parquet-store prefix ({self.PREFIX}<source>/...)")
        # the directory is everything up to the prefix's last '/'; the rest filters names
        top = os.path.join(self.data_root, *prefix[len(self.PREFIX):].split("/")[:-1])
        if not os.path.isdir(top):
            return []
        out = []
        for root, _dirs, files in os.walk(top):
            for f in files:
                rel = os.path.relpath(os.path.join(root, f), self.data_root).replace(os.sep, "/")
                key = self.PREFIX + rel
                if key.startswith(prefix):
                    out.append(key)
        return sorted(out)

    def get(self, key: str) -> bytes | None:
        p = self._path(key)
        if not os.path.isfile(p):
            return None
        with open(p, "rb") as fh:
            return fh.read()


def store_reader() -> R2Blob | LocalStoreReader:
    """Where a tool READS the published parquet stores (clean_full/<src>/...): R2 before T0 - the full set,
    where these tools have always read - and the LOCAL store after it (plan: after T0 the parquet store is
    local, and the self-hosted blob store holds only series/ CSVs, so csv_store() would list NOTHING here
    and a publish would silently cover zero tables). AQUEDUCT_BACKEND=selfhost before T0 probes the local
    side, as it does for csv_store."""
    from core import cutover                                              # noqa: PLC0415
    b = os.environ.get("AQUEDUCT_BACKEND", "").strip().lower()
    # before T0 the READ key: a --dry-run or --catalog run needs no write credential (R1206)
    reader = LocalStoreReader() if (cutover.is_cut_over() or b == "selfhost") else R2Blob(write=False)
    where = f"the local store {reader.data_root}" if isinstance(reader, LocalStoreReader) else f"R2 {reader.bucket}"
    print(f"[store-reader] {where}", flush=True)
    return reader


def from_env(backend: str | None = None) -> LocalBlob | R2Blob | SelfhostBlob:
    """Build the Blob selected by AQUEDUCT_BACKEND (explicit arg overrides env).

    'local' (or unset) -> LocalBlob    (keys are filesystem paths, today's behavior)
    'r2'               -> R2Blob       (keys are econ-data object keys)
    'selfhost'         -> SelfhostBlob (the same keys, in the local blob store the origin serves)
    """
    b = (backend or os.environ.get("AQUEDUCT_BACKEND", "local")).strip().lower()
    if b in ("", "local"):
        return LocalBlob()
    if b == "r2":
        return R2Blob()
    if b == "selfhost":
        return SelfhostBlob()
    if b == "cloud":
        raise ValueError(
            "AQUEDUCT_BACKEND=cloud (the D1-native StateStore) is not implemented and "
            "is a v1 non-goal (UPDATER_BUILD_PLAN.md §7). Use AQUEDUCT_BACKEND=r2 for "
            "the R2 object backend, or 'local' for the filesystem.")
    raise ValueError(f"unknown AQUEDUCT_BACKEND {b!r}; expected 'local', 'r2' or 'selfhost'")


# ---- RETIRING A STORE FILE (tools/repull_file.py, cso_repull_matrix.py, cso_repull_subject.py) ------------------
# The "back it up, then remove or rewrite it" operation those tools share (R22: a clean re-pull, never a merge,
# made reversible). Before T0 the parquet store is R2 and the backup is a server-side copy there; after T0 the
# store is the LOCAL one (plan: ONE STORE) - R2 is a frozen copy and its write key is revoked - so the backup is
# a local copy under <data>/_backup/..., beside the store. Whoever calls these after T0 holds the writer lock
# (core.catalog_path.write_session: the updater writes the same files) and runs from the live checkout.

def _local_backup_path(backup_key: str) -> str:
    """<data>/<backup_key>: the store's own root (the parent of clean_full), as the R2 key sits at the bucket's."""
    from . import config                                                  # noqa: PLC0415
    if ".." in backup_key.split("/") or "\\" in backup_key or ":" in backup_key or not backup_key.startswith("_backup/"):
        raise ValueError(f"{backup_key!r} is not a _backup/ key")
    return os.path.join(os.path.dirname(os.path.abspath(config.DATA_ROOT)), *backup_key.split("/"))


def _refuse_store_change_without_the_lock(what: str) -> None:
    """After T0 a change to the local store needs the live checkout and the writer lock held by this process."""
    from core import catalog_path, cutover                                # noqa: PLC0415
    if not cutover.is_cut_over():
        return
    refuse_unless_live_checkout(what)
    if catalog_path._held is None:
        raise cutover.CutoverRefused(f"refused: {what} changes the store the updater writes; after T0 hold the "
                                     f"writer lock (core.catalog_path.write_session) around it")


def backup_store_object(path: str, backup_key: str) -> str:
    """Copy the store object at `path` to `backup_key` and PROVE the copy readable; returns where it went.
    Raises if the copy cannot be proved - the caller must then leave the original untouched. Before T0 this is
    exactly what the tools did (a server-side R2 copy, whatever AQUEDUCT_BACKEND says); after T0, local."""
    from core import cutover                                              # noqa: PLC0415
    if not cutover.is_cut_over():
        r2 = R2Blob()
        key = _path_to_key(path)
        r2.client.copy_object(Bucket=r2.bucket, Key=backup_key, CopySource={"Bucket": r2.bucket, "Key": key})
        if not r2.exists(backup_key):
            raise RuntimeError(f"backup {backup_key} is not readable after the copy")
        return f"r2://{backup_key}"
    import filecmp                                                        # noqa: PLC0415
    import shutil                                                         # noqa: PLC0415
    _refuse_store_change_without_the_lock(f"a backup of {path}")
    dst = _local_backup_path(backup_key)
    if os.path.exists(dst):
        raise FileExistsError(f"backup {dst} already exists - never overwritten")
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.copy2(path, dst)
    if not filecmp.cmp(path, dst, shallow=False):
        raise RuntimeError(f"backup {dst} does not match {path} byte for byte")
    return dst


# After T0, two JSON lines for each store file that was deleted on purpose, in the state folder. It is not the licence
# removal log: a line there blocks a restore of ALL CSVs of its source (core.licence_targets.removed_csv_prefixes).
STORE_DELETES = "store_deletes.jsonl"


def _store_deletes_path() -> str:
    from core.catalog_path import LIVE_STORE_ROOT                         # noqa: PLC0415 - as refuse_unless_live_checkout
    return os.path.join(LIVE_STORE_ROOT, "data", "_aqueduct", STORE_DELETES)


def _record_store_delete(rec: dict) -> None:
    """One line, on the disk when this returns. Raises when it cannot be written."""
    path = _store_deletes_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "ab+") as fh:
        at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        line = (json.dumps({"at": at, **rec}) + "\n").encode("utf-8")
        if fh.seek(0, os.SEEK_END):
            fh.seek(-1, os.SEEK_END)
            if fh.read(1) != b"\n":                                       # the last line was cut: this one stands alone
                line = b"\n" + line
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())


def ended_store_deletes() -> list[dict]:
    """The deletes that ended: the first line of each with "ended", the time of its second line. A delete without a second
    line is not in the list, and a line that cannot be read counts as not there: both can only hide a delete, so a file
    that is gone is then said to be gone without a record."""
    path = _store_deletes_path()
    if not os.path.exists(path):
        return []
    begun, out = {}, []
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            try:
                rec = json.loads(line)
                if rec["step"] == "begin":
                    begun[rec["id"]] = rec
                elif rec["step"] == "end":                    # without its beginning: a KeyError, as if it was not there
                    out.append({**begun.pop(rec["id"]), "ended": rec["at"]})
            except (ValueError, KeyError, TypeError):
                continue
    return out


def delete_store_object(path: str, *, tool: str, reason: str) -> None:
    """Remove the store object at `path` (after a proved backup_store_object). Before T0 the R2 object, as the
    tools did; after T0 the local file, between two lines in STORE_DELETES (file, size, sha256, tool, reason, UTC time): the
    first is on the disk before the file goes, and if it cannot be written, or the file cannot be read, nothing is deleted.
    updater/store_audit.py reads them: a DAMAGED file on its list that vanished without them stays in red."""
    from core import cutover                                              # noqa: PLC0415
    if not cutover.is_cut_over():
        r2 = R2Blob()
        r2.client.delete_object(Bucket=r2.bucket, Key=_path_to_key(path))
        return
    _refuse_store_change_without_the_lock(f"a delete of {path}")
    name, this = _path_to_key(path), uuid.uuid4().hex
    with open(path, "rb") as fh:
        sha, size = hashlib.file_digest(fh, "sha256").hexdigest(), os.fstat(fh.fileno()).st_size
    _record_store_delete({"step": "begin", "id": this, "file": name, "size": size, "sha256": sha, "tool": tool,
                          "reason": reason})
    os.remove(path)
    _record_store_delete({"step": "end", "id": this, "file": name})
