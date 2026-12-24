"""Put the 135 lost OTHERMANAGER2 rows back into 7 period files on R2. Run BY HAND, never wired.

WHY. Until 2026-12-24 updater/strategies/fetchers/sec_edgar_13f.py merged OTHERMANAGER2 on
(ACCESSION_NUMBER, SEQUENCENUMBER). Some filers give one number to several managers, so the runs of
2026-08-02 replaced 7 full files on R2 (2013q3 to 2015q1) with files that lack 135 real rows. The local
store still has the full files (written 2026-06-04 by the older ingest, which removes nothing).

WHAT IT DOES
  default   reads the 7 local files and the 7 R2 objects, checks them, prints the plan. Writes nothing.
  --apply   checks all 7 first; one failed check and nothing is written. Then, per period: a backup of the
            R2 bytes to --backup-dir and to _backup/13f_othermanager2/<UTC stamp>/<key>, both read back;
            the local bytes to R2 with If-Match on the pinned ETag; the object read back, sha256 compared.

CHECKS PER PERIOD. The local sha256 and the R2 ETag are the pinned ones; the same columns and types; the
pinned row counts; no repeated row in the local file; every R2 row is in the local file. An R2 object that
already holds the local bytes is DONE, so a second run after a stop goes on where the first one ended.

It never runs after T0 (core.cutover): the cloud copy is frozen then, and the local store has the rows.
No series CSV and no catalogue row comes from this table.

Usage:
    python tools/repair_13f_othermanager2.py
    python tools/repair_13f_othermanager2.py --apply --backup-dir F:/some/empty/folder
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import io
import os
import sys
import time

import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

# period: (sha256 of the local file, ETag on R2, local rows, R2 rows) - t0_b19/kc_table.tsv, 2026-12-24
PERIODS = {
    "2013q3": ("f33d8903709c3ea142d1d348ea47e4b17ed845bb2bf231d8d64367063be0f195", "56b4ee594e4f4168a89c0de596f7b67c", 2811, 2795),
    "2013q4": ("0cb87e724b0a3f8bb715de219e4324925861d3b3b44c79728b98e456e06f536b", "de9d0e4d2a8bd9841f20d7cd988d75e7", 2686, 2649),
    "2014q1": ("5dd59eb566180d90a5268ed9949797dc4bfcc3ae156db59e3050cec8b371b55e", "3fbe2651db52c66a4e2557c009c91d73", 2510, 2495),
    "2014q2": ("e352b01de01419f4b403e8ae60d2a9ca3aecfd2c3759170b1d20f361d6152d19", "ae2a8631c4321038113217bb97de3e40", 2651, 2634),
    "2014q3": ("9b258ff4dd7ec6fa655ff4582c98fb28699a67ddd25a55b1881ccf30e6fccbaf", "30ec52f648fd7305f306431444ada88c", 2594, 2575),
    "2014q4": ("4cda9dc3298a4386079510a628aec67799b4c94920c6fbfbe04a53fb8a8a7b2f", "2a1442da591798b316010d124e847140", 2622, 2607),
    "2015q1": ("23889583f719f54b1edec13d51f999d85712e39e997dbf48e440cbb533894ac5", "c74e0801d14e11d726c2b72ee89e1d80", 2835, 2819),
}


class Refused(Exception):
    """A check failed: nothing more is written."""


def key_of(period: str) -> str:
    return f"clean_full/edgar_13f/OTHERMANAGER2/period={period}/OTHERMANAGER2.parquet"


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _shape(table) -> list:
    return [(f.name, str(f.type)) for f in table.schema]


def _rows(table) -> collections.Counter:
    return collections.Counter(tuple(r.values()) for r in table.to_pylist())


def check(period: str, pins: tuple, local: bytes, remote: bytes | None) -> str:
    """'DONE' or 'WRITE' for one period; raises Refused when a check fails."""
    sha, etag, n_local, n_remote = pins
    if _sha(local) != sha:
        raise Refused(f"{period}: the local file is not the pinned one (sha256 {_sha(local)})")
    if remote is None:
        raise Refused(f"{period}: the R2 object is absent")
    if remote == local:
        return "DONE"
    if hashlib.md5(remote).hexdigest() != etag:                           # noqa: S324 - a one-part R2 ETag
        raise Refused(f"{period}: the R2 object changed (md5 {hashlib.md5(remote).hexdigest()}, pinned {etag})")  # noqa: S324
    a, b = pq.read_table(io.BytesIO(local)), pq.read_table(io.BytesIO(remote))
    if _shape(a) != _shape(b):
        raise Refused(f"{period}: the columns or types differ: local {_shape(a)}, R2 {_shape(b)}")
    if (a.num_rows, b.num_rows) != (n_local, n_remote):
        raise Refused(f"{period}: rows local {a.num_rows}, R2 {b.num_rows}; pinned {n_local}, {n_remote}")
    have, there = _rows(a), _rows(b)
    if max(have.values()) > 1:
        raise Refused(f"{period}: the local file repeats a whole row")
    if there - have:
        raise Refused(f"{period}: {sum((there - have).values())} R2 row(s) are not in the local file")
    return "WRITE"


def _save(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "xb") as fh:                                         # never over an older backup
        fh.write(data)
    with open(path, "rb") as fh:
        if fh.read() != data:
            raise Refused(f"the backup {path} does not read back")


def run(store, data_dir: str, *, apply: bool = False, backup_dir: str | None = None, periods: dict | None = None,
        stamp: str | None = None) -> int:
    """0 = nothing left to do or all written and proved; 1 = refused; 3 = plan only, writes are owed."""
    periods = PERIODS if periods is None else periods
    stamp = stamp or time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    try:
        todo = []
        for p, pins in periods.items():
            with open(os.path.join(data_dir, *key_of(p).split("/")), "rb") as fh:
                local = fh.read()
            remote = store.get(key_of(p))
            verdict = check(p, pins, local, remote)
            print(f"{verdict:5} {p}: local {pins[2]:,} rows, R2 {pins[2] if verdict == 'DONE' else pins[3]:,}", flush=True)
            if verdict == "WRITE":
                todo.append((p, pins, local, remote))
        gain = sum(x[1][2] - x[1][3] for x in todo)
        print(f"{len(todo)} object(s) to write, {gain} row(s) to put back, {len(todo)} backup object(s)")
        if not apply:
            print("plan only: nothing was written (--apply --backup-dir <folder> writes)")
            return 3 if todo else 0
        if todo and not backup_dir:
            raise Refused("--apply needs --backup-dir")
        for p, pins, local, remote in todo:
            key = key_of(p)
            _save(os.path.join(backup_dir, stamp, *key.split("/")), remote)
            bkey = f"_backup/13f_othermanager2/{stamp}/{key}"
            if store.put_if(bkey, remote, if_none_match=True) is None:
                raise Refused(f"{p}: the backup object {bkey} exists already")
            if store.get(bkey) != remote:
                raise Refused(f"{p}: the backup object {bkey} does not read back")
            if store.put_if(key, local, if_match=pins[1]) is None:
                raise Refused(f"{p}: the R2 object changed after the check; it was not written")
            back = store.get(key)
            if back is None or _sha(back) != pins[0]:
                raise Refused(f"{p}: the read-back is not the local file; the old bytes are at {bkey}")
            print(f"PROVED {p}: R2 holds the {pins[2]:,} rows, sha256 {pins[0]}; old sha256 {_sha(remote)} at {bkey}",
                  flush=True)
        return 0
    except (Refused, OSError) as e:
        print(f"REFUSED: {e}")
        return 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--apply", action="store_true", help="back up, write and read back")
    ap.add_argument("--backup-dir", help="a folder for the local copy of the old R2 bytes")
    a = ap.parse_args(argv)
    from core import cutover                                              # noqa: PLC0415
    if cutover.is_cut_over():
        print("after T0 the R2 copy is frozen and the local store has these rows - nothing to do")
        return 2
    from updater import blob, config                                      # noqa: PLC0415
    data_dir = os.path.dirname(os.path.abspath(config.DATA_ROOT))         # .../data, the root of the R2 keys
    return run(blob.R2Blob(write=a.apply), data_dir, apply=a.apply, backup_dir=a.backup_dir)


if __name__ == "__main__":
    sys.exit(main())
