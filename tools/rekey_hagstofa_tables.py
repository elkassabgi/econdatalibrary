#!/usr/bin/env python3
"""hagstofa RE-KEY of ONE stored table: replace its rows with the publisher's current release, keyed exactly as the
fetcher keys them, after a person has read what it removes (hagstofa PLAN_v2 section 3(c); reviews VERDICT F2-F10
and VERDICT 2 K3, K6, M6).

WHY. A table whose publisher renamed its variables or re-coded its values cannot be merged by the fetcher: the new
keys never collide with the stored ones, so a merge would serve two id systems in one table (RESTRUCTURED / CODES
SHIFTED, R1119-R1153), and a table already holding two schemes is held from its CSV (_guard_changed). The repair is a
clean re-pull at table grain (R22): every stored row of the table goes (archive-first), the release lands in full.

ONE TABLE PER --apply. Without --apply it is a DRY RUN: it reads the store with the READ-ONLY R2 key
(core.r2_util.client(write=False, require_read_key=True) - no write-capable client exists in a dry run, K3) and
writes only a receipt under --out-dir.

PER TABLE (the fetcher's own functions; nothing re-implemented):
  FETCH   GET the metadata (H._get_meta). Cells per period = the product of the non-time value counts. The whole cube
          in ONE POST when it fits H.MAX_CELLS, else chunked by time codes with every non-time value in each chunk;
          refused only when one period alone is over MAX_CELLS (F10). Parsed with H.parse_jsonstat2, so the keys are
          exactly what the updater's tail query merges later.
  SELECT  the stored rows of the table by the fetcher's own H._table_of(key) == prefix, never a string prefix (F2).
  MATCH   (F4) every stored series against the release BY LABEL: old side {dimension: {code: label}} from the
          stored _labels.json entry of the table, new side from the release metadata (H._release_labels). A
          dimension keeps its name, or maps to the ONE new dimension whose labels overlap its labels most. A series'
          signature = its sorted (new dimension, label) pairs; signatures unique on both sides pair. Groups:
            matched by label   (key unchanged or re-keyed) - values compared on shared dates (R314);
            matched by key     only where the stored label is unknown (the fetcher's own collision rule);
            matched by key onto a label target: a MIXED-scheme store's second copy of a series (the release's own
                               key, label unknown) whose label twin already took that key - ONLY when every stored
                               row of the copy is in the release with an equal value; else it is old only;
            old only           stored series with no counterpart - they LEAVE serving;
            new only           series the release adds.
          NO FALLBACK (K6): with no stored _labels.json entry and any stored key the release does not have, the table
          is refused - a label rule from the served copy would need its own review.
  IDENTITY (F5, K6) from the groups: SAME (old only 0, new only 0), SUPERSET (old only 0, new only > 0), LOST (old
          only > 0). The catalogue title against the release title is printed as supporting text only.
          old_only_causes counts WHY each old-only key has no counterpart, and lost_kind is derived from the causes:
          NOT IN RELEASE (a label, a whole dimension, or a stored copy's rows the release does not carry), AMBIGUOUS
          (a label or dimension held twice), else UNPROVEN (the stored labels entry does not name the codes, or there
          is no entry) - an UNPROVEN LOST is not shown to be content loss.
  ROWS    (receipt v2, reviews of #370/#371) SAME is per series, so rows are checked too: a stored row of a MATCHED
          series on a date inside or after the release's span that it lacks refuses unless --allow-row-loss names
          the table, as do matched series with 0 values compared; rows before the release's first date are the
          history floor's (below). A duplicate (series_key, obs_date) among the table's stored rows refuses with no
          flag (the measure would fold it; this tool does not repair the store).
  FLOORS  (F3) new min period > stored min period refuses unless --allow-history-loss names the table; LOST refuses
          unless --allow-lost names the table (the owner's decision, per table); old only must equal --expect-removed;
          the receipt's sha256 must equal --expect-receipt-sha256 (the dry run the owner read); the release must hold
          one key scheme (H._second_key_scheme); the file after the write must hold 0 duplicate (series_key,
          obs_date). A matched series whose value differs on any shared date (a re-based index, a revision) refuses
          unless --allow-value-change names the table (the receipt lists up to 5 such values). The write itself is
          merge.merge_and_write(mode="overwrite") with min_ratio set to the measured (old - target + fetched) rows.
          That guard only re-checks the row count of merge's OWN re-GET of the file (it refuses if the file it reads
          then is not the measured one); the guard against another writer is the conditional PUT below.

--apply, WRITE ORDER (pre-T0: R2 is the store of record and CI updater runs write the same objects):
  1. tools/ci_writer_gate.py must exit 0 CLEAR (answer and time in the receipt);
  2. the ETag of the db parquet AND of _labels.json are read BEFORE the measure; each body is checked md5 == ETag;
  3. archive-first: both objects are copied to _backup/hagstofa_rekey/<stamp>/ and each copy is proved to be the
     measured version (its ETag equals the one read in 2) - before any PUT;
  4. the gate runs AGAIN inside the PUT, seconds before it (M6; both times in the receipt);
  5. the parquet: ONE R2Blob.put_if(if_match=<its ETag>) - another writer since the measure is a refusal, never a
     lost update;
  6. _labels.json: the table's entry WRITTEN from the release metadata (F9; never cleared), put_if with ITS OWN ETag
     (K6). On 412: re-GET it, merge only this table's entry into that copy, put_if with the new ETag. If that fails
     too, or ANY error is raised in this step (a 500, a network drop, an unreadable re-GET): RECOVERY - the parquet is restored from the bytes backed up in 3, put_if against the ETag this tool's own
     PUT returned, and the run STOPS (exit 3). If the restore is refused as well, it stops LOUDLY (exit 3), saying
     what the parquet and this table's _labels.json entry hold - restore by hand from the _backup/ keys.
     A failed labels PUT may still have COMMITTED (a timeout after the commit - review 3b, C1). So after the parquet
     restore the tool re-reads _labels.json and, if this table's entry is not the backed-up one, puts the backed-up
     entry back (put_if on the ETag it read, other entries kept). It says "the store is as before" ONLY when a
     read-back shows the parquet is the measured bytes AND the entry is the backed-up one; otherwise it STOPS naming
     both backup keys and the by-hand step (not --restore, which refuses once the parquet is not this run's write).
     _rotation.json and _withdrawn.json are never touched;
  7. read-backs: the parquet's md5 equals the ETag the PUT returned; ALL rows outside the target table are the same
     multiset (count + sha256) as before; the table's rows are exactly the release's rows; 0 duplicates; one key
     scheme; _labels.json holds the new entry and every other entry unchanged. Then the local mirror is updated.
After T0 the store is the local live checkout: the same steps inside core.catalog_path.write_session(), a
conditional write by md5 on the file, the backup beside the store (R2 refuses). --store-root DIR runs the same steps
on a clean_full-shaped local copy (AQUEDUCT_BACKEND=local only), for rehearsal on a pin; it is REFUSED when DIR is
config.DATA_ROOT or lies under catalog_path.LIVE_STORE_ROOT (E:\\research\\econfindatalibrary) - a copy, never the
store (review 3, finding 3).

WHERE TO RUN --apply (review 3, finding 4). Before T0 --apply mirrors the R2 bytes into config.DATA_ROOT after the
read-back. Run it ONLY from an F: clone at the merged commit, with the default DATA_ROOT inside that clone; never set
AQUEDUCT_DATA_ROOT to E:. The tool REFUSES a pre-T0 --apply whose config.DATA_ROOT lies under LIVE_STORE_ROOT.

IF THE PROCESS IS KILLED BETWEEN THE TWO PUTs (the one window code cannot close). The receipt is written BEFORE the
first PUT with result "IN FLIGHT" and the two backup keys. Then:
  1. AQUEDUCT_BACKEND=r2 python tools/rekey_hagstofa_tables.py --restore <that receipt .json>
     It runs the gate, reads the parquet and refuses unless the file is EXACTLY this run's write (the table's rows
     hash to the receipt's release_rows_sha256 AND every other row to its other_rows_sha256 - so no other writer has
     written since). Then it puts the _backup/hagstofa_rekey/<stamp>/<db>.parquet bytes back with put_if, and sets
     this table's _labels.json entry back to the backed-up one (put_if, the other entries kept). Both are proved by
     a read-back (C1); if the entry cannot be proved it stops (exit 3) with the by-hand step, NOT "run --restore
     again" - a second --restore refuses, because the parquet is no longer this run's write.
  2. If it refuses because another writer wrote since: do NOT restore. Run a dry run and read it: the table is either
     the release (re-run --apply to write the labels entry) or mixed again (a new dry run, a new owner's yes).

--keep-ended DB/PATH.px (2026-12-23): THE OLD SERIES STAY, AS ENDED SERIES, BESIDE THE NEW ONES. For a table whose
release does not carry every stored series (LOST) or every stored row. Nothing leaves the store: each stored series
that is old only, or matched but with a stored row the release lacks, is kept COMPLETE under an ended table prefix,
'ICE:<db>:...:<leaf>-ended.px' (then '-ended2', if a table is re-shaped twice). Its rows, codes and values are
unchanged; its _labels.json entry is the table's old one, because the codes mean nothing without it. The publisher's
listing has no such path, so the updater never fetches or changes it. The table's own id then holds the release alone.
With this flag the refusals about leaving series, history and rows do not apply, because nothing leaves. A table with
no _labels.json entry, or with an ended series whose code the entry does not name, is refused: nobody can say what
those old codes mean. A VALUE that differs on a shared date still
needs --allow-value-change. The flag belongs in the dry run too: the receipt then names the ended id, its rows and its
hash, and the sha256 binds them. The ended id needs a catalogue row before it can reach a user (NEXT 1b in the output).

--verify RECEIPT (read-only, read key): the REVERT CHECK after the next updater pass (F2: the updater writes with an
unconditional put_atomic, and _save_sidecars rewrites whole sidecars). It refuses unless the table holds ONE key
scheme, none of the keys the re-key removed, and the _labels.json entry the re-key wrote.

THE SERVED CSV IS NOT WRITTEN HERE: the tool prints the next step (core.derive_csv --only, with the R383 gate).

  python tools/rekey_hagstofa_tables.py --table Samfelag/launogtekjur/3_tekjur/2_tekjur_silc/LIF01110.px
  AQUEDUCT_BACKEND=r2 python tools/rekey_hagstofa_tables.py --table <db/path.px> --apply \\
      --expect-receipt-sha256 <sha> --expect-removed 0
  python tools/rekey_hagstofa_tables.py --verify logs/rekey_hagstofa/<stamp>_<leaf>.json

Exit: 0 done, 1 a fetch failed (nothing written), 2 refused (nothing written by this tool), 3 a check failed after
a write, or a recovery ran.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import io
import json
import os
import shutil
import sys
import time
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pyarrow as pa                                                   # noqa: E402
import pyarrow.compute as pc                                           # noqa: E402
import pyarrow.parquet as pq                                           # noqa: E402

from core import catalog_path, cutover                                 # noqa: E402
from updater import blob, config, merge                                # noqa: E402
from updater.errors import DefinitiveError, TransientError             # noqa: E402
from updater.strategies.fetchers import hagstofa as H                  # noqa: E402

SOURCE = H.SOURCE
WHAT = "tools/rekey_hagstofa_tables.py --apply"
OK, FETCH_FAILED, REFUSED, DEFECT = 0, 1, 2, 3
RECEIPT_VERSION = 2
DEFAULT_OUT = os.path.join(ROOT, "logs", "rekey_hagstofa")
GATE = os.path.join(ROOT, "tools", "ci_writer_gate.py")
GATE_TIMEOUT_S = 600
MIN_RATE = 0.25
SAMPLE = 20                     # keys named in a receipt per group (the full lists go to the .keys.json file)
EXPECTATIONS = ("--expect-receipt-sha256", "--expect-removed")   # supplied by the owner after the dry run
COLUMNS = ["series_key", "obs_date", "value"]
_AFTER_WRITE: dict = {}         # set before the first PUT, cleared when the receipt is written


def _utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _say(msg: str) -> None:
    print(f"[rekey] {msg}", flush=True)


class FetchFailed(Exception):
    """A metadata GET or a data POST failed: nothing of the table is used."""


class Refused(Exception):
    """A condition the tool refuses on before anything is written."""


class GateBlocked(Refused):
    """The CI writer gate was not CLEAR just before the PUT: nothing was written."""


def _md5(b: bytes) -> str:
    return hashlib.md5(b).hexdigest()                                  # noqa: S324 - the R2 single-part ETag


# --------------------------------------------------------------------------------------------------------- #
# The stores: R2 (pre-T0 store of record), or files (after T0 the live store; or a --store-root copy).
# Every store reads (bytes, etag) with the body PROVED to be the etag's version, and writes only conditionally.
# --------------------------------------------------------------------------------------------------------- #
class R2Store:
    """R2 through updater.blob.R2Blob. write=False builds the READ-ONLY key client (require_read_key=True): a dry run
    and --verify hold no write-capable client (K3). write=True only for --apply."""

    kind = "r2"

    def __init__(self, write: bool):
        from core import r2_util                                       # noqa: PLC0415
        self.write = write
        self.blob = blob.R2Blob(write=write)
        self.blob._client = (r2_util.client(write=True) if write
                             else r2_util.client(write=False, require_read_key=True))
        self.mode = "write key (--apply)" if write else "read-only key (require_read_key=True)"

    def read(self, key: str):
        etag = self.blob.etag(key)
        if etag is None:
            return None, None
        body = self.blob.get(key)
        if body is None or _md5(body) != etag.strip('"'):
            raise Refused(f"{key}: the body read is not the version whose ETag was read ({etag}) - another writer, "
                          f"or a multipart object; nothing can be proved, run again")
        return body, etag.strip('"')

    def put_if(self, key: str, data: bytes, etag: str):
        if not self.write:
            raise RuntimeError("a read-only store cannot write")      # never reached: a dry run builds no writer
        return self.blob.put_if(key, data, if_match=etag)

    def backup(self, key: str, etag: str, backup_key: str) -> str:
        path = os.path.join(config.DATA_ROOT, *key.split("/")[1:])     # .../data/clean_full/hagstofa/<x>
        where = blob.backup_store_object(path, backup_key)
        got = self.blob.etag(backup_key)
        if (got or "").strip('"') != etag:
            raise Refused(f"backup {backup_key} holds ETag {got}, not the measured {etag}: the object moved after the "
                          f"measure; nothing was written")
        return where


class FileStore:
    """A clean_full-shaped root on disk. After T0 it is the live store (writes inside write_session, checked by
    blob._refuse_store_change_without_the_lock); with --store-root it is a copy. The conditional write compares the
    md5 of the file now with the expected ETag, then replaces it atomically."""

    kind = "files"

    def __init__(self, clean_full_root: str, live: bool):
        self.root, self.live = clean_full_root, live
        self.mode = "live store after T0 (write session)" if live else f"local copy {clean_full_root}"

    def path(self, key: str) -> str:
        return os.path.join(os.path.dirname(self.root), *key.split("/"))

    def read(self, key: str):
        p = self.path(key)
        if not os.path.exists(p):
            return None, None
        with open(p, "rb") as fh:
            body = fh.read()
        return body, _md5(body)

    def put_if(self, key: str, data: bytes, etag: str):
        if self.live:
            blob._refuse_store_change_without_the_lock(f"a re-key write of {key}")
        cur, cur_etag = self.read(key)
        if cur is None or cur_etag != etag:
            return None
        blob.LocalBlob().put_atomic(self.path(key), data)
        return _md5(data)

    def backup(self, key: str, etag: str, backup_key: str) -> str:
        if self.live:
            blob._refuse_store_change_without_the_lock(f"a backup of {key}")
        dst = os.path.join(os.path.dirname(self.root), *backup_key.split("/"))
        if os.path.exists(dst):
            raise Refused(f"backup {dst} already exists - never overwritten")
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copyfile(self.path(key), dst)
        with open(dst, "rb") as fh:
            if _md5(fh.read()) != etag:
                raise Refused(f"backup {dst} is not the measured version {etag}: the file moved; nothing was written")
        return dst


def keys_for(db: str) -> dict:
    return {"parquet": f"clean_full/{SOURCE}/{db}.parquet", "labels": f"clean_full/{SOURCE}/{H.LABELS_FILE}",
            "catalog": f"clean_full/{SOURCE}/_catalog.json"}


# --------------------------------------------------------------------------------------------------------- #
# Fetch the release.
# --------------------------------------------------------------------------------------------------------- #
def fetch_release(sess, db: str, path: str, prefix: str, rate: float, max_cells: int) -> dict:
    url = f"{H.BASE}/{db}/{path}/"
    try:
        meta = H._get_meta(sess, url)
    except TransientError as e:
        raise FetchFailed(f"metadata GET failed: {e}") from None
    time.sleep(rate)
    variables = meta.get("variables") if isinstance(meta, dict) else None
    if not variables:
        raise FetchFailed("metadata GET answered no table (400/404) or no variables")
    tvar = H._time_var(variables)
    if tvar is None:
        raise FetchFailed("the table has no time dimension")
    codes = [str(c) for c in tvar.get("values") or []]
    if not codes:
        raise FetchFailed("the time dimension has no values")
    per_period = 1
    for v in variables:
        if v is not tvar:
            per_period *= max(len(v.get("values") or []), 1)
    if per_period > max_cells:
        raise Refused(f"one period alone is {per_period:,} cells, over MAX_CELLS {max_cells:,}: it cannot be fetched "
                      f"at full detail in one request (F10)")
    per_post = max(1, max_cells // per_period)
    chunks = [codes[i:i + per_post] for i in range(0, len(codes), per_post)]
    meta_time_code = next((v.get("code") for v in variables if v.get("time") is True), None)
    rows: list = []
    for i, chunk in enumerate(chunks):
        query = [{"code": v.get("code", ""),
                  "selection": {"filter": "item", "values": chunk if v is tvar else list(v.get("values"))}}
                 for v in variables if v is tvar or v.get("values")]
        try:
            resp = H._post_data(sess, url, {"query": query, "response": {"format": "json-stat2"}})
        except TransientError as e:
            raise FetchFailed(f"data POST {i + 1} of {len(chunks)} failed: {e}") from None
        time.sleep(rate)
        if not isinstance(resp, dict):
            raise FetchFailed(f"data POST {i + 1} of {len(chunks)} rejected (400/403)")
        rows.extend(H.parse_jsonstat2(resp, prefix, meta_time_code))
    if not rows:
        raise FetchFailed(f"{len(chunks)} data POST(s) parsed 0 rows")
    seen: dict = defaultdict(int)
    kept = []
    for k, d, v in rows:
        if isinstance(d, dt.datetime):
            d = d.date()
        seen[(k, d)] += 1
        if seen[(k, d)] == 1:
            kept.append((k, d, v))
    return {"rows": kept, "dup_fetched": sum(n - 1 for n in seen.values()), "labels": H._release_labels(variables, tvar),
            "title": meta.get("title"), "time_variable": tvar.get("code"), "periods": len(codes),
            "cells_per_period": per_period, "cells_whole": per_period * len(codes), "posts": len(chunks),
            "max_cells": max_cells}


# --------------------------------------------------------------------------------------------------------- #
# The store side and the measure.
# --------------------------------------------------------------------------------------------------------- #
def read_parquet(body: bytes):
    t = pq.read_table(io.BytesIO(body))
    if t.column_names != COLUMNS:
        raise Refused(f"the stored parquet's columns are {t.column_names}, not {COLUMNS}: refused, not guessed")
    return t


def target_mask(tbl, prefix: str):
    """Rows of the table, by the fetcher's own _table_of (never a raw string prefix)."""
    keys = tbl.column("series_key")
    mine = [k for k in pc.unique(keys).to_pylist() if k is not None and H._table_of(k) == prefix]
    return pc.fill_null(pc.is_in(keys, value_set=pa.array(mine, pa.string())), False)


def rows_digest(tbl) -> tuple[int, str]:
    """(rows, sha256) of a multiset of (series_key, obs_date, value) rows: order-free, value bits exact (repr)."""
    if tbl.num_rows == 0:
        return 0, hashlib.sha256(b"").hexdigest()
    t = tbl.select(COLUMNS)
    t = t.take(pc.sort_indices(t, sort_keys=[("series_key", "ascending"), ("obs_date", "ascending"),
                                             ("value", "ascending")]))
    h = hashlib.sha256()
    for k, d, v in zip(t.column("series_key").to_pylist(), pc.cast(t.column("obs_date"), pa.int32()).to_pylist(),
                       t.column("value").to_pylist()):
        h.update(f"{k}\x1f{d}\x1f{v!r}\n".encode("utf-8"))
    return t.num_rows, h.hexdigest()


def ended_prefix(prefix: str, keys) -> str:
    """The first free ended prefix of a table: '<leaf>-ended.px', then '-ended2', '-ended3'. `keys` = every
    series_key of the db file: an ended prefix that already holds rows is never written again."""
    held = {H._table_of(k) for k in keys}
    stem = prefix[:-len(".px")]
    n = 1
    while f"{stem}-ended{'' if n == 1 else n}.px" in held:
        n += 1
    return f"{stem}-ended{'' if n == 1 else n}.px"


def unnamed_series(keys, prefix: str, labels: dict | None) -> list:
    """The series with at least one (dimension, code) that the labels entry does not name: nobody can read them."""
    return sorted(k for k in keys if any(not ((labels or {}).get(d) or {}).get(c)
                                         for d, c in H._key_codes(k, prefix).items()))


def ended_rows(target, prefix: str, new_prefix: str, keep: set):
    """The stored rows of the series in `keep`, unchanged except for the table prefix of their key."""
    t = target.filter(pc.is_in(target.column("series_key"), value_set=pa.array(sorted(keep), pa.string())))
    keys = [new_prefix + k[len(prefix):] for k in t.column("series_key").to_pylist()]
    return pa.table({"series_key": pa.array(keys, pa.string()), "obs_date": t.column("obs_date"),
                     "value": t.column("value")})


def dup_pairs(tbl) -> int:
    if tbl.num_rows == 0:
        return 0
    g = tbl.group_by(["series_key", "obs_date"]).aggregate([([], "count_all")])
    return tbl.num_rows - g.num_rows


def release_table(rows) -> "pa.Table":
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def _sig(key: str, prefix: str, labels: dict, dim_map: dict | None):
    """A series' label signature: sorted (dimension, label) pairs, the dimension renamed by dim_map (old side).
    None when any (dimension, code) has no label - the series cannot be matched by label."""
    out = []
    for dim, code in H._key_codes(key, prefix).items():
        lab = (labels.get(dim) or {}).get(code)
        nd = dim if dim_map is None else dim_map.get(dim)
        if lab is None or nd is None:
            return None
        out.append((nd, lab))
    return tuple(sorted(out)) if out else None


def map_dimensions(old_dims: set, old_map: dict, new_map: dict) -> dict:
    """{old dimension: new dimension}: the same name when the release still has it, else the ONE new dimension
    whose labels overlap this dimension's labels most (a tie or no overlap leaves it unmapped). Two old dimensions
    mapped to one new dimension are both unmapped (ambiguous)."""
    out = {}
    for d in sorted(old_dims):
        if d in new_map:
            out[d] = d
            continue
        olabs = set((old_map.get(d) or {}).values())
        scores = sorted(((len(olabs & set(nl.values())), nd) for nd, nl in new_map.items()), reverse=True)
        if scores and scores[0][0] > 0 and (len(scores) == 1 or scores[1][0] < scores[0][0]):
            out[d] = scores[0][1]
    hits = defaultdict(list)
    for d, nd in out.items():
        hits[nd].append(d)
    return {d: nd for d, nd in out.items() if len(hits[nd]) == 1}


# --by-values: a stored series needs this many dates and this many DIFFERENT values before its rows can name a release
# series. A short or flat series (all zeros) sits in many release series by chance.
MIN_DATES = 10
MIN_DISTINCT_VALUES = 5


def value_pairs(old_only: set, free: set, stored: dict, fresh: dict) -> dict:
    """{old key: release key} for the stored series that labels could not match and whose rows name one release series.

    The proof is containment, not likeness: EVERY stored row (date and value) is in the release series, exactly one
    free release series holds them all, and no other stored series points at it. So a pair can never drop a stored
    row, whatever the two series are called. A revised value, a tie or a series with fewer than MIN_DATES dates
    or MIN_DISTINCT_VALUES different values gives no pair: the series stays old-only. The NAME is a second question:
    when the true series left the release, another one can hold the same rows. code_mapping() judges that."""
    at = defaultdict(set)
    for k in free:
        for d, v in fresh[k].items():
            at[(d, v)].add(k)
    found = {}
    for k in old_only:
        rows = stored[k]
        if len(rows) < MIN_DATES or len(set(rows.values())) < MIN_DISTINCT_VALUES:
            continue
        cand = None
        for d, v in rows.items():
            here = at.get((d, v), set())
            cand = set(here) if cand is None else cand & here
            if not cand:
                break
        if cand and len(cand) == 1:
            found[k] = next(iter(cand))
    times = defaultdict(int)
    for n in found.values():
        times[n] += 1
    return {k: n for k, n in found.items() if times[n] == 1}


def code_mapping(value: dict, named: dict, prefix: str) -> tuple[dict | None, str | None]:
    """(mapping, None) when ONE mapping of the codes explains every match of the table, else (None, why).

    `value`: the pairs found by rows; `named`: the pairs found by label. mapping = {old dimension: {"to": new
    dimension, "codes": {old code: new code}}}. Each old dimension must go to a new dimension of its own, and each old
    code to one new code, in ALL pairs of the table that use the same dimensions; and no two old codes to one new
    code. A dimension name that both sides have keeps its name. One contradiction means that at least one pair joins
    two different series, and the rows cannot say which: then no value pair of the table counts."""
    vp = [(H._key_codes(o, prefix), H._key_codes(n, prefix)) for o, n in sorted(value.items())]
    olds, news = {frozenset(o) for o, _n in vp}, {frozenset(n) for _o, n in vp}
    if len(olds) != 1 or len(news) != 1:
        return None, "the matched series do not all have the same dimensions"
    old_dims, new_dims = sorted(next(iter(olds))), sorted(next(iter(news)))
    if len(old_dims) != len(new_dims):
        return None, f"{len(old_dims)} stored dimension(s) against {len(new_dims)} in the release"
    everything = vp + [(o, n) for o, n in ((H._key_codes(a, prefix), H._key_codes(b, prefix))
                                           for a, b in sorted(named.items()))
                       if sorted(o) == old_dims and sorted(n) == new_dims]

    def codes(o, n):
        """{old code: new code} of dimension o read as dimension n, or None when it is not one mapping."""
        to = {}
        for a, b in everything:
            if to.setdefault(a[o], b[n]) != b[n]:
                return None
        return to if len(set(to.values())) == len(to) else None
    allowed = {o: [o] if o in new_dims else [n for n in new_dims if n not in old_dims] for o in old_dims}
    fits = {o: {n: c for n in allowed[o] if (c := codes(o, n)) is not None} for o in old_dims}

    def assign(todo, used):
        if not todo:
            return {}
        o = todo[0]
        for n in sorted(fits[o]):
            if n not in used:
                rest = assign(todo[1:], used | {n})
                if rest is not None:
                    return {o: {"to": n, "codes": dict(sorted(fits[o][n].items()))}, **rest}
        return None
    got = assign(sorted(old_dims, key=lambda o: len(fits[o])), frozenset())
    if got is None:
        return None, "the matches contradict each other: no single mapping of the codes explains all of them"
    return dict(sorted(got.items())), None


def match_series(old_keys: set, new_keys: set, prefix: str, old_map: dict | None, new_map: dict,
                 agree=None, by_values=None) -> dict:
    """The F4 groups. Returns {"pairs": {old key: new key}, "by_label": n, "by_key": n, "by_key_shared": n,
    "old_only": set, "new_only": set, "relabelled_same_key": n, "dim_map": {...}}.

    MIXED-scheme store (step-4 review, finding 1): after a re-code the daily pass merges the release's keys beside
    the positional ones without re-seeding _labels.json, so one series is stored twice - its old key pairs with the
    release key by label, and the stored copy of that SAME release key has no known label. That copy is matched to
    itself onto the already-taken target ("by_key_shared") only when `agree(key)` says EVERY stored row of it is in
    the release under that key with an equal value (an empty copy does not agree); otherwise it stays old-only (no
    evidence is not a match). Without `agree` it is never matched (the old behaviour).

    NAME-scheme mix (review of #370, finding 2; SJA04903): when the store holds keys under the release's own dimension
    NAMES beside keys under other names, the release-named keys are left out of the dimension map. Otherwise their
    names (already the release's) map to themselves while the old names map onto the same release names by label,
    and map_dimensions drops both as ambiguous (dim_map {} -> every series old-only). A release name then keeps its
    identity mapping only where no other stored name maps onto it, so those release-named copies have no stored label
    under the map and reach the same by-key / `agree` rule as a value-code mix. With no mix, nothing changes.

    "old_only_causes" counts WHY each old-only key has no counterpart (see cause() below and lost_kind())."""
    rel_names = set(new_map)
    named = {k: set(H._key_codes(k, prefix)) for k in old_keys}
    as_release = {k for k, ns in named.items() if ns and ns == rel_names}
    mixed_names = bool(as_release) and len(as_release) < len(named)
    old_dims = set()
    for k, ns in named.items():
        if not (mixed_names and k in as_release):
            old_dims |= ns
    dim_map = map_dimensions(old_dims, old_map or {}, new_map) if old_map else {}
    if old_map and mixed_names:
        # a release name keeps its identity mapping only where no OTHER stored name maps onto it (no mix -> as before)
        for k in as_release:
            for d in named[k]:
                if d not in dim_map and d not in dim_map.values():
                    dim_map[d] = d
    osig = {k: (_sig(k, prefix, old_map, dim_map) if old_map else None) for k in old_keys}
    nsig = {k: _sig(k, prefix, new_map, None) for k in new_keys}
    by_o, by_n = defaultdict(list), defaultdict(list)
    for k, s in osig.items():
        if s is not None:
            by_o[s].append(k)
    for k, s in nsig.items():
        if s is not None:
            by_n[s].append(k)
    pairs, by_label = {}, 0
    for s, ks in by_o.items():
        if len(ks) == 1 and len(by_n.get(s, ())) == 1:
            pairs[ks[0]] = by_n[s][0]
            by_label += 1
    labelled = dict(pairs)
    taken = set(pairs.values())
    by_key = by_key_shared = 0
    for k, s in osig.items():
        # the fetcher's own collision rule, ONLY where the stored label is unknown
        if s is None and k not in pairs and k in new_keys:
            if k not in taken:
                pairs[k] = k
                taken.add(k)
                by_key += 1
            elif agree is not None and agree(k):
                pairs[k] = k                    # a second stored copy of a series already paired by label
                by_key_shared += 1
    relabelled = sum(1 for k, s in osig.items() if s is not None and k in new_keys and pairs.get(k) != k)
    old_only = set(old_keys) - set(pairs)
    by_value = by_values(old_only, set(new_keys) - taken) if by_values is not None else {}      # --by-values
    value_info = {"found": len(by_value), "pairs": {}, "mapping": None, "refused": None}
    if by_value:
        value_info["mapping"], value_info["refused"] = code_mapping(by_value, labelled, prefix)
        if value_info["refused"]:
            by_value = {}
        value_info["pairs"] = dict(sorted(by_value.items()))
    pairs.update(by_value)
    taken |= set(by_value.values())
    old_only -= set(by_value)

    def cause(k):
        # WHY an old-only key has no counterpart - from the cause, never from the shared None sentinel (AR-371 B1)
        s = osig[k]
        if not old_map:
            return "no_labels_entry"
        if s is None and k in new_keys and k in taken:
            return "copy_rows_disagree"                  # the release's own key, it reached agree() and failed
        # the dimension NAME set before any label (AR-371 re-review): more dimensions than the release has means one
        # is not in it - certain, whatever the labels say (a dropped dimension's own 'Total' collides by label);
        # fewer means the release ADDS a dimension - the series may be its total, not shown lost
        codes = H._key_codes(k, prefix)
        if len(codes) > len(new_map):
            return "dimension_not_in_release"
        if len(codes) < len(new_map):
            return "release_adds_dimension"
        if s is None:
            if any((old_map.get(d) or {}).get(c) is None for d, c in codes.items()):
                return "code_not_in_stored_entry"
            # every code labelled, a dimension has no release mapping: absent only when its labels overlap NO release
            # dimension; an overlap that map_dimensions dropped as a tie/collision is ambiguity, not absence
            for d in codes:
                if dim_map.get(d) is None:
                    olabs = set((old_map.get(d) or {}).values())
                    if any(olabs & set(nl.values()) for nl in new_map.values()):
                        return "ambiguous_dimension"
            return "dimension_not_in_release"
        if len(by_o[s]) > 1 or len(by_n.get(s, ())) > 1:
            return "ambiguous_label"
        return "label_not_in_release"
    causes = defaultdict(int)
    for k in old_only:
        causes[cause(k)] += 1
    return {"pairs": pairs, "by_label": by_label, "by_key": by_key, "by_key_shared": by_key_shared,
            "by_value": len(by_value), "value_info": value_info, "old_only": old_only,
            "new_only": set(new_keys) - taken, "relabelled_same_key": relabelled, "dim_map": dim_map,
            "old_only_causes": dict(sorted(causes.items())), "name_mix": mixed_names}


# lost_kind from the old-only causes: any cause that SHOWS content the release lacks wins; else ambiguity; else the
# only causes left are a stored entry that does not name the code (or no entry at all) - UNPROVEN, not shown lost
_SHOWN_LOST = ("label_not_in_release", "dimension_not_in_release", "copy_rows_disagree")


def lost_kind(causes: dict) -> str | None:
    if not causes:
        return None
    if any(causes.get(c) for c in _SHOWN_LOST):
        return "NOT IN RELEASE (a label, dimension or stored rows the release does not carry)"
    if causes.get("ambiguous_label") or causes.get("ambiguous_dimension") or causes.get("release_adds_dimension"):
        return ("AMBIGUOUS (a label signature or dimension mapping held twice, or a dimension the release adds - "
                "not shown lost)")
    if causes.get("no_labels_entry"):
        return "UNPROVEN (no stored labels entry for this table)"
    return "UNPROVEN (the stored labels entry does not name these codes)"


def _catalog_title(cat_body: bytes | None, db: str, path: str):
    if not cat_body:
        return None
    try:
        for t in json.loads(cat_body.decode("utf-8")):
            if t.get("db") == db and t.get("path") == path:
                return t.get("text")
    except (ValueError, AttributeError, TypeError):
        return None
    return None


def measure(db: str, path: str, prefix: str, got: dict, parquet_body: bytes, labels_body: bytes | None,
            catalog_body: bytes | None, keep_ended: bool = False, by_values: bool = False) -> tuple[dict, dict]:
    """(receipt, work) - work holds the tables the write needs."""
    tbl = read_parquet(parquet_body)
    mask = target_mask(tbl, prefix)
    target, other = tbl.filter(mask), tbl.filter(pc.invert(mask))
    labels_all = json.loads(labels_body.decode("utf-8")) if labels_body else {}
    if not isinstance(labels_all, dict):
        raise Refused("_labels.json is not a JSON object")
    old_map = labels_all.get(prefix) or None
    new_tbl = release_table(got["rows"])
    st_keys = set(target.column("series_key").to_pylist())
    nw_keys = set(new_tbl.column("series_key").to_pylist())
    stored = defaultdict(dict)
    for k, d, v in zip(target.column("series_key").to_pylist(), target.column("obs_date").to_pylist(),
                       target.column("value").to_pylist()):
        stored[k][d] = v
    fresh = defaultdict(dict)
    for k, d, v in got["rows"]:
        fresh[k][d] = v

    def agree(k):
        # EVERY stored row of k is in the release under k with an equal value: dropping this copy loses nothing
        return bool(stored[k]) and all(d in fresh[k] and H._same(v, fresh[k][d]) for d, v in stored[k].items())
    m = match_series(st_keys, nw_keys, prefix, old_map, got["labels"], agree=agree,
                     by_values=(lambda o, n: value_pairs(o, n, stored, fresh)) if by_values else None)
    shared = equal = 0
    examples = []
    rel_start = min(d for _k, d, _v in got["rows"])
    unmatched_rows = unmatched_early = unmatched_pairs = 0
    unmatched_examples = []
    short = set()                         # matched series with at least one stored row the release lacks
    for ok_, nk in sorted(m["pairs"].items()):
        miss = 0
        for d, ov in stored[ok_].items():
            if d in fresh[nk]:
                shared += 1
                nv = fresh[nk][d]
                if H._same(ov, nv):
                    equal += 1
                elif len(examples) < 5:
                    examples.append([ok_, nk, d.isoformat(), ov, nv])
            elif d < rel_start:
                short.add(ok_)
                unmatched_early += 1          # before the release's first date: the history floor's rows
            else:
                # P11: a stored row of a MATCHED series on a date inside/after the release's span that it lacks
                miss += 1
                short.add(ok_)
                if len(unmatched_examples) < 5:
                    unmatched_examples.append([ok_, nk, d.isoformat(), ov])
        if miss:
            unmatched_rows += miss
            unmatched_pairs += 1
    old_only_rows = sum(len(stored[k]) for k in m["old_only"])

    def _positional(k):
        cs = H._key_codes(k, prefix)
        return bool(cs) and all(c.isdigit() for c in cs.values())
    st_dates = target.column("obs_date").to_pylist()
    st_min = min(st_dates).isoformat() if st_dates else None
    nw_min = min(d for _k, d, _v in got["rows"]).isoformat()
    verdict = "LOST" if m["old_only"] else ("SAME" if not m["new_only"] else "SUPERSET")
    n_other, other_sha = rows_digest(other)
    n_target, target_sha = rows_digest(target)
    n_new, new_sha = rows_digest(new_tbl)
    ended, ended_info = None, None
    if keep_ended and (m["old_only"] or short):
        epre = ended_prefix(prefix, pc.unique(tbl.column("series_key")).to_pylist())
        ended = ended_rows(target, prefix, epre, m["old_only"] | short)
        n_end, end_sha = rows_digest(ended)
        ed = ended.column("obs_date").to_pylist()
        unnamed = unnamed_series(m["old_only"] | short, prefix, old_map)
        ended_info = {"prefix": epre, "catalog_id": f"{SOURCE}:{epre}", "series": len(m["old_only"] | short),
                      "series_old_only": len(m["old_only"]), "series_matched_with_rows_the_release_lacks": len(short),
                      "rows": n_end, "rows_sha256": end_sha, "first": min(ed).isoformat(),
                      "last": max(ed).isoformat(), "labels_entry": old_map is not None,
                      "series_with_a_code_the_entry_does_not_name": len(unnamed), "unnamed_sample": unnamed[:5],
                      "second_scheme": H._second_key_scheme(H._scheme_profile(
                          zip(ended.column("series_key").to_pylist(), ed), epre))}
        other = pa.concat_tables([other, ended])
    final = pa.concat_tables([other, new_tbl])
    new_scheme_why = H._second_key_scheme(H._scheme_profile(((k, d) for k, d, _v in got["rows"]), prefix))
    st_schemes = defaultdict(int)
    for k in st_keys:
        st_schemes["/".join(H._key_scheme(k, prefix))] += 1
    cat_title = _catalog_title(catalog_body, db, path)
    body = {
        "receipt_version": RECEIPT_VERSION, "table": f"{db}/{path}", "prefix": prefix,
        "catalog_id": f"{SOURCE}:{prefix}", "parquet_key": keys_for(db)["parquet"],
        "release": {k: got[k] for k in ("time_variable", "periods", "cells_per_period", "cells_whole", "posts",
                                        "max_cells", "dup_fetched")},
        "release_rows": n_new, "release_rows_sha256": new_sha, "release_series": len(nw_keys),
        "release_labels_sha256": hashlib.sha256(json.dumps(got["labels"], sort_keys=True, ensure_ascii=False)
                                                .encode("utf-8")).hexdigest(),
        "release_second_scheme": new_scheme_why,
        "stored_rows": n_target, "stored_rows_sha256": target_sha, "stored_series": len(st_keys),
        "stored_schemes": dict(sorted(st_schemes.items())), "stored_labels_entry": old_map is not None,
        "other_rows": n_other, "other_rows_sha256": other_sha,
        "groups": {"matched_by_label": m["by_label"], "matched_by_key_no_label": m["by_key"],
                   "matched_by_key_onto_label_target": m["by_key_shared"],
                   "old_only": len(m["old_only"]), "new_only": len(m["new_only"]),
                   "same_key_different_label": m["relabelled_same_key"]},
        "dimension_map": m["dim_map"],
        "old_only_rows": old_only_rows,
        "old_only_sample": sorted(m["old_only"])[:SAMPLE], "new_only_sample": sorted(m["new_only"])[:SAMPLE],
        "old_only_sha256": hashlib.sha256("\n".join(sorted(m["old_only"])).encode("utf-8")).hexdigest(),
        # WHY each old-only key has no counterpart (match_series.cause) and the kind derived from it: UNPROVEN only
        # when the stored entry does not name the codes (or is missing) - never for a dropped dimension or an
        # ambiguous label (AR-371 B1, S1)
        "old_only_causes": m["old_only_causes"],
        "old_only_all_positional": bool(m["old_only"]) and all(_positional(k) for k in m["old_only"]),
        "lost_kind": lost_kind(m["old_only_causes"]),
        "name_scheme_mix": m["name_mix"],
        # rows of MATCHED series the release lacks: "rows" inside/after the release's span (--allow-row-loss),
        # "before_release_start" below its first date (the history floor's rows, --allow-history-loss)
        "matched_unmatched_rows": {"rows": unmatched_rows, "pairs": unmatched_pairs,
                                   "before_release_start": unmatched_early, "examples": unmatched_examples},
        "stored_dup": dup_pairs(target),
        "rekeyed_pairs": sum(1 for a, b in m["pairs"].items() if a != b),
        "values_on_shared_dates": {"compared": shared, "equal": equal, "differ": shared - equal,
                                   "examples": examples},
        "identity": verdict,
        "history": {"stored_min": st_min, "release_min": nw_min, "lost_history": bool(st_min and nw_min > st_min)},
        "rows_before": tbl.num_rows, "rows_after": final.num_rows, "dup_after": dup_pairs(final),
        "title_catalogue": cat_title, "title_release": got.get("title"),
        "title_same_after_year_strip": (H._norm_title(cat_title) == H._norm_title(got.get("title"))
                                        if cat_title and got.get("title") else None),
    }
    if by_values:                         # only then, as below
        body["groups"]["matched_by_value"] = m["by_value"]
        body["by_values"] = m["value_info"]        # every pair, the one code mapping, or why all were refused
    if keep_ended:                        # only then: a receipt without the flag keeps its form and its sha256
        body["ended"] = ended_info
        body["other_rows_after"], body["other_rows_after_sha256"] = rows_digest(other)
    body["receipt_sha256"] = receipt_sha(body)
    work = {"final": final, "other": rows_digest(other) if ended is not None else (n_other, other_sha),
            "ended_labels": {ended_info["prefix"]: old_map} if ended is not None and old_map else {}, "new": (n_new, new_sha), "new_keys": nw_keys,
            "old_only": m["old_only"], "removed_keys": st_keys - nw_keys, "labels_all": labels_all,
            "new_labels": got["labels"], "release_rows": got["rows"]}
    return body, work


def receipt_sha(body: dict) -> str:
    """The sha256 the owner's yes is bound to: every measured field, nothing about time, ETags or gates."""
    b = {k: v for k, v in body.items() if k != "receipt_sha256"}
    return hashlib.sha256(json.dumps(b, sort_keys=True, ensure_ascii=False, default=str,
                                     separators=(",", ":")).encode("utf-8")).hexdigest()


def refusals(rec: dict, table: str, a) -> list[str]:
    """Why --apply must not write. ONE line per condition; the expectations are the owner's (EXPECTATIONS)."""
    why = []
    if a.expect_receipt_sha256 is None:
        why.append("--expect-receipt-sha256 is required (the dry run's receipt the owner read)")
    elif a.expect_receipt_sha256 != rec["receipt_sha256"]:
        why.append(f"--expect-receipt-sha256 {a.expect_receipt_sha256} != the receipt measured now "
                   f"{rec['receipt_sha256']} (the store or the release changed since the dry run)")
    if a.expect_removed is None:
        why.append("--expect-removed N is required (N = the dry run's old-only series)")
    elif a.expect_removed != rec["groups"]["old_only"]:
        why.append(f"--expect-removed {a.expect_removed} != the {rec['groups']['old_only']} old-only series measured "
                   f"now")
    if rec["stored_rows"] == 0:
        why.append("the store holds no row of this table: nothing to re-key (a new table lands through the fetcher)")
    kept = bool(rec.get("ended"))          # --keep-ended: every series below stays, complete, under the ended id
    if a.keep_ended and rec["prefix"] in H.QUARANTINE:
        why.append(f"--keep-ended: this table is on the quarantine list ({H.QUARANTINE[rec['prefix']][:160]}): its "
                   f"stored rows are known to be damaged and must not get a public id that no guard knows")
    if kept and not rec["stored_labels_entry"]:
        why.append("--keep-ended: no stored _labels.json entry for this table, so nobody can say what the codes of its "
                   "old series mean. They must not get a public id; they stay in the store as they are")
    elif kept and rec["ended"]["series_with_a_code_the_entry_does_not_name"]:
        why.append(f"--keep-ended: {rec['ended']['series_with_a_code_the_entry_does_not_name']} of "
                   f"{rec['ended']['series']} ended series have a code that the table's _labels.json entry does not name "
                   f"(first: {rec['ended']['unnamed_sample'][0]}). Nobody can say what they mean, so they must not get "
                   f"a public id; the store stays as it is")
    if a.keep_ended and not kept:
        why.append("--keep-ended: the release carries every stored row, so there is nothing to keep as ended - run "
                   "again without the flag")
    if rec["identity"] == "LOST" and a.allow_lost != table and not kept:
        why.append(f"identity LOST: {rec['groups']['old_only']} stored series ({rec['old_only_rows']} rows) have no "
                   f"counterpart in the release and would leave serving - the owner's decision, per table "
                   f"(--allow-lost {table})")
    if rec["history"]["lost_history"] and a.allow_history_loss != table and not kept:
        why.append(f"history floor: the release starts {rec['history']['release_min']}, the store "
                   f"{rec['history']['stored_min']} (--allow-history-loss {table})")
    # P11: SAME is per series. Rows of a MATCHED series on dates inside/after the release's span that it lacks leave
    # serving too. Their own flag (AR-371 S2): --allow-history-loss answers only rows before the release's first date.
    um = rec["matched_unmatched_rows"]
    if um["rows"] and a.allow_row_loss != table and not kept:
        why.append(f"rows: {um['rows']} stored row(s) of {um['pairs']} matched series are on dates inside or after "
                   f"the release's span that it does not carry and would leave serving (examples in the receipt) - "
                   f"the owner's decision (--allow-row-loss {table})")
    g = rec["groups"]
    matched = g["matched_by_label"] + g["matched_by_key_no_label"] + g.get("matched_by_key_onto_label_target", 0) \
        + g.get("matched_by_value", 0)
    if matched and rec["values_on_shared_dates"]["compared"] == 0 and a.allow_row_loss != table and not kept:
        why.append(f"values: {matched} series matched, but 0 stored (series, date) pairs were compared with the "
                   f"release - no value evidence that the release carries the stored data (--allow-row-loss {table})")
    if rec["stored_dup"]:
        why.append(f"{rec['stored_dup']} duplicate (series_key, obs_date) among the table's STORED rows: the measure "
                   f"would fold them and compare one value only. No flag: this tool does not repair the store - the "
                   f"duplicates need their own reviewed repair before this table is re-keyed")
    vd = rec["values_on_shared_dates"]["differ"]
    if vd and a.allow_value_change != table:
        why.append(f"values: {vd} matched (series, date) pair(s) carry another value in the release (a re-based index "
                   f"or a revision, examples in the receipt) - the owner's decision (--allow-value-change {table})")
    # without a labels entry only an equal key or the series' own rows (--by-values) can name its new key
    named = rec["groups"]["matched_by_key_no_label"] + rec["groups"].get("matched_by_value", 0)
    if not kept and not rec["stored_labels_entry"] and (rec["groups"]["old_only"] or named < rec["stored_series"]):
        why.append("no stored _labels.json entry for this table, and stored keys the release does not have: no "
                   "label match is possible (K6); --by-values can match a series by all its rows")
    if rec["release"]["dup_fetched"]:
        why.append(f"{rec['release']['dup_fetched']} repeated (series_key, obs_date) in the release")
    if rec["dup_after"]:
        why.append(f"{rec['dup_after']} duplicate (series_key, obs_date) in the file after the write")
    if rec["release_second_scheme"]:
        why.append(f"the release itself holds {rec['release_second_scheme']}")
    return why


# --------------------------------------------------------------------------------------------------------- #
# The CI writer gate (before T0, R2 store of record).
# --------------------------------------------------------------------------------------------------------- #
def _ci_writer_gate() -> tuple[int | None, str]:
    """(exit code, last line) of tools/ci_writer_gate.py: 0 CLEAR, 3 BLOCKED, 2 cannot tell; None = did not run."""
    import subprocess                                                  # noqa: PLC0415
    try:
        p = subprocess.run([sys.executable, GATE], cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=GATE_TIMEOUT_S)
    except Exception as e:                                             # noqa: BLE001 - cannot tell is not clear
        return None, f"{type(e).__name__}: {str(e)[:200]}"
    lines = [ln for ln in (p.stdout or "").splitlines() if ln.strip()]
    return p.returncode, (lines[-1] if lines else (p.stderr or "").strip()[-200:])


def _gate_entry() -> dict:
    rc, answer = _ci_writer_gate()
    return {"exit": rc, "answer": answer, "at": _utc()}


class _CondPut:
    """merge_and_write's blob handle: GET from the store; the ONE PUT is the store's conditional write against the
    ETag read before the measure, with the CI writer gate run again IMMEDIATELY before it (M6)."""

    def __init__(self, store, etag: str, gate_fn, rec: dict):
        self.store, self.etag, self.gate_fn, self.rec, self.new_etag = store, etag, gate_fn, rec, None

    def get(self, key):
        body, _e = self.store.read(key)
        return body

    def put_atomic(self, key, data, **kw):
        if self.gate_fn is not None:
            g = self.gate_fn()
            self.rec["ci_writer_gate_before_put"] = g
            if g["exit"] != 0:
                raise GateBlocked(f"the CI writer gate is not CLEAR just before the PUT ({g['answer']})")
        self.rec["put_at"] = _utc()
        new = self.store.put_if(key, data, self.etag)
        if new is None:
            raise Refused(f"{key}: the object changed after it was measured (ETag {self.etag}); the conditional "
                          f"PUT was refused, nothing was written")
        self.new_etag = new


def write_labels(store, key: str, etag: str, labels_all: dict, prefix: str, new_labels: dict, rec: dict,
                 also: dict | None = None):
    """_labels.json with this table's entry WRITTEN (F9), conditional on ITS OWN ETag (K6). On a refusal: re-GET,
    merge only this entry, try once more. Returns (new etag or None, the dict that was written or None)."""
    def body(d):
        return json.dumps(d, sort_keys=True, ensure_ascii=False).encode("utf-8")   # the fetcher's own format
    d = dict(labels_all)
    d[prefix] = new_labels
    d.update(also or {})                                               # --keep-ended: the ended table's old entry
    new = store.put_if(key, body(d), etag)
    rec["labels_put"] = [{"if_match": etag, "result": new}]
    if new is not None:
        return new, d
    try:
        cur, cur_etag = store.read(key)
        d2 = json.loads(cur.decode("utf-8")) if cur else {}
    except (Refused, ValueError, UnicodeDecodeError) as e:
        rec["labels_put"].append({"if_match": None, "result": None, "reread_failed": str(e)[:200]})
        return None, None
    if not isinstance(d2, dict):
        rec["labels_put"].append({"if_match": cur_etag, "result": None, "reread_failed": "not a JSON object"})
        return None, None
    d2[prefix] = new_labels
    d2.update(also or {})
    new = store.put_if(key, body(d2), cur_etag) if cur_etag else None
    rec["labels_put"].append({"if_match": cur_etag, "result": new})
    return (new, d2) if new is not None else (None, None)


def _holds(store, key: str, body: bytes) -> bool:
    """True only when a read of `key` returns exactly `body`. A read error is "not proved", never "yes"."""
    try:
        cur, _e = store.read(key)
    except Exception:                                                  # noqa: BLE001 - unproved is not restored
        return False
    return cur == body


def put_labels_entry_back(store, key: str, prefix: str, entry, log: list) -> bool:
    """After a restore (review 3b, C1): make this table's _labels.json entry the backed-up `entry` again (None = the
    backup had no entry) and PROVE it by a read-back. A labels PUT can commit while the client sees an error (a
    timeout after the commit), so "the PUT failed" never means "_labels.json is unchanged". Each attempt reads the
    file, stops if the entry already matches, else merges ONLY this entry onto what it read and PUTs it conditional
    on that read's ETag; at most two PUTs, and the answer always comes from a final read. Every step goes to `log`."""
    for attempt in range(3):
        try:
            cur, cur_etag = store.read(key)
            d = json.loads(cur.decode("utf-8")) if cur else {}
        except Exception as e:                                         # noqa: BLE001 - reported, never hidden
            log.append({"step": "read", "error": f"{type(e).__name__}: {str(e)[:200]}"})
            return False
        if not isinstance(d, dict):
            log.append({"step": "read", "error": "not a JSON object"})
            return False
        if d.get(prefix) == entry and (entry is not None or prefix not in d):
            log.append({"step": "read", "etag": cur_etag, "entry_is_the_backup": True})
            return True
        log.append({"step": "read", "etag": cur_etag, "entry_is_the_backup": False})
        if attempt == 2 or cur_etag is None:
            return False
        if entry is None:
            d.pop(prefix, None)
        else:
            d[prefix] = entry
        try:
            new, err = store.put_if(key, json.dumps(d, sort_keys=True, ensure_ascii=False).encode("utf-8"),
                                    cur_etag), None
        except Exception as e:                                         # noqa: BLE001 - the next read decides
            new, err = None, f"{type(e).__name__}: {str(e)[:200]}"
        log.append({"step": "put", "if_match": cur_etag, "result": new, "error": err})
    return False


def _labels_entry_now(store, key: str, prefix: str, work: dict) -> str:
    """What this table's _labels.json entry holds now, read (for a STOP message that must not guess)."""
    cur, _e = store.read(key)
    d = json.loads(cur.decode("utf-8")) if cur else {}
    if prefix not in d:
        return "absent"
    if d[prefix] == work["new_labels"]:
        return "the release's NEW map"
    if d[prefix] == work["labels_all"].get(prefix):
        return "the measured OLD map"
    return "neither the old nor the new map"


def manual_labels_step(rec: dict, keys: dict, prefix: str) -> str:
    """The by-hand step when the tool cannot prove the labels entry is back (C1). --restore cannot do it once the
    parquet is no longer this run's write, so the text never sends the operator there."""
    return (f"by hand: read the entry {prefix!r} from {rec['backup_labels_key']} (absent there = remove it), put it "
            f"into {keys['labels']} in place of the current entry for {prefix!r}, keep every other table's entry, "
            f"PUT with If-Match on the ETag you read, then read it back. The parquet backup is "
            f"{rec['backup_parquet_key']}. Do NOT run --restore again: it refuses once the parquet is not this run's "
            f"write")


def read_back(store, keys: dict, prefix: str, work: dict, put_etag: str, labels_written: dict) -> list[str]:
    bad = []
    body, etag = store.read(keys["parquet"])
    if body is None or etag != put_etag:
        return [f"parquet read-back: ETag {etag} is not the one the PUT returned ({put_etag})"]
    tbl = read_parquet(body)
    mask = target_mask(tbl, prefix)
    other, target = tbl.filter(pc.invert(mask)), tbl.filter(mask)
    if rows_digest(other) != work["other"]:
        bad.append(f"rows OUTSIDE the table changed: {rows_digest(other)} != {work['other']}")
    if rows_digest(target) != work["new"]:
        bad.append(f"the table's rows are not the release's rows: {rows_digest(target)} != {work['new']}")
    if dup_pairs(tbl):
        bad.append(f"{dup_pairs(tbl)} duplicate (series_key, obs_date) after the write")
    prof = H._scheme_profile(zip(target.column("series_key").to_pylist(), target.column("obs_date").to_pylist()),
                             prefix)
    why = H._second_key_scheme(prof)
    if why:
        bad.append(f"the table holds {why} after the write")
    lab, _le = store.read(keys["labels"])
    got = json.loads(lab.decode("utf-8")) if lab else {}
    if got.get(prefix) != work["new_labels"]:
        bad.append("_labels.json read-back: the table's entry is not the release's labels")
    if any(got.get(p) != e for p, e in work["ended_labels"].items()):
        bad.append("_labels.json read-back: the ended table's entry is not the stored labels")
    if labels_written is not None and {k: v for k, v in got.items() if k != prefix} != \
            {k: v for k, v in labels_written.items() if k != prefix}:
        bad.append("_labels.json read-back: another table's entry differs from what was written")
    return bad


# --------------------------------------------------------------------------------------------------------- #
def _write_json(path: str, obj) -> str:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=1, sort_keys=True, default=str, ensure_ascii=False)
    return path


def _receipt_paths(out_dir: str, stamp: str, leaf: str) -> tuple[str, str]:
    return os.path.join(out_dir, f"{stamp}_{leaf}.json"), os.path.join(out_dir, f"{stamp}_{leaf}.keys.json")


def print_receipt(rec: dict) -> None:
    g = rec["groups"]
    _say(f"{rec['table']}: release {rec['release']['periods']} period(s) x {rec['release']['cells_per_period']:,} "
         f"cells = {rec['release']['cells_whole']:,} (MAX_CELLS {rec['release']['max_cells']:,}) in "
         f"{rec['release']['posts']} POST(s); rows {rec['release_rows']:,}, series {rec['release_series']:,}")
    _say(f"{rec['table']}: stored rows {rec['stored_rows']:,}, series {rec['stored_series']:,}, schemes "
         f"{rec['stored_schemes']}; labels entry {'yes' if rec['stored_labels_entry'] else 'NO'}")
    _say(f"{rec['table']}: IDENTITY {rec['identity']} | matched by label {g['matched_by_label']:,} (re-keyed "
         f"{rec['rekeyed_pairs']:,}), by key with no label {g['matched_by_key_no_label']:,} (+ "
         f"{g.get('matched_by_key_onto_label_target', 0):,} mixed-scheme copies), by value {g.get('matched_by_value', 0):,}, OLD ONLY {g['old_only']:,} "
         f"({rec['old_only_rows']:,} rows), new only {g['new_only']:,}, same key + different label "
         f"{g['same_key_different_label']:,} | values on shared dates {rec['values_on_shared_dates']['compared']:,}, "
         f"differ {rec['values_on_shared_dates']['differ']:,}")
    _say(f"{rec['table']}: history stored from {rec['history']['stored_min']}, release from "
         f"{rec['history']['release_min']}; db file {rec['rows_before']:,} -> {rec['rows_after']:,} rows; "
         f"duplicates after {rec['dup_after']}")
    bv = rec.get("by_values")
    if bv:
        _say(f"{rec['table']}: by value: {bv['found']:,} found, {len(bv['pairs']):,} counted (each pair is in the "
             f"receipt)" + (f"; ALL REFUSED: {bv['refused']}" if bv["refused"] else ""))
    um = rec["matched_unmatched_rows"]
    _say(f"{rec['table']}: matched series' stored rows on dates the release lacks {um['rows']:,} inside/after its span "
         f"(in {um['pairs']:,} series) + {um['before_release_start']:,} before its first date; stored duplicates "
         f"{rec['stored_dup']}; name-scheme mix {rec['name_scheme_mix']}")
    if rec.get("ended"):
        e = rec["ended"]
        _say(f"{rec['table']}: KEPT AS ENDED {e['catalog_id']}: {e['series']:,} series, {e['rows']:,} rows, "
             f"{e['first']}..{e['last']}; labels entry {'yes' if e['labels_entry'] else 'NO'}, series with a code "
             f"it does not name {e['series_with_a_code_the_entry_does_not_name']:,}; second scheme {e['second_scheme']}")
    if rec["lost_kind"]:
        _say(f"{rec['table']}: LOST kind {rec['lost_kind']}: causes {rec['old_only_causes']}, all positional codes "
             f"{rec['old_only_all_positional']}")
    _say(f"{rec['table']}: title (supporting text only) catalogue {rec['title_catalogue']!r} / release "
         f"{rec['title_release']!r}")
    for s in rec["old_only_sample"][:5]:
        _say(f"{rec['table']}: old only {s}")
    _say(f"{rec['table']}: RECEIPT sha256 {rec['receipt_sha256']}")


def run_table(a, table: str, store_read, store_write, sess, stamp: str) -> int:
    db, path = table.split("/", 1)
    prefix = H._table_prefix(db, path)
    leaf = path.rsplit("/", 1)[-1]
    keys = keys_for(db)
    rp, kp = _receipt_paths(a.out_dir, stamp, leaf)
    try:
        got = fetch_release(sess, db, path, prefix, a.rate, H.MAX_CELLS)
    except FetchFailed as e:
        _say(f"FETCH FAILED {table}: {e} - nothing of the table is used")
        return FETCH_FAILED
    except Refused as e:
        _say(f"REFUSED {table}: {e}")
        return REFUSED
    live = store_write is not None and isinstance(store_write, FileStore) and store_write.live
    session = catalog_path.write_session() if live else contextlib.nullcontext()
    with session:
        store = store_write or store_read
        # ETags read BEFORE the measure (F2, K6): each object's own
        pq_body, pq_etag = store.read(keys["parquet"])
        if pq_body is None:
            _say(f"REFUSED {table}: {keys['parquet']} is absent from the store")
            return REFUSED
        lab_body, lab_etag = store.read(keys["labels"])
        cat_body, _ce = store.read(keys["catalog"])
        rec, work = measure(db, path, prefix, got, pq_body, lab_body, cat_body, keep_ended=a.keep_ended == table,
                            by_values=a.by_values == table)
        rec.update(measured_utc=_utc(), store=store.mode, etag_parquet_at_measure=pq_etag,
                   etag_labels_at_measure=lab_etag, ci_writer_gate_at_start=a._gate0, cut_over=cutover.is_cut_over())
        print_receipt(rec)
        why = refusals(rec, table, a)
        rec["apply_refusals"] = why
        _write_json(kp, {"removed_keys": sorted(work["removed_keys"]), "old_only": sorted(work["old_only"]),
                         "release_keys": sorted(work["new_keys"]), "release_labels": work["new_labels"]})
        if not a.apply:
            rec["mode"] = "dry-run"
            blocking = [w for w in why if not w.startswith(EXPECTATIONS)]
            for w in blocking:
                _say(f"{table}: --apply would be REFUSED: {w}")
            _say(f"receipt {_write_json(rp, rec)}")
            if blocking:
                return REFUSED
            _say(f"{table}: apply with: AQUEDUCT_BACKEND=r2 python tools/rekey_hagstofa_tables.py --table {table} "
                 f"--apply --expect-receipt-sha256 {rec['receipt_sha256']} --expect-removed "
                 f"{rec['groups']['old_only']}"
                 + (f" --keep-ended {table}" if rec.get("ended") else
                    (f" --allow-lost {table}" if rec["identity"] == "LOST" else "")
                    + (f" --allow-history-loss {table}" if rec["history"]["lost_history"] else "")))
            return OK
        rec["mode"] = "apply"
        if why:
            for w in why:
                _say(f"REFUSED {table}: {w}")
            rec["result"] = "refused"
            _say(f"receipt {_write_json(rp, rec)} - nothing was written")
            return REFUSED
        if lab_etag is None:
            rec["result"] = "refused: _labels.json is absent, so its entry cannot be written conditionally"
            _say(f"REFUSED {table}: {rec['result']}")
            _write_json(rp, rec)
            return REFUSED
        # 3. archive-first, each copy proved to be the measured version
        rec["backup_parquet_key"] = f"_backup/hagstofa_rekey/{stamp}/{db}.parquet"
        rec["backup_labels_key"] = f"_backup/hagstofa_rekey/{stamp}/{H.LABELS_FILE}"
        try:
            rec["backup_parquet"] = store.backup(keys["parquet"], pq_etag, rec["backup_parquet_key"])
            rec["backup_labels"] = store.backup(keys["labels"], lab_etag, rec["backup_labels_key"])
        except Refused as e:
            rec["result"] = f"refused: {e}"
            _say(f"REFUSED {table}: {e}")
            _write_json(rp, rec)
            return REFUSED
        gate_fn = _gate_entry if a._gate0 is not None else None
        cond = _CondPut(store, pq_etag, gate_fn, rec)
        n_old = rec["rows_before"]
        n_new = rec["rows_after"]
        min_ratio = (n_new - 0.5) / n_old
        # the receipt BEFORE the first PUT: a kill between the two PUTs leaves it, with both backup keys, for --restore
        rec["result"] = ("IN FLIGHT: written before the parquet PUT; if no later result replaced it, the process ended "
                         "between the PUTs - run --restore with this receipt")
        _write_json(rp, rec)
        _AFTER_WRITE.update(path=rp, rec=rec)
        try:
            n, _md = merge.merge_and_write(keys["parquet"], work["final"], mode="overwrite", dedup_keys=H.DEDUP,
                                           min_ratio=min_ratio, blob=cond)
        except Refused as e:
            _AFTER_WRITE.clear()
            rec["result"] = f"refused: {e}"
            _say(f"REFUSED {table}: {e}")
            _write_json(rp, rec)
            return REFUSED
        except DefinitiveError as e:
            _AFTER_WRITE.clear()
            rec["result"] = f"merge refused: {e}"
            _say(f"REFUSED {table}: the never-shrink guard refused ({str(e)[:200]}); nothing was written")
            _write_json(rp, rec)
            return REFUSED
        rec["etag_parquet_after_put"] = cond.new_etag
        # 6. the sidecar, then recovery if it cannot land
        # ANY failure in this step - two refused conditional PUTs, a 500, a network drop, an unreadable re-GET - is
        # "the sidecar could not land" (review 3, finding 2): the same restore runs.
        try:
            new_lab_etag, labels_written = write_labels(store, keys["labels"], lab_etag, work["labels_all"], prefix,
                                                        work["new_labels"], rec, work["ended_labels"])
            lab_error = None
        except Exception as e:                                         # noqa: BLE001 - every error restores
            new_lab_etag, labels_written = None, None
            lab_error = f"{type(e).__name__}: {str(e)[:200]}"
            rec["labels_error"] = lab_error
        if new_lab_etag is None:
            try:
                restored = store.put_if(keys["parquet"], pq_body, cond.new_etag)
                restore_error = None
            except Exception as e:                                     # noqa: BLE001 - reported, never hidden
                restored, restore_error = None, f"{type(e).__name__}: {str(e)[:200]}"
            # C1: "as before" only from a read-back of BOTH objects. The labels PUT may have committed although the
            # client saw an error, so the backed-up entry is put back (conditionally) when the file differs from it.
            pq_back = _holds(store, keys["parquet"], pq_body)
            lab_log: list = []
            lab_back = (all([put_labels_entry_back(store, keys["labels"], p, work["labels_all"].get(p), lab_log)
                             for p in (prefix, *work["ended_labels"])])
                        if pq_back else None)          # parquet still re-keyed: leave the labels as they are
            rec["recovery"] = {"parquet_restored_etag": restored, "error": restore_error, "at": _utc(),
                               "parquet_read_back_is_the_measured_bytes": pq_back,
                               "labels_entry_read_back_is_the_backup": lab_back, "labels_steps": lab_log}
            cause = lab_error or "two conditional PUTs refused"
            if not pq_back:
                try:
                    lab_now = _labels_entry_now(store, keys["labels"], prefix, work)
                except Exception as e:                                 # noqa: BLE001 - reported, never hidden
                    lab_now = f"unreadable ({type(e).__name__})"
                rec["result"] = (f"STOP: _labels.json could not be written ({cause}) and the parquet could NOT be "
                                 f"restored ({restore_error or 'another writer'}). The parquet is not the measured "
                                 f"bytes; this table's _labels.json entry is {lab_now}. Restore by hand from "
                                 f"{rec['backup_parquet_key']} and {rec['backup_labels_key']} (--restore {rp})")
            elif lab_back:
                rec["result"] = (f"STOP: _labels.json could not be written ({cause}); the parquet was restored from "
                                 f"the measured bytes and this table's _labels.json entry is the backed-up one (both "
                                 f"read back) - the store is as before")
            else:
                rec["result"] = (f"STOP: _labels.json could not be written ({cause}); the parquet was restored (read "
                                 f"back) but this table's _labels.json entry could NOT be proved to be the backed-up "
                                 f"one. " + manual_labels_step(rec, keys, prefix))
            _say(f"{table}: {rec['result']}")
            _write_json(rp, rec)
            _AFTER_WRITE.clear()
            return DEFECT
        rec["etag_labels_after_put"] = new_lab_etag
        problems = read_back(store, keys, prefix, work, cond.new_etag, labels_written)
        rec["read_back_problems"] = problems
        if problems:
            for p in problems:
                _say(f"READ-BACK FAILED {table}: {p}")
            rec["result"] = "read-back failed"
            _write_json(rp, rec)
            _AFTER_WRITE.clear()
            return DEFECT
        if isinstance(store, R2Store):
            # the local mirror holds the bytes R2 holds (as blob.write_table_atomic does)
            body, _e = store.read(keys["parquet"])
            lab, _l = store.read(keys["labels"])
            blob.LocalBlob().put_atomic(os.path.join(config.DATA_ROOT, SOURCE, f"{db}.parquet"), body)
            blob.LocalBlob().put_atomic(os.path.join(config.DATA_ROOT, SOURCE, H.LABELS_FILE), lab)
            rec["local_mirror"] = os.path.join(config.DATA_ROOT, SOURCE)
        rec["result"] = "re-keyed and read back"
        rec["rows_written"] = n
        _say(f"{table}: RE-KEYED; db file {n_old:,} -> {n:,} rows; rows outside the table unchanged "
             f"({work['other'][0]:,}); 0 duplicates; labels entry written. receipt {_write_json(rp, rec)}")
        _AFTER_WRITE.clear()
        _say(f"NEXT 1 (not done here): derive the served CSV with the R383 gate: python -m core.derive_csv --source "
             f"{SOURCE} --only <ids file holding {rec['catalog_id']}>; byte-compare the served object")
        if rec.get("ended"):
            _say(f"NEXT 1b (not done here): give {rec['ended']['catalog_id']} a catalogue row (title: the old title + "
                 f"' (ended series)', {rec['ended']['first']}..{rec['ended']['last']}), then derive its CSV too")
        _say(f"NEXT 2: after the next updater pass, the revert check: python tools/rekey_hagstofa_tables.py "
             f"--verify {rp}")
    return OK


def restore(a, store) -> int:
    """--restore RECEIPT: undo a run that ended between its two PUTs (see the header). Refuses unless the parquet is
    EXACTLY that run's write; then puts the backed-up parquet back and this table's backed-up _labels.json entry,
    each conditionally."""
    with open(a.restore, encoding="utf-8") as fh:
        rec = json.load(fh)
    db, prefix = rec["table"].split("/", 1)[0], rec["prefix"]
    keys = keys_for(db)
    live = isinstance(store, FileStore) and store.live
    with (catalog_path.write_session() if live else contextlib.nullcontext()):
        if isinstance(store, R2Store):
            g = _gate_entry()
            _say(f"CI writer gate: exit {g['exit']}: {g['answer']}")
            if g["exit"] != 0:
                _say("REFUSED: the CI writer gate is not CLEAR. Nothing was written.")
                return REFUSED
        body, etag = store.read(keys["parquet"])
        if body is None:
            _say(f"REFUSED: {keys['parquet']} is absent")
            return REFUSED
        tbl = read_parquet(body)
        mask = target_mask(tbl, prefix)
        mine = rows_digest(tbl.filter(mask)) == (rec["release_rows"], rec["release_rows_sha256"])
        rest = rows_digest(tbl.filter(pc.invert(mask))) == (
            rec.get("other_rows_after", rec["other_rows"]), rec.get("other_rows_after_sha256", rec["other_rows_sha256"]))
        if not (mine and rest):
            _say(f"REFUSED: the parquet is not exactly this run's write (table rows {'match' if mine else 'DIFFER'}, "
                 f"other rows {'match' if rest else 'DIFFER'}): another writer wrote since, or the PUT never "
                 f"landed. Nothing was written - run a dry run and read it")
            return REFUSED
        old, old_etag = store.read(rec["backup_parquet_key"])
        if old is None or old_etag != rec["etag_parquet_at_measure"]:
            _say(f"REFUSED: backup {rec['backup_parquet_key']} is absent or not the measured version")
            return REFUSED
        blab, _be = store.read(rec["backup_labels_key"])
        if blab is None:
            _say(f"REFUSED: backup {rec['backup_labels_key']} is absent")
            return REFUSED
        try:
            put, put_err = store.put_if(keys["parquet"], old, etag), None
        except Exception as e:                                         # noqa: BLE001 - the read-back decides
            put, put_err = None, f"{type(e).__name__}: {str(e)[:200]}"
        if not _holds(store, keys["parquet"], old):
            if put is None and put_err is None:
                _say("REFUSED: the parquet changed during the restore; nothing was written")
                return REFUSED
            _say(f"DEFECT: the parquet PUT answered {put_err or put} but a read-back does not show the backed-up "
                 f"bytes. _labels.json was not touched. Backups: {rec['backup_parquet_key']} and "
                 f"{rec['backup_labels_key']}. Run a dry run and read the store before anything else")
            return DEFECT
        _say(f"RESTORED {keys['parquet']} from {rec['backup_parquet_key']} (read back)")
        # C1: the entry is proved by a read-back, whatever the PUT answered
        entry = json.loads(blab.decode("utf-8")).get(prefix)
        steps: list = []
        blabels = json.loads(blab.decode("utf-8"))
        back = [put_labels_entry_back(store, keys["labels"], p, blabels.get(p), steps)
                for p in (prefix, *([rec["ended"]["prefix"]] if rec.get("ended") else []))]
        if not all(back):
            _say(f"DEFECT: the parquet is restored (read back) but this table's _labels.json entry could NOT be proved "
                 f"to be the backed-up one (steps: {steps}). " + manual_labels_step(rec, keys, prefix))
            return DEFECT
        _say("this table's _labels.json entry is the backed-up one (read back; other entries kept) - the store is "
             "as before")
    return OK


def verify(a, store) -> int:
    """The revert check after the next updater pass (read-only)."""
    with open(a.verify, encoding="utf-8") as fh:
        rec = json.load(fh)
    kp = a.verify[:-len(".json")] + ".keys.json"
    with open(kp, encoding="utf-8") as fh:
        ks = json.load(fh)
    db = rec["table"].split("/", 1)[0]
    prefix = rec["prefix"]
    keys = keys_for(db)
    body, etag = store.read(keys["parquet"])
    if body is None:
        _say(f"VERIFY FAILED: {keys['parquet']} absent")
        return DEFECT
    tbl = read_parquet(body)
    target = tbl.filter(target_mask(tbl, prefix))
    have = set(target.column("series_key").to_pylist())
    back = sorted(have & set(ks["removed_keys"]))
    prof = H._scheme_profile(zip(target.column("series_key").to_pylist(), target.column("obs_date").to_pylist()),
                             prefix)
    two = H._second_key_scheme(prof)
    lab, _le = store.read(keys["labels"])
    entry = (json.loads(lab.decode("utf-8")) if lab else {}).get(prefix)
    bad = []
    if back:
        bad.append(f"{len(back)} removed key(s) are back (e.g. {back[0]}) - the updater reverted the re-key")
    if two:
        bad.append(f"the table holds {two}")
    if rec.get("ended"):
        e = rec["ended"]
        if rows_digest(tbl.filter(target_mask(tbl, e["prefix"]))) != (e["rows"], e["rows_sha256"]):
            bad.append(f"the ended series {e['prefix']} are not the rows the re-key kept")
    if not entry:
        bad.append("the table's _labels.json entry is gone")
    elif entry != ks["release_labels"]:
        bad.append("the table's _labels.json entry differs from the one the re-key wrote (a later release may have "
                   "re-seeded it - read it)")
    _say(f"VERIFY {rec['table']} (parquet ETag {etag}): {len(have):,} series, removed keys back {len(back)}, "
         f"schemes {'two: ' + two if two else 'one'}, labels entry {'present' if entry else 'ABSENT'}")
    for b in bad:
        _say(f"VERIFY FAILED {rec['table']}: {b}")
    return DEFECT if bad else OK


# --------------------------------------------------------------------------------------------------------- #
def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0], allow_abbrev=False)
    ap.add_argument("--table", nargs="+", metavar="DB/PATH.px", help="e.g. Samfelag/launogtekjur/.../LIF01110.px")
    ap.add_argument("--apply", action="store_true", help="re-key ONE table (default: a dry run)")
    ap.add_argument("--expect-receipt-sha256", default=None, help="--apply: the dry run's receipt sha256")
    ap.add_argument("--expect-removed", type=int, default=None, help="--apply: the dry run's old-only series")
    ap.add_argument("--allow-lost", default=None, metavar="DB/PATH.px",
                    help="--apply: the owner's yes to a LOST identity, naming THIS table")
    ap.add_argument("--allow-history-loss", default=None, metavar="DB/PATH.px",
                    help="--apply: the owner's yes to a release that starts later than the store, naming THIS table")
    ap.add_argument("--allow-row-loss", default=None, metavar="DB/PATH.px",
                    help="--apply: the owner's yes to stored rows of matched series on dates inside/after the "
                         "release's span that it lacks (or matched series with nothing compared), naming THIS table")
    ap.add_argument("--allow-value-change", default=None, metavar="DB/PATH.px",
                    help="--apply: the owner's yes to matched series whose values differ, naming THIS table")
    ap.add_argument("--by-values", default=None, metavar="DB/PATH.px",
                    help="dry run and --apply: also match a stored series that labels cannot match, when all its rows "
                         f"(at least {MIN_DATES} dates and {MIN_DISTINCT_VALUES} different values) are in exactly "
                         "one free release series and one code mapping explains all matches, naming THIS table")
    ap.add_argument("--keep-ended", default=None, metavar="DB/PATH.px",
                    help="dry run and --apply: keep the stored series the release does not carry in full, unchanged, "
                         "under the id '<leaf>-ended.px', naming THIS table")
    ap.add_argument("--verify", default=None, metavar="RECEIPT.json", help="the revert check after the next pass")
    ap.add_argument("--restore", default=None, metavar="RECEIPT.json",
                    help="undo a run killed between its two PUTs (the IN FLIGHT receipt; see the header)")
    ap.add_argument("--store-root", default=None, help="a clean_full-shaped local copy (AQUEDUCT_BACKEND=local only)")
    ap.add_argument("--out-dir", default=DEFAULT_OUT)
    ap.add_argument("--rate", type=float, default=1.0, help=f"seconds between requests (>= {MIN_RATE})")
    return ap


def _under(path: str, root: str) -> bool:
    """True when `path` is `root` or lies under it (real paths, case-folded on Windows)."""
    p = os.path.normcase(os.path.realpath(path))
    r = os.path.normcase(os.path.realpath(root))
    try:
        return os.path.commonpath([p, r]) == r
    except ValueError:                                                 # another drive
        return False


def _stores(a, backend: str):
    """(read store, write store or None), or raise Refused. ONLY --apply / --restore build a write-capable store
    (K3)."""
    writing = bool(a.apply or a.restore)
    if a.store_root:
        # a COPY, never the store: not config.DATA_ROOT, nothing under the live checkout (review 3, finding 3) - a
        # FileStore(live=False) takes no lock and no T0 guard
        if (_under(a.store_root, config.DATA_ROOT) or _under(config.DATA_ROOT, a.store_root)
                or _under(a.store_root, catalog_path.LIVE_STORE_ROOT)):
            raise Refused(f"--store-root {a.store_root} is config.DATA_ROOT or lies under the live checkout "
                          f"{catalog_path.LIVE_STORE_ROOT}: --store-root is for a COPY (a pin); the store itself is "
                          f"written only through R2 (before T0) or the write session (after T0)")
        fs = FileStore(os.path.abspath(a.store_root), live=False)
        return fs, (fs if writing else None)
    if cutover.is_cut_over():
        if backend == "r2":
            raise Refused("after T0 the R2 copy is frozen; the store is the local live checkout "
                          "(AQUEDUCT_BACKEND=selfhost)")
        fs = FileStore(config.DATA_ROOT, live=True)
        if writing:
            try:
                blob.refuse_unless_live_checkout(WHAT)
            except cutover.CutoverRefused as e:
                raise Refused(str(e)) from None
        return fs, (fs if writing else None)
    if backend != "r2":
        raise Refused(f"before T0 the store of record is R2: AQUEDUCT_BACKEND=r2 is needed (it is {backend!r}), or "
                      f"--store-root for a local copy")
    if writing:
        if _under(config.DATA_ROOT, catalog_path.LIVE_STORE_ROOT):
            # the pre-T0 local mirror would be written into the future live store, uncoordinated (review 3, 4)
            raise Refused(f"config.DATA_ROOT {config.DATA_ROOT} lies under the live checkout "
                          f"{catalog_path.LIVE_STORE_ROOT}: run --apply only from an F: clone, with its own DATA_ROOT")
        return None, R2Store(write=True)
    return R2Store(write=False), None


def main(argv=None, session=None) -> int:
    try:
        sys.stdout.reconfigure(errors="backslashreplace")
    except Exception:                                                  # noqa: BLE001
        pass
    a = _parser().parse_args(argv)
    a.rate = max(a.rate, MIN_RATE)
    a._gate0 = None
    backend = os.environ.get("AQUEDUCT_BACKEND", "local").strip().lower()
    if a.store_root and backend != "local":
        _say(f"REFUSED: --store-root needs AQUEDUCT_BACKEND=local (it is {backend!r}). Nothing was written.")
        return REFUSED
    if a.restore:
        if a.apply or a.table or a.verify:
            _say("REFUSED: --restore takes no --table, --apply or --verify")
            return REFUSED
        try:
            store_read, store = _stores(a, backend)
        except Exception as e:                                         # noqa: BLE001 - names only, never a value
            _say(f"REFUSED: {type(e).__name__}: {e}. Nothing was written.")
            return REFUSED
        return restore(a, store)
    if a.verify:
        if a.apply or a.table:
            _say("REFUSED: --verify takes no --table and no --apply")
            return REFUSED
        try:
            store, _w = _stores(a, backend)
        except Exception as e:                                         # noqa: BLE001 - names only, never a value
            _say(f"REFUSED: {type(e).__name__}: {e}")
            return REFUSED
        return verify(a, store)
    if not a.table:
        _say("REFUSED: give --table DB/PATH.px (or --verify RECEIPT)")
        return REFUSED
    bad = [t for t in a.table if t.count("/") < 1 or not t.endswith(".px") or t.split("/", 1)[0] not in
           ("Atvinnuvegir", "Efnahagur", "Ibuar", "Samfelag", "Umhverfi")]
    if bad:
        _say(f"REFUSED: not a hagstofa '<db>/<path>.px' table: {bad}")
        return REFUSED
    if a.apply and len(a.table) != 1:
        _say(f"REFUSED: --apply takes ONE table per invocation ({len(a.table)} given). Nothing was written.")
        return REFUSED
    if a.apply and (a.expect_receipt_sha256 is None or a.expect_removed is None):
        _say("REFUSED: --apply needs --expect-receipt-sha256 and --expect-removed from the dry run the owner read. "
             "Nothing was written.")
        return REFUSED
    for flag, val in (("--allow-lost", a.allow_lost), ("--allow-history-loss", a.allow_history_loss),
                      ("--allow-row-loss", a.allow_row_loss), ("--allow-value-change", a.allow_value_change),
                      ("--by-values", a.by_values), ("--keep-ended", a.keep_ended)):
        if val is not None and val not in a.table:
            _say(f"REFUSED: {flag} names {val!r}, which is not the table of this run")
            return REFUSED
    try:
        store_read, store_write = _stores(a, backend)
    except Exception as e:                                             # noqa: BLE001 - ReadKeyMissing names only
        _say(f"REFUSED: {type(e).__name__}: {e}. Nothing was written.")
        return REFUSED
    _say(f"{'APPLY' if a.apply else 'DRY RUN (nothing is written to the store)'} at {_utc()}; store "
         f"{(store_write or store_read).mode}; cut over (T0) {cutover.is_cut_over()}; MAX_CELLS {H.MAX_CELLS:,}")
    if a.apply and isinstance(store_write, R2Store):
        a._gate0 = _gate_entry()
        _say(f"CI writer gate (tools/ci_writer_gate.py): exit {a._gate0['exit']}: {a._gate0['answer']}")
        if a._gate0["exit"] != 0:
            _say("REFUSED: the CI writer gate is not CLEAR (exit 0). Nothing was written; run again when it is CLEAR.")
            return REFUSED
    if session is None:
        session = H._session()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    worst = OK
    try:
        for t in a.table:
            worst = max(worst, run_table(a, t, store_read, store_write, session, stamp))
    except BaseException as e:
        pending = dict(_AFTER_WRITE)
        _AFTER_WRITE.clear()
        if pending:
            pending["rec"]["result"] = f"crashed during or after the write: {type(e).__name__}: {str(e)[:300]}"
            _write_json(pending["path"], pending["rec"])
            _say(f"CRASHED during or after the write - THE STORE MAY HAVE CHANGED. Receipt {pending['path']}. "
                 f"Measure the table again (a dry run) before anything else.")
            raise
        if isinstance(e, Refused):
            _say(f"REFUSED: {e}")
            return REFUSED
        raise
    return worst


if __name__ == "__main__":
    sys.exit(main())
