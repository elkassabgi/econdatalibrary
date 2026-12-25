"""The daily VALUE CHECK: are the store files that changed since the last check filled with real values?

WHY (2026-12-23). In July 2026 the cbs_nl crawler read 144 million rows in 60 hours and wrote none, and every
report looked healthy. tools/audit_crawl_emptiness.py was written after it, but it watches three crawlers and sees
only files with ZERO ROWS. Nothing in the update path looks at a VALUE: merge.merge_and_write refuses fewer ROWS,
so a publisher answer whose rows carry no value replaces good values and is booked `ok`.

WHAT IT DOES. It lists the parquet store once, reads only the files whose ETag moved, and compares each with the
last state that was JUDGED GOOD: rows, empty cells, NaN / infinite, zeros, number of series, the newest date that
has a real value (today or earlier: a listed future slot does not count), the newest slot, the sum of the values.

THE GOOD STATE MOVES ONLY WHEN THE FILE IS GOOD. A red file keeps its old good state, so the fault is red again
tomorrow, also when the file does not change any more. It ends when a later version of the file is good, or when an
entry in value_check_acks.json accepts it. An accepted fault comes back when its entry ends: the good state stays
where it was, and the accepted state is only used while the entry holds.

THE RECORD (the good states) IS NEEDED. If it is lost, no loss can be seen: the check is RED and writes no new record
until a person starts one with --new-record. A copy of the last record is kept beside it (baseline.prev.json.gz).

COST. One listing of the store; one ranged GET of the footer for each changed file; the value, date and key columns
only for files up to DECODE_FILE_BYTES and up to DECODE_RUN_BYTES in one run. A larger file gets the FOOTER level
(rows, empty cells, all-zero and all-NaN row groups). What was not measured is counted and said, never called good,
and a changed file that stays unread for UNREAD_RED_DAYS turns its source red.

WHAT IT CANNOT SEE. (1) Within one file, values that became empty while at least as many new filled rows arrived:
the counts cover each other. (2) A wrong number, when not all values of the file are that number. The last number
repeated for each new period is LISTED, never red (Repeats), and only in a file that is read in full and sorted, with
three or more long series that normally move. (3) A NaN among real values in a file read at the footer level. (4) Rows that a fetcher throws away before the merge: these show only as "nothing new for longer
than the limit of the source" (health.data_clock_days: 1,095 days or more for many sources) and, long before that, in
the list of the sources without a new value for QUIET_DAYS. (5) For a file read at the footer level the newest VALUE: only the newest slot is known.

It never changes a store file. `python -m updater.value_check` writes its two JSON files (baseline, latest) under
_aqueduct/value_check/ only with --save. Exit code: 0 no fault, 1 a fault, 2 the check could not do its work.
"""
from __future__ import annotations

import argparse
import gzip
import io
import json
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PREFIX = "clean_full/"
BASELINE_KEY = "_aqueduct/value_check/baseline.json.gz"
LATEST_KEY = "_aqueduct/value_check/latest.json"
LOCAL_NAME = "value_check.json"     # the copy beside state.db, for the health gate and the mail of the same job
ACKS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "value_check_acks.json")
PREV_KEY = "_aqueduct/value_check/baseline.prev.json.gz"
VERSION = 2

DECODE_FILE_BYTES = 48 << 20        # compressed bytes of the columns read from ONE file
DECODE_RUN_BYTES = 3 << 30          # and from all files of one run
FIRST_FILE_BYTES = 128 << 10        # the same limit for a file seen for the first time: about 40,000 files are new
                                    # to the first run, and there is no earlier state to compare them with
UNREAD_RED_DAYS = 3.0               # a file nobody could measure for this long is a fault
LATEST_MAX_AGE_H = 12.0             # an older result is never shown as today's

# Limits of the rules. A small loss is a publisher's revision or suppression and is a NOTE, not a fault.
EMPTIED_MIN, EMPTIED_SHARE = 10, 0.001     # stored values that became empty: both must be passed for RED
NEW_EMPTY_SHARE = 0.90                     # of the rows that arrived
ROWS_LOST_SHARE = 0.03                     # merge's own never-shrink floor: more than this went around merge
SERIES_LOST_SHARE = 0.03
ZEROED_MIN, ZEROED_SHARE = 20, 0.05        # stored values that became zero
ZERO_JUMP = 0.25                           # rise of the share of zeros in the whole file
SLOW_LOSS_SHARE = 0.01                     # small losses added up since the last accepted state
SAME_MIN = 20                              # one number in all values: this many values or more
QUIET_DAYS = 90                            # a source without a new value for so many days is listed with its limit, not red
STOPPED_PERIODS = 3                        # a file without a new value for so many periods is named
ACK_MAX_DAYS = 90
# A series MOVES when its value changed in MOVES_SHARE of the MOVES_STEPS steps before its newest numbers. It is STUCK
# when its newest numbers are one number other than 0: 3 of them, or 7 when a step is 4 days or less (weekends, holidays).
MOVES_STEPS, MOVES_SHARE, STUCK_SERIES = 24, 0.8, 3

KEY_COLUMNS = ("series_key", "series_id")
RED, NOTE = "RED", "NOTE"


# ---------------------------------------------------------------------------------------------- measure one file
def _numeric(t) -> bool:
    return pa.types.is_floating(t) or pa.types.is_integer(t) or pa.types.is_decimal(t)


def _iso(v):
    if v is None:
        return None
    if isinstance(v, (date, datetime)):
        return v.isoformat()[:10]
    s = str(v)[:10]
    return s if len(s) == 10 and s[4] == "-" and s[7] == "-" else None


def _max_date(arr, upto=None):
    best = None
    for v in pc.unique(arr).to_pylist():
        s = _iso(v)
        if s and (upto is None or s <= upto) and (best is None or s > best):
            best = s
    return best


def _leaf(md, name):
    for i in range(md.num_columns):
        if md.schema.column(i).path == name:
            return i
    return None


def _col_bytes(md, idxs) -> int:
    return sum(md.row_group(g).column(i).total_compressed_size for g in range(md.num_row_groups) for i in idxs)


def footer_profile(pf) -> dict:
    """What the footer alone proves. None = the footer does not say."""
    md, schema = pf.metadata, pf.schema_arrow
    p = {"level": "footer", "rows": md.num_rows, "empty": None, "nan": None, "zero": None, "series": None,
         "newest": None, "slot": None, "sum": None, "type": None, "same": None}
    if "value" not in schema.names:
        p["level"] = "novalue"
        return p
    t = schema.field("value").type
    p["type"] = str(t)
    vi = _leaf(md, "value")
    if vi is None or not _numeric(t):
        p["level"] = "text" if vi is not None else "novalue"
    if vi is None:
        return p
    empty, zero, blind, ends = 0, 0, 0, set()
    for g in range(md.num_row_groups):
        c = md.row_group(g).column(vi)
        st = c.statistics
        if st is None or not st.has_null_count:
            empty = zero = None
            break
        empty += st.null_count
        filled = md.row_group(g).num_rows - st.null_count
        if not filled:
            continue
        if not st.has_min_max:
            blind += filled                      # parquet leaves NaN out of min/max: filled and no min = only NaN
            continue
        ends |= {st.min, st.max}
        if zero is not None and p["level"] == "footer":
            zero = zero + filled if st.min == 0 and st.max == 0 else (zero if st.min > 0 or st.max < 0 else None)
    p["empty"], p["zero"] = empty, zero if _numeric(t) else None
    if pa.types.is_floating(t) and blind:
        p["nan"] = blind
    if empty is not None and _numeric(t) and len(ends) == 1:
        p["same"] = float(ends.pop())
    di = _leaf(md, "obs_date")
    if di is not None:
        mx = [md.row_group(g).column(di).statistics for g in range(md.num_row_groups)]
        ds = [_iso(s.max) for s in mx if s is not None and s.has_min_max]
        p["slot"] = max([d for d in ds if d], default=None)
    return p


class Repeats:
    """Is the last number repeated for each new period? Fed with the batches of a file sorted by (key, date); it keeps
    the last rows of one series between two batches. Not sorted = no answer (None).

    WHY ZERO IS LEFT OUT. A dissolved county or a closed instrument has true zeros for ever. In the back-test of
    2026-12-24 nearly all false listings were such zeros. So series that became 0 are a list of their own (`zeros`, set by text())."""
    KEEP = MOVES_STEPS + 10

    def __init__(self, today: str):
        self.today = (date.fromisoformat(today) - date(1970, 1, 1)).days
        self.rest, self.by_date, self.sorted = None, {}, True             # {newest date: [moving, stuck, step, zeros]}
        self.zeros = None

    def feed(self, keys, days, vals) -> None:
        """keys: an arrow string array. days: day numbers. vals: finite numbers. Rows without a number are left out."""
        if not self.sorted or not len(vals):
            return
        fine = days <= self.today
        code = pc.dictionary_encode(keys)
        names = code.dictionary
        k, d, v = code.indices.to_numpy(zero_copy_only=False).astype(np.int64)[fine], days[fine], vals[fine]
        if not len(v):
            return
        if self.rest:
            name, rd, rv = self.rest
            same = names[int(k[0])].as_py() == name
            k = np.concatenate([np.full(len(rd), k[0] if same else -1), k])
            d, v = np.concatenate([rd, d]), np.concatenate([rv, v])
        new = np.r_[True, k[1:] != k[:-1]]
        if ((d[1:] <= d[:-1]) & ~new[1:]).any():
            self.sorted = False
            return
        last = int(np.flatnonzero(new)[-1])
        self._judge(new[:last], d[:last], v[:last])
        a = max(last, len(v) - self.KEEP)
        self.rest = (names[int(k[-1])].as_py(), d[a:], v[a:])

    def _judge(self, new, d, v) -> None:
        n = len(v)
        if n <= MOVES_STEPS:
            return
        i = np.arange(n)
        start = np.maximum.accumulate(np.where(new, i, 0))
        chg = np.r_[False, v[1:] != v[:-1]] & ~new
        cum, run = np.cumsum(chg), np.maximum.accumulate(np.where(chg | new, i, 0))
        at = np.flatnonzero(np.r_[new[1:], True])
        at = at[at - start[at] >= MOVES_STEPS + 2]
        step = np.maximum(1, np.round((d[at] - d[at - MOVES_STEPS]) / MOVES_STEPS))
        need = np.where(step <= 4, 7, 3)
        fine = at - need + 1 - start[at] >= MOVES_STEPS
        at, step, need = at[fine], step[fine], need[fine]
        old = at - need + 1
        move = cum[old] - cum[old - MOVES_STEPS] >= MOVES_SHARE * MOVES_STEPS
        for a, s, m in zip(at[move], step[move], need[move]):
            row = self.by_date.setdefault(int(d[a]), [0, 0, 0, 0])
            row[0] += 1
            if a - run[a] + 1 >= m:
                row[1 if v[a] != 0 else 3] += 1
            row[2] = max(row[2], int(s))

    def text(self) -> "str | None":
        if self.rest and self.sorted:
            _n, d, v = self.rest
            self._judge(np.r_[True, np.zeros(len(v) - 1, bool)], d, v)
        self.rest = None
        if not self.sorted or not self.by_date:
            return None
        top = max(self.by_date)
        moving, stuck, step, zeros = self.by_date[top]
        if moving < STUCK_SERIES or self.today - top > 370 + 2 * step:
            return None
        out = [None if count * 2 < moving else
               f"{count:,} of {moving:,} series that normally move show {what} for their last {7 if step <= 4 else 3} "
               f"or more periods, to {date.fromordinal(date(1970, 1, 1).toordinal() + top)}"
               for count, what in ((stuck, "the same number"), (zeros, "0"))]
        self.zeros = out[1]
        return out[0]


def full_profile(pf, today: str, with_key: bool) -> dict:
    """Read the value, date and key columns and count. Memory is one batch, never the file."""
    md, names = pf.metadata, pf.schema_arrow.names
    key = next((k for k in KEY_COLUMNS if k in names), None) if with_key else None
    has_date = "obs_date" in names
    cols = ["value"] + (["obs_date"] if has_date else []) + ([key] if key else [])
    empty = nan = zero = 0
    total, newest, slot, lo, hi = 0.0, None, None, math.inf, -math.inf
    runs, prev, in_order, seen = 0, None, True, None
    rep = Repeats(today) if key and has_date and pa.types.is_temporal(pf.schema_arrow.field("obs_date").type) else None
    for b in pf.iter_batches(batch_size=1 << 19, columns=cols):
        v = b.column("value")
        empty += v.null_count
        f = pc.cast(v, pa.float64(), safe=False)
        ok = pc.fill_null(pc.is_finite(f), False)
        good = pc.filter(f, ok)
        nan += len(v) - v.null_count - len(good)
        zero += pc.sum(pc.equal(good, 0.0)).as_py() or 0
        total += pc.sum(good).as_py() or 0.0
        if len(good):
            mm = pc.min_max(good).as_py()
            lo, hi = min(lo, mm["min"]), max(hi, mm["max"])
        if has_date:
            d = b.column("obs_date")
            newest = max(filter(None, (newest, _max_date(pc.filter(d, ok), today))), default=None)
            slot = max(filter(None, (slot, _max_date(d))), default=None)
        if rep and rep.sorted:
            use = pc.and_(ok, pc.is_valid(d))
            rep.feed(pc.filter(b.column(key), use), pc.cast(pc.cast(pc.filter(d, use), pa.date32(), safe=False), pa.int32())
                     .to_numpy(zero_copy_only=False).astype(np.int64), pc.filter(f, use).to_numpy(zero_copy_only=False))
        if key and len(b):
            u = pc.unique(b.column(key)).to_pylist()
            if in_order:
                # merge writes sorted by key, so the distinct count is the number of runs; checked, not assumed
                srt = all(x is not None and y is not None and x < y for x, y in zip(u, u[1:]))
                if srt and None not in u and (prev is None or u[0] >= prev):
                    runs += len(u) - (1 if u[0] == prev else 0)
                    prev = u[-1]
                    continue
                in_order = False
                if runs:                          # the file is not sorted: count again with a set, from the start
                    seen = set()
                    for c in pf.iter_batches(batch_size=1 << 19, columns=[key]):
                        seen.update(pc.unique(c.column(key)).to_pylist())
                    runs = len(seen)
                    key = None
                    continue
                seen = set()
            seen.update(u)
            runs = len(seen)
    return {"level": "full", "rows": md.num_rows, "empty": empty, "nan": nan, "zero": zero,
            "series": runs if (with_key and any(k in names for k in KEY_COLUMNS)) else None,
            "newest": newest, "slot": slot, "sum": float(f"{total:.10g}") if math.isfinite(total) else None,
            "type": str(pf.schema_arrow.field("value").type), "same": lo if lo == hi else None,
            "repeated": rep.text() if rep and in_order else None,           # text() also sets rep.zeros
            "turned_zero": rep.zeros if rep and in_order else None}


def profile(pf, today: str, allowance: int, file_cap: int = DECODE_FILE_BYTES) -> tuple:
    """(profile, bytes of columns read). The footer first; the columns only when they fit."""
    p = footer_profile(pf)
    if p["level"] != "footer" or not p["rows"]:
        return p, 0
    md = pf.metadata
    vd = [i for i in (_leaf(md, "value"), _leaf(md, "obs_date")) if i is not None]
    k = next((i for i in (_leaf(md, c) for c in KEY_COLUMNS) if i is not None), None)
    for idxs, with_key in ((vd + ([k] if k is not None else []), True), (vd, False)):
        n = _col_bytes(md, idxs)
        if n <= min(file_cap, allowance):
            return full_profile(pf, today, with_key), n
    return p, 0


def real(p) -> "int | None":
    """Rows with a real value; None when the empty cells are not known."""
    return None if p.get("empty") is None else p["rows"] - p["empty"] - (p.get("nan") or 0)


# ------------------------------------------------------------------------------------------------ compare two states
def compare(good: "dict | None", cur: dict, at_start: bool = False) -> list:
    """[(severity, rule, text, number of values)] for one file: `cur` against the last good state (None = first time
    seen). at_start: the file was there when the record began; then an old state is listed by name, not red."""
    out = []
    rows, rc = cur["rows"], real(cur)

    def add(sev, rule, text, n=0):
        out.append((sev, rule, text, n))

    if cur["level"] == "text":
        was = (good or {}).get("type")
        if good and good.get("level") not in ("text", "novalue"):
            add(RED, "VALUES_ARE_TEXT", f"the value column was {was} and is now {cur['type']}")
        else:
            add(NOTE, "VALUES_ARE_TEXT", f"the value column is {cur['type']}: the values are not measured")
        return out
    if cur["level"] == "novalue":
        if good and good.get("level") != "novalue":
            add(RED, "NO_VALUE_COLUMN", "the file had a value column and has none now")
        elif good and rows < good["rows"] * (1 - ROWS_LOST_SHARE):
            add(RED, "ROWS_LOST", f"{good['rows']:,} rows before, {rows:,} now")
        return out
    if rows == 0:
        if good and good["rows"]:
            add(RED, "ROWS_LOST", f"{good['rows']:,} rows before, 0 now", real(good) or good["rows"])
        else:
            add(RED, "NO_ROWS", "the file has no rows")
        return out
    if rc is None:
        add(NOTE, "NOT_MEASURED", "the footer has no count of empty cells and the file is too large to read")
    elif rc == 0:
        add(RED, "NO_VALUES", f"{rows:,} rows and not one real value", (real(good) if good else None) or rows)
        return out
    else:
        # A file that is nearly empty, or holds one number only. Red when it is new or became so; a file that was so in
        # the good state, or at the start of the record, is listed by name each day.
        old = good if good and good.get("level") not in ("text", "novalue") else None
        was = real(old) if old and old["rows"] else None
        if rc <= (1 - NEW_EMPTY_SHARE) * rows:
            known = at_start if not old else was is not None and was <= (1 - NEW_EMPTY_SHARE) * old["rows"]
            add(NOTE if known else RED, "NEARLY_EMPTY", f"{rc:,} real values in {rows:,} rows", rows - rc)
        if cur.get("same") is not None and rc >= SAME_MIN:
            known = at_start if not old else old.get("same") == cur["same"]
            add(NOTE if known else RED, "ONE_NUMBER", f"all {rc:,} values are {cur['same']:g}", rc)
        if cur.get("repeated"):
            add(NOTE, "REPEATED", cur["repeated"])                        # it can be the publisher's real number: never red
        if cur.get("turned_zero"):
            add(NOTE, "TURNED_ZERO", cur["turned_zero"])                  # a closed region, or a mark that is written as 0
    if not good or good.get("level") in ("text", "novalue"):
        return out

    d_rows, rg = rows - good["rows"], real(good)
    if rc is not None and rg is not None and cur["level"] != good["level"]:
        # A footer cannot count NaN, a full read can. NaN that was there all the time must not
        # look like a loss, so only the empty cells, which both levels count, are compared this one time.
        if cur["nan"]:
            add(NOTE, "NAN_FIRST_COUNTED", f"{cur['nan']:,} of {rows:,} values are NaN; the state before is not known")
        rc, rg = rows - cur["empty"], good["rows"] - good["empty"]
    if d_rows < 0:
        add(RED if -d_rows > good["rows"] * ROWS_LOST_SHARE else NOTE, "ROWS_LOST",
            f"{good['rows']:,} rows before, {rows:,} now", -d_rows)
    if rc is not None and rg is not None:
        bad_before, bad_now = good["rows"] - rg, rows - rc
        arrived = max(d_rows, 0)
        emptied = bad_now - bad_before - arrived            # cannot be explained by the rows that arrived
        if emptied > 0:
            sev = RED if emptied >= max(EMPTIED_MIN, rg * EMPTIED_SHARE) else NOTE
            add(sev, "VALUES_LOST", f"at least {emptied:,} stored values are now empty or NaN "
                                    f"(real values {rg:,} before, {rc:,} now)", emptied)
        if arrived:
            share = (bad_now - bad_before) / arrived
            if rc <= rg or share >= NEW_EMPTY_SHARE:
                add(RED, "ROWS_WITHOUT_VALUES", f"{arrived:,} rows arrived and {max(rc - rg, 0):,} real values")
            elif share >= 0.5 and bad_before / good["rows"] < 0.1:
                add(NOTE, "ROWS_WITHOUT_VALUES", f"{share:.0%} of {arrived:,} new rows have no value")
    if cur.get("zero") is not None and good.get("zero") is not None and rc and rg:
        d_zero, arrived = cur["zero"] - good["zero"], max(d_rows, 0)
        zs, zb = cur["zero"] / rc, good["zero"] / rg
        zeroed = d_zero - arrived
        if zeroed >= max(ZEROED_MIN, rg * ZEROED_SHARE):
            add(RED, "BECAME_ZERO", f"at least {zeroed:,} stored values are now 0", zeroed)
        elif arrived >= ZEROED_MIN and d_zero >= 0.95 * arrived and zb < 0.5:
            add(RED, "NEW_ROWS_ARE_ZERO", f"{arrived:,} rows arrived and {d_zero:,} of them are 0 "
                                          f"(share of zeros before: {zb:.1%})")
        elif zs - zb >= ZERO_JUMP:
            add(RED, "SHARE_OF_ZEROS", f"zeros are {zs:.1%} of the values, {zb:.1%} before")
        elif zeroed > 0:
            add(NOTE, "BECAME_ZERO", f"at least {zeroed:,} stored values are now 0", zeroed)
    if cur.get("series") is not None and good.get("series"):
        lost = good["series"] - cur["series"]
        if lost > 0:
            add(RED if lost > good["series"] * SERIES_LOST_SHARE else NOTE, "SERIES_LOST",
                f"{good['series']:,} series before, {cur['series']:,} now")
    if cur["level"] == "full" and good["level"] == "full" and good.get("newest"):
        if not cur.get("newest") or cur["newest"] < good["newest"]:
            add(RED, "NEWEST_VALUE_WENT_BACK", f"the newest real value was {good['newest']}, now {cur.get('newest')}")
    return out


def moved(good, cur) -> "bool | None":
    """Did the CONTENT move? None = the ETag moved but the footer level cannot show whether a value did."""
    if good is None:
        return True
    for k in ("rows", "empty", "nan", "zero", "series", "newest", "slot", "sum", "type"):
        a, b = good.get(k), cur.get(k)
        if a is not None and b is not None and a != b:
            return True
    return False if good["level"] == cur["level"] == "full" else None


# ----------------------------------------------------------------------------------------------- where the store is
class _Ranged(io.RawIOBase):
    """A read-only file over ranged GETs of ONE version of an object (If-Match on the listed ETag)."""

    def __init__(self, blob, key, size, etag):
        self.blob, self.key, self.n, self.etag, self.pos = blob, key, size, etag, 0

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos

    def seek(self, off, whence=0):
        self.pos = off if whence == 0 else (self.pos + off if whence == 1 else self.n + off)
        return self.pos

    def read(self, n=-1):
        n = self.n - self.pos if n is None or n < 0 else min(n, self.n - self.pos)
        if n <= 0:
            return b""
        got = self.blob.get_range(self.key, f"bytes={self.pos}-{self.pos + n - 1}", if_match=f'"{self.etag}"')
        if got is None or len(got[0]) != n:
            raise IOError(f"{self.key}: a ranged read came back short")
        self.pos += n
        return got[0]


class R2Store:
    def __init__(self, blob=None):
        from .blob import R2Blob                                          # noqa: PLC0415
        self.blob = blob or R2Blob(write=False, pool=32)

    def files(self) -> dict:
        out = {}
        for page in self.blob.client.get_paginator("list_objects_v2").paginate(Bucket=self.blob.bucket, Prefix=PREFIX):
            for o in page.get("Contents", []):
                out[o["Key"]] = (o["ETag"].strip('"'), int(o["Size"]), o["LastModified"].isoformat(timespec="seconds"))
        return out

    def open(self, key, size, etag):
        return pq.ParquetFile(_Ranged(self.blob, key, size, etag))


class LocalStore:
    """The same store as files (after the move to this workstation, and in the tests). The version of a file is
    its size and time."""

    def __init__(self, root):
        self.root = os.path.abspath(root)

    def files(self) -> dict:
        out = {}
        for top, _d, names in os.walk(self.root):
            for n in names:
                p = os.path.join(top, n)
                try:
                    st = os.stat(p)
                except FileNotFoundError:                 # a writer's temporary file that ended after the listing
                    continue
                out[PREFIX + os.path.relpath(p, self.root).replace(os.sep, "/")] = (
                    f"{st.st_size}:{st.st_mtime_ns}", st.st_size,
                    datetime.fromtimestamp(st.st_mtime, timezone.utc).isoformat(timespec="seconds"))
        return out

    def get_range(self, key, rng, if_match=None):
        """The part of one file. The file is opened for each part, so a writer can replace it at any time (an open file
        blocks that on Windows); then the version is another one and the read fails, it never mixes two."""
        p = os.path.join(self.root, *key[len(PREFIX):].split("/"))
        a, b = (int(x) for x in rng.split("=")[1].split("-"))
        with open(p, "rb") as f:
            st = os.fstat(f.fileno())
            if if_match != f'"{st.st_size}:{st.st_mtime_ns}"':
                raise IOError(f"{key}: another version is there now")
            f.seek(a)
            return (f.read(b - a + 1),)

    def open(self, key, size, etag):
        return pq.ParquetFile(_Ranged(self, key, size, etag))


# ----------------------------------------------------------------------------------------------------- acknowledged
ACK_WORDS = ("source", "reason", "evidence", "by", "accepted_on", "until")
BULK_RULES = ("VALUES_LOST", "SLOW_LOSS", "NO_VALUES", "NEARLY_EMPTY", "NEWEST_VALUE_WENT_BACK")
SOURCE_RULES = ("NOTHING_NEW", "NEWEST_VALUE_IS_OLD", "NOT_READ", "SOURCE_GONE")


def _placeholder(v) -> bool:
    t = str(v).strip().lower()
    return (not t or t[0] in "<[{" or not any(c.isalnum() for c in t)
            or t.split()[0].strip(":.") in ("todo", "tbd", "xxx", "fixme", "placeholder", "n/a", "none", "unknown"))


ALL_VERSIONS = "all versions"                  # the publisher gives this file without a value: see load_acks


def ack_id(a) -> str:
    """The same for an entry whose end date was moved."""
    return "|".join(str(a.get(k) or "") for k in ("source", "rule", "file", "etag", "written_on")) + "|" + ",".join(
        sorted(a.get("rules") or []))


def _ack_fault(a, now) -> "str | None":
    if any(not isinstance(a.get(k), str) or _placeholder(a[k]) for k in ACK_WORDS):
        return "source, reason, evidence, by, accepted_on and until must all be real words"
    if len(a["reason"]) < 10 or len(a["evidence"]) < 10:
        return "the reason or the evidence is too short"
    on, until = date.fromisoformat(a["accepted_on"]), date.fromisoformat(a["until"])
    if on > now.date():
        return "accepted_on is in the future"
    if (until - on).days > ACK_MAX_DAYS or until < on:
        return f"until must be 0 to {ACK_MAX_DAYS} days after accepted_on"
    if "written_on" in a:                                                 # a planned repair of one source
        date.fromisoformat(a["written_on"])
        if not a.get("rules") or not set(a["rules"]) <= set(BULK_RULES):
            return "rules must be a list out of " + ", ".join(BULK_RULES)
        if type(a.get("max_values")) is not int or a["max_values"] < 1:
            return "max_values must be a whole number above 0"
    elif _placeholder(a.get("rule") or ""):
        return "no rule"
    elif a["rule"] not in SOURCE_RULES and not (a.get("file") and a.get("etag")):
        return "a fault of a file needs file and etag"
    elif a.get("etag") == ALL_VERSIONS and a["rule"] != "NO_VALUES":
        return f"etag '{ALL_VERSIONS}' is only for a file without a value (NO_VALUES)"
    return None


def load_acks(path=ACKS, now=None) -> tuple:
    """(entries that hold today, faults in the file). Each entry: source, reason, evidence (a link or a file), by (who),
    accepted_on, until (at most 90 days later). It accepts ONE of:
      rule + file + etag                 one version of one file
      NO_VALUES + file + "all versions"   the publisher itself gives this file without a value. It holds for each version
                                         that has no value and no fewer rows, and ends for ever with the first value:
                                         when that value is lost, the file is red
      rule (one of SOURCE_RULES)         a fault of the whole source
      rules + written_on + max_values    a planned repair: all files of the source written on that UTC day, as long as
                                         they lose no more than max_values values together"""
    now = now or datetime.now(timezone.utc)
    if not os.path.exists(path):
        return [], []
    try:
        with open(path, encoding="utf-8") as f:
            raw = list(json.load(f)["acks"])
    except Exception as e:                                                # noqa: BLE001
        return [], [f"value_check_acks.json cannot be read ({type(e).__name__}): no entry holds"]
    keep, bad = [], []
    for i, a in enumerate(raw):
        try:
            why = _ack_fault(a, now)
        except Exception as e:                                            # noqa: BLE001
            why = f"cannot be read ({type(e).__name__})"
        if why:
            bad.append(f"value_check_acks.json entry {i} does not hold: {why}")
        elif date.fromisoformat(a["until"]) >= now.date():
            keep.append(a)
    return keep, bad


def _acked(acks, source, rule, file=None, etag=None, written=None):
    return next((a for a in acks if a["source"] == source and (
        (rule in a["rules"] and file is not None and a["written_on"] == written) if "written_on" in a else
        a["rule"] == rule and (rule in SOURCE_RULES or (a["file"] == file and a["etag"] == etag)))), None)


def _signed(a) -> dict:
    return {"entry": ack_id(a), **{k: a.get(k) for k in ("by", "accepted_on", "until", "reason", "evidence")}}


# ------------------------------------------------------------------------------------------------------- the check
def _days(iso, now) -> float:
    t = datetime.fromisoformat(iso)
    return (now - (t if t.tzinfo else t.replace(tzinfo=timezone.utc))).total_seconds() / 86400.0


def split_key(key):
    """(source, file) of a store key, or None for a sidecar, a staging file or a key that is not a parquet file."""
    parts = key[len(PREFIX):].split("/")
    if len(parts) < 2 or not key.endswith(".parquet") or any(p.startswith(("_", ".")) for p in parts):
        return None
    return parts[0], "/".join(parts[1:])


def judge_file(rec, src, fname, acks, void, stamp) -> dict:
    """What one file is, from its record alone (nothing is changed here). `void`: ids of entries that do not hold.
    THE BASIS is the last good state, or, while its entry holds, the state that a person accepted."""
    live = {ack_id(a) for a in acks} - void
    held = rec.get("held")
    if held and not set(held["entries"]) <= live:
        held = None                                                       # the entry ended: the old good state counts
    cur, good = rec["cur"], rec.get("good")
    basis = held or {"state": good, "slow": rec.get("slow")}
    if held and good and not any(x[0] == RED for x in compare(good, cur)):
        held, basis = None, {"state": good, "slow": rec.get("slow")}      # the values came back
    state = basis["state"]
    items = compare(state, cur, bool(rec.get("at_start")))
    slow = dict(basis.get("slow") or {"lost": 0, "since": stamp, "of": (real(state) if state else real(cur)) or 0})
    if state and rec.get("etag") != basis.get("etag", rec.get("good_etag")):
        now_lost = sum(n for _s, rule, _t, n in items if rule in ("VALUES_LOST", "ROWS_LOST"))
        bad0, bad1 = ((p.get("empty") or 0) + (p.get("nan") or 0) for p in (state, cur))
        slow["lost"] = max(0, slow["lost"] + now_lost - max(0, bad0 - bad1 if not now_lost else 0))
        if now_lost < slow["lost"] >= max(EMPTIED_MIN, slow["of"] * SLOW_LOSS_SHARE):
            items.append((RED, "SLOW_LOSS", f"{slow['lost']:,} of {slow['of']:,} values were lost in small steps since "
                                            f"{slow['since'][:10]}", slow["lost"]))
    out = {"held": held, "slow": slow, "notes": [], "red": [], "accepted": [], "values": 0, "new_entries": []}
    written = (rec.get("modified") or "")[:10]
    live_acks = [a for a in acks if ack_id(a) in live]
    never_a_value = not rec.get("had_value") and all(
        not p or (real(p) == 0 and p["rows"] <= cur["rows"]) for p in (good, state))
    for sev, rule, text, n in items:
        item = {"file": fname, "rule": rule, "text": text, "etag": rec.get("etag")}
        if sev == NOTE:
            out["notes"].append(item)
        elif (a := _acked(live_acks, src, rule, fname, rec.get("etag"), written)
              or (never_a_value and rule == "NO_VALUES" and _acked(live_acks, src, rule, fname, ALL_VERSIONS))):
            out["accepted"].append({**item, **_signed(a)})
            out["new_entries"].append(ack_id(a))
            # values: the sum of all writes under this entry, not only of the last one (the accepted state is the new basis)
            before = held["values"] if held and ack_id(a) in held["entries"] else 0
            out["values"] = max(out["values"], before + n)
        else:
            out["red"].append(item)
    if held and not out["accepted"]:
        out["accepted"] = [dict(x) for x in held["items"]]
    return out


def run(store, baseline, entries, withheld, *, now=None, acks=(), sources=None, workers=8, deadline_s=1200.0,
        run_bytes=DECODE_RUN_BYTES, file_cap=DECODE_FILE_BYTES) -> tuple:
    """(new baseline, result). `entries`: {source_id: registry entry}. `withheld`: ids that are never named; None =
    that list could not be read: the check stops, judges nothing and prints no name."""
    from . import health                                                  # noqa: PLC0415
    now = now or datetime.now(timezone.utc)
    stamp, today, t0 = now.isoformat(timespec="seconds"), now.date().isoformat(), time.monotonic()
    if withheld is None:
        return baseline, {"version": VERSION, "generated_utc": stamp, "run_id": this_run(), "sources": {}, "red": [],
                          "not_measured": [], "stopped": "the list of the sources that must not be named could not be read"}
    first = not baseline
    base = {"version": VERSION, "files": dict((baseline or {}).get("files", {})),
            "sources": dict((baseline or {}).get("sources", {})), "acks": dict((baseline or {}).get("acks", {}))}

    def judged(src):
        return (not sources or src in sources) and src.lower() not in withheld

    listed = {}
    for key, meta in sorted(store.files().items()):                       # a disk gives them in any order (Linux does)
        sk = split_key(key)
        if sk and judged(sk[0]):
            listed[key] = (sk, meta)
    if not listed:
        raise RuntimeError("the store listing has no file to judge")
    for k, (_sk, (etag, size, _m)) in listed.items():
        # The move from the object store to local files changes only the FORM of a version ("size:time"). The same size
        # is taken as the same version once; without this each file would be new and each accepted entry would end.
        rec = base["files"].get(k, {})
        if ":" in etag and rec.get("etag") and ":" not in rec["etag"] and rec.get("size") == size:
            base["files"][k] = {**rec, "etag": etag, **({"good_etag": etag} if rec.get("good_etag") == rec["etag"] else {})}
    t_read = time.monotonic()                     # the limit is for the reading: a slow listing must not use it up

    # Files we know come first (their fault can be proved), then the files never read, oldest first in both.
    todo = [k for k, (_sk, m) in listed.items() if base["files"].get(k, {}).get("etag") != m[0]]
    todo.sort(key=lambda k: ("good" not in base["files"].get(k, {}), listed[k][1][2], k))
    spent = [0]

    def one(k):
        (_sk, (etag, size, _m)) = listed[k]
        if time.monotonic() - t_read > deadline_s:
            return k, None, "the time of this run was used up"
        try:
            pf = store.open(k, size, etag)
            cap = file_cap if "good" in base["files"].get(k, {}) else min(file_cap, FIRST_FILE_BYTES)
            p, n = profile(pf, today, max(0, run_bytes - spent[0]), cap)
            spent[0] += n
            return k, p, None
        except Exception as e:                                            # noqa: BLE001 - said, and red if it lasts
            return k, None, f"could not be read ({type(e).__name__})"

    with ThreadPoolExecutor(max_workers=workers) as ex:
        read = {k: (p, why) for k, p, why in ex.map(one, todo)}

    res = {}

    def src_row(s):
        return res.setdefault(s, {"files": 0, "changed": 0, "not_read": 0, "blind": 0, "full": 0, "footer_only": 0,
                                  "no_value_column": 0, "rows": 0, "empty": 0,
                                  "nan": 0, "zero": 0, "newest_real": None, "newest_slot": None, "newest_limit": None,
                                  "limit_known": True, "faults": [], "stopped": 0, "stopped_names": [],
                                  "accepted": [], "notes": []})

    fresh = {}                                                            # the records with what was read in this run
    for k, (_sk, (etag, size, modified)) in listed.items():
        rec = dict(base["files"].get(k, {}))
        if first and k in read and read[k][0] is not None:                # only a file that was judged can be "known"
            rec["at_start"] = True
        if k in read and read[k][0] is not None:
            rec.update(etag=etag, cur=read[k][0], modified=modified, size=size)
        fresh[k] = rec

    # A planned repair has ONE limit for all files of the source: above it, the entry holds for none of them.
    def judge(void):
        return {k: judge_file(r, *listed[k][0], acks, void, stamp) for k, r in fresh.items()
                if r.get("cur") and r.get("etag") == listed[k][1][0]}
    verdicts, void, ack_faults = judge(set()), set(), []
    for a in acks:
        if "written_on" in a:
            i = ack_id(a)
            total = sum(v["values"] if i in v["new_entries"] else (v["held"] or {}).get("values", 0)
                        if i in (v["held"] or {}).get("entries", []) else 0 for v in verdicts.values())
            if total > a["max_values"]:
                void.add(i)
                ack_faults.append(f"the entry for a planned repair of {a['source'] if a['source'] in entries else 'a store'} "
                                  f"does not hold: {total:,} values lost, {a['max_values']:,} accepted")
    if void:
        verdicts = judge(void)

    gains = {}                                                            # source -> did its content move this run
    clocks = {}                                                           # source -> [(last new value, file)]
    for k, (sk, (etag, _size, modified)) in listed.items():
        s, fname = sk
        row, rec, v = src_row(s), fresh[k], verdicts.get(k)
        row["files"] += 1
        row["changed"] += k in read
        cur, why = rec.get("cur"), None
        if k in read and read[k][0] is None:
            row["not_read"] += 1
            why = read[k][1]
        if v:
            if k in read:
                # A version with a fault brings nothing new: rows without values must not restart the clock.
                m = moved((v["held"] or {}).get("state") or rec.get("good"), cur)
                new = m is not False and not v["red"]
                gains[s] = gains.get(s) or new
                if new:
                    rec["last_new"] = stamp if "last_new" in rec else modified
            row["notes"] += v["notes"]
            row["accepted"] += v["accepted"]
            if v["red"]:
                rec.pop("held", None)
                rec.setdefault("red_since", stamp)
                row["faults"] += [{**i, "since": rec["red_since"]} for i in v["red"]]
            else:
                rec.pop("red_since", None)
                if v["new_entries"]:                                      # accepted now: the good state stays
                    rec["held"] = {"state": cur, "etag": etag, "entries": sorted(set(v["new_entries"])),
                                   "values": v["values"], "items": v["accepted"],
                                   "slow": {"lost": 0, "since": stamp, "of": real(cur) or 0}}
                elif v["held"]:                                           # a later version, good against the accepted one
                    rec["held"] = {**v["held"], "state": cur, "etag": etag, "slow": v["slow"]}
                else:
                    rec.pop("held", None)
                    rec.update(good=cur, good_etag=etag, slow=v["slow"])
            if why is None and any(n["rule"] in ("NOT_MEASURED", "VALUES_ARE_TEXT") for n in v["notes"]):
                why = "its values cannot be counted"
        if why:
            rec.setdefault("unread_since", stamp)
            row["blind"] += 1
            if _days(rec["unread_since"], now) > UNREAD_RED_DAYS:
                item = {"file": fname, "rule": "NOT_READ", "text": f"not measured since {rec['unread_since'][:10]}: {why}"}
                a = _acked(acks, s, "NOT_READ")
                row["accepted" if a else "faults"].append({**item, **(_signed(a) if a else {})})
        else:
            rec.pop("unread_since", None)
        if cur:
            if real(cur):
                rec["had_value"] = True                                   # for good: an "all versions" entry ends here
            clocks.setdefault(s, []).append((rec.get("last_new") or modified, fname))
            row["rows"] += cur["rows"]
            row["empty"] += cur.get("empty") or 0
            row["nan"] += cur.get("nan") or 0
            row["zero"] += cur.get("zero") or 0
            row["full"] += cur["level"] == "full"
            row["footer_only"] += cur["level"] in ("footer", "text")
            row["no_value_column"] += cur["level"] == "novalue"
            # newest_limit: no real value can be newer. At the footer level that is the newest slot, at most today.
            top = cur.get("newest") if cur["level"] == "full" else cur.get("slot") and min(cur["slot"], today)
            row["limit_known"] &= cur["level"] == "full" or bool(top)
            for a_, v_ in (("newest_real", cur.get("newest")), ("newest_slot", cur.get("slot")), ("newest_limit", top)):
                if v_ and (row[a_] is None or v_ > row[a_]):
                    row[a_] = v_
        base["files"][k] = rec

    # Files that were there and are gone. A source with no file left is ONE fault, accepted as one (a retirement).
    # An accepted retirement is final: the record of the file ends.
    present, gone_src = {v[0][0] for v in listed.values()}, {}
    for k in [k for k in base["files"] if k not in listed]:
        sk = split_key(k)
        if not sk or (sources and sk[0] not in sources):
            continue
        if not judged(sk[0]):
            del base["files"][k]                                          # withheld since: never named
            base["sources"].pop(sk[0], None)
            continue
        if sk[0] not in present:
            gone_src.setdefault(sk[0], []).append(k)
            continue
        rec = base["files"][k] = dict(base["files"][k])
        rec.setdefault("gone_since", stamp)
        item = {"file": sk[1], "rule": "FILE_GONE", "etag": rec.get("etag"), "since": rec["gone_since"],
                "text": f"the file had {(rec.get('good') or rec.get('cur') or {}).get('rows', 0):,} rows and is gone"}
        if (a := _acked(acks, sk[0], "FILE_GONE", sk[1], rec.get("etag"))):
            src_row(sk[0])["accepted"].append({**item, **_signed(a)})
            del base["files"][k]
        else:
            src_row(sk[0])["faults"].append(item)
    for s, keys in gone_src.items():
        row = src_row(s)
        sb = base["sources"][s] = dict(base["sources"].get(s, {}))
        sb.setdefault("gone_since", stamp)
        item = {"file": None, "rule": "SOURCE_GONE", "since": sb["gone_since"],
                "text": f"all {len(keys):,} files of this source are gone from the store"}
        if (a := _acked(acks, s, "SOURCE_GONE")):
            row["accepted"].append({**item, **_signed(a)})
            for k in keys:
                del base["files"][k]
        else:
            row["faults"].append(item)
    for k, v in listed.items():
        base["files"][k].pop("gone_since", None)
        base["sources"].get(v[0][0], {}).pop("gone_since", None)

    # The clocks of a source: has anything new arrived within the publisher's own rhythm?
    for s, row in res.items():
        sb = dict(base["sources"].get(s, {}))
        newest_file = max((v[1][2] for v in listed.values() if v[0][0] == s), default=stamp)
        if "last_new" not in sb:
            sb["last_new"] = newest_file                                  # first time: the newest write is a limit
        elif gains.get(s):
            sb["last_new"], sb["same_again"] = stamp, 0
        elif s in gains:
            sb["same_again"] = sb.get("same_again", 0) + 1                # rewritten, and no value moved
        base["sources"][s] = sb
        row["last_new"], row["same_again"] = sb["last_new"], sb.get("same_again", 0)
        row["registered"] = s in entries
        if s in entries:
            e = entries[s]
            limit = health.data_clock_days(e)
            row["rhythm_days"] = round(limit, 1)
            old = sorted((c for c in clocks.get(s, []) if _days(c[0], now) > STOPPED_PERIODS * limit), reverse=True)
            row["stopped"], row["stopped_names"] = len(old), [f for _t, f in old[:5]]
            top = row["newest_limit"]
            covered = health.upstream_claim_covers(e, top, now)
            found = []
            quiet = _days(sb["last_new"], now)
            row["quiet_days"] = int(quiet)
            if quiet > limit:
                found.append(("NOTHING_NEW", f"no new value for {quiet:.0f} days (limit {limit:.0f}); the files were "
                                             f"written again without a change {row['same_again']} time(s)"))
            age = health.data_clock_age(e, top, now) if top else None
            # A daily clock is in the publisher's business days. The health gate reads it after the daily run; this check
            # can be asked at each hour, also just before the run, when the right newest value is part of a day older.
            most = limit + (1 if health.daily_data_clock(e) else 0)
            if age is not None and age > most and not row["not_read"] and row["limit_known"]:
                found.append(("NEWEST_VALUE_IS_OLD", f"no real value is newer than {top} "
                                                     f"({age:.1f} days, limit {most:.0f})"))
            for rule, text in found:
                item = {"file": None, "rule": rule, "text": text}
                if e.get("paused"):                                       # a decision, shown as PAUSED by the health report
                    row["notes"].append({**item, "text": text + f"; the source is paused: {e['paused']}"})
                elif not e.get("live"):                                   # health reads it as PENDING, not as late
                    row["notes"].append({**item, "text": text + "; no job updates this source (not live in the registry)"})
                elif covered:
                    row["notes"].append({**item, "text": text + "; the publisher has nothing newer (checked claim)"})
                elif (a := _acked(acks, s, rule)):
                    row["accepted"].append({**item, **_signed(a)})
                else:
                    row["faults"].append(item)
        row["verdict"] = "RED" if row["faults"] else ("NOT MEASURED" if row["blind"] else "OK")

    for a in acks:                                                        # how often was the end date moved?
        ends = base["acks"].setdefault(ack_id(a), [])
        if a.get("until") and a["until"] not in ends:
            base["acks"][ack_id(a)] = [*ends, a["until"]]
    pub = [r for s, r in res.items() if s in entries]
    result = {"version": VERSION, "generated_utc": stamp, "run_id": this_run(), "first_run": first,
              "seconds": round(time.monotonic() - t0, 1), "public_sources": len(pub),
              **{f"files_{n}": sum(r[c] for r in pub) for n, c in
                 (("listed", "files"), ("changed", "changed"), ("not_read", "not_read"), ("full", "full"),
                  ("footer_only", "footer_only"), ("no_value_column", "no_value_column"))},
              "bytes_decoded": spent[0], "ack_faults": ack_faults,
              "extended": {i: len(v) - 1 for i, v in base["acks"].items() if len(v) > 1},
              "red": sorted(s for s, r in res.items() if r["verdict"] == "RED"),
              "not_measured": sorted(s for s, r in res.items() if r["blind"]),
              "no_file": sorted(s for s in entries if s not in res and judged(s)),
              "sources": dict(sorted(res.items()))}
    return base, result


def this_run() -> "str | None":
    """The number of the GitHub run, or the start stamp that the daily runner of this computer sets for all its parts.
    None when a person starts the check by hand."""
    return os.environ.get("GITHUB_RUN_ID") or os.environ.get("AQUEDUCT_GATE_RUN") or None


# --------------------------------------------------------------------------------------------- what the readers show
def shown(result, s) -> str:
    """The name for the mail, the logs and the page. A store outside the registry may be one that is not public:
    its name stays in the result file and is not printed."""
    return s if result["sources"][s].get("registered") else "(a store outside the registry)"


NOBODY = "Nobody has looked at the values."
LISTED = {"NEARLY_EMPTY": "90% or more empty", "ONE_NUMBER": "one number in all rows",       # a person must know these files:
          "REPEATED": "the last number repeated: look at the publisher", "TURNED_ZERO": "series that became 0: look at the publisher"}
LOOK = ("REPEATED", "TURNED_ZERO")


def not_run(result, now=None) -> "str | None":
    """Why there is no result of TODAY, else None. A result of another run, or an old one, is never shown as today's."""
    now = now or datetime.now(timezone.utc)
    if not isinstance(result, dict):
        return f"VALUE CHECK: DID NOT RUN (no result was found). {NOBODY}"
    if result.get("state") == "started" or "generated_utc" not in result:
        return (f"VALUE CHECK: DID NOT RUN to its end (started {result.get('started_utc', 'at an unknown time')}; "
                f"{result.get('why', 'no result was written')}). {NOBODY}")
    if this_run() and result.get("run_id") != this_run():
        return f"VALUE CHECK: DID NOT RUN (the last result is of run {result.get('run_id')}, not of this run). {NOBODY}"
    age_h = _days(result["generated_utc"], now) * 24
    if age_h > LATEST_MAX_AGE_H or age_h < -1:
        return f"VALUE CHECK: DID NOT RUN (the last result is {age_h:.0f} hours old). {NOBODY}"
    if result.get("stopped"):
        return f"VALUE CHECK: DID NOT RUN: it stopped, {result['stopped']}. No name is printed. {NOBODY}"
    return None


def open_points(result) -> list:
    """What keeps a result without a red source from being clean."""
    out = []
    if result.get("record_lost"):
        out.append("the record of the good states is LOST, so a loss of values cannot be seen. Put back "
                   "baseline.prev.json.gz, or start a new record with --new-record after a person has looked")
    elif result.get("first_run"):
        out.append("first run: no comparison was possible")
    nm = result["not_measured"]
    if nm:
        out.append(f"{len(nm)} source(s) NOT MEASURED: " + ", ".join(sorted({shown(result, s) for s in nm})[:10]))
    return out + list(result.get("ack_faults", []))


def report_lines(result, now=None, limit=40) -> list:
    """The section for the daily mail and the status page. No result, or an old one, is a fault and is said."""
    why = not_run(result, now)
    if why:
        return [why]
    src, red = result["sources"], result["red"]
    g = result.get
    out = [f"VALUE CHECK of {result['generated_utc'][:16]}Z"
           + (f", run {result['run_id']}" if g("run_id") else "") + f": {len(red)} of {g('public_sources', len(src))} "
           f"sources RED, {len(result['not_measured'])} with files not measured. "
           f"{result['files_changed']:,} of {result['files_listed']:,} files changed, "
           f"{result['files_not_read']:,} of these could not be read. Last look at each file: {g('files_full', 0):,} read in "
           f"full, {g('files_footer_only', 0):,} by the footer only, {g('files_no_value_column', 0):,} without a value column."]
    out += [f"  NOT CLEAN: {x}" for x in open_points(result)]
    n = 0
    for s in red:
        for f in src[s]["faults"]:
            n += 1
            if n <= limit:
                fn = f" / {f['file']}" if f["file"] and src[s].get("registered") else ""
                out.append(f"  RED {shown(result, s)}{fn}: {f['rule']}: {f['text']}"
                           + (f" (since {f['since'][:10]})" if f.get("since") else ""))
    if n > limit:
        out.append(f"  and {n - limit} more")
    out += [f"  NOT MEASURED {shown(result, s)}: {src[s]['blind']} file(s)" for s in result["not_measured"][:10]]
    public = {s: r for s, r in src.items() if r.get("registered")}
    for s, r in public.items():
        for rule in LISTED:
            names = [x["file"] + (f" ({x['text']})" if rule in LOOK else "")
                     for x in r.get("notes", []) if x["rule"] == rule]
            if names:
                out.append(f"  {'LOOK' if rule in LOOK else 'KNOWN'} {s}: {len(names)} file(s) with {LISTED[rule]}: "
                           + ", ".join(names))
    notes = [(s, x) for s, r in public.items() for x in r.get("notes", []) if x["rule"] not in LISTED]
    notes.sort(key=lambda t: t[1]["rule"] not in ("ROWS_WITHOUT_VALUES", "VALUES_LOST", "BECAME_ZERO"))
    if notes:
        out.append(f"  {len(notes)} note(s) below the limits:")
        out += [f"    {s}{' / ' + x['file'] if x['file'] else ''}: {x['rule']}: {x['text']}" for s, x in notes[:10]]
    stop = sorted(((r["stopped"], s) for s, r in public.items() if r.get("stopped")), reverse=True)
    if stop:
        out.append(f"  {sum(t[0] for t in stop):,} file(s) in {len(stop)} source(s) have no new value for more than "
                   f"{STOPPED_PERIODS} periods:")
        for c, s in stop[:limit]:
            names = public[s]["stopped_names"]
            out.append(f"    {s}: {c:,} of {public[s]['files']:,}, the last to stop: {', '.join(names)}")
        if len(stop) > limit:
            out.append(f"    and {len(stop) - limit} more source(s)")
    quiet = sorted(((r["quiet_days"], s) for s, r in public.items() if (r.get("quiet_days") or 0) > QUIET_DAYS
                    and not any(f["rule"] == "NOTHING_NEW" for f in r["faults"])), reverse=True)
    if quiet:                                                             # all of them: a high limit hides a source for years
        out.append(f"  {len(quiet)} source(s), not red for it, have no new value for more than {QUIET_DAYS} days (days / limit): "
                   + ", ".join(f"{s} {d:,}/{public[s]['rhythm_days']:,.0f}" for d, s in quiet))
    if g("no_file"):
        out.append(f"  {len(result['no_file'])} registered source(s) have no parquet file in the store: "
                   + ", ".join(result["no_file"][:10]))
    done = {}
    for s, r in src.items():
        for x in r["accepted"]:
            done.setdefault((s, x.get("entry"), x["rule"]), []).append(x)
    for (s, entry, rule), xs in done.items():
        x, ext = xs[0], g("extended", {}).get(entry, 0)
        files = [y["file"] for y in xs if y["file"]] if src[s].get("registered") else []
        out.append(f"  ACCEPTED {shown(result, s)}: {rule}, {len(xs)} fault(s)"
                   + (f" ({', '.join(files[:5])}{' ...' if len(files) > 5 else ''})" if files else "")
                   + f": {x['text']}. By {x.get('by')} on {x.get('accepted_on')}, until {x.get('until')}"
                   + (f", extended {ext} time(s)" if ext else "") + f". {x.get('reason')} [{x.get('evidence')}]")
    return out


def public_lines(result) -> list:
    """For the run log: what the daily page reads (it has no keys for the store). Registered sources only: no other name."""
    if not_run(result):
        return []
    keep = ("files", "full", "footer_only", "no_value_column", "blind", "rows", "empty", "nan", "zero", "newest_real",
            "newest_limit", "stopped", "quiet_days", "rhythm_days")
    head = {k: result.get(k) for k in ("generated_utc", "run_id", "first_run", "record_lost")}
    out = ["VALUE-HEAD " + json.dumps({**head, "not_clean": open_points(result)}, separators=(",", ":"))]
    for s, r in result["sources"].items():
        if r.get("registered"):
            out.append("VALUE-ROW " + json.dumps({
                "source": s, **{k: r.get(k) for k in keep},
                "faults": [{k: f.get(k) for k in ("file", "rule", "text", "since")} for f in r["faults"][:20]],
                "n_faults": len(r["faults"]), "n_accepted": len(r["accepted"])}, separators=(",", ":")))
    return out


def mail_word(result, now=None) -> str:
    """The start of the subject of the mail. Empty only when everything was measured and nothing is red."""
    if not_run(result, now):
        return "values NOT CHECKED"
    words = [f"{len(result['red'])} RED"] if result["red"] else []
    if result.get("record_lost") or result.get("first_run"):
        words.append("NOT COMPARED")
    if result["not_measured"]:
        words.append(f"{len(result['not_measured'])} NOT MEASURED")
    if result.get("ack_faults"):
        words.append("a wrong acceptance")
    return "values: " + ", ".join(words) if words else ""


def health_reds(result, now=None) -> dict:
    """{source: text} for updater.health.assess; {'*': text} when there is no valid result of today."""
    why = not_run(result, now)
    if why:
        return {"*": why}
    return {s: "; ".join(f"{f['rule']}: {f['text']}" for f in result["sources"][s]["faults"][:2])
            for s in result["red"]}


def read_local(state_dir):
    """The result that `--save` left beside state.db in this job, or None."""
    try:
        with open(os.path.join(state_dir, LOCAL_NAME), encoding="utf-8") as f:
            r = json.load(f)
        return r if isinstance(r, dict) else None
    except (OSError, ValueError):
        return None


def apply_to_health(rows, state_dir, now=None) -> "str | None":
    """Turn the health rows of the sources with a value fault to RED-VALUE. Returns the text to print when nobody
    looked at the values, else None. A row that is RED for another reason keeps its verdict and gets the text."""
    res = read_local(state_dir)
    reds = health_reds(res, now)
    if "*" in reds:
        return reds["*"]
    for r in rows:
        text = reds.pop(r["source"], None)
        if text:
            if not str(r["health"]).startswith("RED"):
                r["health"] = "RED-VALUE"
            r["attention"] = ["VALUES: " + text] + list(r["attention"])
            r["csv_retry_backlog_hold"] = False                           # no longer held by the backlog alone
    # Red, and without a health row: said, or nobody would see it. And what was not measured is never a clean gate.
    said = ["RED without a health row: " + "; ".join(f"{shown(res, s)}: {t}" for s, t in sorted(reds.items()))] if reds else []
    said += open_points(res)
    return "VALUE CHECK: " + "; ".join(said) if said else None


# ------------------------------------------------------------------------------------------------------ command line
def _baseline_io(local_dir):
    """(read(key), write(key, bytes)) for the check's own two files: a folder, or the object store."""
    if local_dir:
        def rd(key):
            p = os.path.join(local_dir, os.path.basename(key))
            if not os.path.exists(p):
                return None
            with open(p, "rb") as f:
                return f.read()

        def wr(key, data):
            os.makedirs(local_dir, exist_ok=True)
            p = os.path.join(local_dir, os.path.basename(key))
            with open(p + ".tmp", "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())                                      # on the disk before it gets its name
            os.replace(p + ".tmp", p)
        return rd, wr
    from .blob import R2Blob                                              # noqa: PLC0415
    return (lambda key: R2Blob(write=False).get(key)), (lambda key, data: R2Blob().put_atomic(key, data, plain=True))


def main(argv=None) -> int:
    from . import config, health, registry                                # noqa: PLC0415
    from core import cutover                                              # noqa: PLC0415
    ap = argparse.ArgumentParser(prog="python -m updater.value_check")
    ap.add_argument("--save", action="store_true", help="write the record and the result (without it: look only)")
    ap.add_argument("--new-record", action="store_true",
                    help="with --save: start a new record although an earlier result is there (a person has looked)")
    ap.add_argument("--files-dir", help="keep the JSON files in this folder instead of the object store")
    ap.add_argument("--store-root", help="judge this local store folder instead of the object store")
    ap.add_argument("--source", action="append", help="judge only this source (repeat); never with a shared baseline")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--minutes", type=float, default=20.0)
    ap.add_argument("--show", action="store_true", help="only print the stored result")
    a = ap.parse_args(argv)
    if a.source and a.save and not a.files_dir:
        ap.error("--source with --save needs --files-dir: a partial run must not write the shared result")
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")

    def local(doc):
        os.makedirs(config.STATE_DIR, exist_ok=True)
        p = os.path.join(config.STATE_DIR, LOCAL_NAME)
        with open(p + ".tmp", "wb") as f:
            f.write(json.dumps(doc, separators=(",", ":")).encode())
        os.replace(p + ".tmp", p)

    try:
        if a.save:                                 # FIRST: from here on the result of an earlier run cannot be shown
            local({"state": "started", "started_utc": started, "run_id": this_run()})
        moved_here = cutover.is_cut_over()
        if moved_here and not a.files_dir:         # the object store is closed then: the record lives beside state.db
            a.files_dir = os.path.join(config.STATE_DIR, "value_check")
        rd, wr = _baseline_io(a.files_dir)
        if a.show:
            raw = rd(LATEST_KEY)
            result = json.loads(raw) if raw else None
            print("\n".join(report_lines(result) + public_lines(result)))
            return 2 if not_run(result) else (1 if mail_word(result) else 0)
        if not a.store_root and config.BACKEND != "r2":
            a.store_root = config.DATA_ROOT if moved_here else None
        store = LocalStore(a.store_root) if a.store_root else R2Store()
        raw = rd(BASELINE_KEY)
        baseline = json.loads(gzip.decompress(raw)) if raw else None
        lost = baseline is None and not a.new_record and (rd(LATEST_KEY) or rd(PREV_KEY)) is not None
        entries = {e["source_id"]: e for e in registry.load().get("sources", [])}
        acks, bad = load_acks()
        base, result = run(store, baseline, entries, health.gated_ids_or_none(), acks=acks,
                           sources=set(a.source) if a.source else None, workers=a.workers, deadline_s=a.minutes * 60)
        result["ack_faults"] = bad + result.get("ack_faults", [])
        result["record_lost"] = lost
        print("\n".join(report_lines(result) + public_lines(result)), flush=True)
        if a.save:
            local(result)
            if not result.get("stopped"):
                if not lost:                       # a lost record stays lost, and red, until a person acts
                    if raw:
                        wr(PREV_KEY, raw)
                    wr(BASELINE_KEY, gzip.compress(json.dumps(base, separators=(",", ":")).encode(), 6))
                wr(LATEST_KEY, json.dumps(result, separators=(",", ":")).encode())
        return 2 if not_run(result) else (1 if mail_word(result) else 0)
    except Exception as e:                                                # noqa: BLE001 - never a silent green
        print(f"VALUE CHECK: DID NOT RUN ({type(e).__name__}). {NOBODY}", flush=True)
        if a.save:
            try:
                local({"state": "started", "started_utc": started, "run_id": this_run(), "why": type(e).__name__})
            except OSError:
                pass
        if os.environ.get("VALUE_CHECK_TRACE"):
            raise
        return 2


if __name__ == "__main__":
    sys.exit(main())
