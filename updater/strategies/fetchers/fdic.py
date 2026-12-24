"""S2 date-tail fetcher — FDIC BankFind quarterly call reports (US public domain, no key).

Scope: `financials.parquet` ONLY (19.9M rows, LONG format: series_key/obs_date/value, series_key =
"CERT={cert}:{field}"). The source's other four parquets — institutions / history / failures /
summary — are WIDE full snapshots with no obs_date column, so they are not date-extendable and are
deliberately left alone here rather than being half-handled.

The REPDTE range filter is genuinely honoured server-side (verified: unfiltered meta.total =
1,678,302; REPDTE:[20260101 TO 20261231] -> 4,352; [20250101 TO 20261231] -> 22,245), so this is a
real date-tail: read the stored max obs_date, request [max - lookback .. today], merge (dedup on
series_key+obs_date, never-shrink). The lookback re-pulls the boundary quarter because call reports
get AMENDED after publication — dedup lets the revised values win.

NOTE ON FRESHNESS: on-disk max is 2026-03-31 and Q2-2026 (June 30) currently returns 0 rows — the
source has not published the next quarter yet. So `no_change` here is the CORRECT, honest answer,
not staleness. There is no usable HTTP validator (ETag is a per-response body hash, no
Last-Modified), which is why the date filter — not a conditional GET — is the mechanism.

Reuses jobs.ingest_fdic.{FINANCIAL_FIELDS, fetch_all_pages, parse_date} so series_key matches disk
byte-for-byte. Store I/O via blob (R36).

FIRST QUARTERS: the first load began in 1986, but the publisher begins at 1984-03-31. When the store
begins later than ig.FIRST_YEAR, the run also asks for each quarter before its first one, and merges
them only when all of them came complete. The next run then finds 1984 in the store and asks no more.
These old quarters are not reported as cursors: they touch far more series than CURSOR_CAP, so the
served CSVs and the catalogue's first dates need one full pass after this merge.

HONEST-STATUS: a page failing after retries -> transient (data kept, retried, no page of the set is
merged). 404/410 on every try -> DefinitiveError: the address is dead or moved. A 200 with no values in
the window -> DefinitiveError too: the window begins 200 days before our last quarter, so a healthy
answer always has quarters that we hold. Cursors emitted for merged series (R41).
"""
from __future__ import annotations
import datetime as dt
import os

import pyarrow as pa
import pyarrow.compute as pc

from ... import config, blob, merge
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import CURSOR_CAP, Tally, finalize, merge_cursor_map, sane_since
from jobs import ingest_fdic as ig

SOURCE = "fdic"
PARQUET = "financials.parquet"
DEDUP = ("series_key", "obs_date")
LOOKBACK_DAYS = 200            # >= two quarters: call reports are amended after publication


def _stored_range(path) -> tuple[dt.date | None, dt.date | None]:
    """(first, last) obs_date of the stored file."""
    t = blob.read_table(path, columns=["obs_date"])
    if t.num_rows == 0:
        return None, None
    mm = pc.min_max(t.column("obs_date")).as_py()
    md = sane_since(mm["max"]) if mm["max"] is not None else None
    return mm["min"], md if isinstance(md, dt.date) else None


def _quarters_before(first: dt.date) -> list[dt.date]:
    """The quarter ends from ig.FIRST_YEAR up to, not including, `first`."""
    ends = [dt.date(y, m, d) for y in range(ig.FIRST_YEAR, first.year + 1)
            for m, d in ((3, 31), (6, 30), (9, 30), (12, 31))]
    return [q for q in ends if q < first]


def _quarters_of(start: dt.date, end: dt.date) -> list[tuple[dt.date, dt.date]]:
    """(first day, last day) of each calendar quarter from `start` to `end`."""
    out = []
    while start <= end:
        y, m = start.year, (start.month + 2) // 3 * 3 + 1          # the month after this quarter
        nxt = dt.date(y + (m > 12), (m - 1) % 12 + 1, 1)
        out.append((start, min(end, nxt - dt.timedelta(days=1))))
        start = nxt
    return out


def _fetch(filt: str) -> tuple[list, list, list]:
    """(keys, dates, values) of all records of one REPDTE filter."""
    rows = [r.get("data", r)                 # the API wraps each record in {"data": {...}}
            for r in ig.fetch_all_pages("financials", ig.FINANCIAL_FIELDS, filters=filt, sort_by="CERT")]
    # CERT is unique in one quarter only, and the API sorts by no unique field (sort_by=ID: HTTP 400).
    # Over several quarters two pages can overlap and leave a record out while the count is right.
    if len({(r.get("CERT"), r.get("REPDTE")) for r in rows}) != len(rows):
        raise RuntimeError(f"{filt}: a bank and quarter came twice, so another one can be missing")
    keys, dates, vals = [], [], []
    for rec in rows:
        cert = str(rec.get("CERT", ""))
        d = ig.parse_date(str(rec.get("REPDTE", "")))
        if not d or not cert:
            continue
        for field in ig.FINANCIAL_FIELDS:
            if field in ("REPDTE", "CERT"):
                continue
            raw = rec.get(field, None)
            if raw is None or raw == "":
                continue
            try:
                v = float(raw)
            except (TypeError, ValueError):
                continue
            keys.append(f"CERT={cert}:{field}")
            dates.append(d)
            vals.append(v)
    return keys, dates, vals


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    path = os.path.join(out_dir, PARQUET)
    if not blob.exists(path):
        raise DefinitiveError(f"fdic: {PARQUET} absent from the store")

    tally = Tally()
    before = blob.row_count(path)
    first, last = _stored_range(path)
    today = dt.date.today()
    start = (last - dt.timedelta(days=LOOKBACK_DAYS)) if last else dt.date(ig.FIRST_YEAR, 1, 1)

    keys, dates, vals = [], [], []
    try:
        for a, b in _quarters_of(start, today):                    # each quarter alone: see _fetch
            k, d, v = _fetch(f"REPDTE:[{a:%Y%m%d} TO {b:%Y%m%d}]")
            keys += k; dates += d; vals += v
    except ig.AddressGone as e:
        raise DefinitiveError(f"fdic: the address is dead or moved; stored data kept: {e}")
    except Exception as e:
        raise TransientError(f"fdic: window fetch failed: {e}")
    if not keys:
        raise DefinitiveError(f"fdic: the answers for {start} to {today} have no values, but we hold quarters "
                              f"of that time (last {last}); stored data kept")

    old_k, old_d, old_v = [], [], []
    quarters = _quarters_before(first) if first else []
    try:
        for q in quarters:
            k, d, v = _fetch(f"REPDTE:{q.strftime('%Y%m%d')}")
            if not k:
                raise RuntimeError(f"{q}: no values")
            old_k += k; old_d += d; old_v += v
    except Exception as e:  # noqa: BLE001 - all or nothing: the first stored date is what says "done"
        print(f"[fdic] the quarters before {first} were not merged: {e}", flush=True)
        tally.transient_unit(f"quarters before {first}")
        old_k, old_d, old_v = [], [], []

    tbl = pa.table({
        "series_key": pa.array(old_k + keys, pa.string()),
        "obs_date": pa.array(old_d + dates, pa.date32()),
        "value": pa.array(old_v + vals, pa.float64()),
    })
    try:
        n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
    except DefinitiveError:
        tally.transient_unit()
        return finalize(tally, before, (last.isoformat() if last else (since or None)),
                        source=SOURCE)

    tally.added_unit(max(0, n - before))
    if old_k:
        print(f"[fdic] {len(quarters)} quarters before {first} merged, {len(old_k):,} values: the served CSVs "
              f"and the catalogue's first dates need one full pass", flush=True)
    # BOUNDED (2026-07-30) — found by tools/audit_cursor_blowup.py. 20,541,159 store
    # rows folded one cursor per series with no cap.
    cursors = {}
    if merge_cursor_map(cursors, ((k, d.isoformat()) for k, d in zip(keys, dates)
                                  if d is not None)):
        print(f"[fdic] cursor set hit the {CURSOR_CAP:,} cap — further changed series are "
              f"not individually reported", flush=True)
    return finalize(tally, n, md, source=SOURCE, series_cursors=cursors)
