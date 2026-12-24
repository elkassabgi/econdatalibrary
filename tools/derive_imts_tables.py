"""Materialize one CSV per IMTS table (COUNTRY x FREQ x INDICATOR) to R2.

Contract (identical to tools/derive_pxweb_flowgrain.py, read from that tool, not remembered):
    header:  series_id,obs_date,value        (series_id column = the native 5-part store key)
    rows:    sorted by (series_id, obs_date)
    key:     series/<urlencode("imf_imts_direct:IMTS:<COUNTRY>.<FREQ>.<INDICATOR>")>.csv

ONE SORTED PASS, not 2,937 scans: DuckDB sorts the 71.7M rows by (table, key, date) — spilling
to disk as needed — and a single ordered cursor cuts table boundaries as they stream by
(the R88/R169 lesson: one sorted pass beat 16 threads of per-item full scans by 11.6x).

Reads the LOCAL mirror of the store (pull it with blob first); PUTs to R2. INERT until D1 has
the catalog rows and the worker deploy flips the source (the worker 404s uncatalogued ids).
"""
from __future__ import annotations

import argparse
import csv
import io
import os
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import csv_proof  # noqa: E402

SOURCE = "imf_imts_direct"
FLOW = "IMTS"


def csv_bytes(rows) -> bytes:
    buf = io.StringIO(newline="")
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["series_id", "obs_date", "value"])
    for k, d, v in rows:
        w.writerow([k, d.isoformat(), repr(v) if v == v else ""])
    return buf.getvalue().encode("utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--sample", type=int, default=0,
                    help="write N table CSVs locally to the scratch dir, no R2")
    ap.add_argument("--threads", type=int, default=16)
    csv_proof.add_missing_ok(ap)
    a = ap.parse_args()

    import duckdb
    from updater import blob as _blob, derive as _derive     # the CSV store (plan step 1)
    from updater import config

    store = os.path.join(config.source_dir(SOURCE), f"{SOURCE}.parquet")
    if not os.path.exists(store):
        raise SystemExit(f"local mirror missing at {store} — pull from R2 first; refusing "
                         f"to derive from nothing (a derive that publishes nothing is "
                         f"indistinguishable from one with nothing to do)")

    if a.bucket and not a.dry_run:
        csv_proof.refuse_missing([SOURCE], a.bucket, os.path.dirname(config.source_dir(SOURCE)), a.missing_here_ok)
    q = duckdb.connect()
    q.execute("PRAGMA threads=6")
    cur = q.execute(f"""
        SELECT split_part(series_key, '.', 1) || '.' ||
               split_part(series_key, '.', 3) || '.' ||
               split_part(series_key, '.', 4)          AS tbl,   -- 'IMTS:<C>.<F>.<I>'
               series_key, obs_date, value
        FROM read_parquet('{store.replace(chr(92), '/')}')
        ORDER BY 1, 2, 3
    """)

    # R2 before T0, the self-hosted blob store after it - never local files
    csv_out = _blob.csv_store(a.bucket) if (a.bucket and not a.dry_run) else None
    pool = ThreadPoolExecutor(max_workers=a.threads) if csv_out else None
    futures = []

    def put(key: str, body: bytes):
        # PLAIN at rest, as this tool always stored it (R1206: gzip changes what the worker serves)
        if not _derive._put_with_retry(csv_out, key, body, plain=True):
            raise RuntimeError(f"PUT failed (refused at once, or {_derive.PUT_TRIES} tries used up - see the line above)")

    n_tables = n_rows = n_put = errors = 0
    sampled = 0
    cur_tbl, rows = None, []
    t0 = time.time()

    def flush():
        nonlocal n_tables, n_put, sampled, errors
        if cur_tbl is None:
            return
        n_tables += 1
        cid = f"{SOURCE}:{cur_tbl}"
        body = csv_bytes(rows)
        if a.sample and sampled < a.sample:
            sample_dir = os.path.join(ROOT, "logs", "derive_samples", "imts_tables")
            os.makedirs(sample_dir, exist_ok=True)
            fn = os.path.join(sample_dir, cur_tbl.replace(":", "_") + ".csv")
            open(fn, "wb").write(body)
            sampled += 1
        if a.dry_run:
            if n_tables <= 3:
                print(f"  would PUT series/{urllib.parse.quote(cid, safe='')}.csv "
                      f"({len(body):,} B, {len(rows):,} rows)")
        elif csv_out:
            futures.append(pool.submit(put,
                                       f"series/{urllib.parse.quote(cid, safe='')}.csv",
                                       body))

    while True:
        batch = cur.fetchmany(200_000)
        if not batch:
            break
        for tbl, key, d, v in batch:
            if tbl != cur_tbl:
                flush()
                cur_tbl, rows = tbl, []
            rows.append((key, d, v))
            n_rows += 1
    flush()

    if pool:
        for f in futures:
            try:
                f.result()
                n_put += 1
            except Exception as e:                               # noqa: BLE001
                errors += 1
                if errors <= 3:
                    print(f"  PUT failed: {type(e).__name__} {str(e)[:80]}")
        pool.shutdown()

    print(f"done: {n_tables:,} tables / {n_rows:,} rows in {time.time()-t0:.0f}s"
          + (f", put {n_put:,}, errors {errors}" if csv_out else " (no upload)"))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
