"""Materialize one CSV per DIP table (COUNTRY x FREQ x INDICATOR, key parts 2/4/5) to R2.

Contract identical to derive_pip_tables.py; table dims at MEASURED positions 2/4/5 of the
5-part key (counterpart economy first, DV_TYPE at 3):
    header series_id,obs_date,value · series_id column = the native 5-part store key ·
    rows sorted (series_id, obs_date) · key series/<urlencode(catalog_id)>.csv
One sorted DuckDB pass cuts table boundaries in stream order (R88/R169). Reads the LOCAL
mirror; INERT until the worker flip.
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

SOURCE = "imf_dip_direct"
FLOW = "DIP"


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
    ap.add_argument("--threads", type=int, default=16)
    csv_proof.add_missing_ok(ap)
    a = ap.parse_args()

    import duckdb
    from updater import blob as _blob, derive as _derive     # the CSV store (plan step 1)
    from updater import config

    store = os.path.join(config.source_dir(SOURCE), f"{SOURCE}.parquet")
    if not os.path.exists(store):
        raise SystemExit(f"local mirror missing at {store} — pull from R2 first; a derive "
                         f"from nothing is indistinguishable from one with nothing to do")

    if a.bucket and not a.dry_run:
        csv_proof.refuse_missing([SOURCE], a.bucket, os.path.dirname(config.source_dir(SOURCE)), a.missing_here_ok)
    q = duckdb.connect()
    q.execute("PRAGMA threads=6")
    cur = q.execute(f"""
        SELECT 'DIP:' || split_part(series_key,'.',2) || '.' ||
               split_part(series_key,'.',4) || '.' ||
               split_part(series_key,'.',5)             AS tbl,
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
    cur_tbl, rows = None, []
    t0 = time.time()

    def flush():
        nonlocal n_tables
        if cur_tbl is None:
            return
        n_tables += 1
        cid = f"{SOURCE}:{cur_tbl}"
        body = csv_bytes(rows)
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
