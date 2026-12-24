"""Build the BEA Regional tables from BEA's zip files into a NEW, EMPTY folder. It changes no store, catalogue or website.

    python tools/build_bea_regional.py --zips FOLDER --out NEW [--old COPIES] [--only TABLE ...]

NEW gets <table>.parquet (series_key, obs_date, value, value_note), _series/<table>.parquet (the names for the titles) and, only
when every table was built, _build.json: for each table lines, periods, series, rows, release, sha256 of the file.

--old COPIES: copies of the stored files, with the older key '<LineCode>:<GeoFips>'. Each stored row is looked up in the new
table, and the counts are printed and kept in _build.json: same, empty now, a number now, other number, not in the new table.
A stored table that has no new one is named.

EXIT CODE: 0 = all tables. 1 = a table was refused, or the tables in the zips are not the EXPECTED ones (nothing is built). 4 = --only: a part, no _build.json."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pyarrow.parquet as pq  # noqa: E402

from core import bea_regional as R  # noqa: E402


def sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def compare(old_path: str, new_path: str, table: str) -> dict:
    """The stored rows of a table against the new ones. A difference of less than 1 in 10 million is the same number."""
    import duckdb                                                        # noqa: PLC0415
    con = duckdb.connect()
    try:
        q = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE n.series_key IS NULL), "
            "count(*) FILTER (WHERE n.series_key IS NOT NULL AND n.value IS NULL AND o.value IS NOT NULL), "
            "count(*) FILTER (WHERE n.value IS NULL AND o.value <> 0 AND n.series_key IS NOT NULL), "
            "count(*) FILTER (WHERE n.value IS NOT NULL AND o.value IS NULL), "
            "count(*) FILTER (WHERE abs(n.value - o.value) > 1e-7 * greatest(abs(n.value), abs(o.value))) "
            "FROM read_parquet(?) o LEFT JOIN read_parquet(?) n "
            "ON n.series_key = ? || ':' || o.series_key AND n.obs_date = o.obs_date", [old_path, new_path, table]).fetchone()
    finally:
        con.close()
    stored, absent, empty, empty_nonzero, number, other = map(int, q)
    return {"stored": stored, "same": stored - absent - empty - number - other, "other_number": other, "empty_now": empty,
            "empty_now_was_not_zero": empty_nonzero, "number_now": number, "not_in_new": absent}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--zips", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--old")
    ap.add_argument("--only", nargs="*")
    a = ap.parse_args(argv)
    where = R.tables(a.zips)
    if not where:
        sys.exit(f"no table in {a.zips}")
    if a.only is not None:
        lost = sorted(set(a.only) - set(where))
        if lost or not a.only:
            sys.exit(f"--only: not in the zips: {lost}")
        where = {t: where[t] for t in where if t in a.only}
    elif set(where) != R.EXPECTED:
        print(f"NOTHING BUILT: not in the zips: {sorted(R.EXPECTED - set(where))}; not expected: {sorted(set(where) - R.EXPECTED)}")
        return 1
    if a.old:
        gone = sorted(f[:-8] for f in os.listdir(a.old) if f.endswith(".parquet") and f[:-8] not in where)
        print(f"stored tables without a new one: {gone}", flush=True)
    os.makedirs(os.path.join(a.out, "_series"), exist_ok=True)
    if os.listdir(a.out) != ["_series"] or os.listdir(os.path.join(a.out, "_series")):
        sys.exit(f"--out {a.out} is not empty")
    done, refused = {}, []
    for t in sorted(where):
        try:
            d = R.read_table(*where[t])
        except R.BadTable as e:
            refused.append(t)
            print(f"REFUSED {t}: {e}", flush=True)
            continue
        path = os.path.join(a.out, t + ".parquet")
        pq.write_table(d["rows"], path, compression="zstd")
        pq.write_table(d["series"], os.path.join(a.out, "_series", t + ".parquet"), compression="zstd")
        done[t] = {"lines": d["lines"], "periods": d["periods"], "series": d["series"].num_rows, "rows": d["rows"].num_rows,
                   "no_number": d["no_number"], "marks": d["rows"].column("value").null_count, "title": d["title"],
                   "release": d["release"], "sha256": sha256(path)}
        old = os.path.join(a.old, t + ".parquet") if a.old else None
        if old and os.path.exists(old):
            done[t]["old"] = compare(old, path, t)
        print(t, {k: v for k, v in done[t].items() if k not in ("sha256", "title")}, flush=True)
    print(f"tables {len(where)}, built {len(done)}, refused {refused}; series {sum(x['series'] for x in done.values()):,}, "
          f"rows {sum(x['rows'] for x in done.values()):,}")
    if refused:
        return 1
    if a.only is not None:
        return 4
    with open(os.path.join(a.out, "_build.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(done, f, indent=1, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
