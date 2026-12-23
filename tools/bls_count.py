"""Count the stored bls surveys, READ-ONLY: series, rows, dates, periods and id-prefix sizes, and a proposed grain. Also:
stored rows without a value or a date, series that do not begin with the name of their file (must be 0: a public id is
found in its file by its first two letters), and the rows and last date of each of the 9 public series.

  python tools/bls_count.py --data ROOT --out DIR            the plan: prints every path it would open, opens none
  python tools/bls_count.py --data ROOT --out DIR --run      counts them

EVERY PATH IT TOUCHES:
  lists   ROOT/bls                                 names only, one level
  opens   ROOT/bls/<two characters>.parquet        read-only, by DuckDB, one at a time, at the path that
                                                   econdl._resolve gives for "bls:table:<survey>" (the serving code)
  tests   ROOT/bls/_live/<two characters>.parquet  only whether it exists (the resolver); if one does, the tool stops
  tests   each --stop-if path                      only whether it exists, before each survey; it is never opened
  writes  DIR/count.json, DIR/grain_proposed.json  after EACH survey ("complete": false until the last one), through a
                                                   .tmp file beside them; DIR/duck/ (DuckDB's temporary files)
It opens no catalogue, no state file, no lock file, no key and no network connection. ROOT has no default: the caller
names the data that is read. DIR inside ROOT is refused.

A person copies the proposal to tools/bls_grain.json. No tool edits that file: a grain that follows the size of a
survey would change public ids."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
from econdl import _bls_ids as ids  # noqa: E402
from econdl import _resolve  # noqa: E402

# The proposal rule. CHOSEN, not measured: change them here if the counts say otherwise.
SERIES_MAX = 150_000            # a survey with at most this many series can be single series ...
SERIES_MIN_ROWS = 4             # ... if a series has at least this many rows on average (else it is a cross-section)
PART_MAX_ROWS = 500_000         # the largest table part, the bound that ilostat and statcan use
FORCE_SERIES = ("cu", "cw", "wp", "ce", "ln", "jt", "pr")      # the coordinator's decision of 2026-12-23
FORCE_SERIES_MAX = 1_000_000    # above this even a forced survey is only proposed with a warning
# A survey above SERIES_MAX can still have single series for its best-known part (decision of 2026-12-23 for la):
# states (ST) and metropolitan areas (MT), not adjusted (U) and adjusted (S). The area letters are from memory of
# BLS's area codes; count.json lists the heads that exist ("heads5"), so a wrong one shows as 0 series.
SINGLE_HEADS = {"la": ["LAUST", "LASST", "LAUMT", "LASMT"]}
# the 9 series that the catalogue lists today (connectors/bls/connector.py; a test holds the two equal)
PUBLIC_9 = ("CUUR0000SA0", "CUUR0000SA0L1E", "LNS14000000", "LNS11300000", "LNS12000000", "LNS13000000",
            "CES0000000001", "CES0500000003", "CES0500000002")
NO_VALUE = "(value IS NULL OR isnan(value))"
NO_DATE = "(obs_date IS NULL OR trim(CAST(obs_date AS VARCHAR)) = '')"
BAD_DATE = f"(NOT {NO_DATE} AND TRY_CAST(obs_date AS DATE) IS NULL)"
SERVED = "(value IS NOT NULL AND NOT isnan(value) AND TRY_CAST(obs_date AS DATE) IS NOT NULL)"


def q(path: str) -> str:
    return "'" + path.replace("\\", "/").replace("'", "''") + "'"


def survey_paths(root: str) -> dict:
    """{survey: file} of ROOT/bls, each path from the resolver that serves the data."""
    out = {}
    for name in sorted(os.listdir(os.path.join(root, "bls"))):
        m = re.fullmatch(r"([a-z0-9]{2})\.parquet", name)
        if m:
            p = _resolve.resolve("bls:" + ids.table_id(m.group(1)), root).parquet_path
            if not isinstance(p, str):
                raise SystemExit(f"{m.group(1)}: the resolver gives more than one file; this tool counts one: {p}")
            out[m.group(1)] = p
    return out


def duck(tmp: str, mem: str = "8GB", threads: int = 4):
    import duckdb                                                        # noqa: PLC0415
    os.makedirs(tmp, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{mem}'; SET threads={int(threads)}; SET preserve_insertion_order=false")
    con.execute(f"SET temp_directory={q(tmp)}")
    return con


def count_survey(con, sv: str, path: str, max_len: int = 14) -> dict:
    """Facts of one survey file. series and rows count what would be SERVED (a value and a date)."""
    f = q(path)
    con.execute("CREATE OR REPLACE TEMP TABLE s AS SELECT series_id, count(*) AS n, "
                f"min(TRY_CAST(obs_date AS DATE)) AS a, max(TRY_CAST(obs_date AS DATE)) AS b FROM read_parquet({f}) "
                f"WHERE {SERVED} GROUP BY series_id")
    n_series, n_rows, a, b = con.execute("SELECT count(*), coalesce(sum(n),0), min(a), max(b) FROM s").fetchone()
    periods = dict(con.execute(f"SELECT period, count(*) FROM read_parquet({f}) GROUP BY 1 ORDER BY 1").fetchall())
    foreign = f"lower(left(series_id,2)) IS DISTINCT FROM '{sv}'"
    empty = dict(zip(("no_value", "no_date", "unreadable_date", "no_value_or_date", "no_series_id", "foreign_series",
                      "foreign_example"), con.execute(
        f"SELECT count(*) FILTER (WHERE {NO_VALUE}), count(*) FILTER (WHERE {NO_DATE}), "
        f"count(*) FILTER (WHERE {BAD_DATE}), count(*) FILTER (WHERE {NO_VALUE} OR {NO_DATE} OR {BAD_DATE}), "
        f"count(*) FILTER (WHERE series_id IS NULL), count(DISTINCT series_id) FILTER (WHERE {foreign}), "
        f"min(series_id) FILTER (WHERE {foreign}) FROM read_parquet({f})").fetchone()))
    public = {k: {"rows": 0, "end": None, "periods": {}} for k in PUBLIC_9 if ids.survey_of(k) == sv}
    if public:
        for k, p, n, last in con.execute(
                f"SELECT series_id, period, count(*), max(TRY_CAST(obs_date AS DATE)) FROM read_parquet({f}) "
                f"WHERE {SERVED} AND series_id IN ({','.join(q(k) for k in public)}) GROUP BY 1, 2 ORDER BY 1, 2"
                ).fetchall():
            e = public[k]
            e["rows"] += n
            e["end"] = max(str(last), e["end"] or "")
            e["periods"][p] = {"rows": n, "end": str(last)}
    parts = {}
    if n_rows > PART_MAX_ROWS:
        for k in range(2, max_len + 1):
            n, big = con.execute(f"SELECT count(*), max(r) FROM (SELECT sum(n) AS r FROM s GROUP BY left(series_id,{k}))"
                                 ).fetchone()
            parts[k] = [n, int(big)]
            if big <= PART_MAX_ROWS:
                break
    c = {"series": n_series, "rows": int(n_rows), "stored_rows": sum(periods.values()), "start": str(a), "end": str(b),
         "periods": periods, "parts": parts, "parquet_bytes": os.path.getsize(path), **empty}
    if public:
        c["public"] = public
    if sv in SINGLE_HEADS:
        c["heads5"] = dict(con.execute("SELECT left(series_id,5), count(*) FROM s GROUP BY 1 ORDER BY 1").fetchall())
    return c


def propose(sv: str, c: dict) -> dict:
    """The grain that the rule gives; `units` = catalogue rows = CSV files."""
    has_avg = any(p in c["periods"] for p in ("M13", "Q05", "S03")) or \
        len({ids._RANK_OF.get(p) for p in c["periods"]}) > 1       # at most one unit too many for a survey
    small = c["series"] <= SERIES_MAX and c["rows"] >= SERIES_MIN_ROWS * max(1, c["series"])
    if sv in FORCE_SERIES or small:
        e = {"grain": "series", "units": c["series"] + int(has_avg)}
        if c["series"] > FORCE_SERIES_MAX:
            e["warning"] = f"{c['series']:,} series: too many for single rows, decide by hand"
        return e
    if c["rows"] <= PART_MAX_ROWS:
        return {"grain": "table", "prefix": 0, "units": 1}
    k = max(c["parts"])
    n, big = c["parts"][k]
    e = {"grain": "table", "prefix": k, "units": n}
    if big > PART_MAX_ROWS:
        e["warning"] = f"largest part {big:,} rows at prefix {k}"
    if sv in SINGLE_HEADS:
        e["single"] = SINGLE_HEADS[sv]
        singles = [c["heads5"].get(h, 0) for h in e["single"]]
        e["units"] += sum(singles)
        if 0 in singles or sum(singles) > SERIES_MAX:
            e["warning"] = f"single series for each head {dict(zip(e['single'], singles))}: decide by hand"
    return e


def save(out: str, counts: dict, complete: bool) -> dict:
    prop = {sv: propose(sv, c) for sv, c in counts.items()}
    total = {"surveys": len(counts), "series": sum(c["series"] for c in counts.values()),
             "rows": sum(c["rows"] for c in counts.values()), "units": sum(p["units"] for p in prop.values()),
             "parquet_bytes": sum(c["parquet_bytes"] for c in counts.values()),
             **{k: sum(c[k] for c in counts.values())
                for k in ("stored_rows", "no_value", "no_date", "unreadable_date", "no_value_or_date", "no_series_id",
                          "foreign_series")}}
    utc = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    for name, obj in (("count.json", {"utc": utc, "complete": complete, "total": total, "surveys": counts}),
                      ("grain_proposed.json", {"complete": complete, "surveys": prop})):
        p = os.path.join(out, name)
        with open(p + ".tmp", "w", encoding="utf-8") as fh:
            json.dump(obj, fh, indent=1)
        os.replace(p + ".tmp", p)                  # a kill in the middle leaves the last whole file
    return total


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="the folder that holds bls/ (never guessed)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--only", type=lambda s: set(s.split(",")), help="surveys, comma separated")
    ap.add_argument("--stop-if", action="append", default=[], help="stop before the next survey when this path exists")
    ap.add_argument("--run", action="store_true", help="count; without it only the plan is printed")
    a = ap.parse_args(argv)
    root, out = os.path.realpath(a.data), os.path.realpath(a.out)
    if os.path.normcase(out + os.sep).startswith(os.path.normcase(root + os.sep)):
        raise SystemExit("--out is inside --data: refused, this tool never writes beside the data")
    paths = {sv: p for sv, p in survey_paths(a.data).items() if not a.only or sv in a.only}
    for p in paths.values():
        print(f"{'opens' if a.run else 'would open'}\t{p}", flush=True)
    if not a.run:
        return 0
    os.makedirs(out, exist_ok=True)
    con, counts = duck(os.path.join(out, "duck")), {}
    for sv, p in paths.items():
        if any(os.path.exists(s) for s in a.stop_if):
            save(out, counts, False)
            print(f"STOPPED before {sv}: the window is closed. {len(counts)} of {len(paths)} surveys counted", flush=True)
            return 9
        t = time.time()
        c = counts[sv] = count_survey(con, sv, p)
        save(out, counts, len(counts) == len(paths))
        print(f"{sv}\t{c['series']:,} series\t{c['rows']:,} rows\t{c['no_value_or_date']:,} stored rows without a value "
              f"or a date\t{c['foreign_series']:,} foreign series\t{propose(sv, c)}\t{time.time() - t:.0f} s", flush=True)
    print("TOTAL", json.dumps(save(out, counts, True)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
