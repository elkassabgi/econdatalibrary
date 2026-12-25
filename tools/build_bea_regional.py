"""Build the BEA Regional tables from BEA's zip files into a NEW, EMPTY folder. It changes no store, catalogue or website.

    python tools/build_bea_regional.py --zips FOLDER --out NEW [--old COPIES --old-day YYYY-MM-DD [--keep-stored TABLE ...]]
                                       [--not-stored TABLE ...] [--only TABLE ...]

NEW gets <table>.parquet (series_key, obs_date, value, value_note), _series/<table>.parquet (the names for the titles) and, only
when every table was built, _build.json: for each table lines, periods, series, rows, release, sha256 of the file.

--old COPIES: copies of the stored files, with the older key '<LineCode>:<GeoFips>'. Each stored row is looked up in the new
table, and the counts are printed and kept in _build.json: same, empty now, a number now, other number, not in the new table.
A stored table that has no new one is named.
--old-day: the day on which the stored files were read from BEA. BEA does not make every zip again: on 2026-12-24 the zips of
the 19 PRGDP tables were of July 2024 and those of TASUMMARY1 and 2 of November 2024, and the stored rows were newer (they
have 2023). A table whose zip was released before that day AND that would lose or change a stored number other than 0 is an
OLDER EDITION: it goes to _older/ and never to NEW, and the build fails with its name. --keep-stored names the tables for which
that is known: the stored table stays, as a whole. Two editions are never mixed in one table.
A table without a stored copy was not compared: nobody knows if its zip is older. The build fails and names it, also when there
is no --old at all. --not-stored names the tables that the store really does not have; _build.json marks them "compared": false.

EXIT CODE: 0 = all tables. 1 = a table was refused, or is an older edition and not in --keep-stored, or was not compared and is not in --not-stored, or the tables in the zips are not the EXPECTED ones (nothing is built). 4 = --only: a part, no _build.json."""
from __future__ import annotations

import argparse
import hashlib
import datetime as dt
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from core import bea_regional as R  # noqa: E402


def sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def released(text: str) -> "dt.date | None":
    """The day of a release text ('July 31, 2024.', 'December 2, 2026-- new statistics ...'); None = no day at its start."""
    m = re.match(r"([A-Z][a-z]+ [0-9]{1,2}, [0-9]{4})(?![0-9])", text)
    try:
        return dt.datetime.strptime(m[1], "%B %d, %Y").date() if m else None
    except ValueError:
        return None


def is_older(release: str, old: dict, old_day: dt.date) -> bool:
    """An older edition than the stored one? A release without a day counts as an old one."""
    day = released(release)
    return (day is None or day < old_day) and any(
        old[k] for k in ("other_number", "empty_now_was_not_zero", "number_now", "not_in_new_was_not_zero"))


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
            "count(*) FILTER (WHERE abs(n.value - o.value) > 1e-7 * greatest(abs(n.value), abs(o.value))), "
            "count(*) FILTER (WHERE n.series_key IS NULL AND o.value <> 0) "
            "FROM read_parquet(?) o LEFT JOIN read_parquet(?) n "
            "ON n.series_key = ? || ':' || o.series_key AND n.obs_date = o.obs_date", [old_path, new_path, table]).fetchone()
    finally:
        con.close()
    stored, absent, empty, empty_nonzero, number, other, absent_nonzero = map(int, q)
    return {"stored": stored, "same": stored - absent - empty - number - other, "other_number": other, "empty_now": empty,
            "empty_now_was_not_zero": empty_nonzero, "number_now": number, "not_in_new": absent,
            "not_in_new_was_not_zero": absent_nonzero}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--zips", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--old")
    ap.add_argument("--old-day", type=dt.date.fromisoformat)
    ap.add_argument("--keep-stored", nargs="*", default=[])
    ap.add_argument("--not-stored", nargs="*", default=[])
    ap.add_argument("--only", nargs="*")
    a = ap.parse_args(argv)
    if (a.old is None) != (a.old_day is None) or (a.keep_stored and a.old is None):
        sys.exit("--old and --old-day belong together, and --keep-stored needs them")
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
    wrong = sorted((set(a.keep_stored) | set(a.not_stored)) - R.EXPECTED)
    wrong += [t for t in a.not_stored if a.old and os.path.exists(os.path.join(a.old, t + ".parquet"))]
    if wrong:
        sys.exit(f"--keep-stored or --not-stored: no such table, or it has a stored copy: {wrong}")
    if a.old:
        gone = sorted(f[:-8] for f in os.listdir(a.old) if f.endswith(".parquet") and f[:-8] not in where)
        print(f"stored tables without a new one: {gone}", flush=True)
    os.makedirs(os.path.join(a.out, "_series"), exist_ok=True)
    if os.listdir(a.out) != ["_series"] or os.listdir(os.path.join(a.out, "_series")):
        sys.exit(f"--out {a.out} is not empty")
    done, refused, older, alone = {}, [], [], []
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
        done[t]["compared"] = bool(old and os.path.exists(old))
        if not done[t]["compared"]:
            alone.append(t)
        else:
            done[t]["old"] = compare(old, path, t)
            done[t]["keep_stored"] = is_older(d["release"], done[t]["old"], a.old_day)
            if done[t]["keep_stored"]:
                older.append(t)
                for part in ("", "_series"):
                    os.makedirs(os.path.join(a.out, "_older", part), exist_ok=True)
                    os.replace(os.path.join(a.out, part, t + ".parquet"), os.path.join(a.out, "_older", part, t + ".parquet"))
                pq.write_table(pa.concat_tables([d["series"], d["silent"]]),    # the stored table keeps its numbers and needs a name for each
                               os.path.join(a.out, "_older", "_series", t + ".parquet"), compression="zstd")
        print(t, {k: v for k, v in done[t].items() if k not in ("sha256", "title")}, flush=True)
    print(f"tables {len(where)}, built {len(done)}, refused {refused}; series {sum(x['series'] for x in done.values()):,}, "
          f"rows {sum(x['rows'] for x in done.values()):,}")
    if older:
        print(f"older editions than the stored tables, not to be used ({len(older)}, now in _older/): {older}")
    unknown = sorted(set(older) - set(a.keep_stored))
    if unknown:
        print(f"STOPPED: older editions that --keep-stored does not name: {unknown}")
    silent = sorted(set(alone) - set(a.not_stored))
    if silent:
        print(f"STOPPED: not compared, no stored copy in {a.old or '(no --old)'}: {silent}")
    if refused or unknown or silent:
        return 1
    if a.only is not None:
        return 4
    with open(os.path.join(a.out, "_build.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(done, f, indent=1, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
