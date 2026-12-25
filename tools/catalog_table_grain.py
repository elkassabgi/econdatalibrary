#!/usr/bin/env python3
"""Catalogue a FILE-GRAIN source at TABLE grain: one catalog row per store file.

WHY THIS EXISTS. tools/catalog_complete.py catalogues at series-key grain — one row per
distinct key. That is right for a source whose keys are the thing users ask for, and wrong
for cbs_nl and gus_dbw: cbs_nl holds 9,063,913,608 rows across 5,156 tables, so series grain
would put billions of rows into a 9 GB catalogue. Both sources are registered file-grain in
clients/python/econdl/_resolve.py (`_resolve_file_grain`), meaning one catalog id IS one
store file and the rows inside carry dimension-only keys. The catalogue must match that
grain or the ids it lists will not resolve.

This is the same decision imf_imts_direct made ("2,937 table rows serve 472,234 partner
series") and for the same reason: the catalogue is a finding aid, not a copy of the store.

TITLES ARE THE PUBLISHER'S, NOT INVENTED. cbs_nl titles come from CBS's own OData catalogue
(opendata.cbs.nl/ODataCatalog/Tables), cached to data/_cbs_titles.json. A table with no
published title keeps its native id rather than a guess.

DATES ARE MEASURED from each parquet's obs_date column statistics — footer metadata only, no
data read. A file whose statistics are absent gets NULL dates rather than a fabricated range.

--apply writes; without it this prints what it would do and changes nothing.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys

import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import crawl_out  # noqa: E402
from core.store_files import is_working_file  # noqa: E402
from core import catalog_path  # noqa: E402 - the one catalogue resolver (plan step 1)
from tools.derive_one import MAX_ROWS          # noqa: E402  the ceiling has ONE home (R469)
STORE = os.path.join(ROOT, "data", "clean_full")

# `_live` is the freeze-and-forward LIVE HALF of an already-catalogued table, not a new
# table. It carries the same native id as its frozen sibling, so walking into it would
# catalogue every partitioned table a second time under an id that already exists - and
# `series` is INSERT OR IGNORE while `series_fts` has no unique constraint, which is
# exactly the mismatch that put 8.00 copies of every boc series in the live index.
# The loaders' working files are left out by the one rule in core/store_files.py.
_EXCL_DIRS = {"_live"}

# source -> (licence id, title-map file or None, id builder)
SOURCES = {
    "cbs_nl":  ("cc-by-4.0",   "data/_cbs_titles.json"),
    "gus_dbw": ("gus-pl-open", "data/_gus_titles.json"),
    # ilo: CC BY 4.0 (ILO organization-wide grant, DATABASE_LICENSES_VERBATIM 2026-08-24).
    # No title map - the SDMX dataflow id IS the published name, so it stands as the title.
    "ilo": ("cc-by-4.0", "data/_ilo_titles.json"),
}


def _marks_folder(source: str) -> str:
    """The folder where the crawler of the source keeps its marks now; for another source, its folder in the store."""
    own = os.path.normcase(os.path.abspath(STORE)) == os.path.normcase(os.path.abspath(crawl_out.STORE_ROOT))
    return crawl_out.out_dir(source) if own and source in crawl_out.JOBS else os.path.join(STORE, source)


def titles_of(source: str, folder: str | None = None) -> dict:
    """{table: the publisher's title}. A crawler's own _titles.json (cbs_nl writes it from CBS's list in every round) is
    newer than the map under data/, which was made once by hand."""
    titles = {}
    for p in (os.path.join(ROOT, (SOURCES[source][1] or "").replace("/", os.sep)),
              os.path.join(folder or _marks_folder(source), "_titles.json")):
        if os.path.isfile(p):
            with open(p, encoding="utf-8") as fh:
                titles.update(json.load(fh))
    return titles


def _tables(source: str):
    """(table_id, abs_path) for every REAL table file of this source."""
    root = os.path.join(STORE, source)
    out = []
    for dp, _dirs, files in os.walk(root):
        rel = os.path.relpath(dp, root).replace(os.sep, "/")
        if _EXCL_DIRS.intersection(rel.split("/")):
            continue
        for fn in files:
            if not fn.endswith(".parquet"):
                continue
            if fn.endswith("__series.parquet") or is_working_file(os.path.join(dp, fn), root):
                continue
            out.append((fn[:-len(".parquet")], os.path.join(dp, fn)))
    return sorted(out)


def _num_rows(path: str):
    """Rows in this table, from footer metadata only. None when it cannot be established -
    an unknown size must not silently pass a ceiling check, and it must not block a table
    that would otherwise catalogue, so the caller treats None as "no opinion"."""
    try:
        return pq.read_metadata(path).num_rows
    except Exception:                                   # noqa: BLE001
        return None

def _date_range(path: str):
    """(min, max) of obs_date from column statistics — footer only, no data read."""
    try:
        md = pq.read_metadata(path)
        idx = md.schema.names.index("obs_date") if "obs_date" in md.schema.names else None
        if idx is None:
            return None, None
        lo = hi = None
        for rg in range(md.num_row_groups):
            st = md.row_group(rg).column(idx).statistics
            if st is None or not st.has_min_max:
                continue
            a, b = str(st.min)[:10], str(st.max)[:10]
            lo = a if lo is None or a < lo else lo
            hi = b if hi is None or b > hi else hi
        return lo, hi
    except Exception:
        return None, None


def _served_tables(source: str):
    """The tables of a LOCALLY CRAWLED source whose files users can get, or None for any other source (its store is
    published by the updater). On 2026-09-02 this tool listed 105 cbs_nl tables from the local folder and no step sent
    their parquets: they stood in the catalogue without a file until 2026-12-23. The listing raises on an error."""
    from updater.orchestrate import FIRSTPASS_DIRS                   # noqa: PLC0415
    if source not in FIRSTPASS_DIRS:
        return None
    from core import cutover                                          # noqa: PLC0415
    from updater import blob                                          # noqa: PLC0415
    pre = f"series/{source}%3A"
    if cutover.is_cut_over():                                         # the local parquet store is the served one
        return {k[len(pre):-len(".csv")] for k in blob.csv_store().list_keys(pre) if k.endswith(".csv")}
    r2 = blob.R2Blob(write=False)
    csvs = {k[len(pre):-len(".csv")] for k in r2.list_keys(pre) if k.endswith(".csv")}
    root = f"clean_full/{source}/"
    return csvs & {k[len(root):-len(".parquet")] for k in r2.list_keys(root) if k.endswith(".parquet")}


DEFECTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flowgrain_known_store_defects.txt")


MADE_UP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cbs_x_code_tables.json")


def named_defects() -> set:
    """The ids of DEFECTS. A missing file raises: nothing is written unguarded."""
    with open(DEFECTS, encoding="utf-8") as fh:
        return {ln.split("\t", 1)[0].strip() for ln in fh if ln.strip() and not ln.startswith("#")}


def is_repaired(sid: str, rule: str | None) -> bool:
    """Was this table of MADE_UP published from a file of the date rule that repairs it? Then the reason why it stands in
    DEFECTS is gone, and its dates are right before a person takes the name off."""
    with open(MADE_UP, encoding="utf-8") as fh:
        doc = json.load(fh)
    src, _, tid = sid.partition(":")
    return src == "cbs_nl" and tid in doc["tables"] and (rule or "") >= doc["rule"]


def refresh_dates(con, sources, path: str, apply: bool) -> int:
    """Set start_date/end_date of catalogued tables from the dates.tsv of tools/publish_local_crawl.py, which
    holds the dates of files it published and read back. Two empty dates mean that no row of the table has a date: both
    become NULL, so that a wrong old range does not stay public. Rows are INSERT OR IGNORE below, so a table's public dates
    otherwise stay those of the day it was listed. Prints the ids for `core/sync_catalog_d1.py --ids-file`.

    No date is written for an id of tools/flowgrain_known_store_defects.txt: its stored range is itself wrong - unless the
    fourth column says that the published file was made by the date rule that repairs it (is_repaired). Take a name off that
    list only after its table was crawled again and published."""
    named = named_defects()
    changed = []
    with open(path, encoding="utf-8") as fh:
        for ln in fh:
            if not ln.strip():
                continue
            sid, lo, hi, *rule = ln.rstrip("\n").split("\t")
            none = lo == hi == ""
            if sid.split(":", 1)[0] not in sources or lo > hi \
                    or len(rule) > 1 or not (none or all(re.fullmatch(r"\d{4}-\d\d-\d\d", x) for x in (lo, hi))):
                raise SystemExit(f"--dates-from: bad line {ln!r}; nothing written")
            if sid in named and not is_repaired(sid, rule[0] if rule else None):
                print(f"  {sid}: REFUSED {lo}..{hi}: named in {os.path.basename(DEFECTS)}")
                continue
            lo, hi = (None, None) if none else (lo, hi)
            row = con.execute("SELECT start_date, end_date FROM series WHERE series_id=?", (sid,)).fetchone()
            if row is None:
                print(f"  {sid}: not catalogued")
            elif tuple(row) != (lo, hi):
                changed.append((lo, hi, sid))
                print(f"  {sid}: {row[0]}..{row[1]} -> {lo}..{hi}")
    if apply and changed:
        con.executemany("UPDATE series SET start_date=?, end_date=? WHERE series_id=?", changed)
        con.commit()
        with open(path + ".ids", "w", encoding="utf-8", newline="\n") as fh:
            fh.writelines(s + "\n" for _lo, _hi, s in changed)
        print(f"  ids for core/sync_catalog_d1.py --ids-file: {path}.ids")
    print(f"  dates {'changed' if apply else 'that would change'}: {len(changed):,}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("sources", nargs="+", choices=sorted(SOURCES))
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dates-from", help="only refresh the dates of the tables in this file; no table is added")
    ap.add_argument("--exclude-from", help="a file with one table id per line that is not listed, although a file is served")
    ap.add_argument("--titles-folder", help="the crawler's folder of the ONE source, if it is not the store's (its _titles.json is read)")
    a = ap.parse_args(argv)

    con = catalog_path.connect(write=True, timeout=180)
    con.execute("PRAGMA busy_timeout=180000")
    if a.dates_from:
        try:
            return refresh_dates(con, set(a.sources), a.dates_from, a.apply)
        finally:
            con.close()
    total_new = 0
    barred = set()
    if a.exclude_from:                                                # a missing file raises: nothing is listed unguarded
        with open(a.exclude_from, encoding="utf-8") as fh:
            barred = {ln.strip() for ln in fh if ln.strip()}

    for src in a.sources:
        lic, title_file = SOURCES[src]
        have_lic = con.execute("SELECT COUNT(*) FROM license WHERE license_id=?", (lic,)).fetchone()[0]
        if not have_lic:
            print(f"  {src}: licence {lic!r} has NO row in the license table — record its "
                  f"terms before cataloguing. Refusing.")
            return 2
        titles = titles_of(src, a.titles_folder)
        if title_file and not titles:
            print(f"  {src}: title map {title_file} missing — ids will be their own titles.")

        tables = _tables(src)
        existing = {r[0] for r in con.execute(
            "SELECT series_id FROM series WHERE source_id=?", (src,))}
        rows, skipped, oversized, unserved = [], 0, [], []
        served = _served_tables(src)
        for tid, path in tables:
            sid = f"{src}:{tid}"
            if sid in existing:
                skipped += 1
                continue
            if tid in barred:
                print(f"  {sid}: NOT listed: a person took it out or forbade it")
                continue
            # THE SIZE CEILING IS THE DERIVE'S OWN, IMPORTED (R469, R658). Two cbs_nl
            # tables are deliberately not listed by the worker - 37824 at 1,886,692,500 rows
            # and 37731 at 1,056,918,900, about 360 GB and 200 GB as single CSVs - and
            # api/worker/src/util.ts states the rule: "Nothing here lists what it cannot
            # deliver." Hard-coding those two ids here is precisely the drift R469 records,
            # because the ceiling would then live in two places and one of them would move.
            n_rows = _num_rows(path)
            if n_rows is not None and n_rows > MAX_ROWS:
                oversized.append((tid, n_rows))
                continue
            if served is not None and tid not in served:
                unserved.append(tid)
                continue
            lo, hi = _date_range(path)
            rows.append((sid, src, titles.get(tid, tid), None, None, None, None, lic, lo, hi, None, "{}"))
        if unserved:
            print(f"  {src:9} NOT LISTED {len(unserved)} table(s) that are only on this machine - publish them first "
                  f"(tools/publish_local_crawl.py --new-tables): {unserved[:10]}")
        if oversized:
            print(f"  {src:9} EXCLUDED {len(oversized)} table(s) over the derive's "
                  f"{MAX_ROWS:,}-row ceiling - a CSV that cannot be delivered must not be "
                  f"listed: {[(t, f'{n:,}') for t, n in sorted(oversized, key=lambda x: -x[1])][:4]}")
        print(f"  {src:9} tables={len(tables):>6,}  already catalogued={skipped:>6,}  "
              f"to insert={len(rows):>6,}  licence={lic}"
              + (f"  titled={sum(1 for t,_ in tables if t in titles):,}" if titles else ""))
        if rows[:1]:
            r = rows[0]
            print(f"            e.g. {r[0]}  title={r[2][:58]!r}  dates={r[8]}..{r[9]}")
        if a.apply and rows:
            con.executemany(
                "INSERT OR IGNORE INTO series (series_id,source_id,title,frequency,unit,"
                "geography,category,license_id,start_date,end_date,last_updated,metadata) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            try:
                # DELETE FIRST. `series` above is INSERT OR IGNORE, but an FTS5 virtual table
                # has NO unique constraint, so OR IGNORE has no equivalent here: an id that
                # `series` ignores still gets a SECOND row in the index. That mismatch is the
                # shape that put 8.00 copies of every boc series in the live index.
                con.executemany("DELETE FROM series_fts WHERE series_id=?",
                                [(r[0],) for r in rows])
                con.executemany("INSERT INTO series_fts(series_id,title,geography) VALUES (?,?,?)",
                                [(r[0], r[2], None) for r in rows])
            except sqlite3.OperationalError as e:
                # FAIL OPEN WAS THE DEFECT (R654). A swallowed index write leaves the id in
                # `series` and absent from `series_fts`: it exists, resolves, and cannot be
                # FOUND by its published name - the state the 164,705-series title repair
                # existed to undo, and R487's shape exactly. Then commit() ran and the line
                # below announced success. A catalogue with no FTS table at all is the one
                # legitimate case and is reported rather than raised; everything else is a
                # real failure and must stop the run.
                if "no such table" in str(e).lower():
                    print(f"            -> NOTE: no series_fts table in this catalogue; "
                          f"{len(rows):,} series rows written with NO search index. They "
                          f"resolve by id and cannot be found by name until it is built.")
                else:
                    con.rollback()
                    raise
            con.commit()
            print(f"            -> inserted {len(rows):,} rows")
        total_new += len(rows)

    if not a.apply:
        print(f"\n  DRY RUN — {total_new:,} rows would be inserted. Re-run with --apply.")
    con.close()
    return 0


if __name__ == "__main__":
    with catalog_path.write_session():   # after T0: the single-writer lock
        sys.exit(main())
