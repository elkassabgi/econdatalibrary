"""Put the BEA Regional tables of tools/build_bea_regional.py in place of the stored ones: ONE ID FOR EACH BEA TABLE.

    old   bea:<line>:<area>            the rows of every table that has the line and the area, mixed
    new   bea:<table>:<line>:<area>    one table

THE STEPS, in this order. Each one can be started again; it goes on where it stopped.

    prepare    --build B --fetched F --old O --out P [--only T ...]    offline. The final tables, the catalogue rows and P/plan.json
    store      P    the 105 files of clean_full/bea/Regional; the old ones are kept in P/back with their sha256
    csvs       P    one public CSV for each new id
    rows       P    the new catalogue rows
    d1         P    the same rows as SQL for D1, one file set for each table, replayed before it is sent
    old-out    P --expect N    the old rows out of the catalogue and D1. They are saved first in P/back/old_rows.parquet.
                               Only when every table went through the four steps before. From here an old id answers 410

EVERY STEP AFTER prepare NEEDS --plan-sha (the sha256 that prepare printed) AND ONE OF
    --copy DIR   everything under DIR: DIR/clean_full, DIR/series, DIR/catalog.db; the SQL is written and never sent
    --live       the real store, the CSV store (updater/blob.py csv_store), the catalogue and D1. Only from the checkout whose
                 data these are. After the switch D1 is not used any more: d1 and old-out say so and send nothing

csvs, rows and d1 take --only T ... (a part of the tables; old-out always asks for all) and csvs takes --limit N. d1 asks D1
for its size before each table and refuses above --max-gb. All steps take --until and --stop-file.

WHAT prepare REFUSES, for the whole run: a key with two rows for one date; rows that are not of one kind (quarters or years);
an empty value without BEA's mark, or a mark with a number; an id without a name or with two; a table that is neither new nor kept.
Seven tables have no file at BEA; F has them from BEA's service (tools/fetch_bea_regional_api.py). A fetched table is refused when a
stored number other than 0 has no number there.
A KEPT table (BEA's file is older than the stored rows) keeps its numbers under the new form of the id. Its names come from BEA's
older file (B/_older/_series). That file also has marks: where it shows one, a stored 0 becomes that mark, and a line that has only marks there and only zeros here gives no series (docs/runbook/bea.md,
last_editions). No other stored value changes. A 0 of a year that the older file does not have can still be a mark of BEA.

A PLAN OF THE FOUR OTHER SETS (InputOutput, ITA, MNE, GDPbyIndustry) comes from tools/prepare_bea_four.py ("set": "four"). It goes
through the same steps. A file of it says its folder, its name and the first part of its ids; a file with store_only has no new series.

EXIT CODE: 0 = the step is done. Anything else = not done; the text says what is missing."""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from core import bea_regional as R                                                   # noqa: E402
from core import catalog_path                                                        # noqa: E402
from tools.build_bea_regional import compare, sha256                                # noqa: E402
from tools.derive_csv_bulk import _csv_bytes, csv_key                                # noqa: E402
from tools.fetch_bea_regional_api import TABLES as SAAC                              # noqa: E402

NO_FILE = frozenset(SAAC)
TABLES = R.EXPECTED | NO_FILE
COLS = ["series_id", "source_id", "title", "frequency", "unit", "geography", "category", "license_id", "start_date", "end_date",
        "last_updated", "metadata"]
OLD_ID = re.compile(r"bea:[0-9]+:[0-9]{5}")
QUARTERS = {(1, 1), (4, 1), (7, 1), (10, 1)}
CHUNK = 2000                                             # series between two marks of the csvs step
WORKERS = 64
ROW_BYTES = 1000                                          # of one new row in D1, with index and search. Measured: 752 in a fresh database
FTS_LIST = 80_000                                        # bytes of ids in one statement; D1 takes 100,000 for a statement
OLD_BLOCK = 20_000                                       # old ids for one FTS delete: each delete reads the whole index


class Refused(SystemExit):
    pass


def place_of(t: str, x: dict) -> str:
    """'<folder>/<file>.parquet' under clean_full/bea"""
    return f"{x.get('folder', 'Regional')}/{x.get('file', t)}.parquet"


def prefix_of(t: str, x: dict) -> str:
    """What all ids of this file begin with, without the ':'"""
    return x.get("prefix", f"bea:{t}")


def new_file(a, plan: dict, t: str) -> str:
    return os.path.join(a.plan, plan.get("files", "Regional"), t + ".parquet")


def with_series(plan: dict) -> dict:
    return {t: x for t, x in plan["tables"].items() if not x.get("store_only")}


# ---- prepare ------------------------------------------------------------------------------------------------------------
def check(table: str, rows: pa.Table, names: pa.Table) -> str:
    """The frequency, 'A' or 'Q'. Refused: everything that prepare names above."""
    key, day, val, note = (rows.column(c).combine_chunks() for c in ("series_key", "obs_date", "value", "value_note"))
    form = pc.match_substring_regex(key, rf"^{re.escape(table)}:[0-9]+:[0-9]{{5}}$")
    if not rows.num_rows or not pc.all(form).as_py():
        raise Refused(f"{table}: no rows, or a key of another table")
    pairs = pa.table({"k": key, "d": day}).group_by(["k", "d"]).aggregate([]).num_rows
    if pairs != rows.num_rows or day.null_count:
        raise Refused(f"{table}: {rows.num_rows - pairs:,} rows are a second row for a key and a date")
    days = {(d.month, d.day) for d in pc.unique(day).to_pylist()}
    if days != {(12, 31)} and not days <= QUARTERS:
        raise Refused(f"{table}: the dates are not all quarters or all years: {sorted(days)[:5]}")
    if pc.any(pc.invert(pc.is_finite(val))).as_py():
        raise Refused(f"{table}: a value is not a finite number")
    empty, marked = pc.is_null(val), pc.is_in(note, value_set=pa.array(R.NO_NUMBER))
    small = pc.fill_null(pc.equal(note, R.ROUNDS_TO_ZERO), False)
    if not pc.all(pc.equal(empty, marked)).as_py():
        raise Refused(f"{table}: an empty value without a mark of BEA, or a mark with a number")
    if pc.any(pc.and_(pc.is_valid(note), pc.invert(pc.or_(marked, small)))).as_py() or \
            pc.any(pc.and_(small, pc.invert(pc.fill_null(pc.equal(val, 0), False)))).as_py():
        raise Refused(f"{table}: a note that is not known, or (*) with another number than 0")
    ids, named = pc.unique(key), names.column("series_key").combine_chunks()
    if pc.unique(named).__len__() != len(named):
        raise Refused(f"{table}: an id with two names")
    lost = ids.filter(pc.invert(pc.is_in(ids, value_set=named)))
    if len(lost):
        raise Refused(f"{table}: {len(lost):,} ids without a name: {lost[:3].to_pylist()}")
    return "A" if days == {(12, 31)} else "Q"


def catalogue_rows(table: str, rows: pa.Table, names: pa.Table, freq: str) -> pa.Table:
    """The rows for the catalogue, sorted by id. The dates are those of the first and the last NUMBER, not of an empty cell.
    last_updated stays empty, so that the date of the last good pass of the source is shown: updater/strategies/fetchers/bea.py asks
    BEA about these files (a zip on each pass, the service at times, see _bea_rekeyed.py). A date here would stay when a new edition
    comes in."""
    num = rows.filter(pc.is_valid(rows.column("value"))).group_by("series_key").aggregate([("obs_date", "min"), ("obs_date", "max")])
    span = {k: (a, b) for k, a, b in zip(*(num.column(c).to_pylist() for c in ("series_key", "obs_date_min", "obs_date_max")))}
    out, have = [], set(pc.unique(rows.column("series_key")).to_pylist())
    for n in names.to_pylist():
        k = n["series_key"]
        if k not in have:
            continue                                     # a name of BEA's older file for a line that the store does not have
        if k not in span:
            raise Refused(f"{table}: {k} has no number")
        meta = {"table": table, "line": n["line_code"], "area": n["geo_fips"], **({"parents": n["parents"]} if n["parents"] else {})}
        out.append((f"bea:{k}", "bea", n["title"], freq, n["unit"], n["geo_name"], None, "us-public-domain",
                    span[k][0].isoformat(), span[k][1].isoformat(), None, json.dumps(meta, ensure_ascii=False)))
    out.sort()
    return pa.table({c: pa.array([r[i] for r in out], pa.string()) for i, c in enumerate(COLS)})


def as_stored(table: str, path: str, older: str, names: str) -> pa.Table:
    """A kept table with the table in its keys, and with the marks of BEA's older file in place of zeros."""
    import duckdb                                                                    # noqa: PLC0415
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE o AS SELECT ? || ':' || series_key AS k, obs_date AS d, value AS v FROM read_parquet(?)", [table, path])
        con.execute("CREATE TABLE m (k VARCHAR, d DATE, note VARCHAR)")
        con.execute("CREATE TABLE gone (k VARCHAR)")
        con.execute("INSERT INTO m SELECT series_key, obs_date, value_note FROM read_parquet(?) WHERE value IS NULL", [older])
        # a line that has a name in the older file and no number there: all its cells are marks
        con.execute("INSERT INTO gone SELECT k FROM o GROUP BY k HAVING bool_and(v = 0) AND k IN (SELECT series_key FROM read_parquet(?)) "
                    "AND k NOT IN (SELECT series_key FROM read_parquet(?))", [names, older])
        return con.execute("SELECT o.k AS series_key, o.d AS obs_date, CASE WHEN o.v = 0 AND m.note IS NOT NULL THEN NULL ELSE o.v END AS value, "
                           "CASE WHEN o.v = 0 THEN m.note END AS value_note FROM o LEFT JOIN m USING (k, d) WHERE o.k NOT IN (SELECT k FROM gone) "
                           "ORDER BY o.k, o.d").fetch_arrow_table().combine_chunks()
    finally:
        con.close()


def prepare(a) -> int:
    with open(os.path.join(a.build, "_build.json"), encoding="utf-8") as f:
        build = json.load(f)
    fetched = {}
    if a.fetched:
        with open(os.path.join(a.fetched, "_fetch.json"), encoding="utf-8") as f:
            fetched = json.load(f)
    want = sorted(set(a.only) if a.only else TABLES)
    if set(want) - TABLES:
        raise Refused(f"--only: no such table: {sorted(set(want) - TABLES)}")
    if os.path.exists(a.out) and os.listdir(a.out):
        raise Refused(f"--out {a.out} is not empty")
    for d in ("Regional", "rows"):
        os.makedirs(os.path.join(a.out, d))
    plan = {"part": bool(a.only), "tables": {}}
    for t in want:
        new, old = os.path.join(a.build, t + ".parquet"), os.path.join(a.old, t + ".parquet")
        if t not in (fetched if t in NO_FILE else build):
            raise Refused(f"{t}: not in {'--fetched' if t in NO_FILE else 'the build'}")
        kept = t not in NO_FILE and bool(build[t].get("keep_stored"))
        if kept:
            older, names = (os.path.join(a.build, "_older", d, t + ".parquet") for d in ("", "_series"))
            rows = as_stored(t, old, older, names)
        elif t in NO_FILE:
            new, names = (os.path.join(a.fetched, d, t + ".parquet") for d in ("", "_series"))
            if sha256(new) != fetched[t]["sha256"] or sha256(names) != fetched[t]["names_sha256"]:
                raise Refused(f"{t}: the file is not the one that was fetched")
            print(f"{t}: only marks {fetched[t]['only_marks']}, without rows {fetched[t]['no_rows']}", flush=True)
            lost = compare(old, new, t)
            if lost["not_in_new_was_not_zero"] or lost["empty_now_was_not_zero"]:
                raise Refused(f"{t}: stored numbers other than 0 have no number in the new table: {lost}")
            rows = pq.read_table(new)
        else:
            if sha256(new) != build[t]["sha256"]:
                raise Refused(f"{t}: the file is not the one of the build")
            rows, names = pq.read_table(new), os.path.join(a.build, "_series", t + ".parquet")
        names = pq.read_table(names)
        freq = check(t, rows, names)
        cat = catalogue_rows(t, rows, names, freq)
        pq.write_table(rows, os.path.join(a.out, "Regional", t + ".parquet"), compression="zstd")
        pq.write_table(cat, os.path.join(a.out, "rows", t + ".parquet"), compression="zstd")
        plan["tables"][t] = {"kept": kept, "frequency": freq, "series": cat.num_rows, "rows": rows.num_rows,
                             "empty": rows.column("value").null_count,
                             "sha256": sha256(os.path.join(a.out, "Regional", t + ".parquet")),
                             "rows_sha256": sha256(os.path.join(a.out, "rows", t + ".parquet")),
                             "old_sha256": sha256(old) if os.path.exists(old) else None}
        print(t, {k: v for k, v in plan["tables"][t].items() if "sha256" not in k}, flush=True)
    old = set()
    for t in want:
        p = os.path.join(a.old, t + ".parquet")
        if os.path.exists(p):
            old.update(pc.unique(pq.read_table(p, columns=["series_key"]).column("series_key")).to_pylist())
    pq.write_table(pa.table({"series_id": pa.array(sorted("bea:" + k for k in old), pa.string())}), os.path.join(a.out, "old_ids.parquet"))
    plan["old_ids"] = len(old)
    plan["old_ids_sha256"] = sha256(os.path.join(a.out, "old_ids.parquet"))
    with open(os.path.join(a.out, "plan.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(plan, f, indent=1, sort_keys=True)
    print(f"tables {len(want)}, new ids {sum(x['series'] for x in plan['tables'].values()):,}, rows "
          f"{sum(x['rows'] for x in plan['tables'].values()):,}, old ids {len(old):,}\nplan sha256 {sha256(os.path.join(a.out, 'plan.json'))}")
    return 0


# ---- where the steps write ------------------------------------------------------------------------------------------------
class Target:
    """The copy or the real places. `backend` is not chosen by the tool: before the switch the real store is this computer AND R2
    (this computer is the writer of bea), after it only this computer."""

    def __init__(self, copy: "str | None"):
        from updater import blob, config                                             # noqa: PLC0415
        self.live = copy is None
        if self.live:
            from core import cutover                                                 # noqa: PLC0415
            self.data_root, self.csv = config.DATA_ROOT, blob.csv_store(pool=WORKERS + 32)
            self.after = cutover.is_cut_over()
            for what, here, there in (("the code", ROOT, catalog_path.LIVE_STORE_ROOT),
                                      ("the store", self.data_root, os.path.join(catalog_path.LIVE_STORE_ROOT, "data", "clean_full"))):
                if os.path.normcase(os.path.realpath(here)) != os.path.normcase(os.path.realpath(there)):
                    raise Refused(f"--live: {what} is {here}, not {there}")
            if not self.after and not isinstance(self.csv, blob.R2Blob):
                raise Refused("--live before the switch, but the CSV store is not R2: look at AQUEDUCT_BACKEND")
            self.r2 = None if self.after else self.csv
            self.db = None
        else:
            self.data_root, self.csv, self.r2, self.after = os.path.join(copy, "clean_full"), blob.LocalBlob(copy), None, False
            self.db = os.path.join(copy, os.path.basename(catalog_path.under(copy)))
        self.d1 = self.live and not self.after               # D1 is asked and written only before the switch
        self.bea = os.path.join(self.data_root, "bea")

    def to_write(self) -> sqlite3.Connection:
        return catalog_path.connect(write=True, timeout=600) if self.live else catalog_path.connect_path(self.db, write=True)

    def to_read(self) -> sqlite3.Connection:
        return catalog_path.connect(timeout=600) if self.live else catalog_path.connect_path(self.db, write=False)


def mark(p: str, step: str, table: str) -> str:
    return os.path.join(p, "done", f"{step}.{table}")


def is_done(p: str, step: str, table: str) -> bool:
    return os.path.exists(mark(p, step, table))


def set_done(p: str, step: str, table: str, text: str = "") -> None:
    os.makedirs(os.path.join(p, "done"), exist_ok=True)
    with open(mark(p, step, table), "w", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")


class Stopped(SystemExit):
    """The end of the time that the run has. Nothing is half done: the same command goes on from here."""


def pause(a) -> None:
    """Asked before each table, each block of CSVs and each table of D1."""
    why = next((f"{p} is there" for p in a.stop_file or () if os.path.exists(p)), None)
    if a.until and dt.datetime.now(dt.timezone.utc) >= a.until:
        why = f"it is {a.until:%H:%M}Z"
    if why:
        print(f"stopped, because {why}. Start the same command again to go on", flush=True)
        raise Stopped(3)


def need(p: str, step: str, tables) -> None:
    lost = [t for t in tables if not is_done(p, step, t)]
    if lost:
        raise Refused(f"the step {step} is not done for {len(lost)} tables: {lost[:5]}")


# ---- the steps ------------------------------------------------------------------------------------------------------------
def r2_before(to: Target, t: str, x: dict, back: str) -> "str | None":
    """The ETag of the R2 file that may be written over, "" when there is none, None when it is the new one already. The file is
    read; one that is neither the old nor the new one is saved and stops the run: R2 can have the only copy of it."""
    key = "clean_full/bea/" + place_of(t, x)
    etag = to.r2.etag(key)
    if etag is None:
        if x["old_sha256"]:
            raise Refused(f"{t}: R2 has no such file. Nothing of this table was changed")
        return ""
    got = os.path.join(back, f"r2_{t}.parquet")
    to.r2.download(key, got + ".part", if_match=etag)
    sha = sha256(got + ".part")
    if sha in (x["old_sha256"], x["sha256"]):
        os.remove(got + ".part")
        return None if sha == x["sha256"] else etag
    os.replace(got + ".part", got)
    raise Refused(f"{t}: the file on R2 is not the one that prepare read. It is saved as {got}. Nothing of this table was changed")


def r2_put(to: Target, t: str, x: dict, path: str, etag: str) -> None:
    key = "clean_full/bea/" + place_of(t, x)
    if to.r2.put_file_if(key, path, **({"if_match": etag} if etag else {"if_none_match": True})) is None:
        with open(path, "rb") as f:                          # refused; or our own first try arrived and its answer was lost
            md5 = hashlib.file_digest(f, "md5").hexdigest()
        if (to.r2.etag(key) or "").strip('"') != md5:
            raise Refused(f"{t}: the file on R2 changed while this step ran. Start the step again")


def chosen(a, plan: dict) -> dict:
    """The tables of this run that have series: --only, or all."""
    only, can = getattr(a, "only", None), with_series(plan)
    if only and set(only) - set(can):
        raise Refused(f"--only: not in the plan: {sorted(set(only) - set(can))}")
    return {t: x for t, x in can.items() if not only or t in only}


def store(a, plan: dict, to: Target) -> int:
    back = os.path.join(a.plan, "back")
    os.makedirs(back, exist_ok=True)
    for t, x in plan["tables"].items():
        if is_done(a.plan, "store", t):
            continue
        pause(a)
        new, there, kept = new_file(a, plan, t), os.path.join(to.bea, *place_of(t, x).split("/")), os.path.join(back, t + ".parquet")
        os.makedirs(os.path.dirname(there), exist_ok=True)
        now = sha256(there) if os.path.exists(there) else None
        if now not in (x["old_sha256"], x["sha256"]):
            raise Refused(f"{t}: the stored file is not the one that prepare read. Nothing of this table was changed")
        etag = r2_before(to, t, x, back) if to.r2 is not None else None
        if now == x["old_sha256"] and now is not None and not os.path.exists(kept):
            shutil.copyfile(there, kept + ".part")
            os.replace(kept + ".part", kept)
        if x["old_sha256"] and sha256(kept) != x["old_sha256"]:
            raise Refused(f"{t}: the copy in {back} is not good")
        shutil.copyfile(new, there + ".part")
        os.replace(there + ".part", there)
        if sha256(there) != x["sha256"]:
            raise Refused(f"{t}: the file in the store is not the new one")
        if etag is not None:
            r2_put(to, t, x, there, etag)
        set_done(a.plan, "store", t, x["sha256"])
        print("store", t, flush=True)
    return 0


def series_of(path: str):
    """(series_key, [(date, value), ...]) of a table that is sorted by key and date."""
    t = pq.read_table(path, columns=["series_key", "obs_date", "value"])
    key = t.column("series_key").combine_chunks()
    day, val = t.column("obs_date").to_pylist(), t.column("value").to_pylist()
    runs = pc.run_end_encode(key)
    at = 0
    for k, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist()):
        yield k, list(zip(day[at:end], val[at:end]))
        at = end


def csvs(a, plan: dict, to: Target) -> int:
    from updater.derive import _put_with_retry                                       # noqa: PLC0415
    tables, wrote = chosen(a, plan), 0
    need(a.plan, "store", tables)
    if to.live:                                              # as every tool that writes CSVs: a store file on R2 and not here ends the run
        from core import csv_proof                                                   # noqa: PLC0415
        from updater import blob                                                     # noqa: PLC0415
        csv_proof.refuse_missing(["bea"], blob.R2_BUCKET, to.data_root)

    def one(item) -> bool:
        k, rows = item
        return _put_with_retry(to.csv, csv_key("series", "bea", k), _csv_bytes(k, rows))

    with cf.ThreadPoolExecutor(1 if not to.live else WORKERS) as pool:
        for t, x in tables.items():
            if is_done(a.plan, "csvs", t):
                continue
            part = mark(a.plan, "csvs_part", t)
            first = int(open(part, encoding="utf-8").read()) if os.path.exists(part) else 0
            block, n = [], 0
            began = dt.datetime.now(dt.timezone.utc)

            def flush():
                nonlocal wrote
                if not all(pool.map(one, block)):
                    raise Refused(f"{t}: a CSV was not written; start the step again")
                wrote += len(block)
                block.clear()
                set_done(a.plan, "csvs_part", t, str(n))
                sec = (dt.datetime.now(dt.timezone.utc) - began).total_seconds()
                print(f"csvs {t}: {n:,} of {x['series']:,}, {sec:.0f} s for {n - first:,}", flush=True)
                if a.limit and wrote >= a.limit:
                    print(f"stopped after {wrote:,} CSVs. Start the same command again to go on", flush=True)
                    raise Stopped(3)

            pause(a)
            for item in series_of(new_file(a, plan, t)):
                n += 1
                if n <= first:
                    continue
                block.append(item)
                if len(block) == CHUNK:
                    flush()
                    pause(a)
            flush()
            if n != x["series"]:
                raise Refused(f"{t}: {n:,} CSVs for {x['series']:,} series")
            set_done(a.plan, "csvs", t, str(n))
    return 0


def _rows_of(a, t: str, x: dict) -> list:
    path = os.path.join(a.plan, "rows", t + ".parquet")
    if sha256(path) != x["rows_sha256"]:
        raise Refused(f"{t}: the rows are not those of the plan")
    return [tuple(r[c] for c in COLS) for r in pq.read_table(path).to_pylist()]


def rows(a, plan: dict, to: Target) -> int:
    tables = chosen(a, plan)
    need(a.plan, "csvs", tables)
    con = to.to_write()
    try:
        for t, x in tables.items():
            if is_done(a.plan, "rows", t):
                continue
            pause(a)
            new = _rows_of(a, t, x)
            span = (prefix_of(t, x) + ":", prefix_of(t, x) + ";")
            with con:                                                                # one transaction for one table
                old = con.execute("SELECT count(*) FROM series WHERE series_id >= ? AND series_id < ?", span).fetchone()[0]
                if old:                                                              # an earlier edition of the same table
                    con.execute("DELETE FROM series WHERE series_id >= ? AND series_id < ?", span)
                    con.execute("DELETE FROM series_fts WHERE series_id >= ? AND series_id < ?", span)
                con.executemany(f"INSERT INTO series ({','.join(COLS)}) VALUES ({','.join('?' * len(COLS))})", new)
                con.executemany("INSERT INTO series_fts (series_id, title, geography) VALUES (?,?,?)", [(r[0], r[2], r[5]) for r in new])
            set_done(a.plan, "rows", t, str(len(new)))
            print(f"rows {t}: {len(new):,}", flush=True)
    finally:
        con.close()
    return 0


def d1_ask(sql: str) -> dict:
    from core import d1_remote                                                       # noqa: PLC0415
    from core.sync_state_d1 import D1_DATABASE                                       # noqa: PLC0415
    return d1_remote.run_json(D1_DATABASE, sql)[0]


def room(t: str, rows: int, max_gb: float) -> None:
    size = (d1_ask("SELECT 1 AS n").get("meta") or {}).get("size_after")
    if not size:
        raise Refused(f"{t}: D1 does not say its size")
    after = size + rows * ROW_BYTES
    print(f"D1 {size / 1e9:.3f} GB; {t} needs at most {rows * ROW_BYTES / 1e9:.3f}", flush=True)
    if after > max_gb * 1e9:
        raise Refused(f"{t}: D1 would have {after / 1e9:.2f} GB, more than {max_gb}. Nothing of this table was sent")


def d1(a, plan: dict, to: Target) -> int:
    from core import sync_catalog_d1 as S                                            # noqa: PLC0415
    tables = chosen(a, plan)
    need(a.plan, "rows", tables)
    if to.after:
        print("after the switch: D1 is not used, nothing to send")
        for t in tables:
            set_done(a.plan, "d1", t, "after the switch")
        return 0
    con = to.to_read()
    try:
        for t, x in tables.items():
            if is_done(a.plan, "d1", t):
                continue
            pause(a)
            new = [dict(zip(COLS, r)) for r in _rows_of(a, t, x)]
            out = os.path.join(a.plan, "d1", t)
            shutil.rmtree(out, ignore_errors=True)
            # ONE range delete for the table: an id-list delete reads the whole index for each 1,000 ids
            files = S.emit_sql(COLS, new, out, con, fts_range_source=prefix_of(t, x))
            S.verify_replay(COLS, new, files, fts_ids={r["series_id"] for r in new})
            if to.d1:
                room(t, len(new), a.max_gb)
                S.execute_plans([(None, new, files)])
                _tell_manifest(S, lambda m: m.record(COLS, new))
            set_done(a.plan, "d1", t, str(len(files)))
            print(f"d1 {t}: {len(new):,} rows in {len(files)} files{'' if to.live else ' (not sent)'}", flush=True)
    finally:
        con.close()
    return 0


def _tell_manifest(S, what) -> None:
    m = S._Manifest(S._manifest_path(ROOT))
    try:
        what(m)
    finally:
        m.close()


def old_sql(ids: list, folder: str, by_list: bool = False) -> list:
    """The SQL that takes the old rows out of D1. `series` goes by primary key. An FTS delete reads the whole index whatever its
    list is, so it is one for each OLD_BLOCK ids, by range, and only for ids that are no longer in `series`. by_list = the old ids
    stand between living ones (the four sets): one delete for each FTS_LIST bytes of ids, and no look at the living."""
    from core import sync_catalog_d1 as S                                            # noqa: PLC0415
    from core.sync_state_d1 import MAX_FILE_BYTES                                    # noqa: PLC0415
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    files, buf, size = [], [], 0

    def write():
        nonlocal size
        path = os.path.join(folder, f"old_{len(files):04d}.sql")
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join([*buf, S.receipt_sql(f"beaold-{hashlib.sha256(''.join(buf).encode()).hexdigest()[:16]}-{len(files):04d}")]) + "\n")
        files.append(path)
        buf.clear()
        size = 0

    for i in range(0, len(ids), OLD_BLOCK):
        block = ids[i:i + OLD_BLOCK]
        for j in range(0, len(block), 500):
            s = "DELETE FROM series WHERE series_id IN (" + ",".join(S._lit(x) for x in block[j:j + 500]) + ");"
            if size + len(s) > MAX_FILE_BYTES - S.RECEIPT_RESERVE:
                write()
            buf.append(s)
            size += len(s) + 1
        if buf:
            write()
        if by_list:
            lit, at = [S._lit(x) for x in block], 0
            while at < len(lit):
                end, n = at, 0
                while end < len(lit) and n + len(lit[end].encode()) + 1 <= FTS_LIST:
                    n += len(lit[end].encode()) + 1
                    end += 1
                buf.append("DELETE FROM series_fts WHERE series_id IN (" + ",".join(lit[at:end]) + ");")
                write()
                at = end
            continue
        # no comma list: the ids of the block are the ones between its first and its last that left `series`
        buf.append(f"DELETE FROM series_fts WHERE series_id >= '{block[0]}' AND series_id <= '{block[-1]}' "
                   "AND series_id NOT IN (SELECT series_id FROM series WHERE "
                   f"series_id >= '{block[0]}' AND series_id <= '{block[-1]}');")
        write()
    buf.append("INSERT OR REPLACE INTO source_counts(source_id, n) SELECT 'bea', COUNT(*) FROM series WHERE source_id = 'bea';")
    write()
    return files


def old_rows(con: sqlite3.Connection, stored: list, four: bool) -> tuple:
    """(columns, the rows of the catalogue that go out). The ids of the four sets have no form of their own, so they are looked up
    one by one; a regional id has one, and a row of that form that the store does not know stops the step."""
    if not four:
        cur = con.execute("SELECT * FROM series WHERE series_id >= 'bea:0' AND series_id < 'bea::' ORDER BY series_id")
        old = [r for r in cur if OLD_ID.fullmatch(r[0])]
        strange = sorted({r[0] for r in old} - set(stored))
        if strange:
            raise Refused(f"{len(strange):,} ids have the old form and are not of a stored Regional table: {strange[:3]}")
    else:
        cur = con.execute("SELECT * FROM series LIMIT 0")
        old = [r for i in stored for r in con.execute("SELECT * FROM series WHERE series_id = ?", (i,))]
    return [d[0] for d in cur.description], old


def old_out(a, plan: dict, to: Target) -> int:
    from core import bea_four                                                        # noqa: PLC0415
    four = plan.get("set") == "four"
    whole = set(plan["tables"]) >= set(bea_four.FILES) if four else set(plan["tables"]) == TABLES
    if not whole and to.live:
        raise Refused("not all tables are in the plan: an old id would lose the numbers of the others")
    need(a.plan, "store", plan["tables"])
    for step in ("csvs", "rows", "d1"):
        need(a.plan, step, with_series(plan))
    path = os.path.join(a.plan, "old_ids.parquet")
    if sha256(path) != plan["old_ids_sha256"]:
        raise Refused("old_ids.parquet is not that of the plan")
    stored = pq.read_table(path).column("series_id").to_pylist()
    con = to.to_write()
    try:
        kept = os.path.join(a.plan, "back", "old_rows.parquet")
        if not is_done(a.plan, "old_out", "local"):
            cols, old = old_rows(con, stored, four)
            if len(old) != a.expect:
                raise Refused(f"the catalogue has {len(old):,} old rows, not {a.expect:,}")
            pq.write_table(pa.table({c: pa.array([r[i] for r in old], pa.string()) for i, c in enumerate(cols)}), kept + ".part")
            if pq.read_metadata(kept + ".part").num_rows != len(old):
                raise Refused("the old rows were not saved")
            os.replace(kept + ".part", kept)
            with con:
                con.execute("CREATE TEMP TABLE gone (series_id TEXT PRIMARY KEY)")
                con.executemany("INSERT INTO gone VALUES (?)", [(r[0],) for r in old])
                con.execute("DELETE FROM series WHERE series_id IN (SELECT series_id FROM gone)")
                con.execute("DELETE FROM series_fts WHERE series_id IN (SELECT series_id FROM gone)")
            set_done(a.plan, "old_out", "local", f"{len(old)} {sha256(kept)}")
            print(f"old rows out of the catalogue: {len(old):,}; saved in {kept}", flush=True)
        if to.after:
            print("after the switch: D1 is not used, nothing to send")
            return 0
        ids = pq.read_table(kept, columns=["series_id"]).column("series_id").to_pylist()
        files = old_sql(ids, os.path.join(a.plan, "d1", "_old"), by_list=four)
        if to.d1 and not is_done(a.plan, "old_out", "d1"):
            from core import sync_catalog_d1 as S                                    # noqa: PLC0415
            S.execute_remote(files, database=None, idempotent=True)
            _tell_manifest(S, lambda m: m.forget(ids))
            set_done(a.plan, "old_out", "d1", str(len(files)))
        print(f"D1: {len(files)} files{'' if to.live else ' (not sent)'}", flush=True)
        if to.d1:                                            # a row that D1 has and this computer does not have is not in the list
            what, end = ("bea", "bea;") if four else ("bea and a digit", "bea::")
            q = f"SELECT count(*) AS n FROM series WHERE series_id >= '{'bea:' if four else 'bea:0'}' AND series_id < '{end}'"
            there, here = d1_ask(q)["results"][0]["n"], con.execute(q).fetchone()[0]
            if there != here:
                raise Refused(f"D1 has {there:,} ids that begin with {what}, this computer {here:,}")
            print(f"ids that begin with {what}: {here:,}, here and in D1", flush=True)
    finally:
        con.close()
    return 0


STEPS = {"store": store, "csvs": csvs, "rows": rows, "d1": d1, "old-out": old_out}


def utc(s: str) -> dt.datetime:
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%MZ").replace(tzinfo=dt.timezone.utc)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    sub = ap.add_subparsers(dest="step", required=True)
    p = sub.add_parser("prepare", allow_abbrev=False)
    for name in ("--build", "--old", "--out"):
        p.add_argument(name, required=True)
    p.add_argument("--fetched")
    p.add_argument("--only", nargs="+")
    for name in STEPS:
        p = sub.add_parser(name, allow_abbrev=False)
        p.add_argument("plan")
        p.add_argument("--plan-sha", required=True)
        g = p.add_mutually_exclusive_group(required=True)
        g.add_argument("--copy")
        g.add_argument("--live", action="store_true")
        p.add_argument("--until", type=utc, help="stop at this time, 2026-12-26T07:30Z")
        p.add_argument("--stop-file", action="append", help="stop when this file is there (the lock of the desktop pass)")
        if name in ("csvs", "rows", "d1"):
            p.add_argument("--only", nargs="+", metavar="T")
        if name == "csvs":
            p.add_argument("--limit", type=int, help=f"stop after so many CSVs, at the end of a block of {CHUNK}")
        if name == "d1":
            p.add_argument("--max-gb", type=float, default=9.5)
        if name == "old-out":
            p.add_argument("--expect", required=True, type=int)
    a = ap.parse_args(argv)
    if a.step == "prepare":
        return prepare(a)
    path = os.path.join(a.plan, "plan.json")
    if sha256(path) != a.plan_sha:
        raise Refused(f"{path} is not the plan with that sha256")
    with open(path, encoding="utf-8") as f:
        plan = json.load(f)
    if a.live and plan["part"]:
        raise Refused("a plan of a part of the tables is for a copy only")
    # the marks of a copy must not count for the real places
    where = os.path.join(a.plan, "target.txt")
    name = "live" if a.live else os.path.realpath(a.copy)
    if not os.path.exists(where):
        with open(where, "w", encoding="utf-8", newline="\n") as f:
            f.write(name)
    with open(where, encoding="utf-8") as f:
        if f.read() != name:
            raise Refused(f"this plan folder was used for another place; see {where}")
    return STEPS[a.step](a, plan, Target(a.copy))


if __name__ == "__main__":
    if sys.argv[1:2] == ["prepare"]:
        sys.exit(main())
    with catalog_path.write_session():                       # after the switch: the one writer lock, before anything is opened
        sys.exit(main())
