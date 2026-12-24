"""The files by year of a table that is too large for one public file (api/CONTRACT.md; read by api/worker/src/yearFiles.ts).

OBJECTS, for a table id (quoted as in a URL):
    year_files/<id>/list.json                                  the list that users get
    year_files/<id>/<version>/<year>[-<month>][_p<piece>].csv  the files; a file keeps its version while its text is the same
    year_files/<id>/lists/<version>.json                       a list that was replaced, with the time
ORDER OF A CHANGE: build and check on this disk; upload the new files; read each one back; keep the old list; write the new
list last. A fault at any step leaves the old list, whose files are all still there.

A year with more than LIMIT rows is given by month, when its dates are in more than one month, and a month or a yearly
table that is still above it in pieces. A piece ends at the end of a series, never inside one.

This module does no locking and does not choose the tables: tools/year_files.py does.
"""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import os
import re
import shutil
import urllib.parse

BUCKET = "econ-data"
CONFIG = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "configs", "year_files.json")
LIMIT = 100_000_000
KEEP_DAYS = 7                          # a replaced list, and the files that only it names, stay for this time
HEADER = b"series_id,obs_date,value\n"
_VERSION = re.compile(r"^\d{8}T\d{6}Z$")


class NotRight(RuntimeError):
    """A check failed. Nothing that a user gets has changed."""


def quoted(series_id: str) -> str:
    return urllib.parse.quote(series_id, safe="")


def folder(series_id: str) -> str:
    return f"year_files/{quoted(series_id)}/"


def list_key(series_id: str) -> str:
    return folder(series_id) + "list.json"


def file_name(f: dict) -> str:
    return f["year"] + (f"-{f['month']}" if f.get("month") else "") + (f"_p{f['piece']}" if f.get("piece") else "") + ".csv"


def file_key(series_id: str, f: dict) -> str:
    return f"{folder(series_id)}{f['version']}/{file_name(f)}"


def version_of(now: dt.datetime) -> str:
    return now.astimezone(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def time_of(version: str) -> dt.datetime:
    return dt.datetime.strptime(version, "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc)


def fingerprint(paths: list) -> list:
    """[name, size, time] of each store file: the same before and after a build, or the build read two states."""
    return [[os.path.basename(p), os.stat(p).st_size, os.stat(p).st_mtime_ns] for p in paths]


def digest(paths: list) -> str:
    """One md5 over the store files, in the order of their names. It says if a list was made from these files."""
    h = hashlib.md5()                                                # noqa: S324
    for p in sorted(paths, key=os.path.basename):
        h.update(os.path.basename(p).encode() + b"\0")
        with open(p, "rb") as fh:
            for chunk in iter(lambda: fh.read(4 << 20), b""):
                h.update(chunk)
    return h.hexdigest()


def tables(path: "str | None" = None) -> dict:
    """{id: {"exception": words or absent}} of the tables that are given by year (configs/year_files.json)."""
    with open(path or CONFIG, encoding="utf-8") as fh:
        doc = json.load(fh)["tables"]
    for sid, t in doc.items():
        if ":" not in sid or not isinstance(t, dict) or set(t) - {"exception"} or not isinstance(t.get("exception", "x"), str) \
                or not t.get("exception", "x").strip():
            raise ValueError(f"{path or CONFIG}: the entry of {sid!r} is not right")
    return doc


# ── the build ──
def _q(s: str) -> str:
    return "'" + s.replace("\\", "/").replace("'", "''") + "'"


def _text(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def plan(profile: list, limit: int) -> list:
    """[{year, month?, split?}] from [(year, month, rows)]: which files, before the pieces are known. In the order of time,
    the rows without a date last: the service refuses a list in another order."""
    years: dict = {}
    for y, m, n in profile:
        of = years.setdefault(y, {})
        of[m] = of.get(m, 0) + n
    out = []
    for y in sorted(years, key=lambda y: (y == "none", y)):
        months = years[y]
        if sum(months.values()) <= limit:
            out.append({"year": y})
        elif len(months) > 1:
            out += [{"year": y, "month": m, **({"split": True} if months[m] > limit else {})} for m in sorted(months)]
        else:
            out.append({"year": y, "split": True})
    return out


def _pieces(con, part: str, where: str, limit: int) -> list:
    """[(first key, last key)] in the order of the key, each with at most `limit` rows and whole series only."""
    big = con.execute(f"SELECT max(n) FROM (SELECT count(*) n FROM {part} WHERE {where} GROUP BY k)").fetchone()[0]
    if big > limit:
        raise NotRight(f"one series has {big:,} rows in the time of one file: more than {limit:,}, and a series is not cut")
    room = limit - big + 1             # a series belongs to the piece in which it starts, so it can end after `room`
    return con.execute(f"SELECT min(k), max(k) FROM (SELECT k, (sum(n) OVER (ORDER BY k) - n) // {room} p FROM "
                       f"(SELECT k, count(*) n FROM {part} WHERE {where} GROUP BY k)) GROUP BY p ORDER BY p").fetchall()


def _gzip_with_digest(plain: str, out: str) -> tuple:
    """(sha256 of the text, lines after the header, bytes packed). The gzip header has no time and no name, as in
    core.r2_util.gzip_bytes."""
    h, lines, first = hashlib.sha256(), 0, True
    with open(plain, "rb") as fin, open(out, "wb") as raw, \
            gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, filename="", compresslevel=6) as gz:
        for chunk in iter(lambda: fin.read(8 << 20), b""):
            if first and not chunk.startswith(HEADER):
                raise NotRight(f"unexpected header: {chunk[:60]!r}")
            first = False
            h.update(chunk)
            lines += chunk.count(b"\n")
            gz.write(chunk)
    return h.hexdigest(), lines - 1, os.path.getsize(out)


def build(con, src: str, key_col: str, where: str, work: str, *, limit: int = LIMIT, say=print) -> list:
    """Write all files of one table into `work` and return their entries, with "path". One pass over the store file.
    `src`: the argument of read_parquet; `where`: which rows are the table (core.derive_csv.whole_file_source).
    The number of rows, and a sum over the content of each row, are compared between the store and the split."""
    key = key_col.replace('"', '""')
    rows = (f"(SELECT CAST(\"{key}\" AS VARCHAR) k, obs_date, value, CAST(obs_date AS VARCHAR) d "
            f"FROM read_parquet({src}) WHERE {where})")
    y = "CASE WHEN d IS NULL THEN 'none' ELSE substr(d, 1, 4) END"
    m = "CASE WHEN d IS NULL THEN 'none' ELSE substr(d, 6, 2) END"
    # a list, not concat: a NULL stays an element of its own (core.derive_csv.content_fingerprint_sql)
    total = "count(*), sum(hash(list_value(k, d, CAST(value AS VARCHAR)))::HUGEINT)"
    bad = con.execute(f"SELECT count(*), min(d) FROM {rows} WHERE d IS NOT NULL AND NOT "
                      f"regexp_matches(d, '^[0-9]{{4}}-(0[1-9]|1[0-2])-[0-9]{{2}}')").fetchone()
    if bad[0]:
        raise NotRight(f"{bad[0]:,} rows have a date that is not year-month-day, for example {bad[1]!r}")
    parts = os.path.join(work, "parts")
    con.execute(f"COPY (SELECT k, obs_date, value, d, {m} m, {y} y FROM {rows}) TO {_q(parts)} (FORMAT PARQUET, PARTITION_BY (y))")
    split = f"read_parquet({_q(parts + '/*/*.parquet')}, hive_partitioning=false)"
    store, here = (con.execute(f"SELECT {total} FROM {t}").fetchone() for t in (rows, split))
    if store != here or not store[0]:
        raise NotRight(f"the split by year does not hold the rows of the store: {store[0]:,} rows there, {here[0]:,} here")
    if not con.execute(f"SELECT count(value) FROM {split}").fetchone()[0]:
        raise NotRight(f"all {store[0]:,} values are empty")
    years = sorted(e[2:] for e in os.listdir(parts) if e.startswith("y="))
    of = {v: f"read_parquet({_q(f'{parts}/y={v}/*.parquet')}, hive_partitioning=false)" for v in years}
    profile = [(v, mm, n) for v in years for mm, n in con.execute(f"SELECT m, count(*) FROM {of[v]} GROUP BY m").fetchall()]
    out = []
    for f in plan(profile, limit):
        w = f"m = '{f['month']}'" if f.get("month") else "true"
        cuts = _pieces(con, of[f["year"]], w, limit) if f.pop("split", False) else [None]
        for i, cut in enumerate(cuts, 1):
            e = {**f, **({"piece": i} if cut else {})}
            only = w + (f" AND k BETWEEN {_text(cut[0])} AND {_text(cut[1])}" if cut else "")
            plain, packed = os.path.join(work, "one.csv"), os.path.join(work, file_name(e) + ".gz")
            # An empty key is an empty field, and it sorts first: as core.derive_csv writes it. The value ends the order, so
            # that two rows with the same key and date cannot change places from one build to the next.
            n = con.execute(f"COPY (SELECT NULLIF(k, '') AS series_id, obs_date, value FROM {of[f['year']]} WHERE {only} "
                            f"ORDER BY k, obs_date, value) TO {_q(plain)} (FORMAT CSV, HEADER, DELIMITER ',')").fetchone()[0]
            sha, lines, size = _gzip_with_digest(plain, packed)
            os.remove(plain)
            if not n or n > limit or lines < n:                      # a key with a line break makes more lines than rows
                raise NotRight(f"{file_name(e)}: {n:,} rows were written and {lines:,} lines were read")
            days = con.execute(f"SELECT min(d), max(d), min(d) FILTER (value IS NOT NULL), max(d) FILTER (value IS NOT NULL) "
                               f"FROM {of[f['year']]} WHERE {only}").fetchone()
            e.update(rows=n, bytes=size, sha256=sha, **{name: d[:10] if d else None for name, d in zip(
                ("first_date", "last_date", "value_first", "value_last"), days)})
            if cut:
                e.update(first_key=cut[0], last_key=cut[1])
            out.append({**e, "path": packed})
            say(f"  {file_name(e)}: {n:,} rows, {size:,} bytes", flush=True)
    if sum(e["rows"] for e in out) != store[0]:
        raise NotRight(f"the files hold {sum(e['rows'] for e in out):,} rows and the store {store[0]:,}")
    shutil.rmtree(parts, ignore_errors=True)
    return out


# ── the list ──
def read_list(store, series_id: str) -> "dict | None":
    raw = store.get(list_key(series_id))
    if raw is None:
        return None
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get("series_id") != series_id or not doc.get("files"):
        raise NotRight(f"{list_key(series_id)} is not a list of this table")
    return doc


def _same(f: dict) -> tuple:
    return f["year"], f.get("month"), f.get("piece"), f["sha256"], f["rows"]


def _put_json(store, key: str, doc: dict) -> None:
    data = json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode()
    store.put_atomic(key, data)
    if store.get(key) != data:
        raise NotRight(f"{key} was written and does not read back the same")


def _read_back(store, key: str, f: dict, work: str) -> None:
    tmp = os.path.join(work, "back.gz")
    store.download(key, tmp)
    h = hashlib.sha256()
    with gzip.open(tmp, "rb") as fh:
        for chunk in iter(lambda: fh.read(8 << 20), b""):
            h.update(chunk)
    os.remove(tmp)
    if h.hexdigest() != f["sha256"]:
        raise NotRight(f"{key} does not read back with the same text")


def publish(store, series_id: str, files: list, work: str, now: dt.datetime, *, store_md5: str,
            exception: "str | None" = None, put=None, say=print) -> dict:
    """Upload the files that changed, then the list. Returns the new list.
    `put(store, key, path)`: the upload, core.derive_csv._put_gzip_file_with_backoff in the tool."""
    from core import csv_proof                                         # noqa: PLC0415
    csv_proof.refuse_missing_for(series_id, BUCKET)                    # before the first upload: no file goes out without its rows
    put = put or (lambda s, k, p: s.put_gzip_file(k, p))
    old = read_list(store, series_id)
    version = version_of(now)
    if old and old["version"] >= version:
        raise NotRight(f"the list there has the version {old['version']}, and now is {version}: the clock is wrong")
    known = {_same(f): f for f in (old or {}).get("files", [])}
    entries, new = [], 0
    for f in files:
        kept = known.get(_same(f))
        head = store.head_meta(file_key(series_id, kept)) if kept else None
        if head is not None and head.get("ContentLength") == kept["bytes"]:
            entries.append(kept)
            continue
        e = {**{k: v for k, v in f.items() if k != "path"}, "version": version}
        key = file_key(series_id, e)
        put(store, key, f["path"])
        _read_back(store, key, e, work)
        entries.append(e)
        new += 1
    dates, with_value = ([d for f in entries for d in (f[a], f[b]) if d]
                         for a, b in (("first_date", "last_date"), ("value_first", "value_last")))
    doc = {"series_id": series_id, "version": version, "rows": sum(f["rows"] for f in entries),
           "start_date": min(dates, default=None), "end_date": max(dates, default=None),
           # for the catalogue row: an empty future period is not data there (core/coverage_dates.py)
           "value_start": min(with_value, default=None), "value_end": max(with_value, default=None),
           **({"exception": exception} if exception else {}), "files": entries, "store_md5": store_md5}
    if old:
        _put_json(store, f"{folder(series_id)}lists/{old['version']}.json", {**old, "replaced": version})
    _put_json(store, list_key(series_id), doc)
    say(f"{series_id}: list {version}, {len(entries)} files, {doc['rows']:,} rows; {new} new, {len(entries) - new} as before",
        flush=True)
    return doc


def not_needed(store, series_id: str, now: dt.datetime) -> list:
    """The keys below the table's folder that no living list names. Living: the list of today, and a list that was replaced
    in the last KEEP_DAYS days. Raises when a list cannot be read: then nothing may be removed."""
    base, today = folder(series_id), read_list(store, series_id)
    if today is None:
        raise NotRight(f"{series_id} has no list")
    keep, limit = {list_key(series_id), *(file_key(series_id, f) for f in today["files"])}, now - dt.timedelta(days=KEEP_DAYS)
    keys = store.list_keys(base)
    for k in keys:
        if k.startswith(base + "lists/"):
            doc = json.loads(store.get(k))
            if time_of(doc["replaced"]) >= limit:
                keep.add(k)
                keep.update(file_key(series_id, f) for f in doc["files"])
    out = []
    for k in keys:
        if k in keep:
            continue
        v = k[len(base):].split("/")[0]
        if v == "lists" or (_VERSION.match(v) and v < version_of(now - dt.timedelta(days=1))):   # a build of today can still run
            out.append(k)
    return sorted(out)
