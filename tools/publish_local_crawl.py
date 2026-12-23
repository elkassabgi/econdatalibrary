#!/usr/bin/env python3
"""Publish the finished tables of a LOCALLY CRAWLED source (cbs_nl, gus_dbw) to what users are served.

WHY. jobs/ingest_cbs_nl.py and jobs/ingest_gus_dbw.py keep data/clean_full/<source>/ current and send nothing:
by design (R1936 - a crawler that uploads skips the writer gates, eats its crawl budget, and after T0 would hold the
single writer lock for days). No other step sent it either, so on 2026-12-23 the newest served cbs_nl parquet was of
2026-08-24, while CBS had revised 849 served tables since. This tool is that step. It never runs inside a crawler.

WHAT ONE TABLE GOES THROUGH. Each step is safe to repeat; a killed run is started again with the same command.
  1 finished?  the final parquet exists, no re-pull marker, checkpoint or temporary file, and it is at rest. Part files
               are never read.
  2 snapshot   a private copy + md5; the source file must be unchanged by the copy.
  3 compare    with the served parquet AND the served CSV: rows, keys, dates, values, empty values. Copies are counted
               (cbs_nl's (series_key, obs_date) is not unique, R573) and NULL equals NULL (R595).
  4 refuse     lost rows, values that became empty, a table with no values, impossible dates, a served object that is
               newer than the local file (and is not this tool's last upload), and more than MAX_CHANGED changed values. A
               person can allow a named reason for a named table up to a stated number (--reasons). Two refusals cannot
               be allowed: an empty table, and one with made-up dates (made_up_dates) until the crawler has taken it
               again. A table of that list, taken again, has other keys and dates: it is judged by a comparison
               that leaves the period out (re_dated).
  5 CSV        made from the snapshot, then compared with the snapshot, before anything is written.
  6 back up    server-side copy of both old objects, only while they hold the version that was compared; proved by HEAD.
  7 upload     ONE conditional PUT each: If-Match the compared version, or If-None-Match for a new object.
  8 read back  both objects are downloaded again; the parquet's md5 and the CSV's rows must be the snapshot's.
  9 receipt    one fsynced JSON line in <work>/<source>/receipts.jsonl.

THE DRY RUN IS THE DEFAULT: steps 1-5 (with --quick only the listing and the local md5), no write but in --work.

LOCK. updater.writer_lock "publish_<source>", one per machine, also taken by core.derive_csv, core.upload_r2 and
tools/derive_one.py for these sources. Only sources in FIRSTPASS_DIRS are accepted: the updater, local or CI, defers them
(updater/orchestrate.py), so no other writer has them. The run waits while logs/local_heavy.lock exists.

AFTER T0 the local parquet IS the served store: there is no parquet to upload, steps 6-8 apply to the CSV in the
self-hosted store, and the run must be started from the live checkout (updater.blob enforces it).

THE ROUND (--round --apply --source all): what the desktop pass starts after its own work, one source after the other. Off
until <work>/ENABLED exists. A source is taken when its crawler finished a round since the last complete one (round_stamp).
Tables that were never public come first, NEW ones too, with the same checks and only with a title from the publisher; then
the catalogue step lists them (catalogue_step). A refusal is remembered (fingerprint) and waits for a person, who allows it in
<work>/<source>/reasons.json or not; it is not an error of the run. A table that was rolled back waits until it is named with
--only. <work>/<source>/status.json goes to the daily mail through tools/guard_heartbeat.py. Backups older than
KEEP_BACKUPS_DAYS go away when a later receipt proves the table. The PUBLIC catalogue (D1) gets the new rows only with
--sync-d1: that sync is switched off in the workflows by a decision of the owner (R542). Without it the ids wait in
catalogue_owed.txt, and the mail says how many.

WITHOUT --round the catalogue is not touched. <work>/<source>/dates.tsv lists the first and last date of every published table for
`tools/catalog_table_grain.py --dates-from` (both empty: the table has no dated row). It is made from the receipts at the
start and the end of every run, so a killed run loses nothing. A table that is not catalogued is reported, and published
only when it is named with --new-tables; catalog_table_grain then lists it, and refuses one that has no served file.

  python tools/publish_local_crawl.py --source cbs_nl --quick                   # what differs (listing + local md5)
  python tools/publish_local_crawl.py --source cbs_nl --only 03763              # the full comparison, nothing written
  python tools/publish_local_crawl.py --source cbs_nl --apply --max-hours 6     # publish, smallest tables first
  python tools/publish_local_crawl.py --source cbs_nl --rollback 03763 --apply  # put the last backup back
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
from core import cutover  # noqa: E402
from tools.derive_one import MAX_ROWS  # noqa: E402 - the one-CSV ceiling has ONE home (R469)
from updater import writer_lock  # noqa: E402

LIVE_DATA = r"E:\research\econfindatalibrary\data\clean_full"
DEFAULT_WORK = writer_lock.LOCAL_PUBLISH_WORK
KEEP_BACKUPS_DAYS = 30
JUDGE = "2026-12-23"                # change it with judge(), compare() or re_dated(): remembered refusals are then judged again
MAX_SYNC_IDS = 2000                 # --sync-d1: one full read of the D1 search index per 500 new titles
SETTLE_S = 600                      # a file younger than this may still be replaced by the crawler's next step
SMALL_ROWS = 2_000_000              # up to here the CSV is made in memory, as core.derive_csv makes it
MAX_OBJECT = 5 * 1024 ** 3          # one conditional PUT
MOSTLY_EMPTY = 0.05                 # below this share of non-empty values a table needs a reason
YEARS = (1500, 2200)                # outside: a parse error, not a projection (CBS projects to 2070)
MAX_CONSECUTIVE_FAILURES = 3
COLUMNS = ["series_key", "obs_date", "value"]
_ID = re.compile(r"[A-Za-z0-9_\-]+\Z")
MADE_UP_LIST = os.path.join(ROOT, "tools", "cbs_x_code_tables.json")
REASONS = ("lost_rows", "more_empty", "null_keys_or_dates", "mostly_empty", "impossible_dates",
           "served_is_newer", "changed_values")
# A table where a larger share of the served values has another value now waits for a person: a parser fault, a shifted
# period and a rebased index all look like that. PROVISIONAL: no local file could be read on 2026-12-23. Every dry run prints
# the measured shares ("changed share"); set the limit from those of the first full dry run.
MAX_CHANGED = 0.20
MIN_CHANGED = 100                   # ... and at least this many values: in a table of 20 rows a normal revision is 20%


class Hold(Exception):
    """This table is not published now; the text says why. Nothing was written for it."""


class Failed(Exception):
    """A step failed after a write may have happened. The next run repeats the table."""


def now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


# ---------------------------------------------------------------- which files are finished

def finished_cbs_nl(folder: str, tid: str, names: set) -> tuple[bool, str]:
    """A final is only ever written by tmp + os.replace, so it is a whole table. What can be wrong is that a newer one
    is being made. Part files with NO marker and NO checkpoint are orphans of old runs (R636) - a note, not a hold."""
    for suffix, why in ((".repull.json", "a re-pull is in flight"), (".ckpt.json", "a pull is in flight"),
                        (".parquet.tmp", "a temporary final exists")):
        if tid + suffix in names:
            return False, why
    return True, "orphan part files beside it" if any(
        n.startswith(tid + ".part") and n.endswith(".parquet") for n in names) else ""


def finished_gus_dbw(folder: str, tid: str, names: set) -> tuple[bool, str]:
    if not tid.startswith("area_"):
        return False, "not an area file"
    if any(n.startswith(tid + ".") and n != tid + ".parquet" for n in names):
        return False, "a candidate or temporary file exists beside the final"
    return True, ""


SOURCES = {"cbs_nl": finished_cbs_nl, "gus_dbw": finished_gus_dbw}


def inventory(folder: str, source: str, now: float | None = None) -> tuple[dict, list]:
    """({table: {"size", "mtime_ns", "note"}}, [(table, why held)]). Lists ONE level: parts/, _cache/, _tmp/ and
    _refresh are other folders and are never seen."""
    now = time.time() if now is None else now
    entries = {e.name: e for e in os.scandir(folder) if e.is_file()}
    good, held = {}, []
    for name in sorted(entries):
        if not name.endswith(".parquet") or re.search(r"\.part\d*\.parquet$", name, re.I):
            continue
        tid = name[:-len(".parquet")]
        if not _ID.match(tid):
            held.append((tid, "not a table id"))
            continue
        st = entries[name].stat()
        ok, note = SOURCES[source](folder, tid, set(entries))
        if ok and now - st.st_mtime < SETTLE_S:
            ok, note = False, f"written less than {SETTLE_S} s ago"
        if ok:
            good[tid] = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "note": note}
        else:
            held.append((tid, note))
    return good, held


# ---------------------------------------------------------------- comparison

def _duck(spill_root: str, mem_gb: int, threads: int):
    import duckdb                                                    # noqa: PLC0415
    spill = os.path.join(spill_root, f"spill_{os.getpid()}_{uuid.uuid4().hex[:8]}")     # one per connection (R612)
    os.makedirs(spill)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"SET memory_limit='{int(mem_gb)}GB'")
    con.execute(f"SET threads={int(threads)}")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET temp_directory='%s'" % spill.replace("\\", "/").replace("'", "''"))
    return con, spill


def _relation(path: str, is_csv: bool) -> str:
    """SQL for one side as (k, d, v). A CSV writes a NULL value as nothing or as nan, and an empty key as
    nothing; NaN reads as NULL on both sides, because a user sees an empty value either way."""
    q = path.replace("\\", "/").replace("'", "''")
    if not is_csv:
        src = f"SELECT CAST(series_key AS VARCHAR) k, CAST(obs_date AS DATE) d, CAST(value AS DOUBLE) x " \
              f"FROM read_parquet('{q}')"
    else:
        src = (f"SELECT coalesce(series_id, '') k, obs_date d, value x FROM read_csv('{q}', header=true, delim=',', "
               "quote='\"', escape='\"', compression='gzip', nullstr='', auto_detect=false, "
               "columns={'series_id': 'VARCHAR', 'obs_date': 'DATE', 'value': 'DOUBLE'})")
    return f"SELECT k, d, CASE WHEN isnan(x) THEN NULL ELSE x END v FROM ({src})"


def describe(con, path: str) -> dict:
    r = con.execute(
        # the crawler keeps a period that CBS published and nobody can date with no date and its code in the key
        "SELECT count(*), count(*) FILTER (k IS NULL), count(*) FILTER (d IS NULL AND "
        "NOT contains(coalesce(k, ''), ':period_undated=')), count(v), "
        f"CAST(min(d) AS VARCHAR), CAST(max(d) AS VARCHAR) FROM ({_relation(path, False)})").fetchone()
    return dict(zip(("rows", "null_keys", "null_dates", "values", "start", "end"), r))


def file_rule(path: str) -> str:
    """The date rule that the crawler wrote into the file ('' = a file from before 2026-12-23)."""
    import pyarrow.parquet as pq                                      # noqa: PLC0415
    return ((pq.read_metadata(path).metadata or {}).get(b"cbs_date_rule") or b"").decode("ascii", "replace")


def made_up_dates(path: str, source: str, tid: str, listed: dict) -> str:
    """Why this file may hold dates that nobody published, or ''. Until 2026-12-23 the crawler wrote CBS's codes
    <year>X0nn as year + 2, 31 July ('1861 tot 1866' as 1863-07-31), 'January 1st 1993' as 31 December 1993, and a year
    of birth as the date. The tables are in tools/cbs_x_code_tables.json, made from CBS's own code lists. The FILE says
    by which rule it was made; its rows cannot, because one marked row does not prove the others."""
    why = listed["tables"].get(tid) if source == "cbs_nl" else None
    if not why or file_rule(path) >= listed["rule"]:
        return ""
    return f"made before date rule {listed['rule']}: {why}"


def load_made_up(path: str | None = None) -> dict:
    """{"rule", "tables": {table: why}}. A missing or empty list stops the run: without it such a table would pass unseen."""
    with open(path or MADE_UP_LIST, encoding="utf-8") as fh:
        t = json.load(fh)
    if not t.get("rule") or not t.get("tables") or not all(isinstance(v, str) and v for v in t["tables"].values()):
        raise SystemExit("REFUSING: the list of tables with made-up dates is empty or damaged")
    return t


def compare(con, old: str, new: str, *, old_csv: bool = False, new_csv: bool = False) -> dict:
    """What a user of `old` loses, gains or sees changed when `new` replaces it. Every number counts COPIES.
    Rows without a key are left out of both sides when either side is a CSV: the CSV never carried them."""
    where = " WHERE k IS NOT NULL" if (old_csv or new_csv) else ""
    con.execute("DROP TABLE IF EXISTS pairs")
    con.execute(
        "CREATE TEMP TABLE pairs AS SELECT k, d, sum(o) o, sum(n) n, sum(greatest(o - n, 0)) gone, "
        "sum(greatest(n - o, 0)) came, sum(o) FILTER (v IS NULL) oe, sum(n) FILTER (v IS NULL) ne FROM ("
        "SELECT k, d, v, sum(o) o, sum(n) n FROM ("
        f"SELECT k, d, v, 1 o, 0 n FROM ({_relation(old, old_csv)}){where} UNION ALL "
        f"SELECT k, d, v, 0 o, 1 n FROM ({_relation(new, new_csv)}){where}"
        ") GROUP BY k, d, v) GROUP BY k, d")
    r = con.execute(
        "SELECT coalesce(sum(o),0), coalesce(sum(n),0), coalesce(sum(greatest(o-n,0)),0), "
        "coalesce(sum(greatest(n-o,0)),0), coalesce(sum(gone),0), coalesce(sum(came),0), "
        # more empty copies than the added rows explain: a value that a user had is empty now
        "coalesce(sum(greatest(coalesce(ne,0) - coalesce(oe,0) - greatest(n-o,0), 0)),0) FROM pairs").fetchone()
    k = con.execute("SELECT count(*) FILTER (n=0), count(*) FILTER (o=0) FROM "
                    "(SELECT k, sum(o) o, sum(n) n FROM pairs GROUP BY k)").fetchone()
    con.execute("DROP TABLE pairs")
    old_rows, new_rows, lost, added, gone, came, emptied = (int(x) for x in r)
    return {"old_rows": old_rows, "new_rows": new_rows, "lost_rows": lost, "new_rows_added": added,
            "changed_values": gone - lost, "became_empty": emptied, "keys_gone": int(k[0]), "keys_new": int(k[1]),
            "same": gone == 0 and came == 0}


def re_dated(con, old: str, new: str, tid: str, *, old_csv: bool = False) -> dict:
    """compare() without the period: the date, the marks period_span and period_undated, and the year of a group
    (Startjaar=2008SJ00, Bouwjaar=-1995) that the new key holds are left out. For a table whose dates and keys were
    repaired, where a comparison by key and date finds every old row "lost"."""
    group = ("(^|:)[A-Za-z]*(bouwjaar|yearofconstruction|huwelijksjaar|immigratie|startjaar|geboorte)[A-Za-z]*"
             "=-?[0-9]{4}([A-Z]{2}[0-9]{2})?")
    bare = f"regexp_replace(regexp_replace(k, ':period_(span|undated)=[^:]*', '', 'g'), '{group}', '', 'gi')"
    bare = f"ltrim(CASE WHEN starts_with({bare}, '{tid}:') THEN substr({bare}, {len(tid) + 2}) ELSE {bare} END, ':')"
    lost, gone = con.execute(
        "SELECT coalesce(sum(greatest(o - n, 0)), 0), coalesce(sum(gone), 0) FROM ("
        "SELECT b, sum(o) o, sum(n) n, sum(greatest(o - n, 0)) gone FROM (SELECT b, v, sum(o) o, sum(n) n FROM ("
        f"SELECT {bare} b, v, 1 o, 0 n FROM ({_relation(old, old_csv)}) WHERE k IS NOT NULL UNION ALL "
        f"SELECT {bare} b, v, 0 o, 1 n FROM ({_relation(new, False)}) WHERE k IS NOT NULL) GROUP BY b, v) GROUP BY b)"
    ).fetchone()
    return {"lost_rows": int(lost), "changed_values": int(gone) - int(lost)}


def judge(facts: dict, versus: list, allow: dict) -> list:
    """The refusals that stand, as text. `versus`: the comparisons with what is served. `allow`: {reason: max number}."""
    if facts["rows"] == 0 or facts["values"] == 0:
        return [f"EMPTY: {facts['rows']:,} rows, {facts['values']:,} values - never published"]
    if facts.get("made_up_dates"):
        return [f"MADE_UP_DATES: {facts['made_up_dates']} - not published until the crawler takes the table again (--repull)"]
    found = {"null_keys_or_dates": facts["null_keys"] + facts["null_dates"],
             "mostly_empty": facts["rows"] - facts["values"] if facts["values"] < MOSTLY_EMPTY * facts["rows"] else 0,
             "impossible_dates": sum(1 for x in (facts["start"], facts["end"])
                                     if x and not YEARS[0] <= int(x.lstrip("-").split("-")[0]) <= YEARS[1]),
             # a repaired table is judged by its comparison without the period (re_dated)
             "lost_rows": max([c.get("re_dated", c)["lost_rows"] for c in versus], default=0),
             "served_is_newer": 1 if facts.get("served_is_newer") else 0,
             "changed_values": max([n for c in versus for n in [c.get("re_dated", c)["changed_values"]]
                                    if n >= max(MIN_CHANGED, MAX_CHANGED * c["old_rows"])], default=0),
             "more_empty": max([c["became_empty"] for c in versus], default=0)}
    return [f"{k}: {n:,}" + (f" (allowed up to {allow[k]:,})" if k in allow else "")
            for k, n in found.items() if n > allow.get(k, 0)]


def load_reasons(path: str | None, source: str) -> dict:
    """{table: {reason: max}}. The file: {"cbs_nl": {"7233": {"allow": {"lost_rows": 8244}, "why": "..."}}}."""
    if not path:
        return {}
    with open(path, encoding="utf-8") as fh:
        doc = json.load(fh).get(source, {})
    out = {}
    for tid, e in doc.items():
        allow = e.get("allow") or {}
        bad = [k for k, v in allow.items() if k not in REASONS or isinstance(v, bool) or not isinstance(v, int) or v < 1]
        if bad or not allow or len(str(e.get("why") or "").strip()) < 15:
            raise SystemExit(f"--reasons {source}:{tid}: needs `why` (a sentence) and `allow` {{reason: number}} with "
                             f"reasons from {', '.join(REASONS)}; bad: {bad}")
        out[tid] = allow
    return out


# ---------------------------------------------------------------- one table

def file_md5(path: str) -> str:
    h = hashlib.md5()                                                 # noqa: S324 - content id
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def snapshot(src: str, dst: str) -> tuple[str, int]:
    """Copy, prove that the source did not change under the copy, and return (md5, rows)."""
    import pyarrow.parquet as pq                                      # noqa: PLC0415
    a = os.stat(src)
    shutil.copyfile(src, dst)
    b = os.stat(src)
    if (a.st_size, a.st_mtime_ns) != (b.st_size, b.st_mtime_ns) or os.path.getsize(dst) != a.st_size:
        raise Hold("the crawler replaced the file during the copy")
    try:
        md = pq.read_metadata(dst)
    except Exception as e:                                            # noqa: BLE001
        raise Hold(f"unreadable parquet ({type(e).__name__})") from e
    if md.schema.names != COLUMNS:
        raise Hold(f"columns {md.schema.names} are not {COLUMNS}")
    return file_md5(dst), md.num_rows


class Publisher:
    def __init__(self, a, store, folder: str, work: str, reasons: dict, stamp: str, cut: bool):
        self.a, self.store, self.folder, self.reasons, self.stamp, self.cut = a, store, folder, reasons, stamp, cut
        self.source = a.source
        self.work = work
        self.tmp = os.path.join(work, "tmp")
        self.receipts = os.path.join(work, "receipts.jsonl")
        self.made_up = load_made_up() if a.source == "cbs_nl" else {}
        self.ours: dict = {}                                          # {key: etag} of this tool's last writes (main)
        self.stamps: dict | None = None

    def pq_key(self, tid: str) -> str:
        return f"clean_full/{self.source}/{tid}.parquet"

    def csv_key(self, tid: str) -> str:
        return "series/" + urllib.parse.quote(f"{self.source}:{tid}", safe="") + ".csv"

    def receipt(self, tid: str, state: str, **kw) -> dict:
        rec = {"utc": now_utc().isoformat(timespec="seconds"), "stamp": self.stamp, "source": self.source,
               "table": tid, "state": state, **kw}
        with open(self.receipts, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, sort_keys=True, default=str) + "\n")
            f.flush()
            os.fsync(f.fileno())
        return rec

    def publisher_stamp(self, tid: str) -> str | None:
        """The publisher's own date of the version that the crawler holds (cbs_nl: Modified in _modified.json)."""
        if self.stamps is None:                                       # read once: the crawler replaces this file often
            self.stamps = read_json(os.path.join(self.folder, "_modified.json"))
        return self.stamps.get(tid)

    def fingerprint(self, tid: str, md5: str, served: dict) -> list:
        """What a refusal was made from. While it is the same, the answer is the same."""
        return [JUDGE, md5, *[(served.get(k) or {}).get("etag") for k in (self.pq_key(tid), self.csv_key(tid))],
                self.reasons.get(tid, {}), self.made_up["rule"] if tid in self.made_up.get("tables", {}) else None]

    def versus(self, con, old: str, snap: str, tid: str, *, old_csv: bool = False) -> dict:
        c = compare(con, old, snap, old_csv=old_csv)
        if self.source == "cbs_nl" and tid in self.made_up["tables"] and (c["lost_rows"] or c["changed_values"]):
            c["re_dated"] = re_dated(con, old, snap, tid, old_csv=old_csv)
        return c

    def newer_than_ours(self, key: str, obj: dict, src_mtime: float) -> bool:
        """The served object was written after the local file, by somebody else: it may hold a later version."""
        return obj["modified"].timestamp() > src_mtime and self.ours.get(key) != obj["etag"]

    # -- steps
    def make_csv(self, tid: str, snap_root: str, rows: int, out: str) -> dict:
        """The CSV users get, made by core.derive_csv from the snapshot (after T0: from the live file, whose md5
        run_table proves equal to the snapshot's). Returns its object metadata."""
        from core import derive_csv as d                              # noqa: PLC0415
        from core import r2_util                                      # noqa: PLC0415
        sid = f"{self.source}:{tid}"
        saved = {k: os.environ.get(k) for k in ("ECONDL_DATA", "ECONDL_DUCKDB_TMP")}
        # the plain CSV of a large table is a temporary file of derive_csv: here, not on the system disk
        saved_tmp, tempfile.tempdir = tempfile.tempdir, os.path.join(self.tmp, "derive")
        os.makedirs(tempfile.tempdir, exist_ok=True)
        try:
            if not self.cut:
                os.environ["ECONDL_DATA"] = snap_root
            os.environ["ECONDL_DUCKDB_TMP"] = os.path.join(self.tmp, "derive")
            if rows <= SMALL_ROWS:
                body, kw, _digest = r2_util.series_csv_put_args(d._series_csv_bytes(sid))
                with open(out, "wb") as fh:
                    fh.write(body)
                meta = dict(kw["Metadata"])
            else:
                d._series_csv_to_file_sorted(sid, out)
                h = hashlib.md5()                                     # noqa: S324
                with gzip.open(out, "rb") as fh:
                    for chunk in iter(lambda: fh.read(8 << 20), b""):
                        h.update(chunk)
                meta = {r2_util.PLAIN_MD5_KEY: h.hexdigest()}
        finally:
            tempfile.tempdir = saved_tmp
            for k, v in saved.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        meta.update(bytes=str(os.path.getsize(out)), rows=str(rows))  # tools/derive_one.py reads these two
        return meta

    def backup(self, key: str, etag: str, size: int) -> str:
        dst = f"_backup/publish_{self.source}/{self.stamp}/{key}"
        held = self.store.head_meta(dst)
        if held is None:
            self.store.copy_if(key, dst, etag)
            held = self.store.head_meta(dst)
        # a copy keeps the ETag of a single-part object; a multipart original gets a new one, so the size stands in
        same = held is not None and held["ContentLength"] == size and (
            "-" in etag or (held["ETag"] or "").strip('"') == etag)
        if not same:
            raise Failed(f"the backup {dst} is not the object that was compared")
        return dst

    def put(self, key: str, path: str, old_etag: str | None, md5: str, **kw) -> None:
        cond = {"if_match": old_etag} if old_etag else {"if_none_match": True}
        for attempt in range(4):
            try:
                tag = self.store.put_file_if(key, path, **cond, **kw)
            except (ValueError, cutover.CutoverRefused):
                raise
            except Exception as e:                                    # noqa: BLE001 - network: the PUT may have landed
                tag, err = None, type(e).__name__
            else:
                err = "the served object changed since it was compared"
            if tag is None:
                tag = self.store.etag(key)                            # our own first PUT may be there (R1584, R1829)
            if tag == md5:
                return
            if err.startswith("the served") or attempt == 3:
                raise Failed(f"{key}: not written: {err}")
            time.sleep(5 * 2 ** attempt)

    def run_table(self, tid: str, served: dict) -> dict:
        """Steps 2-9 for one table. Returns the receipt; raises Hold (nothing written) or Failed."""
        src = os.path.join(self.folder, f"{tid}.parquet")
        box = os.path.join(self.tmp, "t")
        shutil.rmtree(box, ignore_errors=True)
        os.makedirs(os.path.join(box, self.source))
        snap = os.path.join(box, self.source, f"{tid}.parquet")
        con = spill = None
        t0 = time.time()
        try:
            stamp, src_mtime = self.publisher_stamp(tid), os.stat(src).st_mtime      # before the copy: never too new
            md5, rows = snapshot(src, snap)
            if rows > MAX_ROWS:
                raise Hold(f"{rows:,} rows is over the {MAX_ROWS:,}-row one-CSV ceiling")
            pk, ck = self.pq_key(tid), self.csv_key(tid)
            old_pq, old_csv = (None if self.cut else served.get(pk)), served.get(ck)
            con, spill = _duck(self.tmp, self.a.mem_gb, self.a.threads)
            facts = describe(con, snap)
            facts["made_up_dates"] = made_up_dates(snap, self.source, tid, self.made_up)
            out = {"md5": md5, "bytes": os.path.getsize(snap), "facts": facts, "publisher_stamp": stamp}
            if facts["made_up_dates"]:                                # no permission exists: compare nothing
                return self.receipt(tid, "REFUSED", why=judge(facts, [], {}), seen=self.fingerprint(tid, md5, served), **out)
            versus = []
            pq_same = self.cut or bool(old_pq and old_pq["etag"] == md5)
            if old_pq and not pq_same:
                p = os.path.join(box, "old.parquet")
                self.store.download(pk, p, old_pq["etag"])
                out["versus_parquet"] = self.versus(con, p, snap, tid)
                versus.append(out["versus_parquet"])
                pq_same = out["versus_parquet"]["same"]               # other bytes, the same rows: no upload
                os.remove(p)
            if old_csv:
                p = os.path.join(box, "old.csv.gz")
                self.store.download(ck, p, old_csv["etag"])
                out["versus_csv"] = self.versus(con, p, snap, tid, old_csv=True)
                versus.append(out["versus_csv"])
                os.remove(p)
            facts["served_is_newer"] = [k for k, obj, same in (
                (pk, old_pq, pq_same), (ck, old_csv, bool(old_csv) and out["versus_csv"]["same"]))
                if obj and not same and self.newer_than_ours(k, obj, src_mtime)]
            refusals = judge(facts, versus, self.reasons.get(tid, {}))
            if refusals:
                return self.receipt(tid, "REFUSED", why=refusals, seen=self.fingerprint(tid, md5, served), **out)
            csv_same = bool(old_csv) and out["versus_csv"]["same"]
            if pq_same and csv_same:
                if self.source == "gus_dbw" and self.a.apply:
                    self.note_gus_published(tid, md5)
                return self.receipt(tid, "CURRENT", csv_etag=old_csv["etag"], pq_etag=old_pq and old_pq["etag"], **out)
            new_csv = os.path.join(box, "new.csv.gz")
            if not csv_same:
                meta = self.make_csv(tid, box, rows, new_csv)
                if not compare(con, snap, new_csv, new_csv=True)["same"]:
                    raise Hold("the CSV that was made does not hold the parquet's rows")
                out["csv_bytes"] = os.path.getsize(new_csv)
                out["csv_md5"] = file_md5(new_csv)
            for p in (snap, new_csv):
                if os.path.exists(p) and os.path.getsize(p) >= MAX_OBJECT:
                    raise Hold(f"{os.path.basename(p)} is over the single-PUT limit")
            if self.cut and file_md5(src) != md5:
                raise Hold("the crawler replaced the file during the work")
            if not self.a.apply:
                return self.receipt(tid, "WOULD_PUBLISH", parquet=not pq_same, csv=not csv_same, **out)

            # -------- writes start here
            out["backup"] = {}
            if old_pq and not pq_same:
                out["backup"][pk] = self.backup(pk, old_pq["etag"], old_pq["size"])
            if old_csv and not csv_same:
                out["backup"][ck] = self.backup(ck, old_csv["etag"], old_csv["size"])
            # Written BEFORE the first PUT: a killed run leaves the names of its backups, and --rollback reads them.
            self.receipt(tid, "WRITING", md5=md5, csv_md5=out.get("csv_md5"), backup=out["backup"],
                         parquet=not pq_same, csv=not csv_same)
            if not pq_same:
                self.put(pk, snap, old_pq and old_pq["etag"], md5)
            if not csv_same:
                self.put(ck, new_csv, old_csv and old_csv["etag"], out["csv_md5"], gzip_csv=True, metadata=meta)
            # -------- read back what a user is served now
            back = os.path.join(box, "back")
            if not pq_same and self.store.download(pk, back) != md5:
                raise Failed("the parquet read back is not the file that was sent")
            if not csv_same:
                if self.store.download(ck, back) != out["csv_md5"]:
                    raise Failed("the CSV read back is not the file that was sent")
                h = self.store.head_meta(ck)
                if h["ContentEncoding"] != "gzip":
                    raise Failed("the CSV is stored without its gzip marker")
                if not compare(con, snap, back, new_csv=True)["same"]:
                    raise Failed("the CSV read back does not hold the parquet's rows")
            out["seconds"] = round(time.time() - t0, 1)
            rec = self.receipt(tid, "PUBLISHED", parquet=not pq_same, csv=not csv_same,
                               csv_etag=out.get("csv_md5") or old_csv["etag"],
                               pq_etag=(old_pq and old_pq["etag"]) if pq_same else md5, **out)
            if self.source == "gus_dbw":
                self.note_gus_published(tid, md5)
            return rec
        finally:
            if con is not None:
                con.close()
            if spill:
                shutil.rmtree(spill, ignore_errors=True)
            shutil.rmtree(box, ignore_errors=True)

    def note_gus_published(self, tid: str, md5: str) -> None:
        """The other side of the crawler's _publish_owed.jsonl; the digest counts the difference (jobs/gus_dbw_refresh)."""
        from jobs import gus_dbw_refresh as g                         # noqa: PLC0415
        g._append_line(os.path.join(self.folder, g.PUBLISHED_FILE),
                       {"area": tid[len("area_"):], "md5": md5, "stamp": self.stamp,
                        "published_utc": now_utc().isoformat(timespec="seconds")})

    def prune_backups(self, past: list) -> int:
        """Delete this tool's own backups that are older than KEEP_BACKUPS_DAYS. Only keys that a receipt names, only
        below this source's backup folder, and only of a table whose last receipt proves what is served."""
        log = os.path.join(self.work, "pruned.jsonl")
        gone = {r["key"] for r in read_receipts(log)}
        good, limit = settled(past), (now_utc() - dt.timedelta(days=KEEP_BACKUPS_DAYS)).isoformat(timespec="seconds")
        n = 0
        for r in past:
            if r["state"] != "WRITING" or r["utc"] >= limit or r["table"] not in good:
                continue
            for key in (r.get("backup") or {}).values():
                if key in gone or not key.startswith(f"_backup/publish_{self.source}/"):
                    continue
                if self.store.etag(key) is not None:                  # after T0 an older backup stands in R2, not here
                    self.store.delete(key)
                gone.add(key)
                with open(log, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps({"utc": now_utc().isoformat(timespec="seconds"), "table": r["table"], "key": key}) + "\n")
                n += 1
        return n

    def rollback(self, tid: str) -> int:
        """Put back what the last write of EACH object replaced, only while the served object is still that write's. (A
        run killed between the two objects and completed by the next leaves them in two records.)"""
        recs = [r for r in read_receipts(self.receipts) if r["table"] == tid and r["state"] == "WRITING"]
        if not recs:
            print(f"{tid}: no write is recorded")
            return 1
        rc = 0
        for key, flag, field in ((self.pq_key(tid), "parquet", "md5"), (self.csv_key(tid), "csv", "csv_md5")):
            r = next((x for x in reversed(recs) if x[flag]), None)
            if r is None:
                continue
            ours, bk = r[field], (r.get("backup") or {}).get(key)
            cur = self.store.etag(key)
            if cur != ours:
                print(f"{key}: not ours now (it changed later, or this write did not reach it) - left alone")
            elif not bk:
                print(f"{key}: it was new, so there is no older version - left alone")
                rc = 1
            elif not self.a.apply:
                print(f"{key}: would be put back from {bk}")
            else:
                b = self.store.head_meta(bk)
                if b is None:
                    print(f"{key}: the backup {bk} is not there any more")
                    rc = 1
                    continue
                self.store.copy_if(bk, key, b["ETag"])
                now = self.store.head_meta(key)
                ok = now["ContentLength"] == b["ContentLength"] and now["ContentEncoding"] == b["ContentEncoding"]
                print(f"{key}: put back from {bk}" if ok else f"{key}: THE COPY DOES NOT MATCH {bk}")
                rc = rc or (0 if ok else 1)
        if self.a.apply:
            self.receipt(tid, "ROLLED_BACK" if rc == 0 else "ROLLBACK_INCOMPLETE")
        return rc


def read_receipts(path: str) -> list:
    """Every whole line; a torn last line (a killed run) is skipped."""
    out = []
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            for ln in fh:
                try:
                    out.append(json.loads(ln))
                except ValueError:
                    continue
    return out


def settled(receipts: list) -> dict:
    """{table: its last PUBLISHED or CURRENT receipt}; anything later (a rollback, a new write) cancels it."""
    out = {}
    for r in receipts:
        if r["state"] in ("PUBLISHED", "CURRENT"):
            out[r["table"]] = r
        elif r["state"] in ("WRITING", "ROLLED_BACK", "ROLLBACK_INCOMPLETE"):
            out.pop(r["table"], None)
    return out


def last_writes(receipts: list) -> dict:
    """{key: etag} that this tool last wrote, from the WRITING records."""
    out = {}
    for r in receipts:
        if r["state"] == "WRITING":
            base = f"{r['source']}:{r['table']}"
            if r.get("parquet"):
                out[f"clean_full/{r['source']}/{r['table']}.parquet"] = r["md5"]
            if r.get("csv"):
                out["series/" + urllib.parse.quote(base, safe="") + ".csv"] = r["csv_md5"]
    return out


def write_dates(path: str, receipts: list) -> int:
    """dates.tsv: every table whose last receipt proves what is served. Empty dates = the table has no dated row."""
    rows = [(f"{r['source']}:{t}", r["facts"].get("start") or "", r["facts"].get("end") or "")
            for t, r in sorted(settled(receipts).items()) if r.get("facts")]
    with open(path + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
        fh.writelines("\t".join(x) + "\n" for x in rows)
    os.replace(path + ".tmp", path)
    return len(rows)


def unfinished(receipts: list) -> set:
    """Tables with a write that nobody read back (a killed run) or a failure, and no proof since. A refusal afterwards
    is no proof: the parquet and the CSV of such a table can be of two versions."""
    out = set()
    for r in receipts:
        if r["state"] in ("WRITING", "FAILED", "ROLLBACK_INCOMPLETE"):
            out.add(r["table"])
        elif r["state"] in ("PUBLISHED", "CURRENT", "ROLLED_BACK"):
            out.discard(r["table"])
    return out


# ---------------------------------------------------------------- the round

def read_json(path: str) -> dict:
    """{} when there is no such file or it cannot be read."""
    try:
        with open(path, encoding="utf-8") as fh:
            doc = json.load(fh)
        return doc if isinstance(doc, dict) else {}
    except (OSError, ValueError):
        return {}


def write_json(path: str, doc: dict) -> None:
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1)
    for left in range(5, -1, -1):
        try:
            os.replace(path + ".tmp", path)
            return
        except PermissionError:                                       # the guard beat has it open
            if not left:
                raise
            time.sleep(0.2)


def round_stamp(source: str, folder: str) -> str | None:
    """When the crawler last ended something that is to be published: cbs_nl's _round.json (written after every table of
    CBS's list had its turn), gus_dbw's newest owed area. ISO UTC, so that text compares as time."""
    if source == "cbs_nl":
        return read_json(os.path.join(folder, "_round.json")).get("ended_utc")
    from jobs import gus_dbw_refresh as g                             # noqa: PLC0415
    owed, _bad = g.owed_areas(folder)
    return max((dt.datetime.fromisoformat(r["rebuilt_utc"]).astimezone(dt.timezone.utc).isoformat(timespec="seconds")
                for r in owed.values()), default=None)


def titles_of(source: str, folder: str) -> dict:
    """The publisher's titles: the crawler's own list, else the title map that catalog_table_grain reads."""
    from tools import catalog_table_grain as g                        # noqa: PLC0415
    return g.titles_of(source, folder)


def catalogue_step(source: str, dates: str, owed: str | None) -> list:
    """List every published table that has no catalogue row, and refresh the dates. Returns the new ids. The ids of all
    changed rows are added to `owed` (None after T0: the local catalogue is then the public one)."""
    from core import catalog_path                                     # noqa: PLC0415
    from core.derive_csv import _catalog_ids                          # noqa: PLC0415
    from tools import catalog_table_grain as g                        # noqa: PLC0415
    before = {sid for sid, _s in _catalog_ids(None, [source])}
    changed = dates + ".ids"
    if os.path.exists(changed):
        os.remove(changed)
    with catalog_path.write_session():
        if g.main([source, "--apply"]) or g.main([source, "--dates-from", dates, "--apply"]):
            raise Failed("the catalogue step refused")
    new = sorted({sid for sid, _s in _catalog_ids(None, [source])} - before)
    if owed:
        ids = set(new)
        for f in (changed, owed):
            if os.path.exists(f):
                with open(f, encoding="utf-8") as fh:
                    ids |= {ln.strip() for ln in fh if ln.strip()}
        with open(owed + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
            fh.writelines(s + "\n" for s in sorted(ids))
        os.replace(owed + ".tmp", owed)
    return new


def count_lines(path: str) -> int:
    if not os.path.exists(path):
        return 0
    with open(path, encoding="utf-8") as fh:
        return sum(1 for ln in fh if ln.strip())


def sync_d1(owed: str) -> str:
    """Send the owed rows to the public catalogue with the repository's own tool, which empties the file when it is done."""
    n = count_lines(owed)
    if not n:
        return "nothing to send"
    if n > MAX_SYNC_IDS:
        return f"NOT SENT: {n} rows are over the limit of {MAX_SYNC_IDS} for an automatic run"
    rc = subprocess.run([sys.executable, "-B", os.path.join(ROOT, "core", "sync_catalog_d1.py"), "--ids-file", owed],
                        cwd=ROOT, timeout=3600).returncode
    return f"{n} rows sent" if rc == 0 else f"FAILED: sync_catalog_d1 ended with {rc}"


class Digests:
    """The local md5 of every table, read again only when the file's size or time changed: a round comes every day, and the
    folder holds more than a hundred GB."""

    def __init__(self, path: str):
        self.path, self.old, self.new = path, read_json(path), {}

    def of(self, tid: str, path: str) -> tuple:
        from core.derive_csv import _local_digests                    # noqa: PLC0415
        st = os.stat(path)
        r = self.old.get(tid)
        if not (r and r[:2] == [st.st_size, st.st_mtime_ns]):
            _size, md5, multi = _local_digests(path)
            r = [st.st_size, st.st_mtime_ns, md5, sorted(multi.values())]
        self.new[tid] = r
        return r[2], r[3]

    def save(self) -> None:
        write_json(self.path, {**self.old, **self.new})


def classify(tid: str, md5: str, multi: list, pq_obj: dict | None, csv_obj: dict | None, done: dict, cut: bool) -> str:
    """Cheap first look: listing + local md5. SAME needs a proof for BOTH objects: the parquet's ETag is the local
    file's (single-part md5, or the multipart form), and the CSV is newer than that parquet or was verified."""
    if csv_obj is None or (pq_obj is None and not cut):
        return "NEW" if csv_obj is None and pq_obj is None else ("NO_CSV" if csv_obj is None else "NO_PARQUET")
    r = done.get(tid)
    if r and r["md5"] == md5 and r["csv_etag"] == csv_obj["etag"] and (cut or pq_obj["etag"] == r["pq_etag"]):
        return "SAME"
    if cut:
        return "CHECK_CSV"                                            # only a comparison can tell
    if pq_obj["etag"] != md5 and pq_obj["etag"] not in multi:
        return "DIFFERS"
    return "SAME" if csv_obj["modified"] >= pq_obj["modified"] else "CSV_OLDER"


def wait_for_heavy(deadline: float, stop: str) -> str | None:
    """Wait while the workstation's heavy pass runs. Returns why the run must end, or None to go on."""
    said = False
    while True:
        if os.path.exists(stop):
            return f"the stop file {stop} exists"
        if time.time() >= deadline:
            return "the time budget is used"
        if not os.path.exists(os.path.join(writer_lock.LIVE_LOGS, "local_heavy.lock")):
            return None
        if not said:
            print("waiting: local_heavy.lock exists", flush=True)
            said = True
        time.sleep(30)


FIRST = ("NEW", "NO_CSV", "NO_PARQUET")          # a user cannot get these at all, so they go before a revision


def run_all(argv: list, store) -> int:
    """One source after the other. A source that cannot run does not stop the next one."""
    codes = []
    for src in SOURCES:
        try:
            codes.append(main([src if x == "all" else x for x in argv], store=store))
        except (Exception, SystemExit) as e:                          # noqa: BLE001
            print(f"{src}: NOT RUN: {type(e).__name__} {e if isinstance(e, SystemExit) else ''}", flush=True)
            codes.append(1)
    return 1 if 1 in codes else 3 if 3 in codes else 0


def main(argv=None, *, store=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", required=True, choices=sorted(SOURCES) + ["all"])
    ap.add_argument("--round", action="store_true", help="the desktop pass's run: see THE ROUND above")
    ap.add_argument("--sync-d1", action="store_true", help="with --round: also send the new catalogue rows to D1")
    ap.add_argument("--apply", action="store_true", help="publish; without it only --work and the lock are written")
    ap.add_argument("--quick", action="store_true", help="listing and local md5 only: no download, no comparison")
    ap.add_argument("--only", default="", help="comma-separated table ids")
    ap.add_argument("--ids-file", help="one table id per line")
    ap.add_argument("--new-tables", action="store_true",
                    help="also take NAMED tables that are not catalogued yet; catalogue them afterwards")
    ap.add_argument("--reasons", help="JSON of allowed refusals per table")
    ap.add_argument("--rollback", metavar="TABLE", help="put back what the table's last write replaced")
    ap.add_argument("--data", default=LIVE_DATA, help="the clean_full folder of the crawler")
    ap.add_argument("--work", default=DEFAULT_WORK)
    ap.add_argument("--max-hours", type=float, default=6.0)
    ap.add_argument("--max-gb", type=float, default=200.0, help="stop after this much local parquet was handled")
    ap.add_argument("--max-tables", type=int, default=0)
    ap.add_argument("--mem-gb", type=int, default=8)
    ap.add_argument("--threads", type=int, default=2)
    a = ap.parse_args(argv)
    if a.quick and a.apply:
        raise SystemExit("--quick writes nothing; --apply needs the full comparison")
    if a.new_tables and not (a.only or a.ids_file):
        raise SystemExit("--new-tables needs the tables by name (--only or --ids-file)")
    if a.round and (a.quick or a.only or a.ids_file or a.rollback):
        raise SystemExit("--round takes every table; name tables without it")
    if a.source == "all":
        if not a.round:
            raise SystemExit("--source all is for --round")
        return run_all(argv, store)
    from updater.orchestrate import FIRSTPASS_DIRS                    # noqa: PLC0415
    if a.source not in FIRSTPASS_DIRS:
        raise SystemExit(f"{a.source} is not deferred by the updater (FIRSTPASS_DIRS), so another writer may have it")
    folder = os.path.join(a.data, a.source)
    work = os.path.join(a.work, a.source)
    os.makedirs(os.path.join(work, "tmp"), exist_ok=True)
    cut = cutover.is_cut_over()
    status_path, owed = os.path.join(work, "status.json"), os.path.join(work, "catalogue_owed.txt")
    status = read_json(status_path)
    if a.round:
        crawled = round_stamp(a.source, folder)
        status.update(measured_utc=now_utc().isoformat(timespec="seconds"), crawl_round=crawled,
                      off=a.apply and not os.path.exists(os.path.join(a.work, "ENABLED")))
        if status["off"] or not crawled or crawled <= (status.get("round_done") or ""):
            write_json(status_path, status)
            print(f"{a.source}: nothing to do: " + ("switched off (no ENABLED file in --work)" if status["off"] else
                  f"no crawl round ended since the last publish round (crawl {crawled}, done {status.get('round_done')})"))
            return 0
        own = os.path.join(work, "reasons.json")
        a.reasons = a.reasons or (own if os.path.exists(own) else None)
    try:
        import psutil                                                 # noqa: PLC0415
        if os.name == "nt":
            psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    except Exception as e:                                            # noqa: BLE001
        print(f"priority not lowered ({type(e).__name__})")
    # dry runs too: two runs would share --work, and a comparison during someone's write is worth nothing
    writer_lock.hold(writer_lock.STORE_LOCK_PREFIX + a.source, "tools/publish_local_crawl.py")
    from updater import blob                                          # noqa: PLC0415
    if store is None:
        store = blob.csv_store() if (a.apply or cut) else blob.R2Blob(write=False)
    stamp = now_utc().strftime("%Y%m%dT%H%M%SZ")
    pub = Publisher(a, store, folder, work, load_reasons(a.reasons, a.source), stamp, cut)
    if a.rollback:
        return pub.rollback(a.rollback)

    good, held = inventory(folder, a.source)
    from core.derive_csv import _catalog_ids                          # noqa: PLC0415
    listed = {sid.split(":", 1)[1] for sid, _s in _catalog_ids(None, [a.source])}
    served = {} if cut else dict(store.list_meta(f"clean_full/{a.source}/"))
    served.update(store.list_meta("series/" + urllib.parse.quote(f"{a.source}:", safe="")))
    if not listed or not served:
        raise SystemExit(f"REFUSING: {len(listed)} catalogued ids and {len(served)} served objects - one list is empty")
    want = {x.strip() for x in a.only.split(",") if x.strip()}
    if a.ids_file:
        with open(a.ids_file, encoding="utf-8") as fh:
            want |= {ln.strip() for ln in fh if ln.strip()}
    past = read_receipts(pub.receipts)
    done, open_ = settled(past), unfinished(past)
    pub.ours = last_writes(past)
    dates = os.path.join(work, "dates.tsv")
    write_dates(dates, past)
    unlisted = sorted(set(good) - listed)
    no_file = sorted(listed - set(good) - {t for t, _w in held})
    todo, counts, kept, waiting = [], {}, {}, {}
    last = {r["table"]: r for r in past}
    digests = Digests(os.path.join(work, "md5.json"))
    titles = titles_of(a.source, folder) if a.round else {}
    eligible = set(good) & (listed | want if a.new_tables else set(good) if a.round else listed)
    for tid in sorted(eligible, key=lambda t: (good[t]["size"], t)):
        if want and tid not in want:
            continue
        if a.round and tid not in listed and not titles.get(tid):
            waiting[tid] = "the publisher's title is not known yet"
            continue
        r = last.get(tid)
        if r and r["state"] == "ROLLED_BACK" and tid not in want:
            kept[tid] = "it was rolled back: publish it by name (--only)"
            continue
        md5, multi = digests.of(tid, os.path.join(folder, f"{tid}.parquet"))
        if a.round and r and r["state"] == "REFUSED" and r.get("seen") == pub.fingerprint(tid, md5, served):
            kept[tid] = "; ".join(r["why"])
            continue
        c = classify(tid, md5, multi, served.get(pub.pq_key(tid)), served.get(pub.csv_key(tid)), done, cut)
        if c == "SAME" and tid in open_:
            c = "NOT_READ_BACK"
        counts[c] = counts.get(c, 0) + 1
        if c != "SAME" or tid in want:                                # a table that is named is always compared
            todo.append((tid, c))
    digests.save()
    todo.sort(key=lambda x: x[1] not in FIRST)                        # stable: the smallest first in each part
    plan = {"utc": now_utc().isoformat(timespec="seconds"), "stamp": stamp, "source": a.source, "apply": a.apply,
            "finished": len(good), "held": held, "catalogued": len(listed), "not_catalogued": unlisted,
            "catalogued_without_file": no_file, "classes": counts, "waiting_for_a_person": kept, "waiting": waiting,
            "todo": [{"table": t, "class": c, "bytes": good[t]["size"], "note": good[t]["note"]} for t, c in todo]}
    with open(os.path.join(work, f"plan_{stamp}.json"), "w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=1)
    print(f"{a.source}: {len(good):,} finished, {len(held)} held, {len(unlisted)} finished but not catalogued, "
          f"{len(no_file)} catalogued without a finished file\n  classes {counts}\n  to handle {len(todo):,} tables, "
          f"{sum(good[t]['size'] for t, _c in todo) / 1e9:.2f} GB\n  plan {os.path.join(work, f'plan_{stamp}.json')}")
    missing = sorted(want - {t for t, _c in todo})
    if missing:
        print(f"  NOT HANDLED of the named tables: {missing[:20]}")
    if kept:
        print(f"  {len(kept)} tables wait for a person: {dict(list(kept.items())[:5])}")
    if a.quick:
        return 0

    deadline, stop = time.time() + a.max_hours * 3600, os.path.join(a.work, "STOP")
    states, shares, gb, bad_run, result = {}, [], 0.0, 0, {}
    ended = None
    for i, (tid, c) in enumerate(todo):
        ended = wait_for_heavy(deadline, stop)
        if ended is None and a.max_tables and i >= a.max_tables:
            ended = "--max-tables is reached"
        if ended is None and i and gb + good[tid]["size"] / 1e9 > a.max_gb:
            ended = "--max-gb is reached"
        if ended is None and shutil.disk_usage(work).free < 50 * good[tid]["size"] + 20e9:
            ended = "too little free space in --work"
        if ended:
            break
        gb += good[tid]["size"] / 1e9
        try:
            r = pub.run_table(tid, served)
            st, line = r["state"], "; ".join(r.get("why", []))
            bad_run = 0
            seen = [r[k].get("re_dated", r[k])["changed_values"] / max(r[k]["old_rows"], 1)
                    for k in ("versus_parquet", "versus_csv") if k in r]
            shares += [max(seen)] if seen else []
        except Hold as e:
            st, line = "HELD", str(e)
            pub.receipt(tid, st, why=[line])
            bad_run = 0
        except Exception as e:                                        # noqa: BLE001
            # the class and a service's error code only: a message can carry a URL or a header
            code = getattr(e, "response", {}).get("Error", {}).get("Code", "") if hasattr(e, "response") else ""
            st, line = "FAILED", str(e) if isinstance(e, Failed) else f"{type(e).__name__} {code}".strip()
            pub.receipt(tid, st, why=[line])
            bad_run += 1
        states[st] = states.get(st, 0) + 1
        result[tid] = (st, line)
        print(f"[{i + 1}/{len(todo)}] {tid} {c} -> {st} {line}", flush=True)
        if bad_run >= MAX_CONSECUTIVE_FAILURES:
            ended = f"{bad_run} tables failed one after the other"
            break
    print(f"dates of {write_dates(dates, read_receipts(pub.receipts)):,} published tables: {dates}")
    if shares:
        shares.sort()
        print(f"changed share of {len(shares):,} compared tables: "
              + ", ".join(f"p{q} {shares[min(len(shares) - 1, q * len(shares) // 100)]:.4f}" for q in (50, 90, 95, 99, 100))
              + f"; over the limit of {MAX_CHANGED}: {sum(s > MAX_CHANGED for s in shares)}")
    print(f"DONE {states} of {len(todo)}" + (f"; ENDED EARLY: {ended}" if ended else ""))
    if a.round:
        return end_round(pub, a, status, status_path, crawled, result, kept, unlisted, dates, None if cut else owed, ended)
    # 3 = the run is good but not complete (a budget, the stop file): start the same command again
    return 1 if states.get("FAILED") or states.get("REFUSED") or missing else 3 if ended else 0


def end_round(pub, a, status: dict, status_path: str, crawled: str, result: dict, kept: dict, unlisted: list, dates: str,
              owed: str | None, ended: str | None) -> int:
    """The catalogue step, the old backups and status.json. 0 = the round is complete (refusals wait for a person, they are no
    error), 3 = ended early, 1 = a table or a step failed. Only a complete round is not started again."""
    refused = {**kept, **{t: line for t, (st, line) in result.items() if st == "REFUSED"}}
    failed = [t for t, (st, _l) in result.items() if st == "FAILED"]
    sent = [t for t, (st, _l) in result.items() if st == "PUBLISHED"]
    steps, listed_now, pruned = [], [], 0
    past = read_receipts(pub.receipts)
    if a.apply:
        proved = settled(past)
        try:
            if sent or any(t in proved for t in unlisted):
                listed_now = catalogue_step(a.source, dates, owed)
        except (Exception, SystemExit) as e:                          # noqa: BLE001
            steps.append(f"catalogue: {type(e).__name__}")
        if a.sync_d1 and owed:
            try:
                said = sync_d1(owed)
            except Exception as e:                                    # noqa: BLE001
                said = f"FAILED: {type(e).__name__}"
            print(f"  public catalogue: {said}")
            if said.startswith(("FAILED", "NOT SENT")):
                steps.append(f"public catalogue: {said}")
        try:
            pruned = pub.prune_backups(past)
        except Exception as e:                                        # noqa: BLE001
            steps.append(f"old backups: {type(e).__name__}")
    new_ok = {s.split(":", 1)[1] for s in listed_now}
    new_no = {t: refused[t] for t in unlisted if t in refused}
    status.update(
        measured_utc=now_utc().isoformat(timespec="seconds"), stamp=pub.stamp, apply=a.apply, ended_early=ended,
        published=len(sent), current=sum(st == "CURRENT" for st, _l in result.values()), failed=sorted(failed),
        held={t: line for t, (st, line) in result.items() if st == "HELD"}, refused=refused,
        new={"published": len(new_ok), "refused": new_no, "waiting": len(set(unlisted) - new_ok - set(new_no))},
        half_done=sorted(unfinished(past)), steps_failed=steps, backups_removed=pruned,
        catalogue_owed=count_lines(owed) if owed else 0)
    bad = bool(failed or steps)
    if a.apply and not ended and not bad:
        status["round_done"] = crawled
    write_json(status_path, status)
    print(f"  new tables: published {len(new_ok)}, waiting {status['new']['waiting']}, refused {len(new_no)}")
    return 1 if bad else 3 if ended else 0


if __name__ == "__main__":
    sys.exit(main())
