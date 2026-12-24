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
               person can allow a named reason for a named table up to a stated number (--reasons). Four refusals cannot
               be allowed: an empty table, one with made-up dates (made_up_dates) until the crawler has taken it
               again, one with two rows for the same key and date, and one whose frequency marks do not fit its dates
               (wrong_marks). A table of that list, taken again, has other keys and dates: it is judged by a comparison
               that leaves the period out (re_dated). A table that got its frequency marks (:period_type=) is compared
               without them, but only while the served object has none.
  5 CSV        made from the snapshot, then compared with the snapshot, before anything is written.
  6 back up    server-side copy of both old objects, only while they hold the version that was compared; proved by HEAD.
  7 upload     ONE conditional PUT each: If-Match the compared version, or If-None-Match for a new object.
  8 read back  both objects are downloaded again; the parquet's md5 and the CSV's rows must be the snapshot's.
  9 receipt    one fsynced JSON line in <work>/<source>/receipts.jsonl.

THE DRY RUN IS THE DEFAULT: steps 1-5 (with --quick only the listing and the local md5), no write but in --work.

LOCK. updater.writer_lock "publish_<source>", one per machine, also taken by core.derive_csv, core.upload_r2 and
tools/derive_one.py for these sources. Only sources in FIRSTPASS_DIRS are accepted: the updater, local or CI, defers them
(updater/orchestrate.py), so no other writer has them. The run waits while logs/local_heavy.lock exists.

THE SINGLE WRITER LOCK (after T0, core/catalog_path) is held only while ONE table is written - steps 6 to 9 - and for the
catalogue step, never between two tables (Gate.writing). That is safe: the comparison needs no lock, because each PUT names the
version that was compared; no other program may write these objects (the lock above); and a table that is not finished is
completed by the next run. A pass, a swap or a backup that waits for the lock gets it after the open table: this run also
looks for a waiter's marker (<lock>.want) before it takes the lock again.

AFTER T0 the served parquets are the files of data/clean_full on this machine (SERVED_DATA), and the CSVs are in the self-hosted
store. Two forms, told apart by --data:
  * --data is another folder, where the crawler's new files wait: the same steps 1-9 as before T0. ServedFolder gives the
    served files the form of R2's objects: the old file is copied to data/_backup/publish_<source>/, the new one is copied
    beside it and takes its place in one step, and both are read back. The waiting file stays where it is.
  * --data is SERVED_DATA itself: the crawler wrote the served file, there is no parquet to put, steps 6-8 are for the CSV.
The run must be started from the live checkout (updater.blob enforces it).

THE ROUND (--round --apply --source all): what the desktop pass starts after its own work, one source after the other. Off
until <work>/ENABLED exists. A source is taken when its crawler finished a round since the last complete one (round_stamp).
Tables that were never public come first, NEW ones too, with the same checks and only with a title from the publisher; then
the catalogue step lists them (catalogue_step). A refusal is remembered (fingerprint) and waits for a person, who allows it in
<work>/<source>/reasons.json or not; it is not an error of the run. A table that was rolled back waits until it is named with
--only. <work>/<source>/status.json goes to the daily mail through tools/guard_heartbeat.py. NOTHING IS EVER DELETED: the
mail says how many backups there are and their size. The PUBLIC catalogue (D1) is not written: its sync is switched off by a
decision of the owner (R542, R1602). The API answers 404 for an id that D1 does not hold (api/worker/src/series.ts, step 1),
so until T0 a NEW table is stored and in the local catalogue, but no user can find or download it, and a corrected date stays
the old one in public. The ids wait in catalogue_owed.txt, and the mail says how many tables wait.

BEFORE THE FIRST UPLOAD a person does three things; until then --apply refuses, and a round says why in the mail:
  * the limit of changed values: take it from a full dry run, set MAX_CHANGED and the source's line in LIMIT_MEASURED, by a reviewed commit;
  * <work>/<source>/never_publish.txt: one table and the reason per line (an empty file = none). Such a table is never
    uploaded and never listed in the catalogue, by nobody. A missing file stops the uploads: it could be a lost one;
  * <work>/ENABLED: each --apply asks for it, by hand too. While it exists, the round starts by itself after a pass; so for a
    first upload by hand make it just before the run and take it away after it. --rollback works without it.
A table that was in the catalogue and is not there now was taken out by somebody: it is not new, it waits for a person.

TIME. --max-hours is for the whole run, all sources together, waiting included. Between two tables, and between two files of
the first md5 pass, the run looks at the clock and the STOP file, and waits while the heavy pass runs, QUIET_PYTHON exists,
or it is 02:00 to 06:00 in Chicago (the nightly backup). A run that hangs is ended by HANG_GRACE_S after its limit: a
killed run is completed by the next one.
AFTER T0 the hours of the update passes and of the nightly backup are read from configs/desktop_passes.json; without a good file
nothing is uploaded, and the mail says why. No table is begun that would not end before the next of these hours, by the times
in receipts.jsonl plus a margin (time_model, margin); nothing is begun from the first hour of the backup to the small pass;
and a write that hangs is ended before the next hour. Such a round ends early and says how many tables wait, and which ones
are too long for every gap between two of these hours.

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
import contextlib
import datetime as dt
import faulthandler
import gzip
import hashlib
import json
import os
import re
import shutil
import sqlite3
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
SERVED_DATA = LIVE_DATA             # after T0: the folder of the served parquets
DEFAULT_WORK = writer_lock.LOCAL_PUBLISH_WORK
JUDGE = "2026-12-24"                # change it with judge(), compare() or re_dated(): remembered refusals are then judged again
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
# period and a rebased index all look like that. Measured on cbs_nl, 2026-12-24, files on this computer against the served ones
# of August: of 929 compared tables, 471 had no changed value; the share of changed values was at most 0.10 in 90% and at most 0.21
# in 95% of the tables. 46 tables were over this limit, 25 of them without a lost row. Each dry run prints the shares ("changed
# share"); a source without its own measured line below is not uploaded.
MAX_CHANGED = 0.20
MIN_CHANGED = 100                   # a small table may change more: up to this many values,
SMALL_SHARE = 0.50                  # ... but never more than this share (see change_limit)
LIMIT_MEASURED = {                  # {source: the dry run that shows that the limit fits it}. Without its line --apply is refused
    "cbs_nl": "dry run of 2026-12-24 16:47Z: 967 of its 999 tables were handled at 18:52Z, 929 of them compared"}
YEAR_TO_DATE = "period_span=year-to-date"     # jobs/ingest_cbs_nl.py YEAR_TO_DATE: the running year, another value every month
CSV_RULE_KEY = "date-rule"          # the crawler's date rule in the metadata of the CSV that users get
QUIET_FILE = r"F:\work\econ_finish\QUIET_PYTHON"             # its presence asks every program of this workstation to wait
BACKUP_HOURS = (2, 6)               # America/Chicago; tools/cadence_decision.ps1 Get-BackupWindowHold has the same window
HANG_GRACE_S = 2 * 3600             # a run is ended by force this long after its time limit
HOURS_FILE = os.path.join(ROOT, "configs", "desktop_passes.json")      # the hours of the passes and the backup after T0
WRITE_WAIT_S = 900                  # a compared table waits this long for the writer lock; then its turn is over
WANT_FRESH_S = 1800                 # an older <writer lock>.want is of a waiter that is gone (jobs/statcan_selfhost_lane.py)
KILL_BEFORE_S = 60                  # a write that hangs is ended this long before the next pass or backup
# How long a table takes before one was measured: a careful guess, NOT a measurement (time_model).
UNMEASURED_S, UNMEASURED_S_PER_GB, SMALL_BYTES = 120.0, 3600.0, 10_000_000
UNMEASURED_CATALOGUE_S = 600.0
SLOW_DAYS = 7


class Hold(Exception):
    """This table is not published now; the text says why. Nothing was written for it."""


class Failed(Exception):
    """A step failed after a write may have happened. The next run repeats the table."""


class NotNow(Exception):
    """The lock or the hour does not allow a write now; the text says why. Nothing was written. `need_s`: the seconds of a
    write that comes too late for the next hour (a smaller table can still go); None: no table can be written now."""

    def __init__(self, text: str, need_s: "float | None" = None):
        super().__init__(text)
        self.need_s = need_s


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


def doubled(con, path: str) -> int:
    """Rows too many: how many rows have a key and date that another row has already. A user cannot tell which value is right."""
    return int(con.execute(f"SELECT coalesce(sum(c - 1), 0) FROM (SELECT count(*) c FROM ({_relation(path, False)}) "
                           "GROUP BY k, d)").fetchone()[0])


# The dates that a family of CBS periods can have (jobs/ingest_cbs_nl.py PERIOD_TYPES). The four without a rule: any day.
_FITS = {"MM": "day(d) = 1", "KW": "day(d) = 1 AND month(d) IN (1, 4, 7, 10)", "HJ": "day(d) = 1 AND month(d) IN (1, 7)",
         "JJ": "month(d) = 12 AND day(d) = 31", "SJ": "month(d) = 7 AND day(d) = 31", "2SJ": "month(d) = 7 AND day(d) = 31",
         "year-average": "month(d) = 12 AND day(d) >= 30", "DAY": "true", "W1": "true", "W4": "true", "other": "true"}
_MARK = ":period_type="


def wrong_marks(con, path: str) -> int:
    """How many rows of a file with frequency marks have a date that their frequency cannot have. The comparison with the served
    file leaves the marks out, so it cannot see a year that is marked as a quarter. The rows without any mark of the period must fit
    the family that the file names as the one without a mark. A file without marks: 0."""
    fits = "CASE f " + " ".join(f"WHEN '{f}' THEN {sql}" for f, sql in _FITS.items()) + " ELSE false END"
    plain = file_word(path, b"cbs_plain_period")
    if plain not in _FITS:
        plain = "no family"
    marked, bad = con.execute(
        f"SELECT count(*) FILTER (m <> ''), count(*) FILTER (NOT coalesce({fits}, false)) FROM (SELECT d, m, "
        f"CASE WHEN m <> '' THEN m ELSE '{plain}' END f FROM (SELECT k, d, regexp_extract(k, '{_MARK}([^:]*)', 1) m "
        f"FROM ({_relation(path, False)})) WHERE m <> '' OR NOT (contains(k, ':period_') OR "
        "contains(k, ':statistic=standard_error')))").fetchone()
    return int(bad) if marked else 0


def has_marks(con, path: str, is_csv: bool) -> bool:
    return bool(con.execute(f"SELECT count(*) FROM (SELECT 1 FROM ({_relation(path, is_csv)}) WHERE contains(k, '{_MARK}') "
                            "LIMIT 1)").fetchone()[0])


def file_word(path: str, name: bytes) -> str:
    import pyarrow.parquet as pq                                      # noqa: PLC0415
    return ((pq.read_metadata(path).metadata or {}).get(name) or b"").decode("ascii", "replace")


def file_rule(path: str) -> str:
    """The date rule that the crawler wrote into the file ('' = a file from before 2026-12-23)."""
    return file_word(path, b"cbs_date_rule")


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
    """{"rule", "tables": {table: why}}. A missing or empty list stops the run: without it such a table would pass unseen.
    `other_dates` are more tables with wrong dates in the old files; they stand apart because the clients read `tables`."""
    with open(path or MADE_UP_LIST, encoding="utf-8") as fh:
        t = json.load(fh)
    if not t.get("rule") or not t.get("tables") or not all(isinstance(v, str) and v for v in t["tables"].values()):
        raise SystemExit("REFUSING: the list of tables with made-up dates is empty or damaged")
    return {"rule": t["rule"], "tables": {**{tid: why for why, ids in (t.get("other_dates") or {}).items() for tid in ids},
                                          **t["tables"]}}


def compare(con, old: str, new: str, *, old_csv: bool = False, new_csv: bool = False, unmark: bool = False) -> dict:
    """What a user of `old` loses, gains or sees changed when `new` replaces it. Every number counts COPIES.
    Rows without a key are left out of both sides when either side is a CSV: the CSV never carried them. year_to_date: the
    part of lost_rows and changed_values that is in rows of the running year (see counted). unmark: leave the frequency marks
    of `new` out."""
    new_k = f"regexp_replace(k, '{_MARK}[^:]*', '')" if unmark else "k"
    where = " WHERE k IS NOT NULL" if (old_csv or new_csv) else ""
    con.execute("DROP TABLE IF EXISTS pairs")
    con.execute(
        "CREATE TEMP TABLE pairs AS SELECT k, d, sum(o) o, sum(n) n, sum(greatest(o - n, 0)) gone, "
        "sum(greatest(n - o, 0)) came, sum(o) FILTER (v IS NULL) oe, sum(n) FILTER (v IS NULL) ne FROM ("
        "SELECT k, d, v, sum(o) o, sum(n) n FROM ("
        f"SELECT k, d, v, 1 o, 0 n FROM ({_relation(old, old_csv)}){where} UNION ALL "
        f"SELECT {new_k} k, d, v, 0 o, 1 n FROM ({_relation(new, new_csv)}){where}"
        ") GROUP BY k, d, v) GROUP BY k, d")
    r = con.execute(
        "SELECT coalesce(sum(o),0), coalesce(sum(n),0), coalesce(sum(greatest(o-n,0)),0), "
        "coalesce(sum(greatest(n-o,0)),0), coalesce(sum(gone),0), coalesce(sum(came),0), "
        # more empty copies than the added rows explain: a value that a user had is empty now
        "coalesce(sum(greatest(coalesce(ne,0) - coalesce(oe,0) - greatest(n-o,0), 0)),0), "
        f"coalesce(sum(greatest(o-n,0)) FILTER (contains(k, '{YEAR_TO_DATE}')),0), "
        f"coalesce(sum(gone) FILTER (contains(k, '{YEAR_TO_DATE}')),0) FROM pairs").fetchone()
    # the rows of the running year that ended, as far as the SAME series (its key without that mark) got other rows for them
    ended = con.execute(
        "SELECT coalesce(sum(least(y, came_in)), 0) FROM (SELECT "
        f"coalesce(sum(greatest(o-n,0)) FILTER (contains(k, '{YEAR_TO_DATE}')), 0) y, sum(greatest(n-o,0)) came_in FROM pairs "
        f"GROUP BY ltrim(replace(replace(k, ':{YEAR_TO_DATE}', ''), '{YEAR_TO_DATE}', ''), ':'))").fetchone()[0]
    k = con.execute("SELECT count(*) FILTER (n=0), count(*) FILTER (o=0) FROM "
                    "(SELECT k, sum(o) o, sum(n) n FROM pairs GROUP BY k)").fetchone()
    con.execute("DROP TABLE pairs")
    old_rows, new_rows, lost, added, gone, came, emptied, y_lost, y_gone = (int(x) for x in r)
    return {"old_rows": old_rows, "new_rows": new_rows, "lost_rows": lost, "new_rows_added": added,
            "changed_values": gone - lost, "became_empty": emptied, "keys_gone": int(k[0]), "keys_new": int(k[1]),
            "year_to_date": {"lost_rows": y_lost, "ended": int(ended), "changed_values": y_gone - y_lost},
            "same": gone == 0 and came == 0}


def counted(c: dict) -> tuple:
    """(lost rows, changed values) of one comparison that a person must judge. A repaired table is judged by its comparison
    without the period (re_dated). In every other one the rows of the running year are left out: their value and their date
    are others each month, and they end when the year is complete - but a row only ends when its series got another one.
    A table that got its frequency marks is judged without them (unmarked)."""
    if "re_dated" in c:
        return c["re_dated"]["lost_rows"], c["re_dated"]["changed_values"]
    c = c.get("unmarked", c)
    y = c["year_to_date"]
    return c["lost_rows"] - y["ended"], c["changed_values"] - y["changed_values"]


def change_limit(old_rows: int) -> float:
    """How many values may change without a person: 20% of a table of 500 rows or more, 100 values
    of one of 200 to 500 rows, half of a smaller one."""
    return max(MAX_CHANGED * old_rows, min(MIN_CHANGED, SMALL_SHARE * old_rows))


def re_dated(con, old: str, new: str, tid: str, *, old_csv: bool = False) -> dict:
    """compare() without the period: the date, the marks period_span, period_undated and period_type, and the year of a group
    (Startjaar=2008SJ00, Bouwjaar=-1995) that the new key holds are left out. For a table whose dates and keys were
    repaired, where a comparison by key and date finds every old row "lost"."""
    group = ("(^|:)[A-Za-z]*(bouwjaar|yearofconstruction|huwelijksjaar|immigratie|startjaar|geboorte)[A-Za-z]*"
             "=-?[0-9]{4}([A-Z]{2}[0-9]{2})?")
    bare = f"regexp_replace(regexp_replace(k, ':period_(span|undated|type)=[^:]*', '', 'g'), '{group}', '', 'gi')"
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
    if facts.get("doubled_key_date"):
        return [f"DOUBLED_KEY_DATE: {facts['doubled_key_date']:,} rows have the key and the date of another row - never published"]
    if facts.get("before_release"):
        return [f"BEFORE_RELEASE: its crawl can have begun before the publisher released the version of {facts['before_release']}, so the rows "
                "can be of two versions - not published until the crawler takes the table again (--repull)"]
    if facts.get("wrong_marks"):
        return [f"WRONG_MARKS: {facts['wrong_marks']:,} rows have a date that their frequency cannot have - never published"]
    found = {"null_keys_or_dates": facts["null_keys"] + facts["null_dates"],
             "mostly_empty": facts["rows"] - facts["values"] if facts["values"] < MOSTLY_EMPTY * facts["rows"] else 0,
             "impossible_dates": sum(1 for x in (facts["start"], facts["end"])
                                     if x and not YEARS[0] <= int(x.lstrip("-").split("-")[0]) <= YEARS[1]),
             "lost_rows": max([counted(c)[0] for c in versus], default=0),
             "served_is_newer": 1 if facts.get("served_is_newer") else 0,
             "changed_values": max([counted(c)[1] for c in versus if counted(c)[1] > change_limit(c["old_rows"])], default=0),
             "more_empty": max([c.get("unmarked", c)["became_empty"] for c in versus], default=0)}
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
    os.utime(dst, ns=(a.st_atime_ns, a.st_mtime_ns))
    try:
        md = pq.read_metadata(dst)
    except Exception as e:                                            # noqa: BLE001
        raise Hold(f"unreadable parquet ({type(e).__name__})") from e
    if md.schema.names != COLUMNS:
        raise Hold(f"columns {md.schema.names} are not {COLUMNS}")
    return file_md5(dst), md.num_rows


def same_folder(x: str, y: str) -> bool:
    return os.path.normcase(os.path.realpath(x)) == os.path.normcase(os.path.realpath(y))


class _Listed(dict):
    """An object of a listing; its etag (the md5 of a file) is read only when somebody asks for it."""

    def __init__(self, etag, **kw):
        super().__init__(kw)
        self._etag = etag

    def __missing__(self, k):
        if k != "etag":
            raise KeyError(k)
        self[k] = self._etag()
        return self[k]

    def get(self, k, default=None):
        return self[k] if k == "etag" else super().get(k, default)


class ServedFolder:
    """The served store after T0, with the methods of R2Blob that this tool uses: a key with clean_full/ is a file below `root`
    (the backup of one: below data/_backup), every other key is an object of `csvs`. ETag = md5 of the bytes, as for a
    single-part object on R2. A write is refused without the writer lock and outside the live checkout, as in updater/blob.py."""

    def __init__(self, csvs, root: str, digests: str):
        self.csvs, self.root, self.digests = csvs, os.path.abspath(root), digests
        self.known = read_json(digests)

    def _file(self, key: str) -> str | None:
        parts = key.split("/")
        if "clean_full" not in parts:
            return None
        if ".." in parts or "\\" in key or ":" in key or parts[0] not in ("clean_full", "_backup"):
            raise ValueError(f"{key!r} is not a key of the served parquets")
        return os.path.join(self.root, *parts[1:]) if parts[0] == "clean_full" else os.path.join(os.path.dirname(self.root), *parts)

    def etag(self, key: str) -> str | None:
        f = self._file(key)
        if f is None:
            return self.csvs.etag(key)
        try:
            st = os.stat(f)
        except FileNotFoundError:
            return None
        r = self.known.get(key)
        if not (r and r[:2] == [st.st_size, st.st_mtime_ns]):
            r = self.known[key] = [st.st_size, st.st_mtime_ns, file_md5(f)]
            write_json(self.digests, self.known)
        return r[2]

    def list_meta(self, prefix: str) -> dict:
        folder = self._file(prefix.rstrip("/"))
        if folder is None:
            return self.csvs.list_meta(prefix)
        out = {}
        for e in os.scandir(folder) if os.path.isdir(folder) else ():
            if e.is_file() and e.name.endswith(".parquet") and ".part" not in e.name:
                key, st = prefix + e.name, e.stat()
                out[key] = _Listed(lambda k=key: self.etag(k), size=st.st_size,
                                   modified=dt.datetime.fromtimestamp(st.st_mtime, dt.timezone.utc))
        return out

    def head_meta(self, key: str) -> dict | None:
        f = self._file(key)
        if f is None:
            return self.csvs.head_meta(key)
        tag = self.etag(key)
        return tag and {"ContentLength": os.path.getsize(f), "ETag": f'"{tag}"', "Metadata": {}, "ContentEncoding": None}

    def download(self, key: str, dst: str, if_match: str | None = None) -> str:
        f = self._file(key)
        if f is None:
            return self.csvs.download(key, dst, if_match)
        shutil.copyfile(f, dst)
        md5 = file_md5(dst)
        if if_match and md5 != if_match.strip('"'):
            raise Failed(f"{key} changed: its md5 is not the one expected")
        return md5

    def _place(self, src: str, dst: str, key: str) -> None:
        """A whole copy beside `dst` takes its place in one step; a reader sees the old file or the new one."""
        from updater import blob                                      # noqa: PLC0415
        blob._refuse_store_change_without_the_lock(f"put {key}")
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        tmp = dst + ".publish.tmp"
        shutil.copyfile(src, tmp)
        with open(tmp, "rb+") as fh:
            os.fsync(fh.fileno())
        shutil.copystat(src, tmp)                                     # the write time says how old the DATA are
        if file_md5(tmp) != file_md5(src):
            raise Failed(f"{key}: the copy is not the file")
        for left in range(20, -1, -1):
            try:
                os.replace(tmp, dst)
                return
            except PermissionError:                                   # Windows: somebody reads it now
                if not left:
                    raise
                time.sleep(3)

    def copy_if(self, key: str, dst: str, if_match: str) -> None:
        src, to = self._file(key), self._file(dst)
        if src is None and to is None:
            return self.csvs.copy_if(key, dst, if_match)
        if src is None or to is None or self.etag(key) != if_match.strip('"'):
            raise Failed(f"{key} changed: its md5 is not the one expected")
        self._place(src, to, dst)

    def put_file_if(self, key: str, path: str, *, if_match: str | None = None, if_none_match: bool = False, **kw) -> str | None:
        f = self._file(key)
        if f is None:
            return self.csvs.put_file_if(key, path, if_match=if_match, if_none_match=if_none_match, **kw)
        if (if_match is not None) == bool(if_none_match):
            raise ValueError(f"{key}: exactly one of if_match / if_none_match")
        now = self.etag(key)
        if now is not None if if_none_match else now != if_match.strip('"'):
            return None
        self._place(path, f, key)
        return self.etag(key)


class Publisher:
    def __init__(self, a, store, folder: str, work: str, reasons: dict, stamp: str, in_place: bool):
        """in_place: the crawler wrote the served parquet itself (after T0, --data = SERVED_DATA)."""
        self.a, self.store, self.folder, self.reasons, self.stamp, self.in_place = a, store, folder, reasons, stamp, in_place
        self.source = a.source
        self.work = work
        self.tmp = os.path.join(work, "tmp")
        self.receipts = os.path.join(work, "receipts.jsonl")
        self.made_up = load_made_up() if a.source == "cbs_nl" else {}
        self.ours: dict = {}                                          # {key: etag} of this tool's last writes (main)
        self.stamps: dict | None = None
        self.proved: dict = {}                                        # settled() of the receipts (main)
        self.gate = Gate(in_place)                                    # main gives the one with the hours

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
            from jobs.ingest_cbs_nl import read_state                 # noqa: PLC0415 - unreadable is not empty: before_release would be quiet
            self.stamps = read_state(os.path.join(self.folder, "_modified.json"))
        return self.stamps.get(tid)

    def before_release(self, stamp: str | None, written: float, rows: int, rule: str) -> str:
        """cbs_nl: the release time, when the crawl of the file can have begun before it. The crawler of before rule 2026-12-24 took a
        table in the hours in which CBS was still loading it, and noted the new version. The begin is an estimate: 900 values a second
        (a page of 10,000 rows with one figure each took at most 11 s). A crawl that was stopped and went on from its checkpoint began
        earlier than that, and is not seen here; the check for doubled keys finds only a part of them."""
        if self.source != "cbs_nl" or not stamp or rule >= "2026-12-24":
            return ""
        from jobs.ingest_cbs_nl import not_released                   # noqa: PLC0415
        return stamp if not_released(stamp, dt.datetime.fromtimestamp(written - max(0, rows / 900 - 1800), dt.timezone.utc)) else ""

    def fingerprint(self, tid: str, md5: str, served: dict) -> list:
        """What a refusal was made from. While it is the same, the answer is the same."""
        return [f"{JUDGE}/{MAX_CHANGED}/{MIN_CHANGED}/{SMALL_SHARE}", md5,
                *[(served.get(k) or {}).get("etag") for k in (self.pq_key(tid), self.csv_key(tid))],
                self.reasons.get(tid, {}), self.made_up["rule"] if tid in self.made_up.get("tables", {}) else None]

    def versus(self, con, old: str, snap: str, tid: str, *, old_rule: str, old_csv: bool = False) -> dict:
        """compare(), and re_dated() ONLY while the served object still is one of the old date rule: later, a shift of
        dates in a listed table is a fault like in every other table. And the comparison without the frequency marks ONLY while
        the served object has none: later, a mark that is lost or another one is a fault too."""
        c = compare(con, old, snap, old_csv=old_csv)
        if self.source == "cbs_nl" and tid in self.made_up["tables"] and old_rule < self.made_up["rule"] \
                and (c["lost_rows"] or c["changed_values"]):
            c["re_dated"] = re_dated(con, old, snap, tid, old_csv=old_csv)
        elif c["lost_rows"] and has_marks(con, snap, False) and not has_marks(con, old, old_csv):
            c["unmarked"] = compare(con, old, snap, old_csv=old_csv, unmark=True)
        return c

    def csv_rule(self, tid: str, old_csv: dict, old_pq: dict | None, pq_rule: str) -> str:
        """The date rule of the served CSV: written in its metadata by this tool; or in the receipt that proved this very
        object (it was already equal, so it was not written); else that of a served parquet that is not newer, because a
        CSV is made after its parquet."""
        said = ((self.store.head_meta(self.csv_key(tid)) or {}).get("Metadata") or {}).get(CSV_RULE_KEY, "")
        r = self.proved.get(tid)
        if not said and r and r.get("csv_etag") == old_csv["etag"]:
            said = (r.get("facts") or {}).get("date_rule") or ""
        return said or (pq_rule if old_pq and old_csv["modified"] >= old_pq["modified"] else "")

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
            if not self.in_place:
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
            old_pq, old_csv = (None if self.in_place else served.get(pk)), served.get(ck)
            con, spill = _duck(self.tmp, self.a.mem_gb, self.a.threads)
            facts = describe(con, snap)
            facts["made_up_dates"] = made_up_dates(snap, self.source, tid, self.made_up)
            facts["date_rule"] = pq_rule = file_rule(snap)
            out = {"md5": md5, "bytes": os.path.getsize(snap), "facts": facts, "publisher_stamp": stamp}
            if not facts["made_up_dates"]:
                facts["doubled_key_date"] = doubled(con, snap)
                facts["wrong_marks"] = wrong_marks(con, snap) if self.source == "cbs_nl" else 0
                facts["before_release"] = self.before_release(stamp, src_mtime, rows, pq_rule)
            if any(facts.get(k) for k in ("made_up_dates", "doubled_key_date", "wrong_marks", "before_release")):  # no permission exists: compare nothing
                return self.receipt(tid, "REFUSED", why=judge(facts, [], {}), seen=self.fingerprint(tid, md5, served), **out)
            versus = []
            pq_same = self.in_place or bool(old_pq and old_pq["etag"] == md5)
            if old_pq and not pq_same:
                p = os.path.join(box, "old.parquet")
                self.store.download(pk, p, old_pq["etag"])
                pq_rule = file_rule(p)
                out["versus_parquet"] = self.versus(con, p, snap, tid, old_rule=pq_rule)
                versus.append(out["versus_parquet"])
                pq_same = out["versus_parquet"]["same"]               # other bytes, the same rows: no upload
                os.remove(p)
            if old_csv:
                p = os.path.join(box, "old.csv.gz")
                self.store.download(ck, p, old_csv["etag"])
                out["versus_csv"] = self.versus(con, p, snap, tid, old_csv=True,
                                                old_rule=self.csv_rule(tid, old_csv, old_pq, pq_rule))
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
                if facts["date_rule"]:
                    meta[CSV_RULE_KEY] = facts["date_rule"]
                if not compare(con, snap, new_csv, new_csv=True)["same"]:
                    raise Hold("the CSV that was made does not hold the parquet's rows")
                out["csv_bytes"] = os.path.getsize(new_csv)
                out["csv_md5"] = file_md5(new_csv)
            for p in (snap, new_csv):
                if os.path.exists(p) and os.path.getsize(p) >= MAX_OBJECT:
                    raise Hold(f"{os.path.basename(p)} is over the single-PUT limit")
            if self.in_place and file_md5(src) != md5:
                raise Hold("the crawler replaced the file during the work")
            if not self.a.apply:
                return self.receipt(tid, "WOULD_PUBLISH", parquet=not pq_same, csv=not csv_same, **out)

            # -------- writes start here. They cannot take longer than the work so far, which copied, read and compared the same
            # files and made the CSV
            worked = time.time() - t0
            with self.gate.writing(worked):
                t1 = time.time()
                if self.in_place and file_md5(src) != md5:            # again: the lock can have been waited for
                    raise Hold("the crawler replaced the file during the work")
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
                out["seconds"] = round(worked + time.time() - t1, 1)  # without the wait for the lock (time_model)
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

    def rollback(self, tid: str) -> int:
        """Put back what the last write of EACH object replaced, only while the served object is still that write's. (A
        run killed between the two objects and completed by the next leaves them in two records.) A person starts it, so the
        hours and the marks that say "busy" do not stop it; it needs the writer lock."""
        with self.gate.writing(0, by_a_person=True) if self.a.apply else contextlib.nullcontext():
            return self._rollback(tid)

    def _rollback(self, tid: str) -> int:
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
    """dates.tsv: every table whose last receipt proves what is served. Empty dates = the table has no dated row. A fourth
    column names the crawler's date rule, when the published file has one."""
    rows = [(f"{r['source']}:{t}", r["facts"].get("start") or "", r["facts"].get("end") or "",
             *filter(None, [r["facts"].get("date_rule")]))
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


BEFORE = ".before.json"                         # dates.tsv + this: the catalogue rows before a step whose record is not written yet


def one_catalogue(data: str) -> None:
    """Refuse a round whose catalogue step would write another catalogue than the ids are read from, or list the tables of
    another folder. $ECONDL_CATALOG moves only the reading; the writers have one path (core/catalog_path)."""
    from core import catalog_path                                     # noqa: PLC0415
    from core.derive_csv import _catalog_path                         # noqa: PLC0415
    from tools import catalog_table_grain as g                        # noqa: PLC0415
    for what, x, y in (("catalogue", _catalog_path(), catalog_path.catalog_path()), ("store", data, g.STORE)):
        if os.path.normcase(os.path.realpath(x)) != os.path.normcase(os.path.realpath(y)):
            raise SystemExit(f"REFUSING --round: this run reads the {what} {x}, and its catalogue step uses {y}")


def fault(e: BaseException) -> str:
    """The class and the place of a fault, and the text of our own refusals and of the file and SQLite errors. The text of
    any other error can carry a URL or a header, so it is not shown."""
    tb = e.__traceback__
    while tb and tb.tb_next:
        tb = tb.tb_next
    at = f" at {os.path.basename(tb.tb_frame.f_code.co_filename)}:{tb.tb_lineno}" if tb else ""
    ours = isinstance(e, (Failed, NotNow, FileNotFoundError, cutover.CutoverRefused, SystemExit)) or type(e).__module__ == "sqlite3"
    first = f", after {fault(e.__context__)}" if e.__context__ else ""          # a second fault does not hide the first
    return f"{type(e).__name__}{at}" + (f": {str(e)[:300]}" if ours else "") + first


def catalogue_rows(source: str) -> dict:
    """{series id: [start date, end date]} of the catalogue that the writers change."""
    from core import catalog_path                                     # noqa: PLC0415
    con = catalog_path.connect()
    try:
        return {r[0]: [r[1], r[2]] for r in
                con.execute("SELECT series_id, start_date, end_date FROM series WHERE source_id=?", (source,))}
    finally:
        con.close()


def catalogue_step(source: str, dates: str, owed: str | None, not_these: set, new: list, gate, need_s: float, folder: str) -> float:
    """List every published table that has no catalogue row, and refresh the dates. The new ids are added to `new`, and the
    ids of all changed rows to `owed` (None after T0: the local catalogue is then the public one), also when the step fails
    half way: tools/selfhost/reconcile/writers.tsv names `owed` as the record of this tool's rows. The rows as they were stand
    in a file until `owed` is written: after a kill or a failed second read, the next round compares with that file, so no id
    is lost. `not_these`: tables that a person took out or forbade; a file of them can still be served, and the listing would
    bring them back. `folder`: the crawler's, where the titles of new tables are. Returns the seconds of the writes, without the wait for the lock."""
    from core import catalog_path                                     # noqa: PLC0415
    from tools import catalog_table_grain as g                        # noqa: PLC0415
    kept = dates + BEFORE
    if not os.path.exists(kept):
        write_json(kept, catalogue_rows(source))
    with open(kept, encoding="utf-8") as fh:                          # one that cannot be read raises: nothing is written
        before = json.load(fh)
    skip = dates + ".not_listed"
    with open(skip, "w", encoding="utf-8", newline="\n") as fh:
        fh.writelines(t + "\n" for t in sorted(not_these))
    try:
        with gate.writing(need_s), catalog_path.write_session():      # the second is held already after T0, nothing before it
            t0 = time.time()
            if g.main([source, "--apply", "--exclude-from", skip, "--titles-folder", folder]) or g.main([source, "--dates-from", dates, "--apply"]):
                raise Failed("the catalogue step refused")
            return round(time.time() - t0, 1)
    finally:
        after = catalogue_rows(source)
        new += sorted(set(after) - set(before))
        if owed:
            ids = {s for s, row in after.items() if before.get(s) != row} | read_ids(owed)
            with open(owed + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
                fh.writelines(s + "\n" for s in sorted(ids))
            os.replace(owed + ".tmp", owed)
        os.remove(kept)


def read_ids(path: str | None) -> set:
    if not path or not os.path.exists(path):
        return set()
    with open(path, encoding="utf-8") as fh:
        return {ln.strip() for ln in fh if ln.strip()}


def read_never(path: str) -> dict | None:
    """{table: reason} from never_publish.txt, which a person fills; None when there is no such file. A line that cannot be
    read stops the run: skipped, it would let the table through."""
    if not os.path.exists(path):
        return None
    out = {}
    with open(path, encoding="utf-8-sig") as fh:
        for n, ln in enumerate(fh, 1):
            ln = ln.strip()
            if ln and not ln.startswith("#"):
                tid, _, why = ln.replace("\t", " ").partition(" ")
                if not _ID.match(tid) or not why.strip():
                    raise SystemExit(f"REFUSING: {path} line {n}: needs a table id, a space and a reason")
                out[tid] = why.strip()
    return out


def switched_off(a, work: str, cut: bool) -> str:
    """Why nothing may be uploaded, or ''."""
    if cut:
        try:
            Hours(HOURS_FILE)
        except Exception as e:                                        # noqa: BLE001 - it would hold the lock at a wrong hour
            return f"no usable hours of the passes in configs/desktop_passes.json ({type(e).__name__}: {str(e)[:120]})"
    if not os.path.exists(os.path.join(a.work, "ENABLED")):
        return "no ENABLED file"
    if not LIMIT_MEASURED.get(a.source):
        return f"the limit of changed values is not measured for {a.source} (LIMIT_MEASURED)"
    if not os.path.exists(os.path.join(work, "never_publish.txt")):
        return f"no never_publish.txt for {a.source} (an empty file = no such table)"
    return ""


class Digests:
    """The local md5 of every table, read again only when the file's size or time changed: a round comes every day, and the
    folder holds more than a hundred GB."""

    def __init__(self, path: str):
        self.path, self.old, self.new, self.read = path, read_json(path), {}, 0

    def of(self, tid: str, path: str) -> tuple:
        from core.derive_csv import _local_digests                    # noqa: PLC0415
        st = os.stat(path)
        r = self.old.get(tid)
        if not (r and r[:2] == [st.st_size, st.st_mtime_ns]):
            _size, md5, multi = _local_digests(path)
            r = [st.st_size, st.st_mtime_ns, md5, sorted(multi.values())]
            self.read += 1
            if self.read % 200 == 0:                                  # the first pass takes hours: keep what is known
                self.new[tid] = r
                self.save()
        self.new[tid] = r
        return r[2], r[3]

    def save(self) -> None:
        write_json(self.path, {**self.old, **self.new})


def classify(tid: str, md5: str, multi: list, pq_obj: dict | None, csv_obj: dict | None, done: dict, in_place: bool) -> str:
    """Cheap first look: listing + local md5. SAME needs a proof for BOTH objects: the parquet's ETag is the local
    file's (single-part md5, or the multipart form), and the CSV is newer than that parquet or was verified."""
    if csv_obj is None or (pq_obj is None and not in_place):
        return "NEW" if csv_obj is None and pq_obj is None else ("NO_CSV" if csv_obj is None else "NO_PARQUET")
    r = done.get(tid)
    if r and r["md5"] == md5 and r["csv_etag"] == csv_obj["etag"] and (in_place or pq_obj["etag"] == r["pq_etag"]):
        return "SAME"
    if in_place:
        return "CHECK_CSV"                                            # only a comparison can tell
    if pq_obj["etag"] != md5 and pq_obj["etag"] not in multi:
        return "DIFFERS"
    return "SAME" if csv_obj["modified"] >= pq_obj["modified"] else "CSV_OLDER"


def chicago(now: dt.datetime) -> dt.datetime:
    """The wall clock of Chicago. Windows has no time zone files for Python, so the rule of the USA stands here: summer
    time from the second Sunday of March 08:00 UTC to the first Sunday of November 07:00 UTC."""
    def sunday(month: int, nth: int, hour: int) -> dt.datetime:
        first = dt.datetime(now.year, month, 1, hour, tzinfo=dt.timezone.utc)
        return first + dt.timedelta(days=(6 - first.weekday()) % 7 + 7 * (nth - 1))
    summer = sunday(3, 2, 8) <= now < sunday(11, 1, 7)
    return now - dt.timedelta(hours=5 if summer else 6)


def in_backup_window(now: dt.datetime) -> bool:
    """Is it 02:00 to 06:00 in Chicago?"""
    return BACKUP_HOURS[0] <= chicago(now).hour < BACKUP_HOURS[1]


class Hours:
    """When the update passes and the nightly backup begin (after T0). Closed from backup.first_start to small.start: the
    backup, the swap of the catalogue and the workstation's own backup have the night. The clock changes inside that time."""

    def __init__(self, path: str):
        with open(path, encoding="utf-8-sig") as fh:
            s = json.load(fh)
        if s["timezone"] != "America/Chicago":
            raise ValueError(f"timezone {s['timezone']!r}: this tool knows America/Chicago only")
        self.at = {}                                                  # minutes after midnight
        for part, key in (("small", "start"), ("big", "start"), ("second", "start"), ("backup", "first_start")):
            m = re.fullmatch(r"([01]\d|2[0-3]):([0-5]\d)", s[part][key])
            if not m:
                raise ValueError(f"{part}.{key} is not HH:MM")
            self.at[f"{part}.{key}"] = int(m[1]) * 60 + int(m[2])
        self.night, self.morning = self.at["backup.first_start"], self.at["small.start"]
        if self.night == self.morning:
            raise ValueError("backup.first_start and small.start are the same hour")

    def closed(self) -> str:
        now = chicago(now_utc())
        minute = now.hour * 60 + now.minute
        if (minute - self.night) % 1440 < (self.morning - self.night) % 1440:
            return f"{now:%H:%M} in Chicago is in the time of the nightly backup and swap"
        return ""

    def next(self) -> tuple:
        """(seconds until the next pass or backup, its name)."""
        now = chicago(now_utc())
        second = now.hour * 3600 + now.minute * 60 + now.second
        # exactly at an hour it is 0 s away: that pass begins now
        return min(((at * 60 - second) % 86400, f"{name} {at // 60:02d}:{at % 60:02d}") for name, at in self.at.items())

    def longest(self) -> float:
        """The seconds of the longest gap between two of the hours; the closed night is none."""
        day = sorted((at - self.morning) % 1440 for at in self.at.values())
        return max(b - a for a, b in zip(day, day[1:]) if a < (self.night - self.morning) % 1440) * 60.0


def margin(need_s: float) -> float:
    """What is added to a measured time: half of it, and 15 minutes at the least."""
    return max(900.0, need_s / 2)


def time_model(receipts: list, slow: "dict | None" = None):
    """f(table, bytes) = the seconds that the table will take, from the PUBLISHED receipts. A table that was measured: its own
    last time, more if the file grew. Another one: the slowest of the last 200 small files + the slowest seconds per byte of
    the last 200 files that have a tenth of its size or more. (A small file spends its time on other things than bytes: its
    rate would keep a large table waiting for ever.) No such file: the guess. `slow`: {table: seconds and bytes} of tables
    that came too late for their write; it counts for these tables only, because one stall says nothing about the others."""
    runs = [r for r in receipts if r["state"] == "PUBLISHED" and r.get("seconds") and r.get("bytes")]
    small = [r["seconds"] for r in runs if r["bytes"] < SMALL_BYTES][-200:]
    fixed, own = max(small, default=UNMEASURED_S), {**{r["table"]: r for r in runs}, **(slow or {})}

    def need(tid: str, size: int) -> float:
        if tid in own:
            return own[tid]["seconds"] * max(1.0, size / own[tid]["bytes"])
        like = [r["seconds"] / r["bytes"] for r in runs if r["bytes"] >= max(SMALL_BYTES, size / 10)][-200:]
        return fixed + size * max(like, default=UNMEASURED_S_PER_GB / 1e9)
    return need


class Gate:
    """Whether a table may begin, and the single writer lock around one write. Before T0 (cut False) both are open."""

    def __init__(self, cut: bool, hours: "Hours | None" = None, until: float | None = None):
        self.cut, self.hours, self.until = cut, hours, until

    def refuse(self, need_s: float) -> str:
        """Why a work of `need_s` seconds may not begin now, or ''."""
        if self.hours is None:
            return ""
        left, name = self.hours.next()
        need = need_s + margin(need_s)
        return self.hours.closed() or (
            f"it needs {need / 60:.0f} min with the margin, and {name} is in {left / 60:.0f} min" if need > left else "")

    def never_fits(self, need_s: float) -> bool:
        """No gap between two of the hours is long enough."""
        return self.hours is not None and need_s + margin(need_s) > self.hours.longest()

    def _limit(self, seconds: float | None = None) -> None:
        """The end by force: the one of the run, or the earlier one given here."""
        if self.until is not None:
            run = self.until + HANG_GRACE_S - time.time()
            hang_limit(max(1.0, run if seconds is None else min(run, seconds)))

    @contextlib.contextmanager
    def writing(self, need_s: float, by_a_person: bool = False):
        """Hold the writer lock of the machine for one write that takes `need_s` seconds or less. Raises NotNow. A write that
        a person starts waits for the lock and for its waiters only."""
        if not self.cut:
            yield
            return
        from core import catalog_path                                 # noqa: PLC0415
        why, session = "", None
        for turn in range(WRITE_WAIT_S // 30 + 1):
            if turn:
                time.sleep(30)
            late = self.refuse(need_s)
            if late:
                raise NotNow(late, need_s)
            why = ("" if by_a_person else busy()) or wanted()
            if not why:
                try:
                    session = catalog_path.writer_lock()
                    session.__enter__()
                    break
                except cutover.WriterLockHeld:                        # any other refusal is final: the next line
                    why, session = "another program holds the writer lock", None
                except (OSError, RuntimeError, sqlite3.Error) as e:   # nothing is written yet, so no table FAILED
                    raise NotNow(f"ATTENTION the writer lock could not be taken: {type(e).__name__}: {str(e)[:200]}") from None
        if session is None:
            raise NotNow(f"{why}, for {WRITE_WAIT_S // 60} min")
        try:
            if self.hours is not None:
                self._limit(self.hours.next()[0] - KILL_BEFORE_S)
            yield
        finally:
            session.__exit__(None, None, None)
            self._limit()


def wanted() -> str:
    """A pass, a swap or a backup waits for the writer lock: it goes first."""
    from core import catalog_path                                     # noqa: PLC0415
    try:
        age = time.time() - os.stat(catalog_path.LOCK_PATH + ".want").st_mtime
    except (FileNotFoundError, NotADirectoryError):
        return ""
    except OSError as e:                                              # cannot tell = somebody waits
        return f"the marker of the waiters cannot be read ({type(e).__name__})"
    return "another program waits for the writer lock" if age < WANT_FRESH_S else ""


def busy() -> str:
    """What this run must wait for, or ''."""
    for path in (os.path.join(writer_lock.LIVE_LOGS, "local_heavy.lock"), QUIET_FILE):
        if os.path.exists(path):
            return f"{os.path.basename(path)} exists"
    return "the nightly backup window" if in_backup_window(now_utc()) else ""


def hang_limit(seconds: float) -> None:
    """End this process after `seconds`, whatever it does then; the stacks go to stderr. Nothing has to be cleaned: a
    killed run is completed by the next one, and a lock whose owner is gone is free."""
    faulthandler.dump_traceback_later(seconds, exit=True, file=sys.__stderr__)


def wait_until_free(deadline: float, stop: str, hours: "Hours | None" = None) -> str | None:
    """Wait while the workstation is busy. Returns why the run must end, or None to go on. In the closed time of `hours` the
    run ends: that time is longer than any run."""
    said = ""
    while True:
        if os.path.exists(stop):
            return f"the stop file {stop} exists"
        if time.time() >= deadline:
            return "the time budget is used"
        if hours is not None and hours.closed():
            return hours.closed()
        why = busy()
        if not why:
            return None
        if why != said:
            print(f"waiting: {why}", flush=True)
            said = why
        time.sleep(30)


FIRST = ("NEW", "NO_CSV", "NO_PARQUET")          # a user cannot get these at all, so they go before a revision


def run_all(argv: list, store, work: str, until: float) -> int:
    """One source after the other inside ONE time limit; first the one that worked the longest time ago, so that a large
    source cannot take the whole time of every run. A source that cannot run does not stop the next one."""
    codes = []
    for src in sorted(SOURCES, key=lambda s: read_json(os.path.join(work, s, "status.json")).get("worked_utc") or ""):
        try:
            codes.append(main([*argv, "--source", src], store=store, until=until))         # the last --source counts
        except (Exception, SystemExit) as e:                          # noqa: BLE001
            print(f"{src}: NOT RUN: {type(e).__name__} {e if isinstance(e, SystemExit) else ''}", flush=True)
            codes.append(1)
    return 1 if 1 in codes else 3 if 3 in codes else 0


def main(argv=None, *, store=None, until: float | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", required=True, choices=sorted(SOURCES) + ["all"])
    ap.add_argument("--round", action="store_true", help="the desktop pass's run: see THE ROUND above")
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
    if until is None:
        until = time.time() + a.max_hours * 3600
        hang_limit(a.max_hours * 3600 + HANG_GRACE_S)
    if a.source == "all":
        if not a.round:
            raise SystemExit("--source all is for --round")
        return run_all(argv, store, a.work, until)
    from updater.orchestrate import FIRSTPASS_DIRS                    # noqa: PLC0415
    if a.source not in FIRSTPASS_DIRS:
        raise SystemExit(f"{a.source} is not deferred by the updater (FIRSTPASS_DIRS), so another writer may have it")
    folder = os.path.join(a.data, a.source)
    work = os.path.join(a.work, a.source)
    os.makedirs(os.path.join(work, "tmp"), exist_ok=True)
    cut = cutover.is_cut_over()
    in_place = cut and same_folder(a.data, SERVED_DATA)
    status_path, owed = os.path.join(work, "status.json"), os.path.join(work, "catalogue_owed.txt")
    status = read_json(status_path)
    off = switched_off(a, work, cut) if a.apply and not a.rollback else ""
    if off and not a.round:
        raise SystemExit(f"REFUSING --apply: {off}")
    never = read_never(os.path.join(work, "never_publish.txt")) or {}
    if a.round:
        crawled = round_stamp(a.source, folder)
        status.update(measured_utc=now_utc().isoformat(timespec="seconds"), crawl_round=crawled, off=off)
        if status["off"] or not crawled or crawled <= (status.get("round_done") or ""):
            write_json(status_path, status)
            print(f"{a.source}: nothing to do: " + (f"switched off: {off}" if off else
                  f"no crawl round ended since the last publish round (crawl {crawled}, done {status.get('round_done')})"))
            return 0
        if a.apply:
            try:
                one_catalogue(SERVED_DATA if cut else a.data)                                 # before the first upload
            except (Exception, SystemExit) as e:                      # noqa: BLE001
                status["off"] = str(e) if isinstance(e, SystemExit) else fault(e)      # the mail shows it
                write_json(status_path, status)
                raise
        status["running_since"] = status["measured_utc"]              # end_round empties it
        write_json(status_path, status)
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
    if cut and not in_place:
        store = ServedFolder(store, SERVED_DATA, os.path.join(work, "served_md5.json"))
    stamp = now_utc().strftime("%Y%m%dT%H%M%S%fZ")                    # microseconds: two runs never share a backup name
    pub = Publisher(a, store, folder, work, load_reasons(a.reasons, a.source), stamp, in_place)
    hours = Hours(HOURS_FILE) if cut and a.apply and not a.rollback else None
    pub.gate = Gate(cut, hours, until)
    if a.rollback:
        try:
            return pub.rollback(a.rollback)
        except NotNow as e:
            print(f"{a.rollback}: nothing was put back: {e}")
            return 1

    good, held = inventory(folder, a.source)
    from core.derive_csv import _catalog_ids                          # noqa: PLC0415
    listed = {sid.split(":", 1)[1] for sid, _s in _catalog_ids(None, [a.source])}
    seen_path = os.path.join(work, "was_listed.txt")
    was_listed = read_ids(seen_path)
    if not listed <= was_listed:
        with open(seen_path + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
            fh.writelines(t + "\n" for t in sorted(listed | was_listed))
        os.replace(seen_path + ".tmp", seen_path)
    taken_out = was_listed - listed
    served = {} if in_place else dict(store.list_meta(f"clean_full/{a.source}/"))
    served.update(store.list_meta("series/" + urllib.parse.quote(f"{a.source}:", safe="")))
    if not listed or not served:
        raise SystemExit(f"REFUSING: {len(listed)} catalogued ids and {len(served)} served objects - one list is empty")
    want = {x.strip() for x in a.only.split(",") if x.strip()}
    if a.ids_file:
        with open(a.ids_file, encoding="utf-8") as fh:
            want |= {ln.strip() for ln in fh if ln.strip()}
    past = read_receipts(pub.receipts)
    done, open_ = settled(past), unfinished(past)
    pub.ours, pub.proved = last_writes(past), done
    dates = os.path.join(work, "dates.tsv")
    write_dates(dates, past)
    unlisted = sorted(set(good) - listed)
    no_file = sorted(listed - set(good) - {t for t, _w in held})
    todo, counts, kept, waiting = [], {}, {}, {}
    last = {r["table"]: r for r in past}
    digests = Digests(os.path.join(work, "md5.json"))
    titles = titles_of(a.source, folder) if a.round else {}
    eligible = set(good) & (listed | want if a.new_tables else set(good) if a.round else listed) - set(never)
    stop, ended, worked = os.path.join(a.work, "STOP"), None, False
    for tid in sorted(eligible, key=lambda t: (good[t]["size"], t)):
        if want and tid not in want:
            continue
        if tid in taken_out and tid not in want:
            kept[tid] = "it was taken out of the catalogue: put it in never_publish.txt, or list it again (catalog_table_grain.py)"
            continue
        if a.round and tid not in listed and not titles.get(tid):
            waiting[tid] = "the publisher's title is not known yet"
            continue
        r = last.get(tid)
        if r and r["state"] == "ROLLED_BACK" and tid not in want:
            kept[tid] = "it was rolled back: publish it by name (--only)"
            continue
        ended = wait_until_free(until, stop, hours)
        if ended:
            break
        if a.round and not worked:                                    # only now it had its turn: there was time left for it
            worked = True
            status["worked_utc"] = now_utc().isoformat(timespec="seconds")
            write_json(status_path, status)
        md5, multi = digests.of(tid, os.path.join(folder, f"{tid}.parquet"))
        if a.round and r and r["state"] == "REFUSED" and r.get("seen") == pub.fingerprint(tid, md5, served):
            kept[tid] = "; ".join(r["why"])
            continue
        c = classify(tid, md5, multi, served.get(pub.pq_key(tid)), served.get(pub.csv_key(tid)), done, in_place)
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
        return 3 if ended else 0

    states, shares, gb, bad_run, result = {}, [], 0.0, 0, {}
    # A table that was compared and came too late for its write: as long as the comparison took, the write is given too. After
    # SLOW_DAYS it is tried again: the computer can have been busy, and nothing else would ever measure it anew.
    old = (now_utc() - dt.timedelta(days=SLOW_DAYS)).isoformat(timespec="seconds")
    slow = {t: x for t, x in (status.get("slow") or {}).items() if x["utc"] > old} if a.round else {}
    status["slow"] = slow
    seconds_of, too_long, late, no_gap = time_model(past, slow), 0, "", []
    if a.round and a.apply and todo:                                  # `status` keeps the old value: only a killed run leaves this one
        write_json(status_path, {**status, "catalogue_waits": True})
    step_s = (status.get("catalogue_s") or UNMEASURED_CATALOGUE_S) if a.round else 0.0       # it comes after the last table
    for i, (tid, c) in enumerate(todo):
        ended = ended or wait_until_free(until, stop, hours)
        if ended is None and a.max_tables and i >= a.max_tables:
            ended = "--max-tables is reached"
        if ended is None and i and gb + good[tid]["size"] / 1e9 > a.max_gb:
            ended = "--max-gb is reached"
        if ended is None and shutil.disk_usage(work).free < 50 * good[tid]["size"] + 20e9:
            ended = "too little free space in --work"
        if ended:
            break
        need = seconds_of(tid, good[tid]["size"]) + step_s
        if pub.gate.never_fits(need):
            no_gap.append(tid)
            continue
        why = pub.gate.refuse(need)
        if why:                                                       # a smaller one can still fit
            too_long, late = too_long + 1, why
            continue
        gb += good[tid]["size"] / 1e9
        try:
            r = pub.run_table(tid, served)
            st, line = r["state"], "; ".join(r.get("why", []))
            bad_run = 0
            seen = [counted(r[k])[1] / max(r[k]["old_rows"], 1)
                    for k in ("versus_parquet", "versus_csv") if k in r]
            shares += [max(seen)] if seen else []
        except NotNow as e:
            line = f"{tid} was compared and not written: {e}"
            if e.need_s is None:
                ended = line
                break
            slow[tid] = {"seconds": round(2 * e.need_s, 1), "bytes": good[tid]["size"],
                         "utc": now_utc().isoformat(timespec="seconds")}
            too_long, late = too_long + 1, line
            continue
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
        if st in ("PUBLISHED", "CURRENT"):
            slow.pop(tid, None)
        states[st] = states.get(st, 0) + 1
        result[tid] = (st, line)
        print(f"[{i + 1}/{len(todo)}] {tid} {c} -> {st} {line}", flush=True)
        if bad_run >= MAX_CONSECUTIVE_FAILURES:
            ended = f"{bad_run} tables failed one after the other"
            break
    if too_long:
        ended = f"{too_long} table(s) wait for more time, the last: {late}" + (f"; {ended}" if ended else "")
    if no_gap:
        ended = f"{len(no_gap)} table(s) cannot fit between two passes: {', '.join(no_gap[:10])}" + (f"; {ended}" if ended else "")
    print(f"dates of {write_dates(dates, read_receipts(pub.receipts)):,} published tables: {dates}")
    if shares:
        shares.sort()
        print(f"changed share of {len(shares):,} compared tables: "
              + ", ".join(f"p{q} {shares[min(len(shares) - 1, q * len(shares) // 100)]:.4f}" for q in (50, 90, 95, 99, 100))
              + f"; over the limit of {MAX_CHANGED}: {sum(s > MAX_CHANGED for s in shares)}")
    print(f"DONE {states} of {len(todo)}" + (f"; ENDED EARLY: {ended}" if ended else ""))
    if a.round:
        status["never"], status["cannot_fit"] = len(never), no_gap
        return end_round(pub, a, status, status_path, crawled, result, kept, [t for t in unlisted if t not in never], dates,
                         None if cut else owed, ended, set(never) | (taken_out - set(result)))
    # 3 = the run is good but not complete (a budget, the stop file): start the same command again
    return 1 if states.get("FAILED") or states.get("REFUSED") or missing else 3 if ended else 0


def end_round(pub, a, status: dict, status_path: str, crawled: str, result: dict, kept: dict, unlisted: list, dates: str,
              owed: str | None, ended: str | None, not_these: set) -> int:
    """The catalogue step and status.json. 0 = the round is complete (refusals wait for a person, they are no
    error), 3 = ended early, 1 = a table or a step failed. Only a complete round is not started again."""
    refused = {**kept, **{t: line for t, (st, line) in result.items() if st == "REFUSED"}}
    failed = [t for t, (st, _l) in result.items() if st == "FAILED"]
    sent = [t for t, (st, _l) in result.items() if st == "PUBLISHED"]
    steps, listed_now, backups = [], [], None
    past = read_receipts(pub.receipts)
    if a.apply:
        proved = settled(past)
        try:
            # a step that waited, failed or was killed last time is done again, also when nothing new was sent since
            if sent or status.get("catalogue_waits") or status.get("steps_failed") or os.path.exists(dates + BEFORE) or any(t in proved for t in unlisted):
                need_s, status["catalogue_waits"] = status.get("catalogue_s") or UNMEASURED_CATALOGUE_S, True
                status["catalogue_s"] = catalogue_step(a.source, dates, owed, not_these, listed_now, pub.gate, need_s, pub.folder)
            status["catalogue_waits"] = False
        except NotNow as e:
            ended = "the catalogue step waits for the next round: " + str(e) + (f"; {ended}" if ended else "")
            print(f"  {ended}")
        except (Exception, SystemExit) as e:                          # noqa: BLE001
            steps.append(f"catalogue: {fault(e)}")
            print(f"  the catalogue step FAILED: {fault(e)}")
    try:
        held = pub.store.list_meta(f"_backup/publish_{a.source}/")
        backups = {"objects": len(held), "bytes": sum(o["size"] for o in held.values())}
    except Exception as e:                                            # noqa: BLE001 - a number for the mail, no step of the round
        print(f"  the backups could not be counted: {type(e).__name__}")
    new_ok = {s.split(":", 1)[1] for s in listed_now}
    new_no = {t: refused[t] for t in unlisted if t in refused}
    from tools import catalog_table_grain as g                        # noqa: PLC0415
    rules = {f"{a.source}:{t}": (r.get("facts") or {}).get("date_rule") for t, r in settled(past).items()}
    status.update(
        measured_utc=now_utc().isoformat(timespec="seconds"), running_since=None, stamp=pub.stamp, apply=a.apply, ended_early=ended,
        published=len(sent), current=sum(st == "CURRENT" for st, _l in result.values()), failed=sorted(failed),
        held={t: line for t, (st, line) in result.items() if st == "HELD"}, refused=refused,
        new={"published": len(new_ok), "refused": new_no, "waiting": len(set(unlisted) - new_ok - set(new_no))},
        half_done=sorted(unfinished(past)), steps_failed=steps, backups=backups,
        # new tables that the public search does not know yet; whoever sends the rows empties the owed file
        not_in_search=sorted((set(status.get("not_in_search") or []) | set(listed_now)) & read_ids(owed)),
        catalogue_owed=len(read_ids(owed)), cut_over=owed is None,
        # repaired and published, but still named as a store defect: a person takes the name off, by a commit
        names_to_clear=sorted(s for s in g.named_defects() if g.is_repaired(s, rules.get(s))))
    bad = bool(failed or steps)
    if a.apply and not ended and not bad:
        status["round_done"] = crawled
    write_json(status_path, status)
    print(f"  new tables: stored {len(new_ok)}, waiting {status['new']['waiting']}, refused {len(new_no)}")
    return 1 if bad else 3 if ended else 0


if __name__ == "__main__":
    sys.exit(main())
