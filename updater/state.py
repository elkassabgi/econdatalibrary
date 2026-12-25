"""StateStore — SQLite local backend (schema ports verbatim to Cloudflare D1).

The orchestrator's source of truth. "Is this unit due?" and "did upstream change?"
are answered from persisted facts here, never inferred from file presence — which
is the architectural fix for the 79 sources that froze existing series on re-run.
"""
from __future__ import annotations
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone, timedelta

from . import config
from .error_text import no_request_query


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


DDL = """
CREATE TABLE IF NOT EXISTS source_state(
  source_id TEXT PRIMARY KEY, strategy TEXT, cadence TEXT, status TEXT,
  last_success_utc TEXT, last_attempt_utc TEXT, owner TEXT,
  enabled INTEGER DEFAULT 1, note TEXT);
-- obs_count IS NOT COMPARABLE ACROSS RUNS. Read this before drawing a conclusion from it.
--
-- It is whatever the fetcher passed finalize() as `total_rows`, and the parameter is named
-- that for a reason: MOST FETCHERS PASS THE STORE'S TOTAL ROW COUNT, not rows merged this run.
-- Measured 2026-09-03: of ~123 finalize() call sites, THREE pass a genuine added count
-- (gleif.py:187, sec_edgar_13f.py:634, and one tally.added); the rest pass `before`, which is
-- `blob.row_count(path)` - the whole store.
--
-- This comment used to say "Most pass ROWS MERGED THIS RUN", which is the opposite, and that
-- sentence propagated into CLAUDE.md, four skill references and the orchestrator's own warning
-- message. Two committed runbooks refute it without any code reading: docs/runbook/bea.md:41
-- records obs 251,203 beside a note of "+258,223 new rows", and bcb.md:41-42 has consecutive
-- obs values differing by 237 beside "+308 new rows". A merged count cannot be smaller than
-- the rows it claims to have added.
--
-- Thirteen fetchers then do
--
--     if published == 0:
--         published = sum(blob.row_count(f) for f in every file in the store)
--
-- so on a run that wrote nothing the same column silently becomes TOTAL ROWS IN THE STORE.
-- Those differ by orders of magnitude and nothing in the row says which one you are reading.
--
-- MEASURED 2026-08-04 on ecb, whose budget was cut from ~72 min to 35 min on 08-01:
--
--     2026-07-31   obs=218,396,836   dur=4362.8s   +5,866,080 new rows
--     2026-08-01   obs= 62,928,444   dur=2108.4s   243/540 deferred
--     2026-08-03   obs= 49,851,636   dur=2102.9s   290/540 deferred
--
-- Read straight, that is a source losing 168 million observations in three days. The store was
-- counted directly: 218,396,859 rows across all 540 files — intact, and 23 rows MORE than the
-- 07-31 figure. Nothing was lost; the source simply began touching a fraction of its files per
-- tick, so the number it reports collapsed (ledger R326).
--
-- A metric that silently changes denominator is worse than a missing one: a missing number
-- prompts a question, this one answers confidently and wrongly, in the direction of alarm. Same
-- shape as R231, where a `partial` never setting last_success_utc makes healthy sources read as
-- having never succeeded.
--
-- TO ASK "how big is this source", COUNT THE STORE. Do not read it from here.
CREATE TABLE IF NOT EXISTS unit_state(
  source_id TEXT, unit_id TEXT, strategy TEXT, upstream_vintage TEXT,
  last_success_utc TEXT, last_attempt_utc TEXT, status TEXT,
  last_obs_date TEXT, obs_count INTEGER DEFAULT 0, attempt_count INTEGER DEFAULT 0,
  last_error TEXT, PRIMARY KEY(source_id, unit_id));
CREATE TABLE IF NOT EXISTS series_cursor(
  source_id TEXT, series_key TEXT, last_obs_date TEXT,
  PRIMARY KEY(source_id, series_key));
CREATE TABLE IF NOT EXISTS runs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts_utc TEXT, source_id TEXT, unit_id TEXT,
  status TEXT, obs INTEGER, dur_s REAL, note TEXT);
CREATE TABLE IF NOT EXISTS leases(
  key TEXT PRIMARY KEY, owner TEXT, expires_utc TEXT);
CREATE TABLE IF NOT EXISTS csv_retry_queue(
  series_id TEXT PRIMARY KEY, source_id TEXT, enqueued_utc TEXT,
  attempts INTEGER DEFAULT 0, last_error TEXT);
CREATE TABLE IF NOT EXISTS full_rederive_owed(
  source_id TEXT PRIMARY KEY, vintage TEXT, noted_utc TEXT, note TEXT);
CREATE TABLE IF NOT EXISTS csv_desktop_owed(
  series_id TEXT PRIMARY KEY, source_id TEXT, noted_utc TEXT, rows INTEGER, reason TEXT);
-- Dates of a published CSV that are not yet in its catalogue row (core/coverage_dates.py). A flush writes them and
-- clears the row. coverage_refused: the ids whose dates must not be written, with the reason.
CREATE TABLE IF NOT EXISTS coverage_owed(
  series_id TEXT PRIMARY KEY, start_date TEXT, end_date TEXT, noted_utc TEXT);
CREATE TABLE IF NOT EXISTS coverage_refused(
  series_id TEXT PRIMARY KEY, source_id TEXT, reason TEXT, noted_utc TEXT);
-- A series whose publisher shows a mark in place of a number in EVERY period. It gets no CSV, and nobody owes one, so it is
-- not a row of csv_desktop_owed. word: 'withheld' (every mark is "(D)"), 'not_shown', or '' = a number came back and the
-- catalogue mark must go. told: 1 when the catalogue row says the same (core/no_values.py); a row with word '' is deleted
-- when it is told. first_date, last_date: of the CSV with the number that came back, for the catalogue row.
CREATE TABLE IF NOT EXISTS csv_no_numbers(
  series_id TEXT PRIMARY KEY, source_id TEXT, noted_utc TEXT, word TEXT, periods INTEGER, told INTEGER DEFAULT 0,
  first_date TEXT, last_date TEXT);
-- Stored numbers that a merge made empty because the publisher now prints a mark there (Result.withdrawn_numbers).
-- cells: numbers other than 0; zeros: stored zeros.
CREATE TABLE IF NOT EXISTS values_withdrawn(
  source_id TEXT, unit_id TEXT, noted_utc TEXT, cells INTEGER, zeros INTEGER, covered INTEGER, allowed_by TEXT, sample TEXT,
  PRIMARY KEY(source_id, unit_id, noted_utc));
-- What the last look at a publisher's release calendar said (updater/release_calendar.py). problem: why the calendar cannot be
-- used, NULL when it can; since: the first check of an unbroken row of problems.
CREATE TABLE IF NOT EXISTS release_calendar_check(
  source_id TEXT PRIMARY KEY, checked_utc TEXT, problem TEXT, since TEXT, release TEXT, released_utc TEXT);
-- What the rule for quiet units said at its last look (updater/ask_again.py). verdict: ask, wait or held; why_not: why a held
-- unit is not asked again before next_utc. verdict no_answer: its cheap question got none since looked_utc, why_not says why.
CREATE TABLE IF NOT EXISTS ask_again_check(
  source_id TEXT, unit_id TEXT, looked_utc TEXT, verdict TEXT, reason TEXT, why_not TEXT, next_utc TEXT,
  PRIMARY KEY(source_id, unit_id));
-- How many stored values the merges of one unit's run changed (updater/revisions.py): stored = in the files written,
-- compared = given again by the publisher, not_counted > 0 = a write of the run was not compared. detail: JSON.
CREATE TABLE IF NOT EXISTS value_changes(
  source_id TEXT, unit_id TEXT, noted_utc TEXT, stored INTEGER, compared INTEGER, changed INTEGER, not_counted INTEGER,
  detail TEXT, PRIMARY KEY(source_id, unit_id, noted_utc));
-- A fetcher's record that a pass's CSV outcome is in THIS state (Result.build_receipt; review AR-477
-- F3/F4). run_once writes it after every booking of an ok or partial pass, so it reaches a later run
-- only together with those bookings: a state that is thrown away loses it too. fhfa compares it with
-- the build id in its store sidecar. Unlike upstream_vintage it advances on a partial, whose bookings
-- were kept.
CREATE TABLE IF NOT EXISTS build_receipt(
  source_id TEXT, unit_id TEXT, receipt TEXT, recorded_utc TEXT, PRIMARY KEY(source_id, unit_id));
-- A crash of the csv retry drain, one row per source (CSV_DRAIN_ALL: the drain after the unit loop, outside any one
-- source). unit_state.last_error cannot hold it: a later pass writes over it. The row goes away when a drain of
-- that source runs to its end (orchestrate._drain_ended), or after CSV_DRAIN_QUIET later drains that tried ids without
-- a crash (`quiet`; orchestrate._drain_quiet): a queue longer than its drain time never sees an end.
CREATE TABLE IF NOT EXISTS csv_drain_crash(
  source_id TEXT PRIMARY KEY, reason TEXT, first_utc TEXT, last_utc TEXT, crashes INTEGER DEFAULT 1,
  quiet INTEGER DEFAULT 0);
"""

CSV_DRAIN_ALL = "(csv retry drain after the unit loop)"
CSV_DRAIN_QUIET = 3

_SRC_COLS = ["source_id", "strategy", "cadence", "status", "last_success_utc",
             "last_attempt_utc", "owner", "enabled", "note"]
_UNIT_COLS = ["source_id", "unit_id", "strategy", "upstream_vintage", "last_success_utc",
              "last_attempt_utc", "status", "last_obs_date", "obs_count",
              "attempt_count", "last_error"]


# WITHDRAWN (R629). A read-time detector for censored runs - a duration landing on the unit
# timeout - was measured to demote three sources that have since run fast (defillama's latest
# `ok` is 88.7 s and it was pushed from band 2 to band 3, the very starvation the ladder was
# built to stop), to catch 21 legitimate `partial` runs inside its window, to MISS the least
# ambiguous censored rows because a UnitTimeout is recorded `transient_fail`, and to evaporate
# entirely when AQUEDUCT_UNIT_TIMEOUT_MIN is 180 as updater-heavy sets it. Censorship belongs in
# the row AT WRITE TIME, not inferred from a duration at read time. See R625 for what it was
# trying to fix: seven unctad giants banded cheap on a 2,700 s cutoff recorded as their cost.


_KEYS_MARK = " keys="            # = orchestrate._UNMAPPED_KEYS_MARK (a test holds the two equal)


def _clean_debt_note(note):
    """The note of full_rederive_owed ends with " keys=" and a JSON list of store keys, which
    orchestrate._note_unmapped_debt reads back as DATA: only the words before it are cleaned. A tail that is not such a
    list is text, and is cleaned with the rest."""
    if note is None or _KEYS_MARK not in str(note):
        return no_request_query(note)
    words, keys = str(note).split(_KEYS_MARK, 1)
    try:
        is_list = isinstance(json.loads(keys), list)
    except ValueError:
        is_list = False
    return no_request_query(words) + _KEYS_MARK + keys if is_list else no_request_query(note)


def commits_to_disk(path: str) -> None:
    """Wait until every commit of this state.db is on the disk. The store runs in WAL mode with synchronous=NORMAL: a
    commit then survives the end of the process, but after a loss of power the last ones can be gone. They are all in the
    -wal file; without one the last connection has moved them into state.db and flushed that."""
    try:
        with open(path + "-wal", "rb+") as f:
            os.fsync(f.fileno())
    except FileNotFoundError:
        pass


class StateStore:
    def __init__(self, path: str | None = None):
        config.ensure_dirs()
        self.path = path or config.STATE_DB
        self.db = sqlite3.connect(self.path, timeout=60)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(DDL)
        if "first_noted_utc" not in {r[1] for r in self.db.execute("PRAGMA table_info(full_rederive_owed)")}:
            # noted_utc is the LAST booking (derive_csv_bulk's --skip-newer-than compares with it, so it must move);
            # the public last_updated needs the FIRST one (core/sync_state_d1.py _hold_back_owed). For a row that is
            # older than this column the last booking is the best that is known.
            self.db.execute("ALTER TABLE full_rederive_owed ADD COLUMN first_noted_utc TEXT")
            self.db.execute("UPDATE full_rederive_owed SET first_noted_utc=noted_utc")
        self.db.commit()
        # idempotent, order-proof data migrations (updater/state_migrations.py - the 13F rename, R1197)
        from . import state_migrations                                     # noqa: PLC0415
        moved = state_migrations.apply_all(self.db)
        if moved:
            # stderr: a read-purpose caller (health --json) prints JSON on stdout (R1201 finding 6)
            print(f"[state] migrated {self.path}: {moved}", file=sys.stderr, flush=True)

    @classmethod
    def read_only(cls, path: str | None = None) -> "StateStore":
        """The same readers over a connection that CANNOT write (mode=ro): no folder, no file, no DDL, no journal
        change and no migration, so it needs no writer lock and waits for no pass (T0 plan B39, C10). A missing file
        raises. A write through it raises sqlite3.OperationalError."""
        store = cls.__new__(cls)
        store.path = path or config.STATE_DB
        store.db = sqlite3.connect("file:" + str(store.path).replace("\\", "/") + "?mode=ro", uri=True, timeout=60)  # plain-open: the updater's state.db, read-only
        store.db.row_factory = sqlite3.Row
        return store

    def close(self):
        self.db.close()

    def _new_table(self, table, sql) -> list:
        """The rows of a table that later code added. A state file that only older code has opened for writing does not
        have it: 0 rows, so that a read-only reader (the health gate) does not fail. Any other error is raised."""
        try:
            return self.db.execute(sql).fetchall()
        except sqlite3.OperationalError as e:
            if str(e) == f"no such table: {table}":
                return []
            raise

    # ---- generic upsert helper ----
    def _upsert(self, table, cols, pk, current, kw):
        rec = dict(current) if current else {}
        rec.update({"source_id": kw.get("source_id", rec.get("source_id"))})
        rec.update(kw)
        for c in ("last_error", "note"):
            if rec.get(c) is not None:
                rec[c] = no_request_query(rec[c])
        vals = [rec.get(c) for c in cols]
        ph = ",".join("?" * len(cols))
        upd = ",".join(f"{c}=excluded.{c}" for c in cols if c not in pk)
        pkcols = ",".join(pk)
        self.db.execute(
            f"INSERT INTO {table}({','.join(cols)}) VALUES({ph}) "
            f"ON CONFLICT({pkcols}) DO UPDATE SET {upd}", vals)
        self.db.commit()

    # ---- source_state ----
    def get_source(self, sid):
        r = self.db.execute("SELECT * FROM source_state WHERE source_id=?", (sid,)).fetchone()
        return dict(r) if r else None

    # ---- the old 13F id (updater/state_migrations.py, reviews R1201/R1202) ----
    # `sec_edgar` is the SERVED XBRL product's id; the 13F entry is sec_edgar_13f. A row under `sec_edgar`
    # is the XBRL product's only when that product's own strategy says so, so every write under it is
    # checked here - mechanically, not by a rule its future writer must remember:
    #   - a source or unit row must carry a strategy that is not the 13F one (a write without one would
    #     merge into a leftover 13F row, keep its strategy, and the migration would move it away);
    #   - rows with no strategy column (runs, cursors, owed) only once the XBRL product owns the id, so its
    #     writer's FIRST write is its source_state row.
    def _guard_old_id(self, source_id, what, strategy=None, check_strategy=False, current=None, unit_id=None):
        from . import state_migrations as _m                               # noqa: PLC0415
        if source_id != _m.OLD:
            return
        if check_strategy and _m.is_thirteen_f_strategy(strategy):
            raise ValueError(f"{what}({_m.OLD!r}) must carry the XBRL product's own strategy "
                             f"(got {strategy!r}); the 13F entry is {_m.NEW!r}")
        if check_strategy and current and _m.holds_thirteen_f_row(self.db, what, unit_id):
            # R1205 probe D: the row being written over is still the 13F one (old code wrote it after this
            # store was opened) - merging the XBRL write into it would keep 13F's cadence and dates
            raise ValueError(f"{what}({_m.OLD!r}) still holds the 13F row: reopen the state store so the "
                             f"migration moves it to {_m.NEW!r}, then write")
        if not check_strategy and not _m.xbrl_owns(self.db):
            raise ValueError(f"{what} under {_m.OLD!r} before the XBRL product owns the id: write its "
                             f"source_state row first (the 13F entry is {_m.NEW!r})")

    def _old_id_transaction(self, source_id):
        """For the old 13F id, the read of the current row, the guard and the write in ONE write transaction
        (R1237): the guard read the stored row again after `current` was read, so a row moved between the two
        reads let the XBRL write merge the 13F row's cadence and dates. BEGIN IMMEDIATE takes the write lock
        before the read, so no other connection can move or rewrite the row until the write commits. Other
        ids are unchanged."""
        import contextlib                                                  # noqa: PLC0415
        from . import state_migrations as _m                               # noqa: PLC0415

        @contextlib.contextmanager
        def txn():
            if source_id != _m.OLD or self.db.in_transaction:
                yield
                return
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield                               # the write inside commits (_upsert)
            except BaseException:
                if self.db.in_transaction:
                    self.db.rollback()
                raise
            if self.db.in_transaction:              # a path that wrote nothing: release the lock
                self.db.commit()
        return txn()

    def upsert_source(self, source_id, **kw):
        with self._old_id_transaction(source_id):
            current = self.get_source(source_id)
            self._guard_old_id(source_id, "source_state", kw.get("strategy", (current or {}).get("strategy")),
                               check_strategy=True, current=current)
            self._upsert("source_state", _SRC_COLS, ["source_id"],
                         current, {"source_id": source_id, **kw})

    def all_sources(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM source_state")]

    # ---- unit_state ----
    def get_unit(self, sid, uid):
        r = self.db.execute("SELECT * FROM unit_state WHERE source_id=? AND unit_id=?",
                            (sid, uid)).fetchone()
        return dict(r) if r else None

    def upsert_unit(self, source_id, unit_id, **kw):
        with self._old_id_transaction(source_id):
            current = self.get_unit(source_id, unit_id)
            self._guard_old_id(source_id, "unit_state", kw.get("strategy", (current or {}).get("strategy")),
                               check_strategy=True, current=current, unit_id=unit_id)
            self._upsert("unit_state", _UNIT_COLS, ["source_id", "unit_id"],
                         current,
                         {"source_id": source_id, "unit_id": unit_id, **kw})

    def units_for_source(self, sid):
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM unit_state WHERE source_id=?", (sid,))]

    def all_units(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM unit_state")]

    # ---- build receipts (Result.build_receipt, review AR-477 F4) ----
    def note_build_receipt(self, source_id, unit_id, receipt):
        self._guard_old_id(source_id, "build_receipt")
        self.db.execute(
            "INSERT INTO build_receipt(source_id,unit_id,receipt,recorded_utc) VALUES(?,?,?,?) "
            "ON CONFLICT(source_id,unit_id) DO UPDATE SET receipt=excluded.receipt, "
            "recorded_utc=excluded.recorded_utc",
            (source_id, unit_id, str(receipt), now_utc()))
        self.db.commit()

    def build_receipt(self, source_id, unit_id):
        r = self.db.execute("SELECT receipt FROM build_receipt WHERE source_id=? AND unit_id=?",
                            (source_id, unit_id)).fetchone()
        return r[0] if r else None

    # ---- series cursors ----
    def series_cursors(self, sid) -> dict:
        return {r["series_key"]: r["last_obs_date"] for r in self.db.execute(
            "SELECT series_key,last_obs_date FROM series_cursor WHERE source_id=?", (sid,))}

    def put_series_cursors(self, sid, mapping: dict):
        self._guard_old_id(sid, "series_cursor")
        self.db.executemany(
            "INSERT INTO series_cursor(source_id,series_key,last_obs_date) VALUES(?,?,?) "
            "ON CONFLICT(source_id,series_key) DO UPDATE SET last_obs_date=excluded.last_obs_date",
            [(sid, k, v) for k, v in mapping.items()])
        self.db.commit()

    # ---- csv retry queue (honesty rule §5.7: a CSV derive/PUT that fails AFTER its
    # parquet published demotes the run to `partial` and the series ids land here for
    # a later re-derive — never silently dropped, never rolls back the data publish) ----
    def enqueue_csv_retry(self, source_id, series_ids, error=None):
        # `error` is one string for the whole batch, OR a {series_id: reason} dict —
        # per-id reasons keep the actual exception on the row (a summary like
        # "csv_derive failed 22/22" left cso's stuck ids undiagnosable for 10 days).
        def _err(s):
            if isinstance(error, dict):
                return error.get(s) or error.get(str(s))
            return error
        # THE AGE IS THE AGE OF THE DEBT (2026-12-23). A queued id booked again KEEPS its first enqueued_utc. The
        # upsert used to reset it, so a source whose ids are deferred again on every pass always read young: the
        # CSV-RETRY BACKLOG signal and the digest could not see it, and the age of a debt from its FIRST booking could
        # not be measured. A row leaves by being cleared; a booking after that starts a new age. A NULL stamp (a
        # legacy row) still gets the time of the new booking, as before.
        self.db.executemany(
            "INSERT INTO csv_retry_queue(series_id,source_id,enqueued_utc,attempts,last_error) "
            "VALUES(?,?,?,1,?) "
            "ON CONFLICT(series_id) DO UPDATE SET "
            "enqueued_utc=COALESCE(csv_retry_queue.enqueued_utc, excluded.enqueued_utc), "
            "attempts=csv_retry_queue.attempts+1, last_error=excluded.last_error",
            [(s, source_id, now_utc(), no_request_query(_err(s))) for s in series_ids])
        self.db.commit()

    def csv_retries(self, source_id=None):
        # LEAST-TRIED FIRST, then oldest (review AR-413 O5, R313). With no ORDER BY the drain's per-pass cap took
        # the first _CSV_RETRY_CAP rows in rowid order, so ids that fail every time held the head for ever and the
        # tail of a larger queue was never attempted. A tried refailure now raises `attempts`, so it sorts behind
        # ids not yet tried.
        if source_id:
            rows = self.db.execute(
                "SELECT * FROM csv_retry_queue WHERE source_id=? "
                "ORDER BY attempts, enqueued_utc, rowid", (source_id,))
        else:
            rows = self.db.execute("SELECT * FROM csv_retry_queue ORDER BY attempts, enqueued_utc, rowid")
        return [dict(r) for r in rows]

    def csv_retry_sources(self) -> dict:
        """{source_id: (queued rows, oldest enqueued_utc)} - one GROUP BY, for ordering the leftover drain."""
        return {sid: (n, lo) for sid, n, lo in self.db.execute(
            "SELECT source_id, COUNT(*), MIN(enqueued_utc) FROM csv_retry_queue GROUP BY source_id")}

    def csv_retry_backlog(self) -> dict:
        """{source_id: (queued rows, oldest enqueued_utc, rows with no enqueued_utc)} - one GROUP BY, for the health
        signal CSV-RETRY BACKLOG. The NULL count is separate because MIN() ignores NULL: a NULL-stamped legacy row
        beside a new one would otherwise read as young (the AR-461 F2b case of csv_retry_count_before)."""
        return {sid: (int(n or 0), lo, int(nul or 0)) for sid, n, lo, nul in self.db.execute(
            "SELECT source_id, COUNT(*), MIN(enqueued_utc), SUM(CASE WHEN enqueued_utc IS NULL THEN 1 ELSE 0 END) "
            "FROM csv_retry_queue GROUP BY source_id")}

    def csv_retry_count_before(self, source_id, before_utc) -> tuple:
        """(rows of `source_id` enqueued before `before_utc` OR with no stamp, MIN(enqueued_utc)) - the
        csv_misses_from hold's legacy count (orchestrate._csv_misses_holds). A NULL stamp COUNTS: MIN()
        ignores NULL, so a NULL-stamped legacy row beside a new one would read 'released' (AR-461 F2b).
        `before_utc` is compared as text at full precision, in now_utc()'s format."""
        n, lo = self.db.execute(
            "SELECT COUNT(*), MIN(enqueued_utc) FROM csv_retry_queue WHERE source_id=? "
            "AND (enqueued_utc IS NULL OR enqueued_utc < ?)", (source_id, before_utc)).fetchone()
        return int(n or 0), lo

    def note_csv_retry_refailed(self, reasons: dict):
        """A queued id the drain TRIED and that failed again: attempts + 1, and its own reason when it has one.
        enqueued_utc is kept (the debt keeps its age), as enqueue_csv_retry keeps it."""
        self.db.executemany(
            "UPDATE csv_retry_queue SET attempts=attempts+1, last_error=COALESCE(?, last_error) "
            "WHERE series_id=?",
            [(no_request_query(r), str(s)) for s, r in reasons.items()])
        self.db.commit()

    def note_csv_drain_crash(self, source_id, reason):
        """One more crash of this source's drain: the last reason, the first and last time, and how many."""
        reason = " ".join(no_request_query(reason).split())[:200].encode("ascii", "backslashreplace").decode()
        now = now_utc()
        try:
            self.db.execute(
                "INSERT INTO csv_drain_crash(source_id,reason,first_utc,last_utc,crashes) VALUES(?,?,?,?,1) "
                "ON CONFLICT(source_id) DO UPDATE SET reason=excluded.reason, last_utc=excluded.last_utc, "
                "crashes=csv_drain_crash.crashes+1, quiet=0", (source_id, reason, now, now))
            self.db.commit()
        except BaseException:
            self.db.rollback()          # an open transaction would keep the next connection out
            raise

    def note_csv_drain_quiet(self, source_id):
        """One more drain that tried ids without a crash; after CSV_DRAIN_QUIET of them the crash row goes away."""
        self.db.execute("UPDATE csv_drain_crash SET quiet=quiet+1 WHERE source_id=?", (source_id,))
        self.db.execute("DELETE FROM csv_drain_crash WHERE source_id=? AND quiet>=?", (source_id, CSV_DRAIN_QUIET))
        self.db.commit()

    def clear_csv_drain_crash(self, source_id):
        self.db.execute("DELETE FROM csv_drain_crash WHERE source_id=?", (source_id,))
        self.db.commit()

    def csv_drain_crashes(self) -> list:
        return [dict(r) for r in self._new_table("csv_drain_crash", "SELECT * FROM csv_drain_crash ORDER BY source_id")]

    def clear_csv_retries(self, series_ids):
        self.db.executemany("DELETE FROM csv_retry_queue WHERE series_id=?",
                            [(s,) for s in series_ids])
        self.db.commit()

    # ---- catalogue dates of published CSVs (core/coverage_dates.py) ----
    def coverage_owed(self) -> dict:
        """{series_id: (start_date, end_date)} still to be written to the catalogue."""
        return {sid: (lo, hi) for sid, lo, hi in self._new_table(
            "coverage_owed", "SELECT series_id, start_date, end_date FROM coverage_owed")}

    def book_coverage(self, spans: dict, refused: dict):
        """In one transaction: owe {series_id: (start, end)}, and keep {series_id: reason} as refused. The newest CSV
        of an id decides, so a refused id owes nothing any more. noted_utc keeps the FIRST booking: the mail reads how
        long a date waits, and a daily source books its ids again each day."""
        now = now_utc()
        try:
            self.db.executemany(
                "INSERT INTO coverage_owed(series_id,start_date,end_date,noted_utc) VALUES(?,?,?,?) "
                "ON CONFLICT(series_id) DO UPDATE SET start_date=excluded.start_date, end_date=excluded.end_date",
                [(s, lo, hi, now) for s, (lo, hi) in spans.items()])
            self._coverage_refuse(refused, now)
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def settle_coverage(self, series_ids, refused: dict):
        """After a catalogue write: these ids owe nothing; those in `refused` are kept with their reason, and the
        others are no longer refused."""
        try:
            self.db.executemany("DELETE FROM coverage_refused WHERE series_id=?", [(s,) for s in series_ids])
            self.db.executemany("DELETE FROM coverage_owed WHERE series_id=?", [(s,) for s in series_ids])
            self._coverage_refuse(refused, now_utc())
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _coverage_refuse(self, refused: dict, now: str):
        self.db.executemany("DELETE FROM coverage_owed WHERE series_id=?", [(s,) for s in refused])
        self.db.executemany("INSERT OR REPLACE INTO coverage_refused(series_id,source_id,reason,noted_utc) "
                            "VALUES(?,?,?,?)", [(s, s.split(":", 1)[0], why, now) for s, why in refused.items()])

    def coverage_refused_counts(self) -> dict:
        """{source_id: {reason: ids}}"""
        out: dict = {}
        for source, why, n in self._new_table(
                "coverage_refused",
                "SELECT source_id, reason, COUNT(*) FROM coverage_refused GROUP BY source_id, reason"):
            out.setdefault(source, {})[why] = n
        return out

    # ---- leases (prevent double-runs) ----
    def claim_lease(self, key, owner, ttl_s=3600) -> bool:
        """Atomically acquire a lease. The DB (not Python) decides the winner: the
        conflicting UPDATE only fires if the held lease is expired or already ours,
        so two concurrent runners can never both acquire the same key (TOCTOU-safe)."""
        now = now_utc()
        exp = (datetime.now(timezone.utc) + timedelta(seconds=ttl_s)).isoformat(timespec="seconds")
        self.db.execute(
            "INSERT INTO leases(key,owner,expires_utc) VALUES(?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET owner=excluded.owner, expires_utc=excluded.expires_utc "
            "WHERE leases.expires_utc < ? OR leases.owner = ?",
            (key, owner, exp, now, owner))
        self.db.commit()
        row = self.db.execute("SELECT owner FROM leases WHERE key=?", (key,)).fetchone()
        return bool(row and row["owner"] == owner)

    def lease_holder(self, key):
        """{'owner','expires_utc'} for a held lease, else None.

        Exists so a REFUSED unit can say WHO is holding it. A lease is claimed by a process
        and processes die; without this the orchestrator could only report "locked", which
        downstream is indistinguishable from "not due". eia/_all sat behind a lease owned by
        a run that died on 2026-08-05 with a 64-hour TTL, and nothing named the holder — a
        daily source went two days stale in silence.
        """
        row = self.db.execute(
            "SELECT owner, expires_utc FROM leases WHERE key=?", (key,)).fetchone()
        return {"owner": row["owner"], "expires_utc": row["expires_utc"]} if row else None

    def held_leases(self):
        """Every lease still in force, as facts — [{key, owner, expires_utc}].

        Deliberately NOT called "orphaned": this cannot know which owners are alive, and a
        method that guessed would eventually tell someone to clear a lock a live run was
        using. The caller pairs this with its own liveness check.
        """
        now = now_utc()
        return [{"key": r["key"], "owner": r["owner"], "expires_utc": r["expires_utc"]}
                for r in self.db.execute(
                    "SELECT key, owner, expires_utc FROM leases WHERE expires_utc > ? "
                    "ORDER BY expires_utc", (now,))]

    def release_lease(self, key, owner=None):
        """Release a lease. Owner-scoped so a run can't drop a lease it doesn't hold."""
        if owner is None:
            self.db.execute("DELETE FROM leases WHERE key=?", (key,))
        else:
            self.db.execute("DELETE FROM leases WHERE key=? AND owner=?", (key, owner))
        self.db.commit()

    # ---- run log ----
    def log_run(self, sid, uid, status, obs=0, dur_s=0.0, note=None):
        self._guard_old_id(sid, "runs")
        self.db.execute(
            "INSERT INTO runs(ts_utc,source_id,unit_id,status,obs,dur_s,note) VALUES(?,?,?,?,?,?,?)",
            (now_utc(), sid, uid, status, obs, dur_s, no_request_query(note)))
        self.db.commit()

    # ---- full-rederive debt (§5.7's no-cursors branch) ----
    # A fetcher that merges obs but reports no series_cursors leaves its ENTIRE served CSV
    # corpus stale, and until 2026-08-31 that debt EVAPORATED: nothing was queued ("ids
    # unknown"), the vintage sidecar was already written, so the next run skipped as
    # unchanged and reported clean. noaa served 3,138,159 CSVs one restatement behind that
    # way. This row is the debt's persistence; only a completed wholesale derive campaign
    # (derive_csv_bulk's success stamp) clears it.
    def note_full_rederive_owed(self, source_id, vintage=None, note=None):
        self._guard_old_id(source_id, "full_rederive_owed")
        self.db.execute(
            "INSERT INTO full_rederive_owed(source_id,vintage,noted_utc,note,first_noted_utc) "
            "VALUES(?,?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET "
            "vintage=excluded.vintage, noted_utc=excluded.noted_utc, note=excluded.note, "
            # the middle term: a row that code older than the column booked
            "first_noted_utc=COALESCE(full_rederive_owed.first_noted_utc, full_rederive_owed.noted_utc, "
            "excluded.first_noted_utc)",
            (source_id, vintage, _t := now_utc(), _clean_debt_note(note), _t))
        self.db.commit()

    def clear_full_rederive_owed(self, source_id):
        self.db.execute("DELETE FROM full_rederive_owed WHERE source_id=?", (source_id,))
        self.db.commit()

    def full_rederives_owed(self):
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM full_rederive_owed ORDER BY source_id")]

    # ---- CSVs owed to the DESKTOP derive (design review of 2026-09-07, change 5) ----
    # A flow-grain id whose whole-file CSV is too large for the cloud runner is not a
    # failure and must not sit in csv_retry_queue re-failing every run (under the r2
    # backend a retried id derives only when its file is on that runner, attempts grow
    # without bound, up to 20,000 are retried per run). It is a DEBT with a per-id home:
    # written here by the orchestrator, surfaced by health as ATTENTION, cleared only by
    # tools/clear_csv_desktop_owed.py after the desktop derive and a served-side check.
    # Same pull -> change -> push lifecycle as every other row in this store (R529).
    def note_csv_desktop_owed(self, source_id, items):
        """items: iterable of (series_id, rows, reason). Upserts; one row per id."""
        rows = [(str(s), source_id, now_utc(), int(n) if n is not None else None, reason)
                for s, n, reason in items]
        if not rows:
            return
        self.db.executemany(
            "INSERT INTO csv_desktop_owed(series_id,source_id,noted_utc,rows,reason) "
            "VALUES(?,?,?,?,?) ON CONFLICT(series_id) DO UPDATE SET "
            "source_id=excluded.source_id, noted_utc=excluded.noted_utc, "
            "rows=excluded.rows, reason=excluded.reason", rows)
        self.db.commit()

    def csv_desktop_owed(self, source_id=None):
        if source_id:
            q = self.db.execute("SELECT * FROM csv_desktop_owed WHERE source_id=? "
                                "ORDER BY series_id", (source_id,))
        else:
            q = self.db.execute("SELECT * FROM csv_desktop_owed ORDER BY source_id, series_id")
        return [dict(r) for r in q]

    def clear_csv_desktop_owed(self, series_ids):
        self.db.executemany("DELETE FROM csv_desktop_owed WHERE series_id=?",
                            [(str(s),) for s in series_ids])
        self.db.commit()

    # ---- series without a published number, and numbers that the publisher withdrew ----
    def note_csv_no_numbers(self, source_id, items):
        """items: iterable of (series_id, word, periods, first date, last date). One row per id; `told` starts at 0 each time, because the row
        that the catalogue sync sends may come from a catalogue that never got the mark. An id with a word owes the catalogue
        no dates any more, in the same transaction: a late flush would write them beside the mark."""
        items = list(items)
        try:
            self.db.executemany(
                "INSERT INTO csv_no_numbers(series_id,source_id,noted_utc,word,periods,first_date,last_date,told) "
                "VALUES(?,?,?,?,?,?,?,0) "
                "ON CONFLICT(series_id) DO UPDATE SET source_id=excluded.source_id, noted_utc=excluded.noted_utc, "
                "word=excluded.word, periods=excluded.periods, first_date=excluded.first_date, last_date=excluded.last_date, "
                "told=0",
                [(str(s), source_id, now_utc(), word, periods, first, last) for s, word, periods, first, last in items])
            for table in ("coverage_owed", "coverage_refused"):
                self.db.executemany(f"DELETE FROM {table} WHERE series_id=?", [(str(i[0]),) for i in items if i[1]])
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def csv_no_numbers(self, source_id, untold=False):
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM csv_no_numbers WHERE source_id=?" + (" AND told=0" if untold else "") + " ORDER BY series_id",
            (source_id,))]

    def told_csv_no_numbers(self, series_ids):
        """The catalogue rows of these ids say what this table says. A row whose number came back has no more to say."""
        ids = [(str(s),) for s in series_ids]
        self.db.executemany("DELETE FROM csv_no_numbers WHERE series_id=? AND word=''", ids)
        self.db.executemany("UPDATE csv_no_numbers SET told=1 WHERE series_id=?", ids)
        self.db.commit()

    def note_values_withdrawn(self, source_id, items):
        """items: Result.withdrawn_numbers. An entry that is there already stays as it is."""
        self.db.executemany(
            "INSERT OR IGNORE INTO values_withdrawn(source_id,unit_id,noted_utc,cells,zeros,covered,allowed_by,sample) "
            "VALUES(?,?,?,?,?,?,?,?)",
            [(source_id, x["group"], x["noted_utc"], int(x["cells"]), int(x["zeros"]), int(x["covered"]), x["allowed_by"],
              ", ".join(x.get("sample") or [])[:300]) for x in items])
        self.db.commit()

    def note_value_changes(self, source_id, unit_id, count, kept_days):
        """count: revisions.Count of one run. Rows older than kept_days go.

        The FIRST count books its own time too, in value_changes_start, in the same transaction. The table is made here and
        not in the schema: while it is absent, nobody has started, and the start is the oldest count that is there (now,
        when there is none). A table that is there and EMPTY has lost its row: it stays empty, and the mail says so."""
        from .revisions import FIRST_WEEK                                      # noqa: PLC0415
        now, detail, first = now_utc(), count.to_json(), None                  # a fault in the count starts nothing
        self.db.commit()                                                       # what waits is not ours: a rollback must not lose it
        try:
            self.db.execute("BEGIN IMMEDIATE")                                 # all of it, or nothing
            if not self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='value_changes_start'").fetchone():
                first = self.db.execute("SELECT MIN(noted_utc) FROM value_changes").fetchone()[0] or now
                red = (datetime.fromisoformat(first) + FIRST_WEEK).isoformat()
                self.db.execute("CREATE TABLE value_changes_start(first_utc TEXT NOT NULL, red_utc TEXT NOT NULL)")
                self.db.execute("INSERT INTO value_changes_start VALUES(?,?)", (first, red))
            self.db.execute(
                "INSERT OR REPLACE INTO value_changes(source_id,unit_id,noted_utc,stored,compared,changed,not_counted,detail) "
                "VALUES(?,?,?,?,?,?,?,?)", (source_id, unit_id, now, count.stored, count.compared, count.changed,
                                            count.not_counted, detail))
            self.db.execute("DELETE FROM value_changes WHERE noted_utc < strftime('%Y-%m-%dT%H:%M:%S', 'now', ?)",
                            (f"-{int(kept_days)} days",))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if first:
            print(f"[state] the count of the changed values had no record of its first day: written now, {first}", flush=True)

    def partial_runs(self, source_id, unit_id, limit=200):
        """[(ts_utc, note)] of this unit's `partial` runs rows, NEWEST FIRST, at most `limit`. Read by
        health._rotation_success_utc. Ordered by ts_utc (the run END time, the same basis as
        last_success_utc), id as the tie-break; `runs` is small (4,193 rows on 2026-11-10)."""
        return [(ts, note) for ts, note in self.db.execute(
            "SELECT ts_utc, note FROM runs WHERE source_id=? AND unit_id=? AND status='partial' "
            "ORDER BY ts_utc DESC, id DESC LIMIT ?", (source_id, unit_id, limit))]

    def recent_runs(self, limit=50):
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM runs ORDER BY id DESC LIMIT ?", (limit,))]

    def all_runs(self):
        """Every runs row, ordered by (ts_utc, id): the input of health.repeat_failures (the stuck-run alarm).
        One query, health.read_runs, so this reader and the digest's read-only one cannot drift. `runs` is small
        (4,428 rows on the state copy of 2026-11-17)."""
        from .health import read_runs                                          # noqa: PLC0415
        return read_runs(self.db)

    def last_kill_utc(self) -> dict:
        """{(source_id, unit_id): ts_utc of its newest `killed_external` run} - for ORDERING here.

        It is no longer the only reader of `killed_external`: health.repeat_failures (the stuck-run alarm) reads the
        same rows to ALARM, counting a kill as a non-success run of its unit's streak (labelled KILLED).

        See orchestrate.last_turn_utc: a hard-stopped unit writes no unit_state stamp, so this row is
        the only record that it had a turn. `runs` is small (1,840 rows on 2026-09-17), so one
        GROUP BY per pass is cheap. ts_utc values are ISO strings written by now_utc(), so MAX is
        chronological; the caller still parses before comparing.
        """
        return {(sid, uid): ts for sid, uid, ts in self.db.execute(
            "SELECT source_id, unit_id, MAX(ts_utc) FROM runs "
            "WHERE status = 'killed_external' GROUP BY source_id, unit_id")}

    def last_window_stop_utc(self) -> dict:
        """{(source_id, unit_id): ts_utc of its newest `window_stopped` run} - for ORDERING only.

        orchestrate.run_once writes that row for a declared window-stoppable unit whose window stop made no
        durable progress, and writes NO unit_state for it; the row is then the only record that the unit
        had a turn. Read by orchestrate.declared_last_turn_utc, never by is_due."""
        return {(sid, uid): ts for sid, uid, ts in self.db.execute(
            "SELECT source_id, unit_id, MAX(ts_utc) FROM runs "
            "WHERE status = 'window_stopped' GROUP BY source_id, unit_id")}

    def window_stop_streak(self, source_id: str, unit_id: str) -> tuple:
        """(count, minutes) of `window_stopped` runs rows since this unit's last row of any other status:
        what a no-progress stop keeps visible, since it writes no unit state. Minutes matter as much as the
        count - a cut slice can spend a whole window and still read as no progress."""
        n, s = self.db.execute(
            "SELECT COUNT(*), COALESCE(SUM(dur_s), 0) FROM runs WHERE source_id=? AND unit_id=? "
            "AND status='window_stopped' AND id > COALESCE((SELECT MAX(id) FROM runs WHERE source_id=? "
            "AND unit_id=? AND COALESCE(status, '') <> 'window_stopped'), 0)",
            (source_id, unit_id, source_id, unit_id)).fetchone()
        return int(n or 0), float(s or 0.0) / 60.0

    def run_cost_estimate(self, sample=5) -> dict:
        """{source_id: seconds} — what a run of this source COSTS, for scheduling.

        MAX over the last `sample` runs, not mean or latest: the estimate decides whether a
        source is cheap enough to be guaranteed a nightly turn, so it must not be fooled by
        one fast `no_change` on a source that takes 40 minutes whenever there IS a change.
        Over-estimating costs a source its place in the fast lane, which is recoverable;
        under-estimating lets an expensive source into a lane sized for cheap ones, which is
        the failure the lane exists to prevent.

        A source with no runs on record is absent from the mapping — the caller decides what
        never-run means, rather than having a 0 here quietly assert "free".

        FLOORED at the latest NON-FAIL run's duration (2026-08-19, run 32195120699):
        a chronic failer's fast failures (ecb: transient_fails since Jul 16, ~seconds
        each) rolled its 2,400s success out of the window, the estimate collapsed,
        and it infiltrated the cheap band — where its next REAL attempt detonated
        for 40 minutes and the run died in band 1 with 46 sources unattempted.
        Failure durations say nothing about what an attempt that gets somewhere
        costs; the last ok/no_change/partial does. The floor only ever raises the
        estimate — under-estimating remains the direction this function must never err.
        """
        rows = self.db.execute(
            "SELECT source_id, MAX(dur_s) FROM ("
            "  SELECT source_id, dur_s,"
            "         ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY id DESC) AS rn"
            "  FROM runs WHERE COALESCE(status, '') <> 'window_stopped'"
            ") WHERE rn <= ? GROUP BY source_id", (sample,))
        # `window_stopped` rows are EXCLUDED (2026-11-02): orchestrate.run_once writes one for a declared
        # unit's window stop before any durable progress - not a turn, so not a cost; five of them would
        # otherwise roll the unit's real runs out of the window and move its band and order.
        est = {sid: (d or 0.0) for sid, d in rows}
        # `killed_external` joins the floor set (2026-08-31): a unit hard-killed from outside
        # spent AT LEAST dur_s on an attempt that got somewhere, which is exactly what the
        # floor exists to remember. Without it, five fast post-kill rows (locked 0.0s,
        # transient_fails during an upstream outage) roll the kill out of the MAX window and
        # the floor then restores the OLD cheap estimate — one starvation relapse per outage.
        # through the class, not self: tools/measure_ci_lag.py calls this unbound on a shim that holds only `db`
        for sid, d in StateStore.last_real_duration(self).items():
            if d is not None and sid in est and d > est[sid]:
                est[sid] = d
        return est

    def worst_finished_run(self, sample=5) -> dict:
        """{source_id: seconds} - the longest of the last `sample` runs that ended by themselves. The watchdog of a desktop
        pass takes its limit from it (updater/pass_plan.step_limit_min). A killed run is left out: its time IS the limit of
        that day, so with it the limit of a unit that hangs would double each day, until it takes the whole pass."""
        return {sid: d or 0.0 for sid, d in self.db.execute(
            "SELECT source_id, MAX(dur_s) FROM ("
            "  SELECT source_id, dur_s, ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY id DESC) AS rn"
            "  FROM runs WHERE COALESCE(status, '') NOT IN ('window_stopped', 'killed_external')"
            ") WHERE rn <= ? GROUP BY source_id", (sample,))}

    def last_real_duration(self) -> dict:
        """{source_id: dur_s of its newest ok / no_change / partial / killed_external run} - the newest attempt that
        GOT SOMEWHERE (a kill spent at least dur_s on such an attempt). It is run_cost_estimate's floor (the query
        moved here unchanged), and orchestrate.admission_reserve reads it for a unit that cannot be stopped inside
        a pass (2026-11-06): the newest real run, where the MAX of five keeps one outlier for five turns (eia's
        70,234 s of 2026-08-22, the R1709 lock-out)."""
        return {sid: d for sid, d in self.db.execute(
            "SELECT source_id, dur_s FROM ("
            "  SELECT source_id, dur_s,"
            "         ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY id DESC) AS rn"
            "  FROM runs WHERE status IN ('ok','no_change','partial','killed_external')"
            ") WHERE rn = 1")}
