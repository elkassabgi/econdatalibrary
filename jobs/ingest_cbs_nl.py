#!/usr/bin/env python3
"""CBS Netherlands OData v3 ingest — full statistical catalog.

License: CC BY 4.0 (Statistics Netherlands open data)
Source: opendata.cbs.nl/OData (v3 REST API)
Catalog: https://opendata.cbs.nl/ODataCatalog/Tables?$format=json

Strategy:
  * List all tables from the OData catalog (~8000+ tables)
  * For each table: GET /OData/{tableId}/TypedDataSet paginated
  * Map Period dimension → obs_date; all other dims → series_key
  * One Parquet per table; fully resumable

Run: python jobs/ingest_cbs_nl.py
     python jobs/ingest_cbs_nl.py --only 83439NED,37230NED
"""
from __future__ import annotations
import datetime as dt, functools, hashlib, json, os, re, sys, time, unicodedata, urllib.parse
import pyarrow as pa, pyarrow.parquet as pq
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # derived, never hardcoded
OUT   = os.path.join(ROOT, "data", "clean_full", "cbs_nl")
CAT   = "https://opendata.cbs.nl/ODataCatalog/Tables"
BASE  = "https://opendata.cbs.nl/ODataFeed/odata"   # ODataApi doesn't support $skip; ODataFeed does
UA    = {"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com",
         "Accept": "application/json"}
PAGE  = 10000


def log(m): print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)


LAST_ERROR: dict = {}      # why the most recent get_json gave up; read by the caller


def get_json(url: str, retries: int = 4) -> dict | list | None:
    LAST_ERROR.clear()
    for attempt in range(retries):
        try:
            r = requests.get(url, headers=UA, timeout=120)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 404, 500):  # 500 is permanent for CBS NL dead tables
                body = " ".join((r.text or "").split())[:200]
                LAST_ERROR.clear()
                LAST_ERROR.update(status=r.status_code, body=body, url=url)
                # Say WHY. This returned None silently, so a permanent upstream fault
                # surfaced only as "fetch failed at skip=N" with no reason, and the same
                # request was reissued every 68 minutes for 315 consecutive runs.
                log(f"  HTTP {r.status_code} (permanent): {body}")
                return None
            if r.status_code in (503, 429):
                log(f"  {r.status_code} throttle, sleeping 60s")
                time.sleep(60); continue
            log(f"  HTTP {r.status_code} attempt {attempt+1}: {url[-80:]}")
        except Exception as e:
            log(f"  ERR attempt {attempt+1}: {e}")
        time.sleep(8 * (attempt + 1))
    return None


BROKEN_FILE = "_upstream_broken.json"
BROKEN_RECHECK_DAYS = 7    # CBS may repair a table; never write it off permanently


def _broken_path(out_dir: str) -> str:
    return os.path.join(out_dir, BROKEN_FILE)


def load_broken(out_dir: str) -> dict:
    return read_state(_broken_path(out_dir))


def mark_broken(out_dir: str, table_id: str, status: int, reason: str) -> None:
    """Record an upstream fault so the next run does not reissue the same request.

    CBS serves HTTP 500 with its own diagnostic for tables whose stored data it cannot
    read - "Fout bij het lezen van kolom 'New0': Unable to read beyond the end of the
    stream". That is corruption on their side and no amount of retrying fixes it. Before
    this, 37830 and 70745ned failed identically on every run since 2026-07-28: 315 passes,
    each re-walking 5,951 already-crawled tables for roughly 68 minutes, each ending with
    "checkpointed for resume next run" against a checkpoint that never moved.

    Recorded with a timestamp rather than a permanent blacklist, so a table CBS repairs is
    picked up again after BROKEN_RECHECK_DAYS instead of being written off forever.
    """
    reg = load_broken(out_dir)
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    entry = reg.get(table_id) or {"first_seen": now}
    entry.update(status=status, reason=reason, last_seen=now)
    reg[table_id] = entry
    write_json(_broken_path(out_dir), reg, indent=1, sort_keys=True)
    log(f"  {table_id}: recorded as upstream-broken ({status}); "
        f"will not be retried for {BROKEN_RECHECK_DAYS} days")


def broken_recently(out_dir: str, table_id: str) -> str | None:
    e = load_broken(out_dir).get(table_id)
    if not e:
        return None
    try:
        seen = dt.datetime.fromisoformat(e["last_seen"])
    except Exception:                                               # noqa: BLE001
        return None
    age = (dt.datetime.now(dt.timezone.utc) - seen).days
    if age >= BROKEN_RECHECK_DAYS:
        return None
    return f"{e.get('status')} {str(e.get('reason'))[:90]} ({age}d ago)"


MODIFIED_FILE = "_modified.json"
DEFERRED_FILE = "_repull_deferred.json"
ZERO_FILE = "_repull_zero.json"        # vintages whose re-pull produced ZERO observations (R589)
REFUSED_FILE = "_repull_refused.json"  # vintages whose re-pull was refused by the replacement floor
REPLACE_FLOOR = 0.5                     # a re-pull that keeps < 50% of the served rows is refused
ACCEPT_FILE = "_accept_shrink.json"     # the operator's explicit yes to a shrink, IN THE STORE (R598):
REPULL_REQUEST_FILE = "_repull_requests.json"   # --repull: re-pull a table CBS has NOT revised
# The series-key tag for a row CBS publishes as the table's STANDARD ERROR (see resolve_period).
SE_TAG = "statistic=standard_error"
FORCE_SWEEP = False                     # --force-sweep: run the marker sweep on a < 90% catalogue listing
PROBE_FAIL_FILE = "_probe_failures.json"
TITLE_FAIL_FILE = "_title_failures.json"
TITLE_FAIL_LIMIT = 5      # consecutive title-fetch failures before the table is recorded upstream-broken (R623)
PAGES_FILE = "_pages_changed.json"           # passes in a row in which CBS gave other rows for the same page
SCHEMA_FAIL_FILE = "_schema_failures.json"   # the same count for /DataProperties and /TableInfos

# WHICH RULE GAVE THE DATES AND KEYS of a half finished table. It goes into every checkpoint. A checkpoint of another rule is
# used only when the change does not touch that table (_rule_touches): otherwise one file would hold rows of two rules.
# Change this text whenever a change here gives any period another date, or a row another key.
DATE_RULE = "2026-12-24"             # one frequency in one series (PERIOD_TYPES); before: b, parts of a year have one mark

# A revised table is re-pulled automatically only up to this size. Set from the MEASURED
# distribution of the 329 tables CBS had revised on 2026-08-24, not from a round number:
# median 22,560 rows, p90 2,044,848, and then five outliers (25.2M, 59.9M, 93.7M, 106.2M,
# 119.2M) holding 404.1M of the 680.0M total. 25M sits far above the body and below every
# outlier, so 324 of the 329 re-pull by themselves and the five expensive ones are RECORDED
# for an explicit decision rather than silently churning the crawler for days. R469: a
# ceiling the caller can forget is not a ceiling, so it lives here, not in the caller.
REPULL_MAX_ROWS = 25_000_000

# THE BIG LANE (2026-12-23). Until now a revised table over REPULL_MAX_ROWS was only RECORDED, "for an
# explicit decision" - and nothing in this file could carry that decision out: --repull met the same
# ceiling and was closed. So these tables were frozen for ever. Measured 2026-12-23 against CBS's
# catalogue: 8 held tables (5 on 2026-09-07), 304,508,888 CBS rows, about 30,500 pages.
#
# The ceiling was there so that a few outliers cannot hold up the 6,000 ordinary tables. That
# reason is kept: the ordinary loop still steps over them, and AFTER it the pass takes at most ONE
# big table (pick_big_repull). A pass that is killed resumes it from its checkpoint, because the
# marker and the parts are the ones every re-pull uses. A table is taken again only
# BIG_REPULL_MIN_DAYS after its last one, so a table CBS stamps daily cannot fill every pass.
BIG_REPULL_MIN_DAYS = 25
# Over this the table cannot be served as one CSV (tools/derive_one.py MAX_ROWS: 37824 and 37731), so a
# re-pull of days would reach nobody. Kept equal to that constant by tests/test_cbs_big_lane.py.
BIG_REPULL_MAX_ROWS = 750_000_000
BIG_DONE_FILE = "_repull_big_done.json"   # {tid: {"upstream_modified", "noted"}} - when the lane last took it


ROUND_FILE = "_round.json"               # when every table of CBS's list had its turn (tools/publish_local_crawl.py --round)
TITLES_FILE = "_titles.json"             # CBS's own titles; tools/catalog_table_grain.py lists a new table with them
REPLACE_TRIES, REPLACE_WAIT_S = 60, 2.0


def replace_file(tmp: str, dst: str) -> None:
    """os.replace that waits for a reader. On Windows it fails while another process has `dst` open: the publish tool
    copies a finished table and reads _modified.json, and the guard beat reads small files. Up to two minutes, then the
    error stands."""
    for left in range(REPLACE_TRIES - 1, -1, -1):
        try:
            with open(tmp, "rb+") as f:                      # on the disk before it takes the name (core.atomic.to_disk)
                os.fsync(f.fileno())
            os.replace(tmp, dst)
            return
        except PermissionError:
            if not left:
                raise
            time.sleep(REPLACE_WAIT_S)


def when_free(read, path: str):
    """read(path), again for up to two minutes while another program has the file or the disk gives an error; then the crawler
    stops. A file that cannot be read now is not an absent one, and not a damaged one."""
    for left in range(REPLACE_TRIES - 1, -1, -1):
        try:
            return read(path)
        except FileNotFoundError:
            raise
        except OSError as e:
            if not left:
                raise SystemExit(f"REFUSING: {path} cannot be opened ({e}) - it is not taken as empty; the next pass tries again") from e
            time.sleep(REPLACE_WAIT_S)


def _meta_of(path: str):
    try:
        return pq.read_metadata(path)
    except (FileNotFoundError, PermissionError):
        raise
    except OSError:                       # pyarrow says it for some damaged files too, and for an error of the disk
        with open(path, "rb") as f:
            while f.read(1 << 24):
                pass
    try:
        return pq.read_metadata(path)     # the disk gave every byte
    except (FileNotFoundError, PermissionError):
        raise
    except OSError as e:
        raise ValueError(f"{path} is damaged: {e}") from e


def parquet_meta(path: str):
    """The metadata of a parquet file. ValueError: the bytes are there and they are no whole parquet."""
    return when_free(_meta_of, path)


def _bytes_of(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def read_state(path: str, damaged_is_empty: bool = False) -> dict:
    """A state file of this crawler; {} only when there is no such file.

    WHY (2026-12-24). Every reader here took any error as {}, and the next save wrote the file with one table: one failed open
    could lose CBS's times of all tables, the refusals and the operator's yes. So a file that is there and cannot be read stops
    the crawler, and it stays byte for byte, so that a person can repair it.

    damaged_is_empty: for a file whose loss costs one table its unfinished crawl, or a count of failures. Only for damaged
    text: a file that cannot be opened stops the crawler in every case."""
    try:
        raw = when_free(_bytes_of, path)
    except FileNotFoundError:
        return {}
    try:
        d = json.loads(raw.decode("utf-8"))
    except ValueError:                                              # UnicodeDecodeError is one too
        d = None
    if isinstance(d, dict):
        return d
    if damaged_is_empty:
        log(f"  !! {path} is damaged - taken as empty")
        return {}
    raise SystemExit(f"REFUSING: {path} is damaged - nothing is crawled until a person repairs it or puts a copy back")


def write_json(path: str, doc: dict, **kw) -> None:
    """Whole or not at all: a process that ends in the middle leaves the file of the step before. A cut checkpoint
    cannot be read, and then the table starts again from zero; any other cut state file stops the crawler (read_state)."""
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(doc, f, **kw)
        f.flush()
        os.fsync(f.fileno())
    replace_file(path + ".tmp", path)


def end_of_round(out_dir: str, tables: list, started_utc: str) -> None:
    """Written BEFORE the big lane, which can take days, and atomically: a killed pass leaves the marker of the round before."""
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    titles = {t["Identifier"]: str(t.get("Title") or t.get("ShortTitle") or "").strip()
              for t in tables if t.get("Identifier")}
    for name, doc in ((TITLES_FILE, {k: v for k, v in titles.items() if v}),
                      (ROUND_FILE, {"started_utc": started_utc, "ended_utc": now, "tables": len(titles)})):
        p = os.path.join(out_dir, name)
        with open(p + ".tmp", "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False)
        replace_file(p + ".tmp", p)


def _mod_path(out_dir: str) -> str:
    return os.path.join(out_dir, MODIFIED_FILE)


def load_modified(out_dir: str) -> dict:
    return read_state(_mod_path(out_dir))


def record_modified(out_dir: str, table_id: str, modified: str) -> None:
    """Record the vintage we just ingested. Written per table, atomically.

    Per table rather than per run because this crawler is killed and relaunched routinely
    (the guard restarts it; reboots interrupt it). A manifest flushed only at the end of a
    pass would lose a run of work every time and re-pull what it had already done.
    """
    if not modified:
        return
    m = load_modified(out_dir)
    if m.get(table_id) == modified:
        return
    m[table_id] = modified
    write_json(_mod_path(out_dir), m, indent=0, sort_keys=True)


def note_deferred_repull(out_dir: str, table_id: str, modified: str, rows: int) -> None:
    """Record a revision we are NOT acting on, so it is visible rather than forgotten."""
    d = _load_registry(out_dir, DEFERRED_FILE)
    if d.get(table_id, {}).get("upstream_modified") == modified:
        return
    d[table_id] = {"upstream_modified": modified, "rows": rows,
                   "ceiling": REPULL_MAX_ROWS,
                   "noted": dt.datetime.now().isoformat(timespec="seconds")}
    write_json(os.path.join(out_dir, DEFERRED_FILE), d, indent=1, sort_keys=True)


def _note_vintage(out_dir: str, fname: str, table_id: str, modified: str, extra: dict) -> None:
    d = _load_registry(out_dir, fname)
    d[table_id] = {"upstream_modified": modified, "noted": dt.datetime.now().isoformat(timespec="seconds"), **extra}
    write_json(os.path.join(out_dir, fname), d, indent=1, sort_keys=True)


def load_accepts(out_dir: str) -> dict:
    """{tid: {"vintage": <CBS stamp the operator saw refused>, "refused_rows": n}} (R600: a
    vintage-less yes was spent on a later, smaller re-pull the operator never saw)."""
    return _load_registry(out_dir, ACCEPT_FILE)


def _write_accepts(out_dir: str, d: dict) -> None:
    write_json(os.path.join(out_dir, ACCEPT_FILE), d, indent=1, sort_keys=True)


def load_repull_requests(out_dir: str) -> dict:
    """{tid: {"reason": ..., "requested": ...}} - tables the operator asked to re-pull although
    CBS has not revised them. See record_repull_requests."""
    return _load_registry(out_dir, REPULL_REQUEST_FILE)


def _write_repull_requests(out_dir: str, d: dict) -> None:
    write_json(os.path.join(out_dir, REPULL_REQUEST_FILE), d, indent=1, sort_keys=True)


def record_repull_requests(out_dir: str, tids, reason: str) -> None:
    """Ask the ONE crawler to re-pull these tables on its next pass, although CBS has not
    revised them.

    WHY THIS EXISTS. A re-pull fires only when CBS's Modified stamp is newer than ours
    (repull_verdict). A PARSER change therefore never reaches a table CBS stopped revising -
    7042mc, 7068gi and 7069LS were last revised years ago - so the only way to apply one used to
    be writing an older stamp into `_modified.json`. That is how 37471 was re-pulled on
    2026-09-05, and because the running parser at the time discarded its standard errors, the
    re-pull deleted all 22 of them from the store. It is also a second writer's game: the
    guard's crawler owns that file.

    So this records a REQUEST, in the store, for the crawler the guard runs - the same shape
    as --accept-shrink (R598/R600), and never a second crawler. The request behaves exactly
    like a real revision: it persists until the re-pull SUCCEEDS, so a transient failure is
    retried next pass, and it is consumed by the explicit terminal verdict (NOT_RETRIED; a table over
    REPULL_MAX_ROWS waits for the big lane instead), so a deterministic failure cannot loop - the ZERO and REFUSED registries stop
    it exactly as they stop a CBS-driven re-pull (R589).

    KNOWN LIMIT, stated so nobody relies on the opposite: a request does NOT override a ZERO or
    REFUSED record for CBS's CURRENT vintage - repull_verdict answers NOT_RETRIED and the request
    is closed without a crawl. That is the usual state of a table an OLD parser failed on, so to
    apply a parser fix there, that record has to be cleared first. The standard-error tables this
    was built for carry no such record."""
    tids = [t for t in tids if t]
    if not tids:
        raise SystemExit("--repull needs at least one explicit table id")
    # Only a table we HOLD can be re-pulled - repull_verdict is reached only for a held parquet.
    # A mistyped id (the match is case-sensitive: '7042MC' is not '7042mc') or a table never
    # crawled would otherwise sit in the file for ever, pending and doing nothing.
    held = set(load_modified(out_dir))
    unknown = [t for t in tids
               if not os.path.exists(os.path.join(out_dir, f"{t}.parquet")) and t not in held]
    if unknown:
        raise SystemExit(f"--repull: not held here, nothing recorded: {', '.join(unknown)} "
                         f"(table ids are case-sensitive)")
    cur = load_repull_requests(out_dir)
    now = dt.datetime.now().isoformat(timespec="seconds")
    for tid in tids:
        cur[tid] = {"reason": reason, "requested": now}
        log(f"  --repull {tid}: recorded ({reason}) - the guard's crawler re-pulls it on its next pass")
    _write_repull_requests(out_dir, cur)


def close_repull_request(out_dir: str, table_id: str, why: str) -> None:
    """Consume an operator re-pull request, saying why - never silently."""
    cur = load_repull_requests(out_dir)
    if table_id in cur:
        cur.pop(table_id)
        _write_repull_requests(out_dir, cur)
        log(f"  {table_id}: operator re-pull request closed - {why}")


def record_accepts(out_dir: str, tids) -> None:
    """Record the operator's yes AGAINST the refusal it answers: the vintage and row count in
    `_repull_refused.json`. A tid with no refusal on record gets nothing (logged)."""
    refused = _load_registry(out_dir, REFUSED_FILE)
    cur = load_accepts(out_dir)
    for tid in tids:
        r = refused.get(tid)
        if not r or not r.get("upstream_modified"):
            log(f"  --accept-shrink {tid}: nothing refused on record - not recorded")
            continue
        if r.get("reason") or not r.get("repull_rows"):
            log(f"  --accept-shrink {tid}: the refusal is '{r.get('reason') or 'no row count'}', not a shrink - "
                f"nothing to accept, not recorded (R604)")
            continue
        cur[tid] = {"vintage": r["upstream_modified"], "refused_rows": r.get("repull_rows"),
                    "served_rows": r.get("served_rows"), "noted": dt.datetime.now().isoformat(timespec="seconds")}
        log(f"  --accept-shrink {tid}: recorded for CBS vintage {r['upstream_modified']} "
            f"({r.get('served_rows')} -> {r.get('repull_rows')} rows)")
    _write_accepts(out_dir, cur)


ACCEPT_YIELD_FLOOR = 0.9   # an accepted re-pull must keep >= 90% of the rows the operator was shown


def accept_applies(out_dir: str, table_id: str, modified: str, new_rows=None) -> bool:
    """True only while CBS's stamp is the one the operator accepted AND, when the new yield is
    known, it is at least ACCEPT_YIELD_FLOOR of the count the operator saw (R604: a same-stamp
    re-pull yielding 5 rows was replaced on a yes given for 30)."""
    e = load_accepts(out_dir).get(table_id)
    if not e or e.get("vintage") != modified:
        return False
    if new_rows is not None and e.get("refused_rows"):
        return new_rows >= ACCEPT_YIELD_FLOOR * int(e["refused_rows"])
    return True


def drop_accept(out_dir: str, table_id: str, why: str) -> None:
    cur = load_accepts(out_dir)
    if table_id in cur:
        e = cur.pop(table_id)
        _write_accepts(out_dir, cur)
        log(f"  {table_id}: accepted shrink for vintage {e.get('vintage')} DROPPED - {why}")


def _bump_counter(out_dir: str, fname: str, table_id: str) -> int:
    d = read_state(os.path.join(out_dir, fname), damaged_is_empty=True)
    d[table_id] = int(d.get(table_id, 0)) + 1
    write_json(os.path.join(out_dir, fname), d, indent=1, sort_keys=True)
    return d[table_id]


def _own_start_time() -> float:
    try:
        import psutil
        return float(psutil.Process().create_time())
    except Exception:
        return 0.0


def _reset_counter(out_dir: str, fname: str, table_id: str) -> None:
    d = read_state(os.path.join(out_dir, fname), damaged_is_empty=True)
    if table_id in d:
        del d[table_id]
        write_json(os.path.join(out_dir, fname), d, indent=1, sort_keys=True)


def _pid_alive(pid: int) -> bool:
    try:
        import psutil
        return psutil.pid_exists(int(pid))
    except Exception:
        return True   # cannot tell -> assume alive (never delete a possible owner's state)


STALE_STATE_HOURS = 2.0   # marker/checkpoint/parts touched more recently than this belong to a live run


def state_recently_touched(out_dir: str, table_id: str) -> bool:
    """R598: never clean re-pull state a running writer is still producing - a checkpoint or part
    written within STALE_STATE_HOURS is in flight whichever process wrote it."""
    import glob
    paths = [_repull_marker(out_dir, table_id), os.path.join(out_dir, f"{table_id}.ckpt.json")]
    paths += glob.glob(os.path.join(out_dir, f"{table_id}.part*.parquet"))
    newest = max((os.path.getmtime(x) for x in paths if os.path.exists(x)), default=0.0)
    return newest > 0 and (time.time() - newest) < STALE_STATE_HOURS * 3600


def marker_pid_alive(out_dir: str, table_id: str) -> bool:
    """The marker names a pid that is running (start time NOT checked - see marker_owner_alive)."""
    try:
        pid = int(read_state(_repull_marker(out_dir, table_id), damaged_is_empty=True).get("pid", 0))
    except Exception:
        return False
    return pid > 0 and pid != os.getpid() and _pid_alive(pid)


def marker_owner_alive(out_dir: str, table_id: str) -> bool:
    """True when the re-pull marker names a pid that is still running (an in-flight run - possibly
    an operator's --accept-shrink run - whose checkpoint and parts must not be touched, R598)."""
    try:
        d = read_state(_repull_marker(out_dir, table_id), damaged_is_empty=True)
        pid = int(d.get("pid", 0))
        started = float(d.get("pid_started", 0) or 0)
    except Exception:
        return False
    if not (pid > 0 and pid != os.getpid() and _pid_alive(pid)):
        return False
    if not started:
        return False   # a marker without a start time cannot prove its owner; the recency bound still protects fresh state
    try:
        import psutil
        return abs(psutil.Process(pid).create_time() - started) < 2.0   # R600: a recycled pid is not the owner
    except Exception:
        return True


def _clear_vintage(out_dir: str, fname: str, table_id: str) -> None:
    """Remove a table's entry from a registry (after a replacement, or an accepted shrink)."""
    d = _load_registry(out_dir, fname)
    if table_id in d:
        del d[table_id]
        write_json(os.path.join(out_dir, fname), d, indent=1, sort_keys=True)


def sweep_markers(out_dir: str, catalogue_ids) -> None:
    """R598: a marker for a table CBS withdrew from its catalogue was never closed - nothing
    iterates markers, only the catalogue - and the publish tool skips a marked file for ever."""
    import glob
    for mp in glob.glob(os.path.join(out_dir, "*.repull.json")):
        tid = os.path.basename(mp)[:-len(".repull.json")]
        if catalogue_ids is not None and tid not in catalogue_ids:
            end_repull(out_dir, tid)
            clear_partials(out_dir, tid)
            ck = os.path.join(out_dir, f"{tid}.ckpt.json")
            if os.path.exists(ck):
                os.remove(ck)
            _note_vintage(out_dir, REFUSED_FILE, tid, "", {"reason": "withdrawn-from-catalogue"})
            log(f"  {tid}: re-pull marker closed - the table is no longer in CBS's catalogue "
                f"(recorded in {REFUSED_FILE}); the held copy stays")


def registry_summary(out_dir: str) -> None:
    """What is being HELD BACK, with age - printed at pass start and end (R596: the guard kills
    passes, so an end-only summary rarely prints)."""
    for fname, label in ((DEFERRED_FILE, "deferred (over the re-pull ceiling)"),
                         (ZERO_FILE, "zero-result re-pulls"), (REFUSED_FILE, "floor-refused / undatable re-pulls")):
        reg = _load_registry(out_dir, fname)
        if reg:
            oldest = min(v.get("noted", "") for v in reg.values())
            log(f"  registry {fname}: {len(reg)} table(s) {label}, oldest noted {oldest} - "
                f"each is a served copy behind CBS until someone decides")
    import glob
    live = []
    for mp in glob.glob(os.path.join(out_dir, "*.repull.json")):
        tid = os.path.basename(mp)[:-len(".repull.json")]
        age_h = (time.time() - os.path.getmtime(mp)) / 3600.0
        live.append((tid, age_h, marker_owner_alive(out_dir, tid)))
    if live:
        live.sort(key=lambda x: -x[1])
        log(f"  live re-pull markers: {len(live)} - " + ", ".join(
            f"{t} ({h:.1f} h{', owner alive' if a else ''})" for t, h, a in live[:10]))
    acc = load_accepts(out_dir)
    if acc:
        log("  accepted shrinks pending: " + ", ".join(f"{t} (vintage {e.get('vintage')})" for t, e in sorted(acc.items())))
    req = load_repull_requests(out_dir)
    if req:
        # Visible at every pass start and end, so a request that never fires is seen, not lost.
        log("  operator re-pull requests pending: " + ", ".join(
            f"{t} (since {e.get('requested')})" for t, e in sorted(req.items())))


def _vintage_noted(out_dir: str, fname: str, table_id: str, modified: str) -> bool:
    return _load_registry(out_dir, fname).get(table_id, {}).get("upstream_modified") == modified


def repull_verdict(out_dir: str, table_id: str, modified: str, out_path: str, rows: int):
    """Should this already-held table be crawled again? None means skip.

    R589: a vintage whose re-pull wrote ZERO observations, or was refused by the replacement
    floor, is recorded and NOT retried until CBS publishes a newer Modified stamp - otherwise
    the crawler re-pulls, writes nothing, keeps the marker, and loops forever.

    THIS IS THE AUTO-UPDATE. Before it the gate was `os.path.exists(out_path)`, so a table
    crawled once was never looked at again: the crawler completed a full 5,953-table pass
    every ~68 minutes and could not, by construction, pick up a single upstream revision.
    That is the shape of R453 — every liveness signal green on a job producing nothing.
    CBS publishes a per-table Modified timestamp in its own catalogue; comparing it against
    the vintage we hold is the entire mechanism.

    The vintage we hold comes from the manifest when there is an entry, and otherwise from
    the parquet mtime. The mtime fallback exists because 5,156 tables were crawled before
    this manifest did, and it is the honest default: it catches a table revised AFTER we
    wrote our copy on the very first run. Seeding every entry as current instead would go
    permanently blind to the 329 revisions that have already happened.

    Returns None (current), "TOO_BIG" (revised but over the ceiling), or the vintage string
    being replaced (re-pull).
    """
    if not modified:
        return None
    mdt = stamp_time(modified)
    if mdt is None:
        return None
    held = load_modified(out_dir).get(table_id)
    hdt = None
    if held:
        hdt = stamp_time(held)
    if hdt is None:
        hdt = dt.datetime.fromtimestamp(os.path.getmtime(out_path))
        held = hdt.isoformat(timespec="seconds") + " (mtime)"
    # An operator's --repull request stands in for a newer CBS stamp, and for NOTHING else: the
    # ZERO / REFUSED / ceiling checks below still apply, so it cannot loop (R589).
    if mdt <= hdt and table_id not in load_repull_requests(out_dir):
        return None
    for fname, why in ((ZERO_FILE, "ZERO observations"), (REFUSED_FILE, "refused by the replacement floor")):
        if fname == REFUSED_FILE and accept_applies(out_dir, table_id, modified):
            continue   # R596/R598/R600: the operator's yes, for THIS vintage, reaches the floor
        if fname == REFUSED_FILE and load_accepts(out_dir).get(table_id):
            drop_accept(out_dir, table_id, f"CBS is now at {modified}, a vintage the operator did not see")
        if _vintage_noted(out_dir, fname, table_id, modified):
            log(f"  {table_id}: CBS vintage {modified} already re-pulled and {why} - not retried "
                f"until CBS publishes a newer stamp (R589)")
            return "NOT_RETRIED"   # R592: NOT None - the None branch records the vintage as held
    if rows > REPULL_MAX_ROWS:
        return "TOO_BIG"
    return held


def _load_registry(out_dir: str, fname: str) -> dict:
    return read_state(os.path.join(out_dir, fname))


RELEASE_MARGIN = dt.timedelta(minutes=30)


def dutch_now(at: dt.datetime | None = None) -> dt.datetime:
    """The wall clock of the Netherlands now, or at a time in UTC, without a zone, as CBS writes Modified. Windows has no time zone files for Python, so
    the rule of the EU stands here: summer time from the last Sunday of March to the last Sunday of October, 01:00 UTC."""
    now = (at or dt.datetime.now(dt.timezone.utc)).replace(tzinfo=None)

    def last_sunday(month: int) -> dt.datetime:
        d = dt.datetime(now.year, month, 31, 1)
        return d - dt.timedelta(days=(d.weekday() + 1) % 7)
    return now + dt.timedelta(hours=2 if last_sunday(3) <= now < last_sunday(10) else 1)


def stamp_time(modified: str | None) -> dt.datetime | None:
    """A Modified of CBS as Dutch time without a zone. None when it cannot be read: one odd stamp must not stop the crawler."""
    try:
        t = dt.datetime.fromisoformat(modified or "")
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo is None else dutch_now(t.astimezone(dt.timezone.utc))


def not_released(modified: str, at: dt.datetime | None = None) -> bool:
    """CBS lists the new Modified hours before the release and loads the table in that time: some pages have figures beside the
    names of other rows (13 of the 159 held files that were finished in the hour before had two values on one key and
    date, 2026-12-24), or it answers 403. And the stamp of the release would be recorded, so nothing would take the table again."""
    t = stamp_time(modified)
    return t is not None and dutch_now(at) < t + RELEASE_MARGIN


def modified_now(table_id: str) -> str:
    """CBS's Modified of one table. Asked before the first page (the list of the pass can be hours old) and after the last one: when
    these two differ, the pages can be of two versions. Raises MetadataFailed when CBS does not say, or says no time."""
    data = get_json(f"{CAT}?$format=json&$filter=Identifier eq '{table_id}'&$select=Identifier,Modified")
    now = next((t.get("Modified") for t in (data or {}).get("value", []) if t.get("Identifier") == table_id), None)
    if stamp_time(now) is None:
        raise MetadataFailed(f"the release time ({str(now)[:40]!r})")
    return now


def page_mark(rows: list) -> str:
    """All columns of all rows of a page, as one short text."""
    return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


def pages_changed(first: list | None, seen: list, modified: str) -> bool:
    """Read the first page and one in the middle again: does CBS still give the same rows? Its Modified can stand still while a page
    has figures beside the names of other rows (2026-12-24). A table of one page: only in the first 24 hours after its release.
    `first` is [url, mark], also from the pass that began the crawl; `seen` holds the pages of this pass. Raises MetadataFailed."""
    t = stamp_time(modified)
    if len(seen) < 2 and (not seen or seen[0] == first) and t is not None and dutch_now() - t > dt.timedelta(hours=24):
        return False
    again = [first] if first else []
    if seen and seen[len(seen) // 2] not in again:
        again.append(seen[len(seen) // 2])
    for url, mark in again:
        data = get_json(url)
        if not data:
            raise MetadataFailed("a page for the second look")
        if page_mark(data.get("value", []) if isinstance(data, dict) else data) != mark:
            return True
    return False


def pick_big_repull(out_dir: str, tables: list) -> dict | None:
    """The ONE over-ceiling table this pass re-pulls after the ordinary loop, or None.

    Order: a big re-pull already in flight (its checkpoint is work done), then an operator's
    --repull request, then the revision that has waited longest. `tables` is CBS's catalogue as this
    pass read it, so a withdrawn table is never picked."""
    done = _load_registry(out_dir, BIG_DONE_FILE)
    requests_ = load_repull_requests(out_dir)
    cands = []
    for t in tables:
        tid, modified = t.get("Identifier", ""), t.get("Modified") or ""
        out_path = os.path.join(out_dir, f"{tid}.parquet")
        if not tid or not modified or not os.path.exists(out_path) or broken_recently(out_dir, tid) or not_released(modified):
            continue
        try:
            rows = pq.read_metadata(out_path).num_rows
        except Exception:                                           # noqa: BLE001
            continue                  # an unreadable held copy is a person's problem, not a re-pull's
        if not REPULL_MAX_ROWS < rows <= BIG_REPULL_MAX_ROWS:
            continue
        if repull_verdict(out_dir, tid, modified, out_path, rows) != "TOO_BIG":
            continue
        in_flight = repull_in_flight(out_dir, tid) == modified
        asked = tid in requests_
        if not in_flight and not asked:
            try:
                last = dt.datetime.fromisoformat(done.get(tid, {}).get("noted", ""))
                if (dt.datetime.now() - last).days < BIG_REPULL_MIN_DAYS:
                    continue
            except ValueError:
                pass                  # never taken
        cands.append(((not in_flight, not asked, modified, tid), t))
    return min(cands, key=lambda c: c[0])[1] if cands else None


def _repull_marker(out_dir: str, table_id: str) -> str:
    return os.path.join(out_dir, table_id + ".repull.json")


def repull_in_flight(out_dir: str, table_id: str) -> str:
    """Which upstream vintage the in-progress re-pull of this table is aiming at.

    WITHOUT THIS THE RE-PULL CANNOT FINISH. record_modified only runs on success, so a
    re-pull interrupted part way (the guard relaunches this crawler routinely, and a big
    table takes many hours) still looks un-re-pulled on the next run. The gate would
    decide RE-PULL again and clear_partials would delete the checkpoint the previous
    attempt just wrote — restarting from zero every run, forever, which is precisely the
    livelock of R453 rebuilt in new code. The marker lets the next run recognise its own
    unfinished work and resume it.
    """
    return read_state(_repull_marker(out_dir, table_id), damaged_is_empty=True).get("target") or ""


def begin_repull(out_dir: str, table_id: str, modified: str) -> None:
    write_json(_repull_marker(out_dir, table_id),
               {"target": modified, "pid": os.getpid(), "pid_started": _own_start_time(),       # the owner (R598/R600)
                "started": dt.datetime.now().isoformat(timespec="seconds")})


def end_repull(out_dir: str, table_id: str) -> None:
    try:
        os.remove(_repull_marker(out_dir, table_id))
    except OSError:
        pass

def clear_partials(out_dir: str, table_id: str) -> None:
    """Remove any checkpoint and part files before a re-pull.

    Without this the resume branch would find the PREVIOUS crawl checkpoint and continue a
    stale walk, merging old rows into the new copy. A re-pull must start clean.
    """
    ck = os.path.join(out_dir, table_id + ".ckpt.json")
    if os.path.exists(ck):
        os.remove(ck)
    for i in range(1000):
        pp = os.path.join(out_dir, table_id + ".part" + str(i) + ".parquet")
        if os.path.exists(pp):
            os.remove(pp)

def get_catalog() -> list[dict]:
    """Get all CBS tables from the OData catalog."""
    url = f"{CAT}?$format=json&$top=10000"
    result = []
    while url:
        data = get_json(url)
        if not data:
            break
        if isinstance(data, dict):
            result.extend(data.get("value", []))
            url = data.get("odata.nextLink") or data.get("@odata.nextLink")
        else:
            result.extend(data)
            url = None
        if url:
            time.sleep(0.5)
    return result


# A year outside this range is not a period anyone published — see the 4-digit branch below for
# the measured case. Wide on purpose: genuine long history and real projections (un_wpp 2101,
# bfs scenarios to 2150) must be untouched by a guard aimed at classification codes.
_YEAR_LO, _YEAR_HI = 1500, 2100


def _year_ok(y: int) -> bool:
    return _YEAR_LO <= y <= _YEAR_HI


PERIOD_DISCARDS: dict = {}   # family -> count of period codes the parser returned None for / legacy-dated


def _discard(family: str, code: str) -> None:
    """Count what the parser drops or legacy-dates so ingest can LOG it per table (R573 rule 3)."""
    PERIOD_DISCARDS[family] = PERIOD_DISCARDS.get(family, 0) + 1


def _has_53_weeks(yr: int) -> bool:
    return dt.date(yr, 12, 28).isocalendar()[1] == 53


def _week_start(yr: int, w: int):
    """First day of CBS week `w` of calendar year `yr`, calendar-clipped: never before 1 January
    of `yr`; week 53 of a 52-ISO-week year is the Monday after ISO week 52 (the last 1-2 days of
    the year); beyond that None."""
    if w < 1 or w > 53:
        return None
    try:
        d = dt.date.fromisocalendar(yr, w, 1)
    except ValueError:
        if w != 53:
            return None
        d = dt.date.fromisocalendar(yr, 52, 1) + dt.timedelta(days=7)
    if d.year > yr:
        return None
    jan1 = dt.date(yr, 1, 1)
    return jan1 if d < jan1 else d


def discards_since(before: dict) -> dict:
    """Per-table discard delta: what THIS table's parse dropped or legacy-dated."""
    return {k: v - before.get(k, 0) for k, v in PERIOD_DISCARDS.items() if v - before.get(k, 0) > 0}


def parse_cbs_period(s: str) -> dt.date | None:
    """The date of a CBS period code, or None. See parse_cbs_period_ex for the span tag."""
    return parse_cbs_period_ex(s)[0]


def parse_cbs_period_ex(s: str) -> tuple[dt.date | None, str | None]:
    """(date, span_tag) for a CBS period code.

    span_tag is None for an ordinary period and a short code ('G3', 'XX23', 'VJ08') for a
    MULTI-PERIOD AGGREGATE. The caller puts the tag in the series key, because two aggregates
    of different length can start in the same year ('2004G200' and '2004G500' both begin in
    2004) and would otherwise land on one (key, date) with different values - the R573 bug.
    Aggregates are dated to the FIRST day of their span, so they can never collide with the
    31 December an annual period gets either.

    Parse CBS period codes.
    Annual:      '2022JJ00' or '2022'
    Monthly:     '2022MM01'
    Quarterly:   '2022KW01'
    Half-year:   '2022HJ01'
    School year: '2000SJ00'   -> CBS titles this "2000/'01"
    Two school years: '2003X001' -> CBS titles this "2003/'04 - 2004/'05"
    Exact date:  '19990924'   -> CBS titles this "1999, vrijdag 24 september"

    Returning None here DISCARDS THE WHOLE ROW in ingest_table, values and all. The
    three formats below were missing, and because every period of an affected table
    is the same format, that silently discarded 100% of 23 tables — 71493ned alone
    fetched 144,000,000 rows over 60 hours and wrote zero observations, with the
    measure column populated the entire time. Anything added here must be verified
    against the table's own Perioden titles, not guessed from the code letters.
    """
    s = (s or "").strip()
    try:
        if len(s) == 4 and s.isdigit():
            # A BARE 4-DIGIT CODE IS NOT AUTOMATICALLY A YEAR. Table 70170NED has no Perioden
            # dimension at all; its axes are GeboorteperiodeEersteKind and Opleidingsniveau, and
            # the first is PERIOD-NAMED but is a birth-cohort classification whose keys are
            # COMPRESSED YEAR RANGES — read live from CBS on 2026-08-03:
            #     '8589' = "Geboorteperiode: 1985-1989"
            #     '9094' = "Geboorteperiode: 1990-1994"
            #     '9597' = "Geboorteperiode: 1995-1997"
            # Unbounded, '9597' became the year 9597 — exactly the worst obs_date in cbs_nl's
            # store, across four files.
            #
            # Out of range yields None, which discards the row, and for a table like this that
            # is the correct outcome rather than a loss: it is a cross-tabulation with no time
            # axis, so it has no time-series observations to contribute. Note the docstring
            # above warns that None discards the whole row — that warning is about MISSING
            # formats, where real periods were being thrown away. This is the opposite case:
            # refusing to invent a period that was never published.
            y = int(s)
            return (dt.date(y, 12, 31), None) if _year_ok(y) else (None, None)
        # Exact date, YYYYMMDD. MUST precede the generic <year><code> branch, which
        # would read '19990924' as year 1999 + code '09' and fall through to None.
        if len(s) == 8 and s.isdigit():
            y = int(s[:4])
            return (dt.date(y, int(s[4:6]), int(s[6:8])), None) if _year_ok(y) else (None, None)
        # A BARE-DIGIT CODE OF 5 OR 6 DIGITS IS NOT DATABLE FROM ITS SHAPE. Two tables use
        # the identical shape for different periods (read live from CBS, 2026-09-02):
        #   7330eng  '19621' is titled "1996 1st quarter"  (the prefix 196 means 1996)
        #   71715eng '19981' is titled "1998 1st quarter"  (the prefix 1998 means 1998)
        # Reading the first by shape gives 1962-01-01 - a fabricated date 34 years early,
        # written as data. resolve_period() dates these from CBS's own Title instead; here
        # they stay None, and the wrapper counts them.
        if len(s) >= 6 and s[:4].isdigit():
            yr = int(s[:4]); rest = s[4:].upper()
            if not _year_ok(yr):
                return (None, None)
            if rest[:2] == "JJ":          # annual
                return (dt.date(yr, 12, 31), None)
            # Dutch academic year yr/yr+1, dated to its END — consistent with JJ
            # dating an annual period to its last day, and correct for these tables,
            # whose measures (graduates, enrolments) are realised when the year ends.
            if rest[:2] == "SJ":          # schooljaar
                return (dt.date(yr + 1, 7, 31), None)
            if _X_CODE.match(s):
                # NEVER DATED FROM ITS SHAPE (2026-12-23). _x_period reads CBS's Title, or stores the row with no
                # date. Until then X000..X099 were written as year + 2, 31 July. That is right only for a span of
                # two school years; CBS uses these codes for 5-year spans, week 0, day numbers, seasons and
                # definitions, so users got dates that nobody published ('1861 tot 1866' as 1863-07-31,
                # '2001 februari 01-01' as 2003-07-31). X100..X999 were dropped. The history of the rule:
                #
                # CBS's generic "other period" slot: 15 meanings across 55 tables ("week 0
                # (3 dagen)", "januari-september", "Standaardfout", 5-year spans, "Oude
                # methode" school years ...) and the ONLY code family of 8 served tables
                # (136,862 rows). No global date is right, and None would empty those tables
                # (R589). The LEGACY dating (the X0 branch: yr+2, 31 July) is KEPT so the
                # served content is unchanged, and every occurrence is COUNTED so the
                # title-driven rule (open) can be sized. Never silently.
                #
                # SIZED 2026-09-22, from CBS's own period codes rather than from our dates.
                # 288 of 5,626 cbs_nl parquets carry ONLY 31-July dates (read from parquet
                # footers: min == max == 31 July). That looks like 1.14 BILLION suspect rows
                # and is not one: 31 July is also what SJ and X0 write, and those are CORRECT.
                # 263 of the 288 are academic-year tables. Probing the 59-table residue against
                # CBS - all 59, two requests each, 2 s apart - gives the real exposure. Pick the
                # period axis by EXACT name: a first-substring match lands on
                # `LeeftijdBeginPeriode` (AGE at the start of the period) on 71038ned and
                # misses the English `Periods` on 60046eng/80066eng:
                #
                #   X000-ONLY, i.e. the WHOLE date axis is this fabricated date:
                #     8 tables / 136,862 rows - 85071NED 55,728 - 37450 24,480 -
                #     85011NED 23,424 - 82810NED 21,675 - 82811NED 6,000 -
                #     81976NED 5,439 - 80066ned 58 - 80066eng 58
                #   MIXED (X000 alongside other families):
                #     4 tables / 70,014 rows - 60046ned - 60046eng - 37117 - 80004ned
                #   SJ/X0-only, i.e. correctly dated: 41 tables / 177,717,490 rows
                #   period axis not located by name: 6 tables / 1,086,674 rows
                #   plus 70895ned / 70895ENG at 288 rows each, where the prefix is a REAL year:
                #     '1971X000' is titled "1971 week 0 (3 dagen)" and is stored as 1973-07-31.
                #     That is the dangerous shape - a real prefix lands INSIDE the sane band, so
                #     no date audit can see it.
                #
                # That reproduces this comment's own "8 served tables (136,862 rows)"
                # EXACTLY - same table count, same row count - from CBS's codes, without
                # reading the figure into the method. The list above is the target set for the
                # title-driven rule when it is written. The rule is still OPEN, and what to do
                # with a period CBS does not treat as a period is the owner's call - see R1079,
                # where 1,038 of these rows turned out to be published STANDARD ERRORS and a
                # "repair" would have deleted them.
                return (None, None)
            # MULTI-PERIOD AGGREGATES (G2-G5, XX, TM, VJ) ARE NOT DATED HERE. Their shape
            # does not carry their meaning, and one of them proved it: 70267NED titles
            # '1996VJ08' "1995 september - 1996 augustus" (the code's month ENDS the year)
            # while 70269NED titles '1990VJ04' "1990 mei - 1991 april" (the code's month
            # STARTS it). A shape rule wrote 1989-05-01 for a period beginning 1990-05-01.
            # resolve_period() reads CBS's Title for these; see _SPAN_FAMILIES.
            if rest[:2] == "KW":          # quarter
                q = int(rest[2:4]) if rest[2:4].isdigit() else 0
                return (dt.date(yr, (q-1)*3+1, 1), None) if 1 <= q <= 4 else (None, None)
            if rest[:2] == "MM":          # month
                m = int(rest[2:4]) if rest[2:4].isdigit() else 0
                return (dt.date(yr, m, 1), None) if 1 <= m <= 12 else (None, None)
            if rest[:2] == "HJ":          # half-year: 'HJ01' = "1e halfjaar", 'HJ02' = "2e halfjaar"
                # R573: `rest[2:3]` read the '0' of 'HJ01', so BOTH halves dated to 1 July and
                # 86156NED held 455,024 duplicate (key, date) pairs with conflicting values.
                h = int(rest[2:4]) if rest[2:4].isdigit() else 0
                return (dt.date(yr, 1 if h == 1 else 7, 1), None) if h in (1, 2) else (None, None)
            if rest[:1] == "W" and rest[1:].isdigit():
                # Week codes are 'W<k><nn>': k = weeks per period, nn = the period's ordinal.
                #   W1nn  one week    (70895ned: '1971W101' "1971 week 1" .. 'W153' "week 53 (1 dag)")
                #   W4nn  four weeks  (37456/72006: 'W401' "week 01 - 04" .. 'W413' "week 49 - 52";
                #                      'W415' or 'W417' "week 01 - 52 (gemiddelde)" = the annual
                #                      average; in 53-ISO-week years ALSO 'W414' "week 49 - 53
                #                      (5 weken)" and 'W417' "week 01 - 53 (gemiddelde)")
                # R573: `rest[1:3]` read '12' from 'W127' and collapsed 3,004 periods onto 413
                # dates. R588: CBS weeks are CALENDAR-YEAR-CLIPPED (week 1 starts on 1 January
                # when the ISO Monday is in December; week 53 exists in 52-ISO-week years).
                # R589: the 53-week-year variants share their START with W413 / the average, so
                # a period-start date cannot carry them - dropped and counted (a variant token
                # in the key is the fix; Ahmed's decision).
                if len(rest) == 4:
                    k, nn = int(rest[1]), int(rest[2:4])
                    if k == 0 or nn == 0:
                        _discard("W-zero", s)
                        return (None, None)
                    if k == 4 and nn >= 14:
                        # 53-ISO-week years carry variants beside the regular codes (37456,
                        # 72006ned, 2004/2009): W414 "week 49 - 53 (5 weken)" shares its START
                        # with W413, and W417 "week 01 - 53 (gemiddelde)" is a second annual
                        # average beside W415 "week 01 - 52 (gemiddelde)". A period-start date
                        # cannot carry two codes on one day, and dropping either loses data, so
                        # each variant gets a deterministic, distinct date and is COUNTED:
                        #   W414 -> the Monday of week 53 (its extra week);
                        #   W415 -> 31 Dec, or 30 Dec in a 53-week year (the average excluding
                        #           week 53); W417 (and any other average code) -> 31 Dec.
                        if nn == 14:
                            _discard("W4-53wk-variant-dated-by-extra-week", s)
                            w = 53
                        elif nn == 15 and _has_53_weeks(yr):
                            _discard("W4-52wk-average-in-53wk-year-dated-30-dec", s)
                            return (dt.date(yr, 12, 30), None)
                        else:
                            return (dt.date(yr, 12, 31), None)
                    else:
                        w = (nn - 1) * k + 1
                else:                                      # legacy 2-digit form, kept for safety
                    w = int(rest[1:3])
                d = _week_start(yr, w)
                if d is None:
                    _discard("W-out-of-range", s)
                return (d, None)
        # ISO date
        if len(s) == 10 and s[4] == "-":
            return (dt.date.fromisoformat(s[:10]), None)
    except Exception:
        pass
    return (None, None)


_MONTHS = {m: i for i, m in enumerate(
    ["january", "february", "march", "april", "may", "june", "july", "august", "september",
     "october", "november", "december"], 1)}
_MONTHS.update({m: i for i, m in enumerate(
    ["januari", "februari", "maart", "april", "mei", "juni", "juli", "augustus", "september",
     "oktober", "november", "december"], 1)})
_T_YEAR = re.compile(r"(\d{4})\Z")
_T_MONTH_RANGE = re.compile(r"(\d{4})\s+([A-Za-z]+)\s*[-\u2013\u2014]\s*(\d{4})\s+([A-Za-z]+)\Z")
_T_YEAR_RANGE = re.compile(r"(\d{4})\s*[/\-\u2013\u2014]\s*(\d{4})\Z")
_T_TOT_RANGE = re.compile(r"(\d{4})\s+(?:tot|t/m|until|through)\s+(?:en\s+met\s+)?(\d{4})\Z", re.I)
_RANGE_MARKS = ("-", "\u2013", "\u2014", "/", " tot ", " t/m ", " until ", " through ")
_T_QUARTER = re.compile(r"(\d{4})[ ,]+([1-4])\s*(?:e|st|nd|rd|th)\s*(?:kwartaal|quarter)\Z", re.I)
_T_MONTH = re.compile(r"(\d{4})\s+([A-Za-z]+)\Z")
_T_HALF = re.compile(r"(\d{4})[ ,]+([12])\s*e\s*halfjaar\Z", re.I)


def parse_cbs_title(title: str) -> tuple[dt.date | None, str | None]:
    """Date a period from CBS's OWN Title for the code.

    Used for codes whose digits do not carry their meaning. All 20 title shapes present in
    the affected tables are covered (measured 2026-09-02 over 877 code/title pairs):
        '2001'  '2008*'                      -> the year
        '1957 January' .. '1957 December'    -> the month (English and Dutch month names)
        '1998 1st quarter' .. '4th quarter'  -> the quarter
        '2001, 1e kwartaal'  '2008, 1e kwartaal*'
    A trailing '*' is CBS's provisional marker, not part of the period. Anything else returns
    None: an unreadable title is a code we refuse to date, never one we guess."""
    t = (title or "").strip().rstrip("*").strip()
    if not t:
        return (None, None)
    # RANGES FIRST, AND TO THEIR START. The month and quarter patterns are anchored at the END
    # of the title, so "1995 september - 1996 augustus" would otherwise return 1996-08-01 - the
    # far end of the period. A range is dated at its first day, like every other aggregate.
    m = _T_MONTH_RANGE.match(t)
    if m and m.group(2).lower() in _MONTHS:
        yr, mo = int(m.group(1)), _MONTHS[m.group(2).lower()]
        return (dt.date(yr, mo, 1), None) if _year_ok(yr) else (None, None)
    m = _T_YEAR_RANGE.match(t) or _T_TOT_RANGE.match(t)
    if m:
        yr = int(m.group(1))
        return (dt.date(yr, 1, 1), None) if _year_ok(yr) else (None, None)
    if any(mark in t.lower() for mark in _RANGE_MARKS):
        # A range this parser does not understand must not be read from one of its ends.
        return (None, None)
    m = _T_QUARTER.search(t)
    if m:
        yr, q = int(m.group(1)), int(m.group(2))
        return (dt.date(yr, (q - 1) * 3 + 1, 1), None) if _year_ok(yr) else (None, None)
    m = _T_HALF.search(t)
    if m:
        yr, h = int(m.group(1)), int(m.group(2))
        return (dt.date(yr, 1 if h == 1 else 7, 1), None) if _year_ok(yr) else (None, None)
    m = _T_MONTH.search(t)
    if m and m.group(2).lower() in _MONTHS:
        yr, mo = int(m.group(1)), _MONTHS[m.group(2).lower()]
        return (dt.date(yr, mo, 1), None) if _year_ok(yr) else (None, None)
    m = _T_YEAR.fullmatch(t)
    if m:
        yr = int(m.group(1))
        return (dt.date(yr, 12, 31), None) if _year_ok(yr) else (None, None)
    return (None, None)


# ---- CBS's X codes: '<year>X<3 digits>' is a slot for "another period". Only the Title says which. ----
# With them the four families that no rule read, so that their rows were dropped: M3nn (a moving three months, "1988
# december - 1989 februari"), VSnn (the year so far, "2001 januari-maart"), XJnn and XWnn (a second value of a year or
# quarter, "2008 4e kwartaal voor revisie").
UNDATED = "undated:"                 # tag prefix: CBS published the row, and no date can be read for its period
_X_CODE = re.compile(r"\d{4}(?:X\d|M3|VS|XJ|XW)\d\d\Z", re.I)
_X_MONTHS = {**_MONTHS, **{m[:3]: i for m, i in _MONTHS.items()}, "mrt": 3, "sept": 9,
             "meii": 5, "sepbember": 9}   # the last two: CBS's own typing errors in 37117
_XM = "(" + "|".join(sorted(_X_MONTHS, key=len, reverse=True)) + ")"
_XQ = r"([1-4])(?:e|st|nd|rd|th)"
_X_SCHOOL = re.compile(r"""(\d{4})/['"]\d\d ?(?:-|naar|tot|to) ?(\d{4})/['"]\d\d\Z""")   # 71893ned types one " for '
_X_SCHOOL_BY = re.compile(r"(\d{4})/'\d\d (\D+)\Z")
_X_YEARS = re.compile("(\\d{4})( tot | ?(?:[-/\u2013]|t/m|to) ?)(\\d{4})\\Z")
_X_DAYS = re.compile(rf"(\d{{4}}) (\d{{1,2}}) {_XM} ?- ?(?:(\d{{4}}) )?(\d{{1,2}}) {_XM}\Z", re.I)
_X_MONTHS_RANGE = re.compile(rf"(\d{{4}}) {_XM}\.? ?[-/] ?(\d{{4}}) {_XM}\.?\Z", re.I)
_X_DAY_SPAN = re.compile(rf"(\d{{1,2}}) {_XM} (\d{{4}}) (?:tot|t/m|-) (\d{{1,2}}) {_XM} (\d{{4}})\Z", re.I)
_X_OF_YEARS = re.compile(r"([A-Za-z][A-Za-z ]*) (\d{4}) ?(?:[-/]|tot|to) ?(\d{4})\Z", re.I)
_X_NUMERIC_DAY = re.compile(r"(\d\d)-(\d\d)-(\d{4})(?: (\D+))?\Z")
_X_QUARTER_BY = re.compile(rf"{_XQ} (?:kwartaal|quarter) (\D+)\Z", re.I)
_X_TOTAL = re.compile(r"(Totaal (?:op|aantal) \w+)(?: in)? (\d{4})\Z", re.I)
_X_MONTHS_YEAR = re.compile(rf"({_XM} ?(?:-|t/m) ?{_XM}) (\d{{4}})\Z", re.I)
_X_DAY = re.compile(rf"(\d{{1,2}}) {_XM}(?: (\D+))?\Z", re.I)
_X_MONTH_BY = re.compile(rf"{_XM} ([a-z][a-z ]+)\Z", re.I)
_X_WINTER = re.compile(r"(\d{4})[/ ](\d{4}) winterperiode\Z", re.I)
_X_ISSUE = re.compile(rf"{_XM} (\d\d)-(\d\d)\Z", re.I)
_X_WEEK0 = re.compile(r"week 0 \(\d+ (?:dag|dagen|day|days)\)\Z", re.I)
_X_WEEKS = re.compile(r"week (\d\d?) - \d\d?\b", re.I)
_X_QUARTERS = re.compile(rf"{_XQ} ?- ?{_XQ} (?:kwartaal|quarter)\Z", re.I)
_X_MONTH_SPAN = re.compile(rf"{_XM} ?(?:-|t/m|tot en met) ?{_XM}\Z", re.I)
_X_PART = re.compile(rf"\b{_XM}\b|kwartaal|quarter|week|halfjaar|half.year", re.I)


# A year that says WHO or WHAT is counted, not WHEN: CBS declares it a plain Dimension, and the table has no TimeDimension.
# 82926NED, "Startjaar" beside "4 jaar na startjaar": a figure measured in 2020 was dated 2017-07-31 (census 2026-12-23,
# 29 held tables). The year stays in the key, and the date is the one that CBS states for the whole table (stated_period), or empty.
_CLASS_YEAR = re.compile(r"bouwjaar|yearofconstruction|huwelijksjaar|immigratie|startjaar|geboorte", re.I)


def _slug(s: str) -> str:
    s = "".join(c for c in unicodedata.normalize("NFD", s) if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def _x_period(code: str, title) -> tuple[dt.date | None, str | None]:
    """(date, tag) of an X code from CBS's Title; (None, UNDATED + code) when the Title does not give one.

    NO DATE IS THE ANSWER for a Title this cannot read: the row is kept with an empty date and the code in its key, so
    nothing CBS published is lost (R1079) and nothing is invented. Dates follow the conventions of this file: a span has
    its FIRST day, a whole year 31 December. The tag names the KIND of period, never the period itself, so the values of
    one kind form one series beside the ordinary ones. Written against CBS's own titles of every held table
    (2026-12-23); the cases are pinned in tests/test_cbs_x_codes.py."""
    c = code.strip().upper()
    cy, none = int(c[:4]), (None, UNDATED + c)
    t = " ".join(str(title or "").replace("*", " ").split())

    def day(y, m, d):
        try:
            return dt.date(y, m, d) if _year_ok(y) else None
        except ValueError:
            return None

    def dated(d, tag):
        return (d, tag) if d else none
    m = _X_SCHOOL.match(t)
    if m and int(m.group(2)) == int(m.group(1)) + 1:
        # Two school years: the end, as SJ codes. 71772ned's codes hold the END year ('2005X001'), and its old dates were
        # two years late: the mark proves to tools/publish_local_crawl.py that its file is a new one.
        return dated(day(int(m.group(1)) + 2, 7, 31), None if int(m.group(1)) == cy else "2-school-years")
    m = _X_SCHOOL_BY.match(t)                                     # 71291ned: "2012/'13 Oude methode"
    if m:
        return dated(day(int(m.group(1)) + 1, 7, 31), _slug(m.group(2)))
    m = _X_YEARS.match(t)
    if m and int(m.group(3)) > int(m.group(1)):
        # The mark is the number of years, first and last included: "2016 - 2018" is 3. Only "1861 tot 1866" (up to; the next
        # one starts in 1866; 37450) is 5.
        n = int(m.group(3)) - int(m.group(1)) + (m.group(2) != " tot ")
        return dated(day(int(m.group(1)), 1, 1), f"{n}y")
    m = _X_DAYS.match(t)
    if m:
        y, m1, m2 = int(m.group(1)), _X_MONTHS[m.group(3).lower()], _X_MONTHS[m.group(6).lower()]
        a = day(y, m1, int(m.group(2)))
        b = day(int(m.group(4)) if m.group(4) else y + (m2 < m1), m2, int(m.group(5)))
        n = (b - a).days + 1 if a and b else 0
        return (a, f"{n}d") if 1 <= n <= 31 else none             # longer: a typing error of CBS
    m = _X_MONTHS_RANGE.match(t)
    if m:
        y, m1 = int(m.group(1)), _X_MONTHS[m.group(2).lower()]
        n = (int(m.group(3)) - y) * 12 + _X_MONTHS[m.group(4).lower()] - m1 + 1
        return dated(day(y, m1, 1), f"{n}m") if n > 0 else none
    m = _X_DAY_SPAN.match(t)                                      # 71020ned: "24 september 1999 tot 29 september 2000"
    if m:
        a = day(int(m.group(3)), _X_MONTHS[m.group(2).lower()], int(m.group(1)))
        b = day(int(m.group(6)), _X_MONTHS[m.group(5).lower()], int(m.group(4)))
        return (a, "span") if a and b and b > a else none
    m = _X_OF_YEARS.match(t)                                      # 7219WEER: "Januari 1931/1960", a normal of 30 years
    if m and int(m.group(3)) > int(m.group(2)) + 1:
        return dated(day(int(m.group(2)), 1, 1), f"{_slug(m.group(1))}-{int(m.group(3)) - int(m.group(2)) + 1}y")
    m = _X_NUMERIC_DAY.match(t)                                   # 7258BAAN: "31-12-1999 nv, herzien"
    if m and int(m.group(3)) == cy:
        return dated(day(cy, int(m.group(2)), int(m.group(1))), _slug(m.group(4) or "") or "day")
    m = _X_TOTAL.match(t)                                         # 70703ned: "Totaal op zondag in 1995", a year's total
    if m and int(m.group(2)) == cy:
        return dated(day(cy, 12, 31), _slug(m.group(1)))
    m = _X_MONTHS_YEAR.match(t)
    if m and int(m.group(4)) == cy:
        return dated(day(cy, _X_MONTHS[m.group(2).lower()], 1), _slug(m.group(1)))
    m = _X_WINTER.match(t)
    if m and int(m.group(2)) == int(m.group(1)) + 1:
        return dated(day(int(m.group(1)), 12, 31), "winterperiode")   # a day inside that winter
    if t[:4] != c[:4] or t[4:5] not in ("", " ", ","):
        return none
    rest = t[4:].lstrip(", ")
    if not rest:
        return dated(day(cy, 12, 31), c[4:])
    m = _X_ISSUE.match(rest)                                      # 37137emi: the day, and the issue's number on that day
    if m:
        return dated(day(cy, _X_MONTHS[m.group(1).lower()], int(m.group(2))), "nr-" + m.group(3))
    if rest.lower() == "beginstand" or _X_WEEK0.match(rest):      # the opening stock; the days before week 1
        return dated(day(cy, 1, 1), "beginstand" if rest.lower() == "beginstand" else "week-0")
    m = _X_WEEKS.match(rest)
    if m:
        return dated(_week_start(cy, int(m.group(1))) if _year_ok(cy) else None, _slug(rest))
    m = _X_QUARTERS.match(rest)
    if m:
        return dated(day(cy, (int(m.group(1)) - 1) * 3 + 1, 1), _slug(rest))
    m = _X_MONTH_SPAN.match(rest)
    if m:
        return dated(day(cy, _X_MONTHS[m.group(1).lower()], 1), _slug(rest))
    m = _X_QUARTER_BY.match(rest)
    if m:
        return dated(day(cy, (int(m.group(1)) - 1) * 3 + 1, 1), "quarter-" + _slug(m.group(2)))
    if rest.lower() in _X_MONTHS:                                 # 80339ned: "2006 december" beside the ordinary months
        return dated(day(cy, _X_MONTHS[rest.lower()], 1), c[4:])
    m = _X_DAY.match(rest)
    if m:
        return dated(day(cy, _X_MONTHS[m.group(2).lower()], int(m.group(1))), _slug(m.group(3) or "") or "day")
    m = _X_MONTH_BY.match(rest)                                   # 71311ned: "januari na herberekening"
    if m and not _X_PART.search(m.group(2)):
        return dated(day(cy, _X_MONTHS[m.group(1).lower()], 1), _slug(m.group(2)))
    if _X_PART.search(rest):
        return none                                              # a part of the year that this cannot read
    def other_year(y):
        n = int(y.group()) - cy
        return "" if n == 0 else f" {-n}y earlier" if n < 0 else f" {n}y later"
    tag = _slug(re.sub(r"\b\d{4}\b", other_year, rest))
    return dated(day(cy, 12, 31), tag) if re.search(r"[a-z]", tag) else none     # the year, by another definition


# ---- Annual, half-year, quarter and school-year codes whose label names ANOTHER period than the code does. ----
# Census of all 5,283 tables, 2026-12-23. "1993JJ00" = "January 1st 1993" was stored as 31 December 1993, "2026JJ00" = "2026
# januari-juli" as 31 December 2026, "1996SJ00" = "1995/'96" as July 1997. The label decides, but ONLY in these shapes and only
# when it names the code's own year. In every other disagreement the code is right: "1839JJ00" = "1939" stands between 1838 and
# 1840, in a table where 1939 has its own code (12 such typing errors of CBS in 10 tables). Months, weeks and days have no such case,
# so they never ask for the labels.
_L_CODE = re.compile(r"(\d{4})(JJ|HJ|KW|SJ)\d\d\Z", re.I)
_L_DAY = re.compile(rf"(?:(\d{{4}})[,.]? (?:[a-z]+ )?(\d{{1,2}}) {_XM}|(\d{{1,2}}) {_XM} (\d{{4}})|{_XM} (\d{{1,2}})(?:st|nd|rd|th),? (\d{{4}}))\Z",
                    re.I)
_L_SCHOOL = re.compile(r"(\d{4})/'(\d\d)\Z")
# The one table where the label is right and the code is wrong: CBS's TableInfos.Period says "1995/1997 - 2007/2009, 2012*".
# 70087ned and 80904NED give the figure of a year a quarter code or a month code: "2006KW01" = "2006", "2010MM12" = "2010".
_L_CODE_IS_WRONG = {("81482ned", "2010JJ00"): 2012, ("70087ned", "2006KW01"): 2006,
                    **{("80904NED", f"{y}MM12"): y for y in range(2010, 2016)}}
# A LABEL OF TWO YEARS HAS NO SINGLE DATE ("1995/'04" in 71206ned, "2003/'04" in 80029ned), unless CBS's own text states the period;
# then the date is the period's last day. Read at CBS 2026-12-23:
#   37763   "driejaarsgemiddelden", period "1992/1994 - 1997/1999": averages of three whole years
#   Omnibus survey, 16 tables in Dutch and English, "2017/2018": October and November 2017, January to March 2018
_L_THREE_YEARS = frozenset({"37763"})
_L_SURVEY_2017 = frozenset(n + x for x in ("NED", "ENG") for n in (
    "82291", "82292", "82293", "82557", "82558", "82559", "82803", "82866", "82867", "82868", "82869", "82870",
    "86392", "86393", "86394", "86398"))
_L_TWO_YEARS = re.compile(r"(\d{4}) ?[/-] ?'?(?:\d\d)?\d\d\Z")
# The running year: "2026 januari-juli", next month "2026 januari-augustus". ONE mark for all of them: with the label as the mark
# the series would get another name every month. The date is the LAST day of the period, so that a user sees how far it goes.
YEAR_TO_DATE = "year-to-date"
_L_UNTIL_QUARTER = re.compile(r"(?:t/m|tot en met) (?:q([1-4])|([1-4])e kwartaal)\Z", re.I)          # 85005NED: "2026 t/m Q2"
_L_PART = re.compile(rf"\b{_XM}\b|kwartaal|quarter|week|half|helft|month|maand|\bq[1-4]\b|t/m|tot en met", re.I)


@functools.lru_cache(maxsize=65536)
def _label_period(code: str, title, table_id: str = "") -> tuple[dt.date | None, str | None] | None:
    """(date, tag) when CBS's label must replace the reading of an ordinary code; None when the code stands."""
    if title and (table_id, code) in _L_CODE_IS_WRONG:
        return (dt.date(_L_CODE_IS_WRONG[(table_id, code)], 12, 31), None)
    m = _L_CODE.match(code)
    if not m or not title or not _year_ok(int(m.group(1))):
        return None
    cy, fam = int(m.group(1)), m.group(2).upper()
    t = " ".join(str(title).replace("*", " ").split())
    if fam == "SJ":
        s = _L_SCHOOL.match(t)
        if s and int(s.group(1)) == cy - 1 and int(s.group(2)) == cy % 100:       # 80006eng: the code holds the END year
            return (dt.date(cy, 7, 31), None)
        if s and int(s.group(1)) == cy and int(s.group(2)) == (cy + 1) % 100:
            return None                                                           # an ordinary school year
        if s and table_id in _L_THREE_YEARS and int(s.group(1)) == cy and int(s.group(2)) == (cy + 2) % 100:
            return (dt.date(cy + 2, 12, 31), "3y-ending")     # not "3y": that mark has the FIRST day of its years
        if s:
            return (None, UNDATED + code.upper())
        return _x_period(code, t) if _X_SCHOOL.match(t) else None                 # 84553NED: two school years
    s = _L_DAY.match(t)
    if s:
        y, mo, d = next(g for g in (s.group(1, 3, 2), s.group(6, 5, 4), s.group(9, 7, 8)) if g[0])
        if int(y) != cy:
            return None
        try:
            return (dt.date(cy, _X_MONTHS[mo.lower()], int(d)), "day")
        except ValueError:
            return (None, UNDATED + code.upper())
    if fam != "JJ":
        return None
    s = _X_DAY_SPAN.match(t)                                       # 81571NED: "28 september 2001 tot 27 september 2002"
    if s:
        return _x_period(code, t) if int(s.group(6)) == cy else None
    s = _L_TWO_YEARS.match(t)
    if s and int(s.group(1)) == cy:
        if table_id in _L_SURVEY_2017 and t == "2017/2018":
            return (dt.date(2018, 3, 31), None)
        return (None, UNDATED + code.upper())
    if t[:4] == code[:4] and t[4:5] in (" ", ","):
        rest = t[4:].lstrip(", ")
        s = _L_UNTIL_QUARTER.match(rest)                           # CBS on 85005NED: "tot en met Q2 ... is dat 30 juni"
        if s:
            q = int(s.group(1) or s.group(2))
            return None if q == 4 else (dt.date(cy, 3 * q, 31 if q == 1 else 30), YEAR_TO_DATE)
        s = _X_MONTH_SPAN.match(rest)                              # 85430NED: "2026 januari-juli"
        if s:
            a, b = _X_MONTHS[s.group(1).lower()], _X_MONTHS[s.group(2).lower()]
            return _x_period(code, t) if a != 1 else None if b == 12 else \
                (dt.date(cy, b + 1, 1) - dt.timedelta(days=1), YEAR_TO_DATE)
        n = _X_MONTHS.get(rest.lower())                            # such a table in its first month: "2027 januari"
        if n and n != 12:                                          # 83582NED: "2010 december" ends on 31 December, as stored
            return (dt.date(cy, 1, 31), YEAR_TO_DATE) if n == 1 else (dt.date(cy, n, 1), _slug(rest))
    # THE GUARD. 31 December may not stand for a label that ends before it, so a part of the year that nothing above can read
    # has no date. A label whose last month is December is no such part.
    if code[:4] in t and _L_PART.search(t):
        months = re.findall(rf"\b{_XM}\b", t, re.I)
        if not months or _X_MONTHS[months[-1].lower()] != 12:
            return (None, UNDATED + code.upper())
    return None


def _all_titles(titles) -> dict:
    """CBS's whole code list of this table, from a TitleMap or a plain dict."""
    if hasattr(titles, "codes"):
        titles.codes()
        return titles._map or {}
    return dict(titles or {})


def _holds_x_codes(titles) -> bool:
    """Does CBS use X codes in this table too? 80066ned calls "2012 - 2014" 2012X000 and "2014 - 2016" 2014XX00: one series."""
    got = getattr(titles, "_has_x", None)
    if got is None:
        got = any(_X_CODE.match(k) and _year_ok(int(k[:4])) for k in _all_titles(titles))
        try:
            titles._has_x = got
        except AttributeError:
            pass
    return got


def _rule_touches(titles, table_id: str = "") -> bool:
    """Does DATE_RULE read any period of this table in another way than the rule before it did?"""
    return len(period_families(titles)) > 1 or any(
        (_X_CODE.match(k) and _year_ok(int(k[:4]))) or _label_period(k, t, table_id) is not None
        for k, t in _all_titles(titles).items())


# ---- ONE SERIES, ONE FREQUENCY (2026-12-24). ----
# CBS gives months, quarters, half-years and years of one figure in one table. They were one series here, and in 291 tables the
# month (January) and the quarter (the first) stood on the same day with two values. Now ONE family of the table has no mark, and
# every other one has ":period_type=<family>" in its key, in the place of ":period_span=" (a row has one of these marks at most).
# From fine to coarse; the finest of the table is the one without a mark, unless the table already has another one (plain_family).
PERIOD_TYPES = ("DAY", "W1", "W4", "MM", "KW", "HJ", "JJ", "year-average", "SJ", "2SJ", "other")
PLAIN_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "configs", "cbs_plain_period.json")


def period_family(code: str, d: dt.date | None, tag: str | None, titles) -> str | None:
    """The family of a period that resolve_period dated with (d, tag). None: no date, or a mark of its own already."""
    c = (code or "").strip().upper()
    if d is None or tag:
        return None
    if (getattr(titles, "table_id", ""), (code or "").strip()) in _L_CODE_IS_WRONG:
        return "JJ"
    if _X_CODE.match(c):
        return "2SJ"                                              # the only X period without a mark (_x_period)
    if c[:4].isdigit() and c[4:6] in ("MM", "KW", "HJ", "JJ", "SJ"):
        return c[4:6]
    if c[:4].isdigit() and c[4:5] == "W":
        return "W1" if len(c) != 8 else "year-average" if c[5] == "4" and int(c[6:8]) >= 15 else "W" + c[5]
    if len(c) == 4 and c.isdigit():
        return "JJ"
    if len(c) == 8 and c.isdigit() or len(c) == 10 and c[4] == "-":
        return "DAY"
    t = str((titles or {}).get((code or "").strip()) or "").strip().rstrip("*").strip()     # 5 or 6 digits: only the label says it
    if any(mark in t.lower() for mark in _RANGE_MARKS):
        return "other"
    for fam, shape in (("KW", _T_QUARTER), ("HJ", _T_HALF), ("MM", _T_MONTH), ("JJ", _T_YEAR)):
        if shape.search(t):
            return fam
    return "other"


def period_families(titles) -> list:
    """The families of the whole period list of a table, the finest first. The caller looks at titles.failed."""
    before, found = dict(PERIOD_DISCARDS), set()
    for k in _all_titles(titles):
        found.add(period_family(k, *resolve_period(k, titles), titles))
    PERIOD_DISCARDS.clear()                                       # a look at the list, not rows: nothing is counted
    PERIOD_DISCARDS.update(before)
    return sorted(found - {None}, key=lambda f: PERIOD_TYPES.index(f) if f in PERIOD_TYPES else -1)


@functools.lru_cache(maxsize=1)
def _plain_list() -> dict:
    """{table: family without a mark} of every table held on 2026-12-24, because the older files do not say it themselves. A
    damaged list stops the crawler: without it, a table of years that gets quarters would give its old key to the quarters."""
    with open(PLAIN_FILE, encoding="utf-8") as f:
        out = {t: fam for fam, ids in json.load(f)["tables"].items() for t in ids}
    if len(out) < 5000 or not set(out.values()) <= set(PERIOD_TYPES):
        raise SystemExit(f"REFUSING: {PLAIN_FILE} is damaged ({len(out):,} tables)")
    return out


def held_plain_family(path: str) -> str:
    """The family without a mark that a held file names, or ''."""
    try:
        return ((parquet_meta(path).metadata or {}).get(b"cbs_plain_period") or b"").decode("ascii", "replace")
    except Exception:                                             # noqa: BLE001 - no file, or an unreadable one
        return ""


def plain_family(table_id: str, out_path: str, families: list) -> str:
    """The family that keeps the key without a mark. A key never changes its meaning: what the held file says, then the list,
    and only for a new table the finest family of CBS's period list."""
    return held_plain_family(out_path) or _plain_list().get(table_id) or (families[0] if families else "")


_SPAN_G = ("G2", "G3", "G4", "G5")


def span_tag(code: str) -> str | None:
    """The identity discriminator for a multi-period aggregate, from the CODE.

    The DATE of these comes from CBS's Title (their shape lies), but the tag may come from the
    code: it exists only to keep a 3-year average out of the annual series, and two codes that
    differ must stay two series. Unseen XX/TM suffixes are kept distinct for the same reason."""
    c = (code or "").strip().upper()
    if len(c) >= 6 and c[:4].isdigit():
        fam = c[4:6]
        if fam in _SPAN_G:
            return fam
        if fam in ("XX", "TM", "VJ"):
            return c[4:8]
    return None


# The two keys CBS gives a standard-error period, and the two titles it gives them. Read live
# 2026-09-23 from all SEVEN tables known to carry one:
#   '0000X000' 'Standaardfout'   37471, 7042mc, 7068gi, 7069LS   (Dutch tables)
#   'Stf '     'Standard error'  7042eng, 7068eng, 7069eng       (their English twins; the key
#                                                                  carries a trailing space)
# The Dutch set came from the R588 census, which grouped codes by YEAR-prefixed family and so
# could never report a three-letter key - the English twins were found by the adversarial review
# of this change, not by that census. A full census of non-year keys across all tables has NOT
# been run. The key only nominates a candidate; CBS's Title decides, because 'X000' alone has
# fifteen meanings (R588).
SE_KEYS = ("0000X000", "STF")
SE_TITLES = ("standaardfout", "standard error")
# Discard reasons that mean a standard-error CANDIDATE was dropped rather than keyed - counted so
# the DONE line names them. The refusal in ingest_table does not key on these (a counter misses a
# retitled code and a drop made before a resume, R1089); it compares the rows the served copy and
# the new copy actually hold (_se_row_count).
SE_DROP_REASONS = ("no-title-for-code:standard-error-candidate", "standard-error-span-not-annual")
SE_KEPT = "kept:standard-error-keyed"   # a COUNTED keep, not a loss - named so the DONE line says so


def _se_row_count(path: str) -> int:
    """How many rows of a stored table are a published standard error: keyed ones (SE_TAG in
    the series key) plus the LEGACY ones the old parser dated to year 0000 + 2 (R1079). Streamed
    two columns at a time, so a large table costs a scan, not its size in memory."""
    import pyarrow.compute as pc
    if not os.path.exists(path):
        return 0
    n = 0
    for b in pq.ParquetFile(path).iter_batches(columns=["series_key", "obs_date"]):
        keyed = pc.match_substring(b.column(0), SE_TAG)
        legacy = pc.less_equal(pc.year(b.column(1)), 2)
        n += int(pc.sum(pc.or_kleene(keyed, legacy).cast("int64")).as_py() or 0)
    return n


def _is_se_shape(c: str) -> bool:
    """Is this period key one CBS uses for a table's standard error (SE_KEYS)? The caller has
    already stripped it, so 'Stf ' arrives as 'Stf'."""
    return c.upper() in SE_KEYS


def _se_span_start(titles, se_code: str) -> dt.date | None:
    """1 January of the first year the table covers, when every OTHER period code is a plain
    year; None otherwise.

    CBS's own description of these codes (fetched 2026-09-23): in 7042mc, 7068gi and 7069LS
    "Omdat de standaardfout in alle jaren nagenoeg dezelfde waarde heeft, is op de eerste regel
    een 'gemiddelde standaardfout' weergegeven", and in the English twins "As the value of the
    standard error remains virtually unchanged over the years, an 'average standard error' is
    given in the first line". 37471's code carries NO description at all - its title alone says
    what it is. So ONE average standard error is shown for the whole table. It belongs to no
    single year, so it is dated the way this file dates every value that summarises several
    periods: the FIRST day of its span (see parse_cbs_period_ex). A table whose other codes are
    not all plain years has no such simple span, and is refused rather than guessed."""
    cached = getattr(titles, "_se_start", "unset")
    if cached != "unset":
        return cached
    keys = titles.codes() if hasattr(titles, "codes") else list(titles or {})
    years = []
    for k in keys:
        if k == se_code:
            continue
        annual = (len(k) == 4 and k.isdigit()) or (len(k) >= 6 and k[:4].isdigit() and k[4:6].upper() == "JJ")
        d, tag = _PARSE_EX_RAW(k)       # a probe of the code list, not a row: nothing is counted
        if not annual or d is None or tag:
            years = []
            break
        years.append(d.year)
    start = dt.date(min(years), 1, 1) if years else None
    try:
        titles._se_start = start        # once per table: the title map is per table
    except AttributeError:
        pass                            # a plain dict (tests) - recomputed, harmlessly
    return start


def _standard_error_period(c: str, titles) -> tuple[dt.date | None, str | None] | None:
    """(date, SE_TAG) for the row CBS publishes as the table's standard error; (None, None) when
    it is one but cannot be placed (dropped and COUNTED, never guessed); None when it is not a
    standard error at all, so the caller carries on exactly as before.

    WHY IT IS ITS OWN SERIES. Seven CBS tables are known to carry, beside the years, one period code that is
    the table's standard error (SE_KEYS). It is a published figure - multiplied by 1.65 or 1.96
    it gives the 90% and 95% confidence margins - not a period. The English twins' copy was
    never ingested at all: the parser could not read 'Stf' and dropped it silently. The parser used to date it (year 0000 + 2, 31 July)
    and serve it INSIDE each value series as that series' first observation, which is how three
    catalogue rows came to advertise a start date of 0002-07-31 (R1079). A later parser refused
    year 0000 and so DISCARDED it: 37471's re-pull on 2026-09-05 dropped all 22 of its standard
    errors from the store, logged as discards={'unparsed:X0': 1} and let through by the 50%
    replace floor. The owner's decision (2026-09-22, option a) is to keep the figure and move
    the marker out of the time axis into the series key."""
    if not _is_se_shape(c):
        return None
    t = (titles or {}).get(c)
    if t is None:
        # No title - either the fetch failed (the caller sees titles.failed and rewinds the page,
        # R621/R623) or CBS lists no title for it. Either way nothing here can say what it is.
        _discard("no-title-for-code:standard-error-candidate", c)
        return (None, None)
    if str(t).strip().rstrip("*").strip().lower() not in SE_TITLES:
        return None
    start = _se_span_start(titles, c)
    if start is None:
        _discard("standard-error-span-not-annual", c)
        return (None, None)
    _discard(SE_KEPT, c)                    # kept, and counted so the DONE line shows it
    return (start, SE_TAG)


def resolve_period(code: str, titles: dict | None) -> tuple[dt.date | None, str | None]:
    """The date of one period cell: by code where the code carries its meaning, by CBS's
    Title where it does not.

    A bare-digit code of 5 or 6 digits is the ambiguous case (see parse_cbs_period_ex), so it
    is resolved from the Title ONLY. With no title map - the dimension fetch failed - such a
    code is dropped and counted, because dating it by shape fabricates data.

    The second tag this can return is SE_TAG, for a table's standard error (see
    _standard_error_period); the caller keys it as its own series."""
    c = (code or "").strip()
    se = _standard_error_period(c, titles)
    if se is not None:
        return se
    if _X_CODE.match(c) and _year_ok(int(c[:4])):
        t = (titles or {}).get(c)
        if t is None and getattr(titles, "failed", False):
            return (None, None)               # the caller rewinds the page and concludes nothing (R621/R623)
        d, tag = _x_period(c, t)
        _discard("X-no-date-kept" if d is None else "X-dated-from-title", c)
        return (d, tag)
    if titles is not None and (_L_CODE.match(c) or (getattr(titles, "table_id", ""), c) in _L_CODE_IS_WRONG):
        t = titles.get(c)
        if t is None and getattr(titles, "failed", False):
            return (None, None)               # as above: without the labels nobody knows whether the code can be trusted
        got = _label_period(c, t, getattr(titles, "table_id", ""))
        if got is not None:
            _discard("label-replaces-code:" + c[4:6].upper(), c)
            return got
    tag = span_tag(c)
    if tag or (c.isdigit() and len(c) in (5, 6)):
        t = (titles or {}).get(c)
        if t is None:
            _discard("no-title-for-code:" + (tag or "len%d" % len(c)), c)
            return (None, None)
        d, _ = parse_cbs_title(t)
        if d is None:
            _discard("unreadable-title:" + str(t)[:40], c)
            return (None, None)
        if tag and tag.startswith("XX") and _X_YEARS.match(" ".join(str(t).replace("*", " ").split())) and _holds_x_codes(titles):
            d, tag = _x_period(c, t)          # the same kind of period must be the same series, whatever code CBS gave it
        if tag:
            _discard("span-dated-from-title:" + tag, c)
        return (d, tag)
    return parse_cbs_period_ex(c)


class TitleMap:
    """CBS's Key -> Title map for one table, fetched ONCE and only if a code needs it.

    Two jobs, and the second is the important one. Each table with a time axis pays this one metadata
    request, before its first row: the labels can contradict a code (_label_period), and the whole
    list says which frequencies the table has (period_families). And
    it REMEMBERS a failed fetch, so the caller can tell "CBS says this code has no title"
    apart from "we never got the titles" - which are the same thing to resolve_period and
    opposite things to the crawl: the first is a code to drop, the second is a table to retry
    (R621). Before this, a single failed request silently emptied an aggregate-only table into
    the no-retry ZERO registry, or dropped the aggregates out of a served table while keeping
    98% of its rows - comfortably above the replace floor, so the loss was written and the
    stamp advanced."""

    def __init__(self, table_id: str, period_col: str):
        self.table_id = table_id
        self.period_col = period_col
        self._map = None
        self.fetched = False
        self.failed = False

    def get(self, code, default=None):
        if not self.fetched:
            self.fetched = True
            self._map = get_period_titles(self.table_id, self.period_col)
            self.failed = self._map is None
            if self.failed:
                log(f"  {self.table_id}: period-title fetch FAILED - the table needs titles to "
                    f"date its codes, so nothing is concluded from this pass (retried next run)")
        if self._map is None:
            return default
        return self._map.get(code, default)

    def codes(self) -> list:
        """Every period code CBS lists for this table (the same single fetch as get)."""
        self.get("")
        return list(self._map or {})


def get_period_titles(table_id: str, period_col: str) -> dict | None:
    """CBS's Key -> Title map for a table's period dimension, or None if it cannot be read."""
    data = get_json(f"{BASE}/{table_id}/{period_col}?$format=json")
    if not data:
        return None
    vals = data.get("value", []) if isinstance(data, dict) else data
    if not isinstance(vals, list):
        return None
    out = {}
    for v in vals:
        if isinstance(v, dict) and v.get("Key") is not None:
            out[str(v["Key"]).strip()] = v.get("Title")
    return out or None


def _family_of(code: str) -> str:
    """The family slice CBS uses: YYYY + 2 characters. Anything else is reported whole so an
    unreadable code can be found in the log by its own text."""
    c = (code or "").strip()
    return c[4:6].upper() if len(c) >= 6 and c[:4].isdigit() else f"len{len(c)}:{c[:8]}"


_PARSE_EX_RAW = parse_cbs_period_ex


def parse_cbs_period_ex(s: str) -> tuple[dt.date | None, str | None]:   # noqa: F811
    """Wrap the parser so that NO code is ever discarded silently (R615/R616).

    Every "crawled N rows and wrote ZERO observations" line this crawler has ever printed
    reported discards={}, because only four families called _discard and an unknown code just
    returned None. 311,235 rows over 66 tables were lost that way and the counters showed
    nothing. An unreadable code is now counted under its own family, always."""
    d, tag = _PARSE_EX_RAW(s)
    if d is None and (s or "").strip():
        _discard("unparsed:" + _family_of(s), s)
    return d, tag


_NUM_INT = re.compile(r"-?\d+\Z")
_NUM_DOT = re.compile(r"-?\d*\.\d+\Z")
_NUM_COMMA = re.compile(r"-?\d*,\d+\Z")


def coerce_topic(v, col: str):
    """A CBS Topic value as a float, or None when it is not a number.

    CBS declares 217 of the Topic columns in this population as Datatype String and sends
    their numbers as text. The old loop kept a column only `isinstance(v, (int, float))`, so
    every one of those values was dropped and nothing counted it: 20 tables served zero rows
    while their measure columns were fully populated upstream.

    The three text forms below were MEASURED over 2,000 rows of every affected table, not
    guessed: 16,277 int-strings, 1,131 dot decimals and 2,406 values with a DUTCH DECIMAL
    COMMA ('3,0', '54,1'). Every comma value has exactly one comma with exactly one digit
    after it and no column mixes comma with dot, so the comma is a decimal point. Deleting it
    (the obvious "strip the separators" fix) would have multiplied those 2,406 values by ten.

    '.' and '' are CBS's missing markers. A Topic can also be genuinely textual (municipality
    codes 'GM0213', dates '01 jan 1830', province names) - 2,989 such values here - and those
    must never become numbers."""
    if v is None:
        return None
    if isinstance(v, bool):
        _discard("value-boolean:" + col, str(v))
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    if s == "" or s == ".":
        _discard("value-missing", s or "''")
        return None
    if _NUM_INT.match(s):
        return float(s)
    if _NUM_DOT.match(s):
        # Mirror of the comma guard: '1.234' is 1.234 in one convention and 1234 in the other,
        # and CBS publishes in both. All 1,131 dot decimals measured carry exactly ONE digit,
        # so refusing three costs no measured value and closes the 1000x hole.
        if len(s.split(".")[1]) > 2:
            _discard("value-ambiguous-dot:" + col, s)
            return None
        return float(s)
    if _NUM_COMMA.match(s):
        # A comma with THREE digits after it is ambiguous (1,234 is 1.234 in Dutch and 1234
        # in English) and no value in this population has more than one, so guessing is not
        # justified: count it and drop it, loudly, rather than write a number 1000x wrong.
        if len(s.split(",")[1]) > 2:
            _discard("value-ambiguous-comma:" + col, s)
            return None
        return float(s.replace(",", "."))
    _discard("value-nonnumeric:" + col, s)
    return None


class MetadataFailed(Exception):
    """A metadata request had no usable answer: nothing may be concluded about the table."""


def stated_period(table_id: str) -> dt.date | None:
    """The one period CBS states for the WHOLE table in TableInfos.Period, when it is exact; None when it is not.

    For a table without a time axis (_CLASS_YEAR). "Per 1 januari 2003" (70772ned) is that day, "2004" (37436) is the year. A
    list or a range ("2008, 2010, 2012", "1995-2007") only repeats the group years, so it gives no date."""
    data = get_json(f"{BASE}/{table_id}/TableInfos?$format=json")
    rows = data.get("value") if isinstance(data, dict) else None
    if not rows or not isinstance(rows[0], dict):
        raise MetadataFailed("TableInfos")
    t = re.sub(r"\Aper ", "", " ".join(str(rows[0].get("Period") or "").replace("*", " ").split()), flags=re.I)
    if re.fullmatch(r"\d{4}", t):
        return dt.date(int(t), 12, 31) if _year_ok(int(t)) else None
    m = re.fullmatch(rf"(?:(\d{{1,2}}) )?{_XM} (\d{{4}})", t, re.I)
    if not m or not _year_ok(int(m.group(3))):
        return None
    try:
        return dt.date(int(m.group(3)), _X_MONTHS[m.group(2).lower()], int(m.group(1) or 1))
    except ValueError:
        return None


def get_table_schema(table_id: str) -> dict | None:
    """CBS's own column schema for a table, from /DataProperties.

    Returns {"period_col": <TimeDimension or None>, "topics": {name: datatype},
             "dims": [names]} - the publisher's classification, which is authoritative where
    the old name-pattern heuristic was a guess. `Type` is one of TimeDimension, Dimension,
    GeoDimension, Topic (the measures) and TopicGroup (a heading, not a column).

    No answer is NOT "no schema": without it a year that names a group would be read as the time
    axis again, and the crawl would then record CBS's stamp and close the request."""
    data = get_json(f"{BASE}/{table_id}/DataProperties?$format=json")
    props = data.get("value", []) if isinstance(data, dict) else data
    if not isinstance(props, list) or not props:
        raise MetadataFailed("DataProperties")
    period_col, topics, dims = None, {}, []
    for p in props:
        if not isinstance(p, dict):
            continue
        key, typ = p.get("Key"), (p.get("Type") or "")
        if not key:
            continue
        if typ == "TimeDimension" and period_col is None:
            period_col = key
        elif typ == "Topic":
            topics[key] = p.get("Datatype") or "?"
        elif typ.endswith("Dimension"):
            dims.append(key)
    if not topics:
        return None            # nothing to measure: fall back to the old heuristic
    return {"period_col": period_col, "topics": topics, "dims": dims}


def get_table_columns(table_id: str) -> list[str] | None:
    """Get column names from first row of TypedDataSet."""
    url = f"{BASE}/{table_id}/TypedDataSet?$top=1"  # $top = $top (OData)
    data = get_json(url)
    if not data:
        return None
    rows = data.get("value", []) if isinstance(data, dict) else data
    if not rows:
        return None
    return list(rows[0].keys())


PARTITION_MIN_ROWS = 3_000_000     # below this, deep-offset cost is not worth partitioning


def table_row_count(table_id: str) -> int | None:
    """Total TypedDataSet rows, or None if the endpoint won't say."""
    try:
        r = requests.get(f"{BASE}/{table_id}/TypedDataSet/$count", headers=UA, timeout=120)
        return int(r.text.strip()) if r.status_code == 200 and r.text.strip().isdigit() else None
    except Exception:
        return None


def period_keys(table_id: str, period_col: str = "Perioden") -> list[str]:
    """The table's period-dimension values (partition keys), oldest first.

    Takes the ACTUAL column name. This was hardcoded to "Perioden", so for a table whose
    time dimension is named otherwise — 84808NED/84809NED use `JaarVanImmigratie` — it
    requested a dimension that does not exist, got [], and partitioning silently declined,
    leaving a 23-57M-row table on the quadratic deep-$skip walk. Same hardcoding mistake
    as the period-column detector it was written to support.
    """
    data = get_json(f"{BASE}/{table_id}/{period_col}?$format=json")
    if not data:
        return []
    rows = data.get("value", []) if isinstance(data, dict) else data
    return [r.get("Key") for r in rows if r.get("Key")]


_PERIOD_EXACT = ("perioden", "periods", "jaar", "period", "datum", "t_period")


def _find_period_col(table_id: str, cols: list[str], allowed: list | None = None) -> str | None:
    """The column carrying the observation period, or None if the table has none.

    Exact-name matching alone is not enough. CBS names the time dimension after what it
    measures: 84809NED's is `JaarVanImmigratie` ("year of immigration"), which is not
    equal to "jaar" and so went undetected — the table then fetched 38,500,000 of its
    57,139,992 rows and wrote ZERO observations, because an undated row is dropped.

    So: exact match first, then any column whose NAME suggests a year/period AND whose
    VALUES actually parse as CBS periods. The value check is what keeps `Leeftijd` (age)
    and `MinderDan10VanDeTijd_9` (a measure) out — both merely contain "tijd", neither
    parses as a period.
    """
    # `allowed`, when given, is the set of columns CBS DECLARES as dimensions. Only those may
    # be considered: 70739ned has no period dimension at all, and the value probe below picked
    # its Topic column 'BegindatumSorteerveld_6' - a SORT KEY - so every observation would have
    # been dated by a sort field (R616). Older tables (7336eng, 7330eng, 37765arw, 71715eng,
    # 7478eng, 83492NED, 85174NED) declare their period column as a plain Dimension named
    # 'Perioden'/'Periods' rather than a TimeDimension, so refusing everything without a
    # TimeDimension would have thrown those seven away instead.
    if allowed is not None:
        cols = [c for c in cols if c in set(allowed)]
        if not cols:
            return None
    exact = next((c for c in cols if c.lower() in _PERIOD_EXACT), None)
    if exact:
        return exact
    named = [c for c in cols
             if any(w in c.lower() for w in ("jaar", "year", "period", "datum"))]
    if not named:
        return None
    probe = get_json(f"{BASE}/{table_id}/TypedDataSet?$top=25")
    rows = (probe.get("value", []) if isinstance(probe, dict) else probe) or []
    if not rows:
        return None
    for c in named:
        vals = [r.get(c) for r in rows if r.get(c) not in (None, "")]
        if not vals:
            continue
        ok = sum(1 for v in vals if parse_cbs_period(str(v).strip()) is not None or _X_CODE.match(str(v).strip()))
        if ok >= max(1, int(0.8 * len(vals))):     # the column really holds periods
            log(f"  {table_id}: period column detected by value = {c!r}")
            return c
    return None


def ingest_table(table_id: str, title: str, out_dir: str, modified: str = "", big_ok: bool = False) -> int:
    """Download all observations for one CBS table. Returns obs count.

    big_ok: the caller is the big lane (main, after the ordinary loop), so a revised table over
    REPULL_MAX_ROWS is re-pulled instead of recorded. Every other rule is the same.

    PARTITIONING: `$skip` on this API is O(offset) — measured on 71493ned,
    a 10,000-row page costs 2.8 s at $skip=0, 14.9 s at 40M and 46.1 s at 144M.
    Walking a large table with one growing offset is therefore QUADRATIC: 282.7M
    rows works out to ~14.8 days. Splitting on the Perioden dimension and filtering
    (`$filter=Perioden eq '...'`) keeps every offset shallow — the same table becomes
    22 partitions of ~12.8M rows, ~37 h, and each partition is independently
    resumable. Bigger pages do not help ($top is capped at 10,000 server-side) and
    neither does $select (payload halves, time does not).
    """
    out_path = os.path.join(out_dir, f"{table_id}.parquet")
    if modified and stamp_time(modified) is None:
        log(f"  !! {table_id}: CBS's time of the version is no time: {str(modified)[:40]!r} - the table is left as it is")
        return pq.read_metadata(out_path).num_rows if os.path.exists(out_path) else 0
    if not_released(modified):
        log(f"  {table_id}: CBS releases this version at {modified} (Dutch time) - left for a later pass")
        return pq.read_metadata(out_path).num_rows if os.path.exists(out_path) else 0
    def not_now() -> bool:
        """The list of the pass can be hours old: take CBS's time of this moment. True: leave the table for a later pass."""
        nonlocal modified
        if not modified:
            return False
        try:
            now = modified_now(table_id)
        except MetadataFailed as e:
            log(f"  {table_id}: {e} could not be read - left for the next pass")
            return True
        if now != modified:
            log(f"  {table_id}: CBS's version is of {now}, no longer of {modified} as in the list of this pass")
            modified = now
        if not_released(modified):
            log(f"  {table_id}: CBS releases this version at {modified} (Dutch time) - left for a later pass")
            return True
        return False

    if os.path.exists(out_path):
        n = pq.read_metadata(out_path).num_rows
        verdict = repull_verdict(out_dir, table_id, modified, out_path, n)
        if verdict == "NOT_RETRIED":
            close_repull_request(out_dir, table_id, "this vintage already re-pulled to ZERO or was "
                                 "refused by the floor; not retried (R589)")
            # The served copy is the OLD vintage; the manifest must keep saying so (R592: the
            # None branch below would stamp the NEW stamp and certify the freeze as current).
            # R596: an interrupt between recording and closing may have left a marker or a
            # checkpoint - clean them here, idempotently, so publishing is never blocked.
            if repull_in_flight(out_dir, table_id):
                if marker_owner_alive(out_dir, table_id) or state_recently_touched(out_dir, table_id):
                    return n   # R598: an in-flight run (an operator's accept run) owns this state
                end_repull(out_dir, table_id)
            clear_partials(out_dir, table_id)
            ck = os.path.join(out_dir, f"{table_id}.ckpt.json")
            if os.path.exists(ck):
                os.remove(ck)
            return n
        if verdict is None:
            log(f"  skip {table_id} ({n:,} rows)")
            record_modified(out_dir, table_id, modified)
            aim, now = stamp_time(repull_in_flight(out_dir, table_id)), stamp_time(modified)
            if aim and now and aim <= now and not (marker_owner_alive(out_dir, table_id) or state_recently_touched(out_dir, table_id)):
                # A process that ended between the stamp and the end of the marker: the publish tool would skip the table for ever.
                # A marker for a newer version than CBS's list says now (or a list without a time) is unfinished work: it stays.
                end_repull(out_dir, table_id)
                clear_partials(out_dir, table_id)
                log(f"  {table_id}: a re-pull marker of an ended process is taken away - the held version is CBS's version")
            return n
        if verdict == "TOO_BIG" and big_ok and n <= BIG_REPULL_MAX_ROWS:
            verdict = "an older vintage (big lane)"
        if verdict == "TOO_BIG":
            forced = table_id in load_repull_requests(out_dir)
            note_deferred_repull(out_dir, table_id, modified, n)
            why = "a re-pull was requested" if forced else f"CBS revised it {modified}"
            if n > BIG_REPULL_MAX_ROWS:
                close_repull_request(out_dir, table_id, f"over the {BIG_REPULL_MAX_ROWS:,}-row serving "
                                     f"ceiling; it is not served, so it is not re-pulled")
            log(f"  skip {table_id} ({n:,} rows) - {why}, but it is "
                f"over the {REPULL_MAX_ROWS:,}-row ordinary re-pull ceiling; recorded in {DEFERRED_FILE}"
                + ("" if n > BIG_REPULL_MAX_ROWS else " and left for the big lane at the end of a pass"))
            return n
        if not_now():
            return n
        if repull_in_flight(out_dir, table_id) == modified:
            if marker_owner_alive(out_dir, table_id) or (marker_pid_alive(out_dir, table_id)
                                                          and state_recently_touched(out_dir, table_id)):
                log(f"  {table_id}: re-pull to {modified} is in flight in another process - standing down (R600/R604)")
                return n
            log(f"  RE-PULL {table_id}: resuming the in-flight re-pull to {modified} "
                f"(keeping its checkpoint; the {n:,}-row copy is still serving)")
        else:
            req = load_repull_requests(out_dir).get(table_id)
            if req:
                log(f"  RE-PULL {table_id}: FORCED by operator request ({req.get('reason')}); "
                    f"CBS's stamp {modified} is unchanged. The {n:,}-row copy stays in place "
                    f"until the new crawl completes.")
            else:
                log(f"  RE-PULL {table_id}: CBS revised it {modified}; we hold {verdict}. "
                    f"The {n:,}-row copy stays in place until the new crawl completes.")
            clear_partials(out_dir, table_id)
            begin_repull(out_dir, table_id, modified)
    elif not_now():
        return 0

    # Discover columns from first row
    cols = get_table_columns(table_id)
    if cols is not None:
        _reset_counter(out_dir, PROBE_FAIL_FILE, table_id)
    if cols is None:
        if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
            end_repull(out_dir, table_id)   # transient: retried next pass, marker not left open (R596)
            k = _bump_counter(out_dir, PROBE_FAIL_FILE, table_id)
            log(f"  {table_id}: column probe failed during a re-pull ({k} consecutive) - marker closed, will retry")
        return 0  # table unavailable

    # Identify period and value columns. CBS publishes this itself in /DataProperties, and
    # its answer beats the name heuristic: the TimeDimension is named 'Perioden' in 49 of
    # these tables, 'Periods' in 8 and 'Period' in 1, and 8 have none at all.
    def metadata_failed(what, counter=SCHEMA_FAIL_FILE) -> int:
        """Conclude nothing: no stamp, no closed request. The marker and the checkpoint stay, so the next pass goes on."""
        k = _bump_counter(out_dir, counter, table_id)
        log(f"  {table_id}: {what} could not be read ({k} consecutive) - nothing is concluded, retried next pass")
        if k >= TITLE_FAIL_LIMIT:
            mark_broken(out_dir, table_id, 0, f"{what} failed {k} consecutive passes")
            if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
                end_repull(out_dir, table_id)
        return 0
    try:
        tschema = get_table_schema(table_id)
    except MetadataFailed as e:
        return metadata_failed(e)
    topics = tschema["topics"] if tschema else None
    if tschema:
        # CBS's TimeDimension wins outright. Where it declares none, the search is confined to
        # the columns it declares as DIMENSIONS - never a Topic - because the value probe once
        # selected 70739ned's Topic 'BegindatumSorteerveld_6', a sort key (R616).
        period_col = tschema.get("period_col") or _find_period_col(table_id, cols, tschema["dims"])
    else:
        period_col = _find_period_col(table_id, cols)
    if topics is not None:
        topics = {k: v for k, v in topics.items() if k in cols}
        if not topics:
            topics = None
    discards_before = dict(PERIOD_DISCARDS)   # AFTER the probe (R592): per-table delta for DONE / ZERO lines
    if period_col is None:
        # NO TIME COLUMN -> every row would be discarded, because the row loop does
        #   d = parse_cbs_period(row.get(period_col or "Perioden", ""))
        #   if d is None: continue
        # and "Perioden" is not present. Previously this crawled the whole table and
        # threw away 100% of it in silence: 84809NED (57,139,992 rows) reached 38.5M
        # fetched with ZERO observations written, and 84808NED (23,253,048 rows) the
        # same, over 18 hours. REFUSE to crawl instead — a table we cannot date is not
        # ingestible as a time series, and finding that out costs one metadata call,
        # not 59 million rows.
        log(f"  SKIP {table_id}: no period column in {len(cols)} columns "
            f"(CBS declares no TimeDimension for it — it is a cross-tabulation, not a time "
            f"series, so it has no observations to contribute) — not crawled")
        if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
            end_repull(out_dir, table_id)   # structural: recorded, not retried until CBS changes it
            _note_vintage(out_dir, REFUSED_FILE, table_id, modified or "", {"reason": "undatable"})
            if table_id in load_accepts(out_dir):
                drop_accept(out_dir, table_id, "the table has no period column (undatable)")
            log(f"  {table_id}: held copy stays; vintage recorded as undatable in {REFUSED_FILE}")
        return 0
    # CBS's own Title for every period code, for the codes whose digits do not carry their
    # meaning (one request per table; None if it cannot be read).
    period_titles = TitleMap(table_id, period_col)

    # CBS TypedDataSet has numeric values in integer or decimal columns
    # Skip metadata/code columns (non-numeric) by checking name patterns
    skip_cols = {"ID", "StringValue", "ColorCode", "Status",
                 "odata.type", "odata.id"}
    if tschema:                                # 86297NED has a DIMENSION "Status" (in use, not in use, all vehicles): left out
        skip_cols -= {*tschema["dims"], *tschema["topics"]}                     # of the key, three rows stood on one key and date
    if period_col:
        skip_cols.add(period_col)
    class_year = bool(tschema and not tschema.get("period_col") and _CLASS_YEAR.search(period_col))
    table_date = None                          # a table without a time axis: the one date CBS states for all of it, or none
    if class_year:
        try:
            table_date = stated_period(table_id)
        except MetadataFailed as e:
            return metadata_failed(e)
    _reset_counter(out_dir, SCHEMA_FAIL_FILE, table_id)
    plain, family_of = "", {}                  # the family without a mark; {period code: family}
    if not class_year:
        families = period_families(period_titles)
        if period_titles.failed:
            # Nobody can say which rows need a mark, nor what the codes mean, so nothing is crawled and nothing concluded (R621).
            return metadata_failed("the period labels", TITLE_FAIL_FILE)
        _reset_counter(out_dir, TITLE_FAIL_FILE, table_id)
        plain = plain_family(table_id, out_path, families)

    # Try to detect value column(s): all float/int columns that aren't period/dim
    # In CBS TypedDataSet the main value is often just an unnamed column or one numeric col
    # Let's just store all numeric values in long format.
    # Stream to disk in chunks — huge tables (85477NED: 40M+ source rows) cause
    # MemoryError if buffered entirely in Python lists.
    schema = pa.schema([("series_key", pa.string()),
                        ("obs_date",   pa.date32()),
                        ("value",      pa.float64())])
    tmp_path  = out_path + ".tmp"
    ckpt_path = os.path.join(out_dir, f"{table_id}.ckpt.json")
    if os.path.exists(tmp_path):
        os.remove(tmp_path)          # stale tmp from a crashed run (unclosed = unreadable)
    FLUSH_EVERY = 500_000            # obs buffered before flushing to a part file
    FLUSH_ROWS  = 2_000_000          # also checkpoint after this many source rows,
                                     # so sparse tables (few obs/row) still resume
                                     # close to where a reboot interrupted them

    def part_path(i: int) -> str:
        return os.path.join(out_dir, f"{table_id}.part{i}.parquet")

    all_keys, all_dates, all_vals = [], [], []
    fetch_error = False
    ckpt_part_val = None      # the partition VALUE a checkpoint was taken in (R626)
    first, seen = None, []    # [url, page_mark] of the first page of the crawl, and of every page of this pass
    skip = 0
    parts = 0
    written = 0
    pidx = 0          # index into `partitions`; MUST be initialised here, not only in
                      # the checkpoint-resume branch — a table with no checkpoint (the
                      # normal case, and every table after a checkpoint reset) would
                      # otherwise hit UnboundLocalError on the first loop test.

    # Resume mid-table from checkpoint (reboot/crash during a huge download).
    # Flushes only happen at page boundaries, so resuming at the saved $skip
    # offset continues exactly where the flushed parts left off.
    if os.path.exists(ckpt_path):
        try:
            ck = read_state(ckpt_path, damaged_is_empty=True)
            if ck.get("rule") != DATE_RULE:
                if class_year or _rule_touches(period_titles, table_id):
                    log(f"  {table_id}: the checkpoint is of date rule {ck.get('rule')!r}, now {DATE_RULE!r} - the table "
                        f"starts again, or one file would hold dates of two rules")
                    raise ValueError("date rule")
            if ck.get("modified", modified) != modified:
                log(f"  {table_id}: the checkpoint is of CBS version {ck['modified']}, now {modified} - the table starts again")
                raise ValueError("version")
            # Validate every part is a READABLE parquet, not just present —
            # a reboot can leave the in-progress part truncated/0-byte.
            for i in range(int(ck.get("parts", 0))):
                parquet_meta(part_path(i))  # raises if missing or corrupt
            skip, parts, written = int(ck["skip"]), int(ck["parts"]), int(ck["written"])
            pidx = int(ck.get("pidx", 0))
            ckpt_part_val, first = ck.get("part_val"), ck.get("first")
            plain = held_plain_family(out_path) or ck.get("plain") or plain       # a new table: CBS may have added a family since
            log(f"  {table_id}: resuming at skip={skip:,} ({parts} parts, {written:,} obs already flushed)")
        except Exception:
            for i in range(1000):
                if os.path.exists(part_path(i)):
                    os.remove(part_path(i))
            os.remove(ckpt_path)
            skip = parts = written = pidx = 0

    # Partition plan. `partitions == [None]` reproduces the original single-stream
    # walk exactly; a list of period keys splits the table so no offset grows deep.
    partitions = [None]
    if period_col:
        total = table_row_count(table_id)
        if total and total >= PARTITION_MIN_ROWS:
            # De-duplicated: `list.index` below takes the FIRST match, so a repeated period
            # key would resume backwards and re-crawl everything between it and the real
            # position, duplicating rows in the concat (R627).
            pk = list(dict.fromkeys(period_keys(table_id, period_col)))
            if len(pk) > 1:
                partitions = pk
                log(f"  {table_id}: {total:,} rows -> partitioning by {period_col} "
                    f"into {len(pk)} slices (avoids O(offset) deep-$skip cost)")

    # THE PARTITION VALUE WINS OVER ITS INDEX. `pidx` indexes a list re-fetched every pass;
    # CBS is oldest-first and appends, so the index holds today, but ONE historical insertion
    # would shift every later index and either skip a partition (loss) or re-read it
    # (duplicates). The value is unambiguous while it is still published (R626).
    if ckpt_part_val is not None and len(partitions) > 1:
        if ckpt_part_val in partitions:
            found = partitions.index(ckpt_part_val)
            if found != pidx:
                log(f"  {table_id}: the partition list moved - resuming on VALUE "
                    f"{ckpt_part_val!r} (index {found}; the checkpoint said {pidx})")
                pidx = found
        else:
            log(f"  {table_id}: checkpointed partition {ckpt_part_val!r} is no longer in CBS's "
                f"list - restarting the table rather than resuming on a stale index")
            clear_partials(out_dir, table_id)
            pidx = skip = parts = written = 0
            first = None

    last_ckpt_skip = skip
    rows_crawled_total = 0   # R592: `skip` is a per-partition offset and is 0 at every loop exit
    broken_now = False

    def finish_partition():
        """End the current partition: FLUSH what is buffered, then checkpoint the truth.

        ONE routine, because there were two. A partition ends either on a short page or on an
        empty one - the second whenever its row count is an exact multiple of PAGE, which for a
        table whose rows-per-period is a product of dimension cardinalities is EVERY partition
        - and the R626 flush went into the short-page branch alone. The empty-page branch kept
        checkpointing `parts` and `written` (which describe DISK) beside pidx+1 while the
        partition's rows were still in memory, and omitted `part_val` as well, so a rewind or a
        guard kill lost them and the value-resume protection was absent (R627).

        Returns the new (pidx, skip, last_ckpt_skip, parts, written) via the enclosing scope.
        """
        nonlocal pidx, skip, last_ckpt_skip, parts, written, all_keys, all_dates, all_vals
        if all_vals:
            batch = pa.table({
                "series_key": pa.array(all_keys,  pa.string()),
                "obs_date":   pa.array(all_dates, pa.date32()),
                "value":      pa.array(all_vals,  pa.float64()),
            })
            pq.write_table(batch, part_path(parts), compression="zstd")
            parts += 1
            written += len(all_vals)
            all_keys, all_dates, all_vals = [], [], []
        pidx += 1
        skip = 0
        last_ckpt_skip = 0
        write_json(ckpt_path, {"rule": DATE_RULE, "modified": modified, "plain": plain, "first": first, "skip": 0, "parts": parts, "written": written, "pidx": pidx,
                               "part_val": partitions[pidx] if pidx < len(partitions) else None})
    while pidx < len(partitions):
        part_val = partitions[pidx]
        flt = ""
        if part_val is not None:
            flt = "&$filter=" + urllib.parse.quote(f"{period_col} eq '{part_val}'", safe="")
        url = (f"{BASE}/{table_id}/TypedDataSet"
               f"?$top={PAGE}&$skip={skip}{flt}")
        data = get_json(url)
        if not data:
            if LAST_ERROR.get("status") == 500:
                # Upstream corruption, not an interrupted download. Calling this a
                # resumable checkpoint is what produced the 315-run loop.
                mark_broken(out_dir, table_id, 500, LAST_ERROR.get("body", ""))
                broken_now = True
                if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
                    end_repull(out_dir, table_id)   # R598: registered once, and not left open for 7 days
                # CLEAR THE PARTS ONLY IF THIS CRAWL STARTED THEM. This branch writes no
                # checkpoint, so anything IT flushed is addressed by nothing, and left behind
                # those files feed the `<table>.part*.parquet` glob in state_recently_touched -
                # the owner check gating NOT_RETRIED cleanup - making the table look in-flight
                # for STALE_STATE_HOURS. That is why 285 orphan parts sit across 120 tables
                # today, 166 of them under 84910NED (R636).
                #
                # BUT A RESUMED CRAWL'S PARTS ARE NOT THIS CRAWL'S TO DELETE. An existing
                # checkpoint addresses them: 85477NED carries parts=70 and 35,518,400
                # observations, and the largest table in the store is the one CBS is most
                # likely to 500 on. Deleting them unconditionally destroys exactly the work
                # this round refused to discard at copy-in. R596's "a 500 is not resumable" was
                # about not writing a NEW checkpoint that never advances; it does not license
                # deleting an OLD one, and keeping it cannot recreate the 315-run loop because
                # broken_recently blocks the table for seven days either way (R640).
                if not os.path.exists(ckpt_path):
                    clear_partials(out_dir, table_id)
            else:
                # R596: a failed FIRST page (403, timeout) concludes nothing either - the old
                # guard `skip > 0 or pidx > 0` let it fall through to the ZERO path and freeze
                # the table until CBS bumped Modified.
                fetch_error = True
            break
        rows = data.get("value", []) if isinstance(data, dict) else data
        if not rows:
            # This partition is exhausted -> advance to the next, offset back to 0. An empty
            # page is how a partition whose length is an exact multiple of PAGE ends, so this
            # branch flushes exactly like the short-page one (R627).
            finish_partition()
            if pidx >= len(partitions):
                break
            continue
        seen.append([url, page_mark(rows)])
        first = first or seen[0]

        for row in rows:
            period_raw = row.get(period_col or "Perioden", "")
            if class_year:
                d, span_tag = table_date, None if table_date else UNDATED + "no-time-axis"
            else:
                d, span_tag = resolve_period(str(period_raw).strip(), period_titles)
            undated = span_tag[len(UNDATED):] if d is None and (span_tag or "").startswith(UNDATED) else None
            if d is None and undated is None:
                continue
            # Build key from all non-numeric / non-period columns
            dim_parts = []
            for col in cols:
                if col in skip_cols or col == period_col:
                    continue
                if topics is not None and col in topics:
                    continue                      # a measure, never part of the key
                v = row.get(col)
                if v is None:
                    continue
                if topics is None and isinstance(v, (int, float)):
                    continue  # numeric → candidate value (heuristic fallback only)
                if isinstance(v, str) and v.strip():
                    dim_parts.append(f"{col}={v.strip()}")
            if class_year:
                dim_parts.append(f"{period_col}={str(period_raw).strip()}")
            series_key = ":".join(dim_parts) or table_id
            if span_tag == SE_TAG:
                # The table's standard error: its own series beside each value series, never an
                # observation inside it (see _standard_error_period).
                series_key = f"{series_key}:{SE_TAG}"
            elif undated:
                # A period CBS published and nobody can date: the row stays, with no date and its code in the key.
                series_key = f"{series_key}:period_undated={undated}"
            elif span_tag:
                # A multi-period aggregate gets its own series: '2004G200' (a 2-year average)
                # and '2004G500' both begin in 2004 and would otherwise collide on one
                # (key, date) with different values — the R573 duplicate-pair bug.
                series_key = f"{series_key}:period_span={span_tag}"
            elif not class_year:
                code = str(period_raw).strip()
                if code not in family_of:
                    family_of[code] = period_family(code, d, span_tag, period_titles)
                if family_of[code] != plain:
                    series_key = f"{series_key}:period_type={family_of[code]}"

            # All numeric values for this period+key
            for col in (topics if topics is not None else cols):
                if col in skip_cols or col == period_col:
                    continue
                v = row.get(col)
                if v is None:
                    continue
                if topics is not None:
                    fv = coerce_topic(v, col)
                    if fv is None:
                        continue
                else:
                    if not isinstance(v, (int, float)):
                        continue
                    try:
                        fv = float(v)
                    except (TypeError, ValueError):
                        continue
                all_keys.append(f"{series_key}:{col}")
                all_dates.append(d)
                all_vals.append(fv)

        skip += len(rows)
        rows_crawled_total += len(rows)
        rows_since_ckpt = skip - last_ckpt_skip
        if len(all_vals) >= FLUSH_EVERY or (rows_since_ckpt >= FLUSH_ROWS and all_vals):
            batch = pa.table({
                "series_key": pa.array(all_keys,  pa.string()),
                "obs_date":   pa.array(all_dates, pa.date32()),
                "value":      pa.array(all_vals,  pa.float64()),
            })
            pq.write_table(batch, part_path(parts), compression="zstd")
            parts += 1
            written += len(all_vals)
            all_keys, all_dates, all_vals = [], [], []
            write_json(ckpt_path, {"rule": DATE_RULE, "modified": modified, "plain": plain, "first": first, "skip": skip, "parts": parts, "written": written, "pidx": pidx})
            last_ckpt_skip = skip
            log(f"    {table_id}: flushed {written:,} obs (part {parts}, skip={skip:,}), date rule {DATE_RULE}")
        elif rows_since_ckpt >= FLUSH_ROWS:
            # BUFFER EMPTY after a whole FLUSH_ROWS block. Say so, loudly. This is the
            # signature of every silent-loss bug this ingester has had — unparsed period
            # VALUES (SJ/X0/YYYYMMDD), then an undetected period COLUMN — and in each case
            # the job looked perfectly healthy from outside: process alive, log scrolling,
            # row counts climbing, and not one observation kept. 71493ned fetched
            # 144,000,000 rows that way; 84809NED 38,500,000. Nothing counted the discards,
            # so nothing could report them. Now the ratio is visible in the log the
            # supervisor already writes, and a sustained 0 is a defect, not a quiet table.
            log(f"    !! {table_id}: {skip:,} rows fetched, {written:,} obs written "
                f"— {rows_since_ckpt:,} rows in this block produced NOTHING "
                f"(period_col={period_col!r}) — check the parser before trusting this run")
            # buffer empty (sparse stretch) but many source rows scanned — persist
            # the skip offset so a reboot doesn't re-scan them (no part to write).
            write_json(ckpt_path, {"rule": DATE_RULE, "modified": modified, "plain": plain, "first": first, "skip": skip, "parts": parts, "written": written, "pidx": pidx})
            last_ckpt_skip = skip
        if len(rows) < PAGE:
            # short page = end of THIS partition, not necessarily the table
            finish_partition()
            if pidx >= len(partitions):
                break
            time.sleep(0.5)
            continue
        if skip % 50000 == 0:
            lbl = f" [{part_val}]" if part_val is not None else ""
            log(f"    {table_id}{lbl}: {skip:,} rows fetched...")
        time.sleep(0.5)

    if fetch_error:
        # Persist progress and keep the checkpoint so the next run resumes here.
        if all_vals:
            batch = pa.table({
                "series_key": pa.array(all_keys,  pa.string()),
                "obs_date":   pa.array(all_dates, pa.date32()),
                "value":      pa.array(all_vals,  pa.float64()),
            })
            pq.write_table(batch, part_path(parts), compression="zstd")
            parts += 1
            written += len(all_vals)
        # WRITE THE CHECKPOINT WHETHER OR NOT THE BUFFER HAD ANYTHING IN IT, and include the
        # partition VALUE. Two defects lived in the old `if all_vals:` version:
        #   * the rewound `skip` was never persisted, so the line that presents itself as the
        #     rewind mechanism changed nothing but a number in the log below - the buffer clear
        #     was doing all the work, and a future change to either would have been silently
        #     unguarded (R633);
        #   * a fetch error mid-table wrote a checkpoint with NO `part_val`, so the very
        #     resume-by-value protection added for R626 was absent on exactly the path that
        #     produces most checkpoints.
        write_json(ckpt_path, {"rule": DATE_RULE, "modified": modified, "plain": plain, "first": first, "skip": skip, "parts": parts, "written": written, "pidx": pidx,
                               "part_val": partitions[pidx] if pidx < len(partitions) else None})
        log(f"  WARNING {table_id}: fetch failed at skip={skip:,}; "
            f"{written:,} obs checkpointed for resume next run")
        return 0

    # AN INTERRUPTED CRAWL CONCLUDES NOTHING, WHETHER OR NOT IT FLUSHED A PART FIRST.
    #
    # This guard used to live inside the `parts == 0` branch below, so it protected only a
    # crawl that had written nothing at all. A CBS 500 arriving AFTER a flush sets broken_now,
    # skips a guard it never reaches, and falls through to the assembly - which REPLACES the
    # served table with the fraction that was crawled before the fault, advances the manifest
    # stamp, and (since a successful crawl clears the broken registry) erases the record that
    # anything went wrong. Demonstrated on a 60-row served copy: it came back with 50 rows, a
    # current stamp and no entry in any registry. The replacement floor does not save it -
    # a 500 past the halfway mark leaves a fraction that clears the floor (R635).
    #
    # ABOVE THE TAIL FLUSH, not below it. Placed after, the flush wrote a part file first
    # and the 500 branch's clear_partials had already run - so the guard returned leaving
    # an orphan nothing addresses, which then feeds the glob in state_recently_touched and
    # makes the table look in-flight for STALE_STATE_HOURS (R636).
    if fetch_error or broken_now:
        return 0   # nothing is concluded: the checkpoint resumes it / mark_broken registered it

    if modified:
        try:
            pages = pages_changed(first, seen, modified)
            changed = pages or modified_now(table_id) != modified
        except MetadataFailed as e:
            return metadata_failed(e, TITLE_FAIL_FILE)
        if changed:
            log(f"  {table_id}: CBS {'gave other rows for the same page' if pages else 'changed the table while it was crawled'} - "
                f"a figure can stand beside the name of another row, so none is kept; a later pass takes it" + (", the held copy stays" if os.path.exists(out_path) else ""))
            if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
                end_repull(out_dir, table_id)
            clear_partials(out_dir, table_id)
            if os.path.exists(ckpt_path):
                os.remove(ckpt_path)
            if pages and (k := _bump_counter(out_dir, PAGES_FILE, table_id)) >= TITLE_FAIL_LIMIT:
                mark_broken(out_dir, table_id, 0, f"other rows for the same page in {k} passes in a row")
            return 0
        _reset_counter(out_dir, PAGES_FILE, table_id)

    if all_vals:
        batch = pa.table({
            "series_key": pa.array(all_keys,  pa.string()),
            "obs_date":   pa.array(all_dates, pa.date32()),
            "value":      pa.array(all_vals,  pa.float64()),
        })
        pq.write_table(batch, part_path(parts), compression="zstd")
        parts += 1
        written += len(all_vals)
        all_keys, all_dates, all_vals = [], [], []

    if parts == 0:
        # Fetched rows but kept nothing. ALWAYS report the ratio: this exact outcome —
        # a completed crawl that wrote zero observations — is what 23 tables did for
        # weeks under the SJ/X0/YYYYMMDD parser gap, and what 84808/84809NED did for
        # 18 hours under the undetected period column, without ever producing a single
        # line anyone could grep for. R592: this line was DEAD (`skip` is 0 at every loop
        # exit) and never fired in 478 guard logs; it keys on rows_crawled_total now.
        if rows_crawled_total > 0:
            _dd = discards_since(discards_before)
            _why = ("every period code was undatable" if _dd else
                    "NOT ONE row was dropped by a counted rule - this is a DEFECT")
            log(f"  !! {table_id}: crawled {rows_crawled_total:,} rows and wrote ZERO observations "
                f"(period_col={period_col!r}, {_why}, discards={_dd}) "
                f"— {'no datable period in the whole table' if _dd else 'a DEFECT, not an empty table'}")
        # R589/R592: a completed crawl that produced nothing must not leave a resumable
        # checkpoint or an open re-pull behind: record the vintage (so it is not retried
        # until CBS publishes a newer stamp), close the marker, clear the partials. The
        # served copy, if any, stays as it was.
        was_repull = os.path.exists(out_path) and bool(repull_in_flight(out_dir, table_id))
        if was_repull:
            end_repull(out_dir, table_id)          # close first (R596: an interrupt after recording
        clear_partials(out_dir, table_id)          # would otherwise leave the marker forever)
        if os.path.exists(ckpt_path):
            os.remove(ckpt_path)
        _note_vintage(out_dir, ZERO_FILE, table_id, modified or "", {"rows_crawled": rows_crawled_total,
                      "served_rows": pq.read_metadata(out_path).num_rows if os.path.exists(out_path) else 0})
        if was_repull:
            log(f"  {table_id}: re-pull produced nothing - served copy KEPT, vintage recorded in {ZERO_FILE}")
            if accept_applies(out_dir, table_id, modified or ""):
                drop_accept(out_dir, table_id, "the accepted re-pull produced nothing")
        else:
            log(f"  {table_id}: first crawl produced nothing - recorded in {ZERO_FILE}, checkpoint cleared")
        return 0

    # Concatenate part files into the final parquet (memory-bounded, one part at a time)
    # The file says which rule dated it: tools/publish_local_crawl.py refuses the older files of tables that had wrong dates.
    # It also names the frequency whose key has no mark, so that a later crawl keeps it.
    writer = pq.ParquetWriter(tmp_path, schema.with_metadata(
        {"cbs_date_rule": DATE_RULE, **({"cbs_plain_period": plain} if plain else {})}), compression="zstd")
    for i in range(parts):
        writer.write_table(pq.read_table(part_path(i)))
    writer.close()
    # R589: never replace a served table with a fraction of itself. A re-pull that keeps fewer
    # than REPLACE_FLOOR of the served rows is refused, recorded, and the old file kept - the
    # cause (a parser change, a partial upstream response) is for a person to look at.
    if os.path.exists(out_path) and repull_in_flight(out_dir, table_id):
        old_n = parquet_meta(out_path).num_rows      # an error here ends the pass: as 0 rows it would let any fraction through
        new_n = pq.read_metadata(tmp_path).num_rows
        log(f"  {table_id}: replacing {old_n:,} served rows with {new_n:,} "
            f"({(new_n / old_n if old_n else 0):.1%}; discards={discards_since(discards_before)})")
        # A DROPPED STANDARD ERROR REFUSES THE REPLACEMENT, whatever the row ratio. It is a few
        # percent of a table - 22 of 352 rows in 37471 - so REPLACE_FLOOR never sees it, and a
        # re-pull that drops it deletes a published figure from the served copy (R1079).
        #
        # Judged on the DATA, not on this run's discard counter (review round 3, R1089): the
        # counter cannot see a code CBS retitles (it lands in 'unparsed:X0'), nor a drop made on
        # a page flushed before a resume (the resuming pass counts from zero), and it refused
        # every revision of a table that never held a standard error. So: count the standard
        # errors the served copy holds (keyed rows, or the legacy year-0002 rows) and refuse only
        # when the new copy holds FEWER. Recorded WITH a reason, so --accept-shrink cannot wave it
        # through (R604) - and any pending accept is dropped here, or the refused record would be
        # skipped by the accept and the table re-crawled every pass (R606).
        held_se, new_se = _se_row_count(out_path), _se_row_count(tmp_path)
        se_dropped = held_se - new_se if new_se < held_se else 0
        if old_n and se_dropped:
            if table_id in load_accepts(out_dir):
                drop_accept(out_dir, table_id, "the re-pull would drop a published standard error")
            log(f"  !! {table_id}: re-pull would DROP {se_dropped:,} of {held_se:,} published "
                f"standard-error row(s) - REFUSED, served copy kept, vintage recorded in {REFUSED_FILE} "
                f"(discards={discards_since(discards_before)})")
            os.remove(tmp_path)
            for i in range(parts):
                os.remove(part_path(i))
            if os.path.exists(ckpt_path):
                os.remove(ckpt_path)
            end_repull(out_dir, table_id)          # close first, then record (R596)
            _note_vintage(out_dir, REFUSED_FILE, table_id, modified,
                          {"served_rows": old_n, "repull_rows": new_n,
                           "reason": f"standard error dropped: {se_dropped} of {held_se} row(s)"})
            return 0
        if old_n and new_n < REPLACE_FLOOR * old_n and not accept_applies(out_dir, table_id, modified, new_n):
            acc = load_accepts(out_dir).get(table_id)
            if acc and acc.get("vintage") == modified:
                log(f"  {table_id}: the accepted shrink was for {acc.get('refused_rows')} rows; this re-pull "
                    f"yields {new_n:,} - consent does not carry (R604), refusing afresh")
                # R606: the accept must not survive, or every pass re-crawls the table in full;
                # the refusal recorded below makes the next pass NOT_RETRIED
                drop_accept(out_dir, table_id, f"yield {new_n:,} < {ACCEPT_YIELD_FLOOR:.0%} of "
                                               f"{acc.get('refused_rows')} - re-run --accept-shrink={table_id} to accept {new_n:,}")
            log(f"  !! {table_id}: re-pull would replace {old_n:,} served rows with {new_n:,} "
                f"({new_n / old_n:.1%} < {REPLACE_FLOOR:.0%}) - REFUSED, served copy kept, vintage "
                f"recorded in {REFUSED_FILE} (discards={discards_since(discards_before)}); "
                f"re-run with --accept-shrink={table_id} to accept it")
            os.remove(tmp_path)
            for i in range(parts):
                os.remove(part_path(i))
            if os.path.exists(ckpt_path):
                os.remove(ckpt_path)
            end_repull(out_dir, table_id)          # close first, then record (R596)
            _note_vintage(out_dir, REFUSED_FILE, table_id, modified,
                          {"served_rows": old_n, "repull_rows": new_n, "floor": REPLACE_FLOOR})
            return 0
    replace_file(tmp_path, out_path)
    for i in range(parts):
        os.remove(part_path(i))
    if os.path.exists(ckpt_path):
        os.remove(ckpt_path)
    n = pq.read_metadata(out_path).num_rows
    record_modified(out_dir, table_id, modified)
    end_repull(out_dir, table_id)
    if big_ok:
        _note_vintage(out_dir, BIG_DONE_FILE, table_id, modified, {"rows": n})
    _clear_vintage(out_dir, DEFERRED_FILE, table_id)  # it named a revision not taken; it is taken now
    _clear_vintage(out_dir, ZERO_FILE, table_id)      # a real replacement supersedes any record
    if load_broken(out_dir).get(table_id):
        # A table that has just been crawled is not upstream-broken any more, and that file is
        # what a human reads to see what is wrong (R626).
        reg = load_broken(out_dir)
        reg.pop(table_id, None)
        write_json(_broken_path(out_dir), reg, indent=1, sort_keys=True)
        log(f"  {table_id}: cleared from {BROKEN_FILE} - it crawled")
    _clear_vintage(out_dir, REFUSED_FILE, table_id)
    if table_id in load_accepts(out_dir):
        drop_accept(out_dir, table_id, "the accepted re-pull replaced the served copy")
    close_repull_request(out_dir, table_id, "the re-pull replaced the served copy")
    dd = discards_since(discards_before)
    log(f"  {table_id}: DONE {n:,} obs  [{title[:50]}]" + (f"  discards={dd}" if dd else ""))
    return n


def main():
    os.makedirs(OUT, exist_ok=True)
    only_ids: set[str] = set()
    accept_only = False
    repull_only = False
    # THE DOCUMENTED FORM USED TO SELECT NOTHING. This file's own header (line 14) says
    #     python jobs/ingest_cbs_nl.py --only 83439NED,37230NED
    # but the parser only ever read the `--only=A,B` form: a bare `--only` produced
    # `only_ids = {''}`, the following `83439NED,37230NED` fell through to the bare-argument
    # branch and was added as ONE id, and the filter at "Identifier in only_ids" then matched
    # nothing. The run logged "Filtered to 0 tables", crawled nothing, and exited 0 - a silent
    # zero that reads as success, which is the R50 class. Both spellings now work, and so does
    # the bare-argument form (`... 70170NED 37471`) that already did.
    argv = list(sys.argv[1:])
    i = 0
    while i < len(argv):
        a = argv[i]
        if a == "--only":                      # space form: consume the next argument
            if i + 1 >= len(argv):
                raise SystemExit("--only needs a comma-separated list of table ids")
            only_ids |= {x for x in argv[i + 1].split(",") if x}
            i += 2
            continue
        if a.startswith("--only="):
            only_ids |= {x for x in a.split("=", 1)[1].split(",") if x}
        elif a.startswith("--accept-shrink="):
            ids = [x for x in a.split("=", 1)[1].split(",") if x]
            record_accepts(OUT, ids)   # R598/R600: the yes lives in the store, for the ONE crawler
            accept_only = True
        elif a.startswith("--repull="):
            # Same shape as --accept-shrink: a request IN THE STORE for the guard's crawler, never
            # a second writer. The reason is required so the log says why a table CBS has not
            # revised is being crawled again.
            spec = a.split("=", 1)[1]
            ids_part, _, reason = spec.partition(":")
            if not reason.strip():
                raise SystemExit("--repull=ID[,ID...]:REASON - a reason is required")
            record_repull_requests(OUT, [x for x in ids_part.split(",") if x], reason.strip())
            repull_only = True     # parse the REST first, so a following flag is not dropped
        elif a == "--force-sweep":
            global FORCE_SWEEP
            FORCE_SWEEP = True
        elif not a.startswith("-"):
            only_ids.add(a)
        i += 1

    if repull_only:
        # Never a second crawler, even with --only: the request is for the guard's ONE crawler.
        log("re-pull request recorded; the guard's crawler will act on it - not starting a second crawler (R600)")
        return
    if accept_only and not only_ids:
        log("accept recorded; the guard's crawler will act on it - not starting a second crawler (R600)")
        return
    for name in (MODIFIED_FILE, BROKEN_FILE, DEFERRED_FILE, ZERO_FILE, REFUSED_FILE, ACCEPT_FILE, REPULL_REQUEST_FILE, BIG_DONE_FILE):
        _load_registry(OUT, name)              # a damaged one stops the pass before the first request
    registry_summary(OUT)
    started_utc = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    log("Fetching CBS Netherlands table catalog...")
    tables = get_catalog()
    log(f"Found {len(tables)} tables in catalog")
    manifest_n = len(load_modified(OUT))
    whole_list = bool(tables) and len(tables) >= 0.9 * manifest_n
    if tables and (FORCE_SWEEP or manifest_n == 0 or whole_list):
        sweep_markers(OUT, {t.get("Identifier", "") for t in tables})
    elif tables:
        log(f"  catalogue listing has {len(tables)} tables vs {manifest_n} held - partial listing, marker sweep skipped (R600)")

    if only_ids:
        tables = [t for t in tables if t.get("Identifier") in only_ids]
        log(f"Filtered to {len(tables)} tables")

    total = 0
    for i, tbl in enumerate(tables, 1):
        tid   = tbl.get("Identifier", "")
        title = tbl.get("Title", "") or tbl.get("ShortTitle", "")
        if not tid:
            continue
        log(f"[{i}/{len(tables)}] {tid}: {title[:60]}")
        why = broken_recently(OUT, tid)
        if why:
            log(f"  skip {tid}: upstream-broken {why}")
            continue
        total += ingest_table(tid, title, OUT, tbl.get("Modified") or "")
        time.sleep(0.3)

    if whole_list and not only_ids:
        end_of_round(OUT, tables, started_utc)

    # AFTER the ordinary tables, so they are never held up by more than one big table (see the constants).
    # With --only this still runs, over the named tables only: naming a big table must be able to take it.
    big = pick_big_repull(OUT, tables)
    if big:
        tid = big["Identifier"]
        log(f"BIG LANE: {tid} (CBS {big.get('Modified')}) - one over-ceiling table this pass")
        ingest_table(tid, big.get("Title", "") or big.get("ShortTitle", ""), OUT, big.get("Modified") or "", big_ok=True)

    log(f"DONE: {total:,} total CBS Netherlands observations")
    registry_summary(OUT)


if __name__ == "__main__":
    main()
