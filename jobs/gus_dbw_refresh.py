#!/usr/bin/env python3
"""Keep gus_dbw current after its backfill, by re-sweeping the recent-year tail.

WHY THIS EXISTS. The backfill finished on 2026-08-24 with 1,237,766,278 observations, and at
that moment gus_dbw stopped updating in two independent ways (ledger R475):

  1. `jobs/ingest_gus_dbw.py` wrote `logs/gus_dbw.DONE` to record "the pass completed", but to
     `RELAUNCH_GUARD.ps1` that filename means "never relaunch this job". The crawler retired
     itself.
  2. Even relaunched, its per-area gate is `if os.path.exists(final): skip` — an area that has
     ever been crawled is never looked at again.

GUS exposes no last-modified anywhere (unlike CBS, whose per-table `Modified` drives the
equivalent gate in `ingest_cbs_nl.py`). The registry already prescribes the alternative in its
own `strategy_reason`: "re-sweep only the latest 1-2 years and UPSERT into the area parquet
keyed on (series_key,obs_date) instead of the binary done-flag skip". That is what this does.

THE UPSERT IS BY YEAR BOUNDARY, WHICH IS WHY IT IS SAFE. A refresh re-fetches every observation
the publisher currently holds for the tail years, so for those years the fetch IS the truth and
replacing wholesale is correct — including when it returns FEWER rows, because GUS withdrawing
a series is a real revision we must mirror. What would not be safe is replacing on a PARTIAL
fetch, so `rebuild_with_tail` is only ever called for an area whose sweep completed with zero
transient failures; anything less leaves the area untouched for the next run. This mirrors the
backfill's existing `area_complete` discipline rather than inventing a second one.

IT STREAMS. area_46 alone holds 529,322,150 rows; reading a final parquet into memory to
filter it would repeat R473 (a fix that made failing work succeed, then met a 16 GB ceiling).
Rows are copied batch-by-batch through a ParquetWriter, so peak memory is one batch.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from core import crawl_out  # noqa: E402 - the store's local folder, or the waiting folder

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "data", "clean_full", "gus_dbw")
STATE_FILE = "_refresh_state.json"

# How many calendar years of tail to re-sweep. Two, not one: GUS revises the previous year well
# into the current one (provisional -> final), and a one-year window would mirror the revision
# only while it happened to fall inside the current calendar year.
TAIL_YEARS = 2

# Registry cadence for gus_dbw is monthly, so an area is re-swept at most every 30 days. The
# request budget is the reason this is not more frequent: ~2,768 sections x 2 years x periods
# is on the order of 16,000 calls, which at the registered tier (X-ClientId, SLEEP=1.0s) is
# hours, and at the anonymous tier (SLEEP=60.5s) would exceed the weekly cap outright.
REFRESH_DAYS = 30

BATCH_ROWS = 250_000


def tail_start_year(today: dt.date | None = None, years: int = TAIL_YEARS) -> int:
    """First calendar year the refresh re-fetches (inclusive)."""
    y = (today or dt.date.today()).year
    return y - years + 1


# ----------------------------------------------------------------- refresh state
def _state_path(out_dir: str = OUT) -> str:
    return os.path.join(out_dir, STATE_FILE)


def load_state(out_dir: str = OUT) -> dict:
    try:
        with open(_state_path(out_dir), encoding="utf-8") as f:
            d = json.load(f)
            return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def save_state(state: dict, out_dir: str = OUT) -> None:
    tmp = _state_path(out_dir) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=0, sort_keys=True)
    # The guard beat (tools/guard_heartbeat.py, every 5 min) reads this file for the digest summary.
    # On Windows a reader holding it open makes os.replace fail with WinError 5: retry briefly, then
    # let the last failure propagate (R1938 round 4).
    import time
    for attempt in range(SAVE_STATE_TRIES):
        try:
            os.replace(tmp, _state_path(out_dir))
            return
        except PermissionError:
            if attempt == SAVE_STATE_TRIES - 1:
                raise
            time.sleep(SAVE_STATE_WAIT_S)


SAVE_STATE_TRIES = 5
SAVE_STATE_WAIT_S = 0.2


def mark_refreshed(area_id, state: dict, when: dt.datetime | None = None,
                   rows_before: int = 0, rows_after: int = 0) -> dict:
    state[str(area_id)] = {
        "last_refresh": (when or dt.datetime.now()).isoformat(timespec="seconds"),
        "rows_before": rows_before,
        "rows_after": rows_after,
    }
    return state


def area_due(area_id, state: dict, now: dt.datetime | None = None,
             days: int = REFRESH_DAYS) -> bool:
    """Is this area due for a re-sweep?

    An area with no recorded refresh is due — that is every area right after the backfill,
    which is the state the whole source is in today. An unparseable timestamp is also due:
    failing towards re-fetching costs requests, while failing towards skipping would freeze the
    area silently, and freezing silently is the defect this module exists to end.
    """
    rec = state.get(str(area_id))
    if not isinstance(rec, dict) or not rec.get("last_refresh"):
        return True
    try:
        last = dt.datetime.fromisoformat(rec["last_refresh"])
    except (ValueError, TypeError):
        return True
    return ((now or dt.datetime.now()) - last).days >= days


# ----------------------------------------------------------------- which file is the area's file now
def in_waiting_folder(out_dir: str) -> bool:
    return os.path.normcase(os.path.abspath(out_dir)) == os.path.normcase(os.path.abspath(crawl_out.waiting_dir("gus_dbw")))


def is_held(out_dir: str, area_id) -> bool:
    """Is there a file of this area, waiting or in the store?"""
    name = f"area_{area_id}.parquet"
    return bool(crawl_out.held_files("gus_dbw", name)) if in_waiting_folder(out_dir) else os.path.exists(os.path.join(out_dir, name))


def held(out_dir: str, area_id) -> str:
    """The file that a rebuild begins from. It is read only: the rebuilt file goes into `out_dir`. While the crawler writes into
    the waiting folder that is the waiting file, else the store's. crawl_out.StoreIsNewer when a person must look."""
    name = f"area_{area_id}.parquet"
    return (crawl_out.held_file("gus_dbw", name) if in_waiting_folder(out_dir) else None) or os.path.join(out_dir, name)


def marks_of_another_file(out_dir: str) -> set:
    """Areas that are marked as refreshed while the store holds another file than the one of the mark, and none waits. They
    are due, whatever the mark says: else the older rows would stay until the next cadence."""
    if not in_waiting_folder(out_dir):
        return set()
    from tools import crawl_waiting
    return set(crawl_waiting.wrong_base("gus_dbw"))


# ----------------------------------------------------------------- the upsert
def rebuild_with_tail(final_path: str, tail_parts: list[str], tail_start: int,
                      out_path: str | None = None, starts: dict | None = None, ends: dict | None = None,
                      silent: set | None = None, only: set | None = None) -> dict:
    """Replace every row from `tail_start` onward with freshly fetched tail rows; for a section named in `starts`
    ({(var, section): year}), every row from that earlier year onward; for one in `ends` ({(var, section): year}), only
    the rows up to the end of that year, because its later years (projections) were not read again.
    `silent`: {(var, section, year)} that the publisher did not give: their old rows stay. `only`: nothing else than the
    rows of these section-years is replaced.

    Streams: peak memory is one batch, not one area. Writes to a temp file and renames, so a
    crash can never leave a truncated final in place of a good one.

    Returns counts, so the caller can log what the publisher actually changed rather than
    asserting that it changed something.
    """
    out_path = out_path or final_path
    cutoff = dt.date(tail_start, 1, 1)
    schema = pq.read_schema(final_path)
    tmp = out_path + ".refresh.tmp"
    early = _early_groups(starts, tail_start)
    late: dict = {}
    for (v, s), y in (ends or {}).items():
        late.setdefault(y, []).append(f"{v}:{s}")

    def of_cells(tbl, cells):
        years = pc.year(tbl.column("obs_date"))
        near = pc.fill_null(pc.is_in(years, pa.array(sorted({y for _v, _s, y in cells}), pa.int64())), False)
        if not pc.any(near).as_py():
            return near
        sect = pc.replace_substring_regex(tbl.column("series_key"), r"^[^:]*:([^:]*:[^:]*).*$", r"\1")
        name = pc.binary_join_element_wise(sect, pc.cast(years, sect.type), ":")
        return pc.and_(near, pc.fill_null(pc.is_in(name, pa.array([f"{v}:{s}:{y}" for v, s, y in cells], sect.type)), False))

    def keep(tbl):
        if only:
            return pc.invert(of_cells(tbl, only))
        mask = pc.less(tbl.column("obs_date"), pa.scalar(cutoff, pa.date32()))
        for y, keys in late.items():
            after = pc.greater_equal(tbl.column("obs_date"), pa.scalar(dt.date(y + 1, 1, 1), pa.date32()))
            if pc.any(after).as_py():
                sect = pc.replace_substring_regex(tbl.column("series_key"), r"^[^:]*:([^:]*:[^:]*).*$", r"\1")
                mask = pc.or_(mask, pc.fill_null(pc.and_(after, pc.is_in(sect, pa.array(keys, sect.type))), False))
        for y, keys in early.items():
            in_years = pc.greater_equal(tbl.column("obs_date"), pa.scalar(dt.date(y, 1, 1), pa.date32()))
            if pc.any(pc.and_(mask, in_years)).as_py():
                sect = pc.replace_substring_regex(tbl.column("series_key"), r"^[^:]*:([^:]*:[^:]*).*$", r"\1")
                go = pc.fill_null(pc.and_(in_years, pc.is_in(sect, pa.array(keys, sect.type))), False)
                mask = pc.and_(mask, pc.invert(go))
        if silent:
            mask = pc.or_(pc.fill_null(mask, False), of_cells(tbl, silent))
        return mask

    kept = dropped = added = 0
    writer = pq.ParquetWriter(tmp, schema, compression="zstd")
    try:
        # The reader MUST be closed before the rename. On Windows os.replace fails with
        # WinError 5 while any handle on the destination is open, so a `pq.ParquetFile` left
        # open here would abort every refresh at the last step — after paying for the whole
        # sweep. Caught by test_streaming_across_many_batches_preserves_every_row.
        with pq.ParquetFile(final_path) as pf:
            for batch in pf.iter_batches(batch_size=BATCH_ROWS):
                tbl = pa.Table.from_batches([batch], schema=batch.schema)
                n_in = tbl.num_rows
                head = tbl.filter(keep(tbl))
                kept += head.num_rows
                dropped += n_in - head.num_rows
                if head.num_rows:
                    writer.write_table(head.cast(schema))
        for p in tail_parts:
            t = pq.read_table(p)
            if t.num_rows:
                added += t.num_rows
                writer.write_table(t.cast(schema))
    except Exception:
        writer.close()
        if os.path.exists(tmp):
            os.remove(tmp)
        raise
    writer.close()
    os.replace(tmp, out_path)
    return {"kept": kept, "dropped": dropped, "added": added,
            "rows_before": kept + dropped, "rows_after": kept + added}


def tail_parts_for_area(area_id, parts_root: str) -> list[str]:
    """Every *.parquet on disk in this area's refresh dir, by name - whichever sweep wrote it. This is
    NOT what a rebuild merges: select_tail_parts picks the current sweep's parts from this list."""
    d = os.path.join(parts_root, "area_%s" % area_id)
    if not os.path.isdir(d):
        return []
    return sorted(os.path.join(d, f) for f in os.listdir(d) if f.endswith(".parquet"))


def clear_tail_parts(area_id, parts_root: str) -> int:
    n = 0
    for p in tail_parts_for_area(area_id, parts_root):
        try:
            os.remove(p)
            n += 1
        except OSError:
            pass
    return n


# ----------------------------------------------------------------- the sweep identity
# WHY (ledger R1554 class: a cache completed later holds two vintages). parts/_refresh/area_<id>/
# outlives the sweep that wrote it. A sweep that ends INCOMPLETE leaves its year parts there and the
# area is not rebuilt; a NEW sweep re-fetches every (var, section, year) and overwrites the
# same-named parts, but only for the keys that still return rows. (A sweep that did not end goes on under its own
# id: open_sweep.) A year that now returns 0 rows
# writes no part (fetch_section: `if rows:`), a section dropped from the metadata or a year that left
# the window is not fetched at all, and so their OLD parts survived and were merged by every later
# rebuild: withdrawn data resurrected, and after a year boundary a y<tail_start part duplicated rows
# the rebuild keeps below the cutoff. The row-loss guard counts lost rows; it cannot see these.
#
# THE RULE (current sweep only; cross-sweep accumulation was never the design - see above). Each
# refresh sweep of an area has a SWEEP ID. begin_sweep writes a fresh manifest, _sweep.jsonl, in the
# area's refresh dir; fetch_section appends one line per (var, section, year) it completed - with the
# row count and the part file, or rows 0 and no file (the ZERO-ROW MARKER) - and stamps the sweep id
# into every part's parquet footer. select_tail_parts then merges ONLY the parts the CURRENT sweep's
# manifest names with rows > 0, each verified against its footer (sweep id and row count). Every
# other *.parquet in the dir is EXCLUDED and reported with its reason; nothing is deleted here.
#
# Neither file is a served path: both live under parts/, which every store reader excludes
# (core/upload_r2 _EXCL_DIRS), and the manifest's name does not end in .parquet.
SWEEP_FILE = "_sweep.jsonl"
SWEEP_META_ID = b"gus_dbw.refresh_sweep_id"
SWEEP_META_UTC = b"gus_dbw.refresh_fetched_utc"
SWEEP_EXCLUDED_EXAMPLES = 10


def new_sweep_id(area_id, now: dt.datetime | None = None) -> str:
    import secrets
    stamp = (now or dt.datetime.now(dt.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    return f"a{area_id}-{stamp}-{os.getpid()}-{secrets.token_hex(4)}"


def year_key(var, sec, year) -> str:
    return f"v{var}:s{sec}:y{year}"


def part_name(var, sec, year) -> str:
    return f"v{var}_s{sec}_y{year}.parquet"


def begin_sweep(area_dir: str, area_id, now: dt.datetime | None = None) -> str:
    """Start a new sweep of one area: atomically REPLACE its manifest with a fresh header and return
    the new sweep id. Parts already in the dir are left alone; they are simply not this sweep's."""
    now = now or dt.datetime.now(dt.timezone.utc)
    sid = new_sweep_id(area_id, now)
    os.makedirs(area_dir, exist_ok=True)
    path = os.path.join(area_dir, SWEEP_FILE)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(json.dumps({"kind": "begin", "sweep": sid, "area": str(area_id),
                            "started_utc": now.isoformat(timespec="seconds")}, sort_keys=True) + "\n")
        f.flush()
        os.fsync(f.fileno())
    replace_retrying(tmp, path)
    return sid


def replace_retrying(src: str, dst: str) -> None:
    """os.replace, retried on PermissionError: on Windows a reader holding `dst` open (an operator's
    listing tool, the guard beat) makes the replace fail with WinError 5 (R1938 round 4). The last
    failure propagates."""
    import time
    for attempt in range(SAVE_STATE_TRIES):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == SAVE_STATE_TRIES - 1:
                raise
            time.sleep(SAVE_STATE_WAIT_S)


# ----------------------------------------------------------------- a sweep goes on after a run that ended
# The years that a sweep recorded are used again by the next run, under the same sweep id, when: the sweep is not older than
# SWEEP_DAYS, the window begins in the same year, its manifest is whole, and Statistics Poland's list of each section is still the one that the sweep
# began with. RESUME_FILE is written when a sweep begins and removed before its rebuild, so a rebuild never uses a sweep twice.
RESUME_FILE = "_resume.json"
SWEEP_DAYS = 14
OPEN_PREFIX = "_open_"                    # the pages of a year that is not complete (ingest_gus_dbw.OpenYear)


def save_plans(area_dir: str, sweep_id: str, tail_start: int, plans: dict) -> None:
    path = os.path.join(area_dir, RESUME_FILE)
    with open(path + ".new", "w", encoding="utf-8") as f:
        json.dump({"sweep": sweep_id, "tail_start": tail_start, "plans": plans}, f)
    replace_retrying(path + ".new", path)


def sweep_is_open(area_dir: str) -> bool:
    return os.path.exists(os.path.join(area_dir, RESUME_FILE))


def close_sweep(area_dir: str) -> None:
    try:
        os.remove(os.path.join(area_dir, RESUME_FILE))
    except FileNotFoundError:
        pass


def open_sweep(area_dir: str, area_id, tail_start: int, now: dt.datetime | None = None) -> tuple:
    """(sweep id, the year keys that it has recorded, {section: what was planned}): the open sweep, or a new one."""
    now = now or dt.datetime.now(dt.timezone.utc)
    try:
        with open(os.path.join(area_dir, RESUME_FILE), encoding="utf-8") as f:
            was = json.load(f)
        man = read_sweep_manifest(area_dir)
        age = now - dt.datetime.fromisoformat(man["started_utc"])
        if (was["sweep"] == man["sweep"] and was["tail_start"] == tail_start and not man["problems"]
                and dt.timedelta(0) <= age <= dt.timedelta(days=SWEEP_DAYS)):
            return man["sweep"], set(man["years"]), dict(was["plans"])
    except (OSError, ValueError, KeyError, TypeError):
        pass
    close_sweep(area_dir)
    sid = begin_sweep(area_dir, area_id, now)
    for name in os.listdir(area_dir):     # pages of a sweep that nobody goes on with
        if name.startswith(OPEN_PREFIX):
            os.remove(os.path.join(area_dir, name))
    save_plans(area_dir, sid, tail_start, {})
    return sid, set(), {}


# ----------------------------------------------------------------- pages that the publisher did not give
# A page that did not come is OWED: named here with its first missing row, and its year is recorded nowhere, so no rebuild can take
# the hole for "no data". It is asked again after OWED_WAIT_H hours (the last number for each later try), without an end. The
# entry goes when its year is stored, or when its area is rebuilt without it (Statistics Poland no longer lists it).
# A year with a page that did not come on NO_ANSWER_DAYS different days (UTC) no longer holds its area: the area is rebuilt with
# the old rows of that year, the year stays named here, and it is asked again alone (ingest_gus_dbw.ask_alone).
PAGES_OWED_FILE = "_pages_owed.json"
OWED_WAIT_H = (1, 6, 24)
NO_ANSWER_DAYS = 3
STOPPED_FILE = "_stopped.json"


def page_name(var, sec, year, period) -> str:
    return f"{var}:{sec}:{year}:{period}"


def pages_owed(out_dir: str) -> dict:
    """{page: record}. An unreadable file raises: it is the only list of what is missing."""
    try:
        with open(os.path.join(out_dir, PAGES_OWED_FILE), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def _write_owed(out_dir: str, pages: dict) -> None:
    path = os.path.join(out_dir, PAGES_OWED_FILE)
    with open(path + ".new", "w", encoding="utf-8") as f:
        json.dump(pages, f, indent=1, sort_keys=True)
    replace_retrying(path + ".new", path)


def note_page_owed(out_dir: str, name: str, *, area, first_row: int, asked: list, why: str, now: dt.datetime | None = None) -> None:
    now = now or dt.datetime.now(dt.timezone.utc)
    pages = pages_owed(out_dir)
    was = pages.get(name) or {}
    runs = int(was.get("runs") or 0) + 1
    pages[name] = {"area": str(area), "first_row": first_row, "asked": asked, "why": why[:200], "runs": runs,
                   "days": sorted({*(was.get("days") or []), now.astimezone(dt.timezone.utc).date().isoformat()})[-NO_ANSWER_DAYS:],
                   "first_utc": was.get("first_utc") or now.isoformat(timespec="seconds"), "last_utc": now.isoformat(timespec="seconds"),
                   "next_utc": (now + dt.timedelta(hours=OWED_WAIT_H[min(runs, len(OWED_WAIT_H)) - 1])).isoformat(timespec="seconds")}
    _write_owed(out_dir, pages)


def page_waits(out_dir: str, name: str, now: dt.datetime | None = None) -> str | None:
    """The time before which the page is not asked again, or None = ask it now."""
    until = (pages_owed(out_dir).get(name) or {}).get("next_utc")
    return until if until and dt.datetime.fromisoformat(until) > (now or dt.datetime.now(dt.timezone.utc)) else None


def no_answer_years(out_dir: str) -> dict:
    """{(var, section, year): [its owed pages]} for the years that the publisher did not give on NO_ANSWER_DAYS different days."""
    out: dict = {}
    for name, r in pages_owed(out_dir).items():
        if len(r.get("days") or []) >= NO_ANSWER_DAYS:
            out.setdefault(tuple(int(x) for x in name.split(":")[:3]), []).append(name)
    return out


def owe_again(out_dir: str, records: dict) -> None:
    """The year came and could not be put into the file: it is still owed."""
    _write_owed(out_dir, {**pages_owed(out_dir), **records})


def settle_pages(out_dir: str, prefix: str | None = None, area=None, but=()) -> None:
    """`but`: the (var, section, year) of the area that stay owed."""
    pages = pages_owed(out_dir)
    stay = {f"{v}:{s}:{y}" for v, s, y in but}
    left = {k: r for k, r in pages.items()
            if k.rsplit(":", 1)[0] in stay or not (k.startswith(prefix) if prefix else r["area"] == str(area))}
    if left != pages:
        _write_owed(out_dir, left)


def note_stopped(out_dir: str, state: str, why: str, now: dt.datetime | None = None) -> None:
    path = os.path.join(out_dir, STOPPED_FILE)
    with open(path + ".new", "w", encoding="utf-8") as f:
        json.dump({"state": state, "why": why, "utc": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")}, f)
    replace_retrying(path + ".new", path)


def stopped(out_dir: str) -> dict | None:
    """The stop that a person has to take away, or None. A file that cannot be read is a stop too."""
    path = os.path.join(out_dir, STOPPED_FILE)
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            return dict(json.load(f))
    except (OSError, ValueError, TypeError) as e:
        return {"state": "a stop that cannot be read", "why": type(e).__name__, "utc": None}


def go_on(out_dir: str, why: str) -> str:
    was = stopped(out_dir)
    if was is None:
        return "there was none"
    _append_line(os.path.join(out_dir, "_stopped_before.jsonl"), {**was, "go_on": why, "go_on_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")})
    os.remove(os.path.join(out_dir, STOPPED_FILE))
    return f"{was.get('state')} of {was.get('utc')}"


def record_sweep_year(area_dir: str, sweep_id: str, var, sec, year, rows: int,
                      file: str | None, now: dt.datetime | None = None) -> None:
    """Append one completed (var, section, year) of the sweep. rows == 0 with file None is the
    zero-row marker: this sweep asked and the publisher returned nothing for that key."""
    _append_line(os.path.join(area_dir, SWEEP_FILE),
                 {"kind": "year", "sweep": sweep_id, "key": year_key(var, sec, year),
                  "rows": int(rows), "file": file,
                  "utc": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")})


def sweep_metadata(sweep_id: str, now: dt.datetime | None = None) -> dict:
    """The footer key/values write_part stamps into a refresh part."""
    return {SWEEP_META_ID: sweep_id.encode("utf-8"),
            SWEEP_META_UTC: (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")
            .encode("utf-8")}


def read_sweep_manifest(area_dir: str) -> dict:
    """{'sweep': id or None, 'started_utc', 'years': {key: record}, 'problems': [str]}.
    Any line that cannot be trusted - torn, from another sweep, a key recorded twice - is a problem:
    the caller refuses the rebuild rather than guess which lines to believe."""
    out = {"sweep": None, "started_utc": None, "years": {}, "problems": []}
    try:
        with open(os.path.join(area_dir, SWEEP_FILE), encoding="utf-8") as f:
            lines = [ln for ln in f if ln.strip()]
    except FileNotFoundError:
        out["problems"].append("no sweep manifest (parts written before sweep identities, or no sweep began)")
        return out
    for i, ln in enumerate(lines):
        try:
            r = json.loads(ln)
            if not isinstance(r, dict):
                raise ValueError("not an object")
        except ValueError:
            out["problems"].append(f"manifest line {i + 1} unreadable (torn write?)")
            continue
        if i == 0:
            if r.get("kind") != "begin" or not r.get("sweep"):
                out["problems"].append("manifest does not start with a begin line")
                return out
            out["sweep"], out["started_utc"] = r["sweep"], r.get("started_utc")
            continue
        if r.get("kind") != "year" or r.get("sweep") != out["sweep"]:
            out["problems"].append(f"manifest line {i + 1} is not a year line of sweep {out['sweep']}")
            continue
        k = r.get("key")
        rows = r.get("rows")
        if (not isinstance(k, str) or not re.fullmatch(r"v\d+:s\d+:y\d+", k)
                or not isinstance(rows, int) or isinstance(rows, bool) or rows < 0):
            out["problems"].append(f"manifest line {i + 1} malformed")
            continue
        if k in out["years"]:
            out["problems"].append(f"key {k} recorded twice in sweep {out['sweep']}")
            continue
        out["years"][k] = r
    return out


def _footer(path: str) -> tuple[str | None, int]:
    md = pq.read_metadata(path)
    kv = md.metadata or {}
    sid = kv.get(SWEEP_META_ID)
    return (sid.decode("utf-8") if sid is not None else None), md.num_rows


def select_tail_parts(area_id, parts_root: str, tail_start: int | None = None, starts: dict | None = None) -> dict:
    """Which refresh parts of one area the rebuild may merge, under the current-sweep rule.

    Returns {'sweep', 'included': [path], 'excluded': [{'file', 'reason'}], 'problems': [str]}.
    INCLUDED: the parts the current sweep's manifest names with rows > 0, each one present with
    this sweep's id and the recorded row count in its footer. EXCLUDED (reported, never merged, never
    deleted here): every other *.parquet in the dir - an older sweep's leftover, a part written before
    sweep identities existed, a key this sweep recorded EMPTY (the zero-row marker), a key this sweep
    never fetched. PROBLEMS make the area unrebuildable: no or untrustworthy manifest, a part the
    manifest names that is missing or whose footer disagrees. Footers are read only for parts the
    manifest names (and the older part a zero-row marker supersedes, to count what it held), so
    selecting an area with no manifest reads no parquet at all. Run it only from the crawler itself
    or with the crawler stopped: on Windows an open footer blocks the crawler's os.replace.

    `zero_keys` lists the year keys this sweep recorded EMPTY (finish_area measures what the FINAL
    held for them: zero_marker_loss). `superseded_parts_on_disk` lists the older parts on disk that
    held rows for such a key - only seen when an earlier sweep left one; in steady state the dir was
    cleared by the last rebuild, which is why the loss is measured against the final. A manifest key
    below `tail_start`, or below the section's own year in `starts`, is a problem: the refresh never fetches below the window."""
    d = os.path.join(parts_root, "area_%s" % area_id)
    on_disk = {os.path.basename(p): p for p in tail_parts_for_area(area_id, parts_root)}
    man = read_sweep_manifest(d)
    sel = {"sweep": man["sweep"], "started_utc": man["started_utc"], "included": [],
           "excluded": [], "problems": list(man["problems"]), "superseded_parts_on_disk": [], "zero_keys": [],
           "keys": sorted(man["years"])}
    claimed: dict = {}                    # file name -> (reason it is NOT merged) or None (merged)
    for k, rec in sorted(man["years"].items()):
        f = rec.get("file")
        v, s, y = (int(x) for x in _split_key(k))
        if tail_start is not None and y < min(int(tail_start), int((starts or {}).get((v, s), tail_start))):
            sel["problems"].append(f"{k}: below the refresh window (tail from {tail_start})")
            continue
        if rec["rows"] == 0:
            # THE ZERO-ROW MARKER: this sweep asked for the key and got nothing, so any part of that
            # key on disk is an older vintage and must not come back.
            if f is not None:
                sel["problems"].append(f"{k}: recorded empty but names a file {f!r}")
            old = part_name(*_split_key(k))
            sel["zero_keys"].append(k)
            claimed[old] = f"zero-row marker: sweep {man['sweep']} found no rows for {k}"
            if old in on_disk:
                try:
                    osid, orows = _footer(on_disk[old])
                except Exception as e:                # noqa: BLE001
                    osid, orows = f"<unreadable: {type(e).__name__}>", None
                if orows != 0:
                    sel["superseded_parts_on_disk"].append({"file": old, "rows": orows, "sweep": osid})
            continue
        if f != part_name(*_split_key(k)):
            sel["problems"].append(f"{k}: manifest names part {f!r}, expected {part_name(*_split_key(k))!r}")
            continue
        if f not in on_disk:
            sel["problems"].append(f"{k}: manifest names part {f!r} with {rec['rows']:,} rows, not on disk")
            continue
        try:
            sid, n = _footer(on_disk[f])
        except Exception as e:                        # noqa: BLE001 - unreadable = cannot trust it
            sel["problems"].append(f"{f}: footer unreadable ({type(e).__name__}: {e})")
            continue
        if sid != man["sweep"]:
            sel["problems"].append(f"{f}: footer sweep {sid!r} is not the manifest's {man['sweep']!r}")
            continue
        if n != rec["rows"]:
            sel["problems"].append(f"{f}: footer has {n:,} rows, the manifest recorded {rec['rows']:,}")
            continue
        claimed[f] = None
        sel["included"].append(on_disk[f])
    for name in sorted(on_disk):
        if name in claimed and claimed[name] is None:
            continue
        reason = claimed.get(name) or (
            "no sweep manifest: not attributable to any sweep" if man["sweep"] is None
            else f"not fetched by the current sweep {man['sweep']} (an older sweep's part)")
        sel["excluded"].append({"file": name, "reason": reason})
    sel["included"].sort()
    return sel


def zero_marker_loss(final_path: str, zero_keys: list, spill_dir: str | None = None) -> list:
    """[{'key', 'final_rows'}] for every zero-row key whose section-year the FINAL still holds: rows
    with series_key 'GUSDBW:<var>:<sec>:...' and year(obs_date) == <year>. That is what the rebuild
    removes for a section-year the publisher now returns nothing for - a loss the 1% floor and the
    per-series rule can both pass (a series keeps its other years), so it is reported on its own.
    One streaming DuckDB pass over the final, restricted to the zero keys' years."""
    if not zero_keys:
        return []
    import duckdb                                    # lazy, as in row_loss_guard
    want = sorted({tuple(int(x) for x in _split_key(k)) for k in zero_keys})
    years = sorted({y for _v, _s, y in want})
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{GUARD_MEMORY_LIMIT}'")
        con.execute(f"SET threads={GUARD_THREADS}")
        if spill_dir:
            os.makedirs(spill_dir, exist_ok=True)
            con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        con.execute("CREATE TEMP TABLE z (v BIGINT, s BIGINT, y BIGINT)")
        con.executemany("INSERT INTO z VALUES (?, ?, ?)", [list(t) for t in want])
        rows = con.execute(f"""
            WITH f AS (SELECT TRY_CAST(split_part(series_key, ':', 2) AS BIGINT) v,
                              TRY_CAST(split_part(series_key, ':', 3) AS BIGINT) s,
                              year(obs_date) y
                       FROM read_parquet('{_sql_path(final_path)}')
                       WHERE year(obs_date) IN ({",".join(str(int(y)) for y in years)}))
            SELECT z.v, z.s, z.y, count(*) FROM f JOIN z USING (v, s, y)
            GROUP BY ALL ORDER BY 1, 2, 3""").fetchall()
    finally:
        con.close()
    return [{"key": year_key(v, s, y), "final_rows": int(n)} for v, s, y, n in rows if n]


def _split_key(k: str) -> tuple[str, str, str]:
    v, s, y = k.split(":")
    return v[1:], s[1:], y[1:]


# ----------------------------------------------------------------- the row-loss guard
# WHY (ledger R1936). `area_ok` in refresh_pass is False only when a fetch RAISES. A sweep that
# completes but silently brings back less - a section answering an empty 200, a page loop that
# stops early - looks complete, and rebuild_with_tail then replaces every tail row with what came
# back. The served copy used to be overwritten in place, and nothing compared the result with what
# it replaced. So the rebuild now writes a CANDIDATE beside the final, this guard compares the
# candidate with the final, and only a candidate that passes replaces it.
#
# The rules mirror the multiset check that cleared the 2026-11-18 manual publish
# (F:/work/econ_finish/gus_dbw/multiset.py, same (series_key, obs_date) multiset semantics):
#   * BELOW the refresh window nothing may change at all. rebuild_with_tail copies those rows
#     verbatim, so any difference there is a defect. Checked as a multiset fingerprint - row count
#     plus the sum of hash(series_key, obs_date, value) - which is one streaming pass with no join,
#     and also catches a changed value, not only a lost row.
#   * INSIDE the window the publisher may withdraw a little (area_43 lost 3 placeholder pairs on
#     2026-11-18, the test_an_upstream_withdrawal_is_mirrored case). A loss above the floor is a
#     refusal, not a publish.
#   * AN EMPTY SWEEP is refused outright: a tail that had rows and now has none (R1937).
#   * NO SERIES MAY VANISH from the tail: a series_key that had tail rows and has none in the new
#     tail is refused, unless it is on GUARD_SERIES_DROP_ALLOW (R1936 required the per-series check).
#     A sweep that stops early loses whole series, and a whole small series is far under any floor.
#
# THE FLOOR is a fraction only, in integer basis points: floor(tail_old * 100 / 10,000) = 1%.
# It used to be max(100, 1%). R1937: that let an EMPTY sweep pass on every area whose tail had
# 1-100 pairs (14 of 194 on snap_20261117), and the 100 term was above 1% on 165 of 194 areas
# (area_12: 100 of 306 pairs = 33%). Measured 2026-11-18 on every area with a real refresh pair
# (R2's pre-publish copy vs snap_20261117, 16 areas; the other 177 were md5-identical to R2 and
# one area is new): the only loss was area_43, 3 of 7,869 pairs = 0.038% and no series dropped,
# 26x under the floor. The 1% itself is still a JUDGEMENT. Its cost: a tail under 100 pairs gets
# a floor of 0, so ANY withdrawal there is refused and the area stays due until someone looks -
# refusals are logged as ERROR and counted in the daily digest. A refusal costs a re-sweep; a
# wrong pass publishes the loss.
GUARD_TAIL_LOSS_BP = 100                      # basis points of the old tail pairs: 100 = 1%
GUARD_SERIES_DROP_ALLOW: frozenset = frozenset()   # series_keys the publisher withdrew, by name
# CLEARING A REFUSAL (R1938). A name list does not scale: area_46 has 14,163,345 tail series, so a
# real withdrawal there can drop thousands of names. A refusal is cleared by ONE reviewed, one-shot,
# COUNT-BASED clearance per area, appended to CLEARANCE_FILE in the store directory:
#   {"area": "46", "max_series_dropped": 1200, "max_tail_lost": 90000,
#    "reviewed_refusal": "20261118T110000Z", "by": "<who reviewed it>", "utc": "<when, ISO>"}
# The reviewer reads the refusal's guard.json (parts/_refresh_refused/area_<id>/<stamp>/), checks
# that the drop is the publisher's (not an early-stopped sweep), and writes the counts it accepts.
# The line is TIED to that refusal: reviewed_refusal must name a kept guard.json of the same area,
# the counts may not exceed what it measured, and utc must carry an explicit offset.
# The NEXT rebuild of that area may then drop up to max_series_dropped series and lose up to
# max_tail_lost tail pairs. It never clears an EMPTY sweep or a change below the window. It is
# spent by the first rebuild that passes (the area's last_refresh moves past its utc) and expires
# after GUARD_CLEARANCE_DAYS, so it can never become a standing allowance.
CLEARANCE_FILE = "_guard_clearances.jsonl"
GUARD_CLEARANCE_DAYS = 14
GUARD_DROPPED_EXAMPLES = 10
GUARD_MEMORY_LIMIT = "4GB"      # DuckDB spills past this (R690: the desktop runs the owner's jobs too)
GUARD_THREADS = 2


def _sql_path(p: str) -> str:
    return os.path.abspath(p).replace("\\", "/").replace("'", "''")


def section_history(final: str, spill_dir: str | None = None) -> dict:
    """{(variable, section): {year: {day: rows}}} of one area file, a day as month * 100 + day."""
    import duckdb                       # lazy, as in row_loss_guard
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{GUARD_MEMORY_LIMIT}'")
        con.execute(f"SET threads={GUARD_THREADS}")
        con.execute("SET preserve_insertion_order=false")
        if spill_dir:
            os.makedirs(spill_dir, exist_ok=True)
            con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")
        got = con.execute(
            "SELECT TRY_CAST(split_part(series_key, ':', 2) AS INTEGER) v, TRY_CAST(split_part(series_key, ':', 3) AS INTEGER) s, "
            f"obs_date, count(*) FROM read_parquet('{_sql_path(final)}') WHERE obs_date IS NOT NULL GROUP BY v, s, obs_date").fetchall()
    finally:
        con.close()                     # an open handle blocks os.replace on Windows (R664)
    out: dict = {}
    for v, s, d, n in got:
        out.setdefault((v, s), {}).setdefault(d.year, {})[d.month * 100 + d.day] = int(n)
    return out


def history_days(years: dict, tail_start: int) -> set | None:
    """The days that tell the frequency of a section. Only years before tail_start count, because the tail can hold rows that
    an older version wrote with another frequency; a section with no such year gives its tail days. No row: None."""
    days = {d for y, by in years.items() if y < tail_start for d in by}
    return days or {d for by in years.values() for d in by} or None


def _early_groups(starts: dict | None, tail_start: int) -> dict:
    """{first year: ["var:section", ...]} for the sections whose rows are replaced from a year before tail_start on."""
    out: dict = {}
    for (v, s), y in sorted((starts or {}).items()):
        if int(y) < int(tail_start):
            out.setdefault(int(y), []).append(f"{int(v)}:{int(s)}")
    return out


def _cells_sql(cells) -> str:
    return (f"coalesce(year(obs_date) IN ({', '.join(str(y) for y in sorted({int(c[2]) for c in cells}))}) AND split_part(series_key, ':', 2) || ':' || "
            f"split_part(series_key, ':', 3) || ':' || year(obs_date) IN ({', '.join(repr(f'{int(v)}:{int(s)}:{int(y)}') for v, s, y in sorted(cells))}), false)")


def _tail_sql(tail_start: int, starts: dict | None, silent: set | None = None, only: set | None = None) -> tuple[str, str]:
    """(rows that the sweep replaces, rows that must stay as they are), as SQL conditions on one area file."""
    if only:
        return _cells_sql(only), f"NOT {_cells_sql(only)}"
    if silent:
        tail, _ = _tail_sql(tail_start, starts)
        tail = f"(coalesce({tail}, false) AND NOT {_cells_sql(silent)})"
        return tail, f"NOT {tail}"
    cut = f"DATE '{dt.date(int(tail_start), 1, 1).isoformat()}'"
    early = _early_groups(starts, tail_start)
    if not early:
        return f"obs_date >= {cut}", f"(obs_date < {cut} OR obs_date IS NULL)"
    parts = [f"obs_date >= {cut}"] + [
        f"(obs_date >= DATE '{y}-01-01' AND split_part(series_key, ':', 2) || ':' || split_part(series_key, ':', 3) IN "
        f"({', '.join(repr(k) for k in keys)}))" for y, keys in early.items()]
    tail = f"coalesce({' OR '.join(parts)}, false)"
    return tail, f"NOT {tail}"


# ----------------------------------------------------------------- what Statistics Poland lists and we do not hold (for the daily mail)
LISTS_FILE = "_lists.json"


def new_areas(var_areas: list, done_areas, out_dir: str = OUT) -> list:
    """Areas that Statistics Poland lists with variables and that have no file here and were never finished."""
    done = {str(a) for a in done_areas}
    return [a["id"] for a in var_areas if str(a.get("id")) not in done
            and not is_held(out_dir, a.get("id"))]


def gone_areas(var_areas: list, out_dir: str = OUT) -> list:
    """Areas with a file here that Statistics Poland no longer lists with variables. The files stay."""
    listed = {f"area_{a.get('id')}.parquet" for a in var_areas}
    folders = {out_dir, crawl_out.store_dir("gus_dbw")} if in_waiting_folder(out_dir) else {out_dir}
    return sorted(int(f[5:-8]) for f in {f for d in folders if os.path.isdir(d) for f in os.listdir(d)}
                  if f.startswith("area_") and f.endswith(".parquet") and f[5:-8].isdigit() and f not in listed)


def note_lists(out_dir: str, note: dict, area=None, rec: dict | None = None) -> None:
    """Write the numbers of this pass, and those of one area when `area` is given. An area that was not refreshed keeps its
    number of sections with newer years, so a skipped area is never counted as refreshed. rec {"tried": True} = the refresh of the
    area begins now: its numbers stay, only the time of the last try is new."""
    f = os.path.join(out_dir, LISTS_FILE)
    try:
        with open(f, encoding="utf-8") as fh:
            areas = json.load(fh).get("areas") or {}
    except (OSError, ValueError, AttributeError):
        areas = {}
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    if area is not None:
        was = areas.get(str(area)) or {}
        if (rec or {}).get("tried"):
            areas[str(area)] = {**was, "tried": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")}
        else:
            areas[str(area)] = {**(rec or {}), "utc": now, **({"tried": was["tried"]} if was.get("tried") else {})}
    tmp = f + ".new"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"utc": now, **note, "areas": areas}, fh, indent=0, sort_keys=True)
    replace_retrying(tmp, f)


def last_tried(out_dir: str) -> dict:
    """{area: the time when its last refresh began}. An unreadable note gives none: this only sets the order."""
    try:
        with open(os.path.join(out_dir, LISTS_FILE), encoding="utf-8") as fh:
            return {a: str(r["tried"]) for a, r in json.load(fh)["areas"].items() if r.get("tried")}
    except (OSError, ValueError, KeyError, AttributeError, TypeError):
        return {}


def lists_summary(out_dir: str = OUT) -> dict | None:
    """The numbers for the mail, or None before the first refresh with this version. An unreadable file raises."""
    f = os.path.join(out_dir, LISTS_FILE)
    if not os.path.exists(f):
        return None
    with open(f, encoding="utf-8") as fh:
        d = json.load(fh)
    behind = {a: r["newer"] for a, r in d["areas"].items() if r.get("newer")}
    return {"utc": d["utc"], "sections_newer": sum(behind.values()), "areas_newer": len(behind),
            "listed_no_rows": sum(r.get("listed_no_rows") or 0 for r in d["areas"].values()),
            "areas_new": d["areas_new"][:10], "areas_gone": d["areas_gone"][:10], "not_renewed": d["not_renewed"],
            "not_reached": d["not_reached"]}


def sweep_years_with_rows(area_dir: str) -> dict:
    """{(variable, section): the years for which the current sweep of the area got a row}."""
    out: dict = {}
    for k, rec in read_sweep_manifest(area_dir)["years"].items():
        v, s, y = (int(x) for x in _split_key(k))
        if rec["rows"]:
            out.setdefault((v, s), set()).add(y)
    return out


def row_loss_guard(old_path: str, new_path: str, tail_start: int, spill_dir: str | None = None,
                   clearance: dict | None = None, starts: dict | None = None,
                   silent: set | None = None, only: set | None = None) -> dict:
    """Compare a rebuilt candidate (new_path) with the final it would replace (old_path).

    Returns a dict with ok (bool), reasons (list of str) and the counts. Never raises for a
    verdict; an error while measuring propagates, and the caller treats that as a refusal.
    `clearance` is a reviewed one-shot clearance (guard_clearance()): it raises the series-drop and
    tail-loss limits for this one rebuild, never the empty-sweep or below-window rules.
    `starts`: the sections replaced from an earlier year on; for them the tail begins at that year.
    `silent`, `only`: as in rebuild_with_tail(); the rows that it keeps must be the same as before."""
    import duckdb                       # lazy: the guard relaunches this script (R664 rule 2)
    tail_rows, kept_rows = _tail_sql(tail_start, starts, silent, only)

    cut = dt.date(tail_start, 1, 1).isoformat()
    o, n = _sql_path(old_path), _sql_path(new_path)
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{GUARD_MEMORY_LIMIT}'")
        con.execute(f"SET threads={GUARD_THREADS}")
        con.execute("SET preserve_insertion_order=false")
        if spill_dir:
            os.makedirs(spill_dir, exist_ok=True)
            con.execute(f"SET temp_directory='{_sql_path(spill_dir)}'")

        def fp(p):
            r = con.execute(
                f"SELECT count(*), coalesce(sum(hash(series_key, obs_date, value))::HUGEINT, 0) "
                f"FROM read_parquet('{p}') WHERE {kept_rows}").fetchone()
            return int(r[0]), int(r[1])

        pre_old, pre_new = fp(o), fp(n)
        pre_lost = 0
        if pre_old != pre_new:
            # only on the failure path: name how many pairs went missing below the window
            pre_lost = int(con.execute(f"""
                WITH a AS (SELECT series_key, obs_date, count(*) c FROM read_parquet('{o}')
                           WHERE {kept_rows} GROUP BY ALL),
                     b AS (SELECT series_key, obs_date, count(*) c FROM read_parquet('{n}')
                           WHERE {kept_rows} GROUP BY ALL)
                SELECT coalesce(sum(greatest(a.c - coalesce(b.c, 0), 0)), 0)
                FROM a LEFT JOIN b ON a.series_key IS NOT DISTINCT FROM b.series_key
                                  AND a.obs_date IS NOT DISTINCT FROM b.obs_date""").fetchone()[0])

        tail_old, tail_new, tail_lost, tail_gained = (int(x) for x in con.execute(f"""
            WITH a AS (SELECT series_key, obs_date, count(*) c FROM read_parquet('{o}')
                       WHERE {tail_rows} GROUP BY ALL),
                 b AS (SELECT series_key, obs_date, count(*) c FROM read_parquet('{n}')
                       WHERE {tail_rows} GROUP BY ALL)
            SELECT coalesce(sum(a.c), 0), coalesce(sum(b.c), 0),
                   coalesce(sum(greatest(coalesce(a.c, 0) - coalesce(b.c, 0), 0)), 0),
                   coalesce(sum(greatest(coalesce(b.c, 0) - coalesce(a.c, 0), 0)), 0)
            FROM a FULL OUTER JOIN b ON a.series_key IS NOT DISTINCT FROM b.series_key
                                    AND a.obs_date = b.obs_date""").fetchone())
        # A NULL series_key is matched as a key everywhere below (IS NOT DISTINCT FROM): with `USING`
        # and `NOT list_contains(...)` a NULL key never matched and never counted, so a vanished
        # NULL-key series passed the per-series rule unseen (review R1938).

        # series that had tail rows and have none in the new tail, minus the allow list
        dropped_n, dropped_eg = con.execute(f"""
            WITH a AS (SELECT DISTINCT series_key FROM read_parquet('{o}') WHERE {tail_rows}),
                 b AS (SELECT DISTINCT series_key FROM read_parquet('{n}') WHERE {tail_rows}),
                 d AS (SELECT a.series_key FROM a ANTI JOIN b
                           ON a.series_key IS NOT DISTINCT FROM b.series_key
                       WHERE NOT coalesce(list_contains(?::VARCHAR[], a.series_key), false))
            SELECT (SELECT count(*) FROM d),
                   (SELECT coalesce(list(coalesce(series_key, '<NULL series_key>')), []) FROM
                        (SELECT series_key FROM d ORDER BY 1 NULLS FIRST
                         LIMIT {int(GUARD_DROPPED_EXAMPLES)}))""",
            [sorted(GUARD_SERIES_DROP_ALLOW)]).fetchone()
        dropped_n, dropped_eg = int(dropped_n), list(dropped_eg or [])
        # A row of a year has the date 31 December, a row of a month or quarter the first day of a month (one section uses its last
        # month). A rebuild must not bring a second kind into a series.
        both = ("SELECT series_key FROM read_parquet('{}') GROUP BY series_key "
                "HAVING bool_or(cast(obs_date AS VARCHAR) LIKE '%-12-31') AND bool_or(cast(obs_date AS VARCHAR) LIKE '%-01')")
        mixed_n, mixed_eg = con.execute(f"""
            WITH m AS ({both.format(n)}), w AS ({both.format(o)}),
                 d AS (SELECT m.series_key FROM m ANTI JOIN w ON m.series_key IS NOT DISTINCT FROM w.series_key)
            SELECT (SELECT count(*) FROM d), (SELECT list(coalesce(series_key, '<NULL series_key>')) FROM
                        (SELECT series_key FROM d ORDER BY 1 NULLS FIRST LIMIT {int(GUARD_DROPPED_EXAMPLES)}))""").fetchone()
    finally:
        con.close()             # a paused DuckDB cursor blocks os.replace on Windows (R664)

    floor = tail_old * int(GUARD_TAIL_LOSS_BP) // 10_000
    allow_series, cleared = 0, None
    if clearance:
        allow_series = int(clearance["max_series_dropped"])
        floor = max(floor, int(clearance["max_tail_lost"]))
        cleared = {k: clearance.get(k) for k in ("max_series_dropped", "max_tail_lost",
                                                 "reviewed_refusal", "by", "utc")}
    reasons = []
    if pre_old != pre_new:
        reasons.append(f"rows below {cut} changed: old {pre_old[0]:,} rows, new {pre_new[0]:,} rows, "
                       f"{pre_lost:,} pair(s) lost, fingerprints differ")
    if tail_old > 0 and tail_new == 0:
        reasons.append(f"EMPTY sweep: the tail from {cut} had {tail_old:,} rows and the rebuild has none")
    if dropped_n > allow_series:
        reasons.append(f"{dropped_n:,} series with tail rows from {cut} have none in the rebuild "
                       f"(not on GUARD_SERIES_DROP_ALLOW"
                       + (f", above the reviewed clearance of {allow_series:,}" if cleared else "")
                       + f"), e.g. {', '.join(dropped_eg)}")
    if tail_lost > floor:
        reasons.append(f"{tail_lost:,} tail pair(s) from {cut} lost, above the floor of {floor:,} "
                       f"(old tail {tail_old:,} rows)")
    if mixed_n:                                  # no clearance: the crawl must keep the two kinds apart
        reasons.append(f"{mixed_n:,} series had years only or months only and would hold both, e.g. {', '.join(mixed_eg)}")
    return {"ok": not reasons, "reasons": reasons, "cutoff": cut, "newly_mixed": int(mixed_n),
            "pre_rows_old": pre_old[0], "pre_rows_new": pre_new[0], "pre_lost": pre_lost,
            "tail_rows_old": tail_old, "tail_rows_new": tail_new,
            "tail_lost": tail_lost, "tail_gained": tail_gained, "tail_loss_floor": floor,
            "series_dropped": dropped_n, "series_dropped_eg": dropped_eg, "clearance": cleared}


def guard_clearance(out_dir: str, area_id, now: dt.datetime | None = None,
                    state: dict | None = None) -> dict | None:
    """The newest reviewed clearance for one area that is still valid, or None (see CLEARANCE_FILE).
    Valid = well-formed with integer counts and a `utc` carrying an explicit offset; `reviewed_refusal`
    names a kept parts/_refresh_refused/area_<id>/<stamp>/guard.json of THIS area, and both counts are
    at most what that refusal measured (series_dropped, tail_lost); not older than GUARD_CLEARANCE_DAYS;
    and not yet spent: the area has not refreshed since it was written. A line that fails any of these
    is ignored, so it can only leave a refusal in place, never widen one. Refusals are pruned to the
    newest REFUSED_KEEP_PER_AREA, so a clearance for a pruned refusal is void and must be re-reviewed."""
    now = now or dt.datetime.now(dt.timezone.utc)
    aid = str(area_id)
    best = None
    try:
        with open(os.path.join(out_dir, CLEARANCE_FILE), encoding="utf-8") as f:
            lines = f.readlines()
    except FileNotFoundError:
        return None
    for ln in lines:
        try:
            r = json.loads(ln)
            if str(r["area"]) != aid:
                continue
            t = dt.datetime.fromisoformat(r["utc"])
            if t.tzinfo is None or t.utcoffset() is None:
                continue                  # a naive time is ambiguous (local vs UTC): rejected
            ms, mt = r["max_series_dropped"], r["max_tail_lost"]
            if (not isinstance(ms, int) or not isinstance(mt, int) or isinstance(ms, bool)
                    or isinstance(mt, bool) or ms < 0 or mt < 0 or not r.get("by")):
                continue
            # TIED TO THE REFUSAL IT REVIEWED: the stamp must name this area's kept guard.json, and
            # the clearance may not exceed what that refusal measured.
            stamp = str(r["reviewed_refusal"])
            dt.datetime.strptime(stamp, "%Y%m%dT%H%M%SZ")        # also rules out a path in the field
            with open(os.path.join(out_dir, REFUSED_SUBDIR, "area_%s" % aid, stamp, "guard.json"),
                      encoding="utf-8") as gf:
                seen = json.load(gf)
            if ms > int(seen["series_dropped"]) or mt > int(seen["tail_lost"]):
                continue
        except (ValueError, KeyError, TypeError, OSError):
            continue
        if not (now - dt.timedelta(days=GUARD_CLEARANCE_DAYS) <= t <= now):
            continue
        if best is None or t > best[0]:
            best = (t, r)
    if best is None:
        return None
    rec = (load_state(out_dir) if state is None else state).get(aid)
    try:
        last = dt.datetime.fromisoformat(rec["last_refresh"]).astimezone(dt.timezone.utc)
    except (TypeError, KeyError, ValueError):
        last = None
    if last is not None and last >= best[0]:
        return None                       # spent: a rebuild passed after it was written
    return best[1]


def replace_final(candidate: str, final: str) -> None:
    """Move a candidate that passed the guard over the final. Retried for the Windows transient-handle
    race the way updater/blob.py's writers retry it; the last failure propagates (the caller then keeps
    the final it had)."""
    import time
    crawl_out.still("gus_dbw")
    for attempt in range(6):
        try:
            os.replace(candidate, final)
            return
        except PermissionError:
            if attempt == 5:
                raise
            time.sleep(0.2 * (2 ** attempt))


def quarantine_tail_parts(area_id, parts_root: str, refused_root: str, guard: dict,
                          when: dt.datetime | None = None) -> str:
    """Move a refused rebuild's tail parts OUT of the next rebuild's reach, with the guard's verdict
    beside them, and return where they went. Kept as evidence, not reused: the next sweep re-fetches
    the tail, and a stale year file left in parts/_refresh would be merged into a later rebuild."""
    stamp = (when or dt.datetime.now(dt.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    dest = os.path.join(refused_root, "area_%s" % area_id, stamp)
    os.makedirs(dest, exist_ok=True)
    for p in tail_parts_for_area(area_id, parts_root):
        os.replace(p, os.path.join(dest, os.path.basename(p)))
    man = os.path.join(parts_root, "area_%s" % area_id, SWEEP_FILE)
    if os.path.exists(man):                       # evidence: which sweep wrote the refused parts
        import shutil
        shutil.copy2(man, os.path.join(dest, SWEEP_FILE))
    with open(os.path.join(dest, "guard.json"), "w", encoding="utf-8") as f:
        json.dump(guard, f, indent=1, sort_keys=True, default=str)
    prune_refused(os.path.join(refused_root, "area_%s" % area_id))
    return dest


# A refused area stays due, so a persistent cause refuses it again on every pass. Each refusal
# moves a full tail sweep here, so the directory is CAPPED (R1937): the newest few refusals per
# area are kept as evidence, older ones are removed. Stamps are %Y%m%dT%H%M%SZ, so name order
# is time order.
REFUSED_KEEP_PER_AREA = 3
REFUSED_SUBDIR = os.path.join("parts", "_refresh_refused")


def prune_refused(area_dir: str, keep: int = REFUSED_KEEP_PER_AREA) -> int:
    """Remove all but the newest `keep` refusal folders of one area; return how many were removed."""
    import shutil
    try:
        stamps = sorted(e.name for e in os.scandir(area_dir) if e.is_dir())
    except FileNotFoundError:
        return 0
    old = stamps[:-keep] if keep > 0 else stamps
    for s in old:
        shutil.rmtree(os.path.join(area_dir, s))
    return len(old)


SWEEP_REFUSED_FILE = "_sweep_refused.json"


def note_sweep_refused(refused_root: str, area_id, sweep, problems: list,
                       when: dt.datetime | None = None) -> str:
    """Record that a rebuild was refused because the sweep's parts could not be trusted. Moves and
    deletes nothing (unlike quarantine_tail_parts): one small JSON beside the area's refusal folders,
    replaced by the next such refusal, so refused_still_due - and through it the digest - counts it."""
    d = os.path.join(refused_root, "area_%s" % area_id)
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, SWEEP_REFUSED_FILE)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"area": str(area_id), "sweep": sweep, "n_problems": len(problems),
                   "problems": list(problems)[:SWEEP_EXCLUDED_EXAMPLES],
                   "utc": (when or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")},
                  f, indent=1, sort_keys=True)
    replace_retrying(tmp, path)
    return path


def refused_still_due(out_dir: str = OUT) -> dict:
    """{area: newest refusal UTC datetime} for areas whose newest refusal is later than their last
    recorded refresh - the areas the guard is holding back now. For the digest (R1937)."""
    root = os.path.join(out_dir, REFUSED_SUBDIR)
    state = load_state(out_dir)
    out: dict = {}
    try:
        areas = [e for e in os.scandir(root) if e.is_dir() and e.name.startswith("area_")]
    except FileNotFoundError:
        return out
    for e in areas:
        stamps = []
        for s in os.scandir(e.path):
            try:
                stamps.append(dt.datetime.strptime(s.name, "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc))
            except ValueError:
                continue
        try:                                    # a manifest refusal (note_sweep_refused): no folder
            with open(os.path.join(e.path, SWEEP_REFUSED_FILE), encoding="utf-8") as f:
                t = dt.datetime.fromisoformat(json.load(f)["utc"])
            stamps.append(t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc))
        except FileNotFoundError:
            pass
        except (ValueError, KeyError, TypeError, OSError):
            stamps.append(dt.datetime.now(dt.timezone.utc))      # unreadable record: say refused
        if not stamps:
            continue
        aid, newest = e.name[len("area_"):], max(stamps)
        rec = state.get(aid)
        try:
            last = dt.datetime.fromisoformat(rec["last_refresh"]).astimezone(dt.timezone.utc)
        except (TypeError, KeyError, ValueError):
            last = None              # never refreshed (or unreadable): the refusal is current
        if last is None or newest > last:
            out[aid] = newest
    return out


# ----------------------------------------------------------------- the owed-publish record
# WHAT IS OWED. After a rebuild that passed the guard, the local final is ahead of what users are
# served (R2 before T0; after T0 the local store is the parquet store, but the served CSV is still
# derived from it). Nothing in this process publishes - by design (R1936): a crawler that uploads
# and derives would skip the writer gates, eat its crawl budget, and after T0 hold the single-writer
# lock for days. So the crawler only RECORDS the debt, and a separate publisher pays it.
#
# WHY NOT state.db's csv_desktop_owed / full_rederive_owed. Both are rows in data/_aqueduct/state.db,
# which is a LINEAGE pulled from R2 and pushed back around every updater pass: a row this crawler
# wrote between passes is wiped by the next --pull-state, and a crawler holding a connection to it
# makes pull-state's os.replace fail - the R406 30-hour fleet outage. They also hold CSV debts only,
# and this debt starts with the parquet.
#
# THE RECORD. One append-only JSON-lines file per side, each with ONE writer:
#   _publish_owed.jsonl  written ONLY by this crawler - one line per passed rebuild: area, the final's
#                        size and md5 (the exact bytes the guard passed), rows, the guard's counts;
#   _published.jsonl     written ONLY by the publisher (a later PR) - one line per area it published,
#                        naming the md5 it published.
# An area is owed while its newest owed md5 has no published line. A later rebuild of the same area
# appends a new md5, so it is owed again even if an older one was published. Lines are flushed and
# fsynced; a torn last line (a crash mid-append) is skipped and COUNTED, never silently.
OWED_FILE = "_publish_owed.jsonl"
PUBLISHED_FILE = "_published.jsonl"


def file_md5(path: str) -> str:
    import hashlib
    h = hashlib.md5()                                                   # noqa: S324 - content id
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _append_line(path: str, rec: dict) -> None:
    line = json.dumps(rec, sort_keys=True, default=str)
    with open(path, "a", encoding="utf-8") as f:
        f.write(line + "\n")
        f.flush()
        os.fsync(f.fileno())


def note_publish_owed(out_dir: str, area_id, final_path: str, guard: dict, rebuild: dict,
                      when: dt.datetime | None = None) -> dict:
    """Append the owed-publish record for a final that passed the guard; returns the record."""
    import pyarrow.parquet as _pq
    md = _pq.read_metadata(final_path)
    rec = {"area": str(area_id), "file": os.path.basename(final_path),
           "size": os.path.getsize(final_path), "md5": file_md5(final_path), "rows": md.num_rows,
           "rebuilt_utc": (when or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds"),
           "rows_before": rebuild.get("rows_before"), "rows_after": rebuild.get("rows_after"),
           "guard": {k: v for k, v in guard.items() if k != "reasons"}}
    _append_line(os.path.join(out_dir, OWED_FILE), rec)
    return rec


def _read_lines(path: str) -> tuple[list, int]:
    recs, bad = [], 0
    try:
        with open(path, encoding="utf-8") as f:
            for ln in f:
                if not ln.strip():
                    continue
                try:
                    r = json.loads(ln)
                except ValueError:
                    bad += 1
                    continue
                if isinstance(r, dict) and r.get("area") is not None and r.get("md5"):
                    recs.append(r)
                else:
                    bad += 1
    except FileNotFoundError:
        pass
    return recs, bad


def publish_summary(out_dir: str = OUT, now: dt.datetime | None = None) -> dict:
    """The owed/refused facts as one small JSON-able dict, for the daily digest. The digest runs on
    CI, where data/ is absent, so the workstation's guard beat (tools/guard_heartbeat.py) carries this
    dict and the digest renders it (R1938). Times are stored, not ages, so the reader ages them
    against its own clock. Raises on an unreadable record; the beat records that as `unreadable`."""
    now = now or dt.datetime.now(dt.timezone.utc)
    if not os.path.isdir(out_dir):
        return {"measured_utc": now.isoformat(timespec="seconds"), "dir_present": False}
    owed, bad = owed_areas(out_dir)
    refused = refused_still_due(out_dir)
    oldest_utc, oldest_area, unreadable_times = None, None, 0
    for a, r in owed.items():
        try:
            t = dt.datetime.fromisoformat(r["rebuilt_utc"])
            t = t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
        except (KeyError, TypeError, ValueError):
            unreadable_times += 1
            continue
        if oldest_utc is None or t < oldest_utc:
            oldest_utc, oldest_area = t, a
    newest_ref = max(refused.values()) if refused else None
    return {"measured_utc": now.isoformat(timespec="seconds"), "dir_present": True,
            "owed": len(owed), "oldest_owed_utc": oldest_utc.isoformat() if oldest_utc else None,
            "oldest_owed_area": oldest_area, "owed_time_unreadable": unreadable_times,
            "bad_lines": bad, "refused": len(refused),
            "refused_areas": sorted(refused, key=lambda x: (len(x), x))[:10],
            "newest_refusal_utc": newest_ref.isoformat() if newest_ref else None,
            "lists": lists_summary(out_dir), "pages_owed": owed_pages_summary(out_dir), "stopped": stopped(out_dir)}


def owed_pages_summary(out_dir: str) -> dict:
    pages = pages_owed(out_dir)
    dead = {n for names in no_answer_years(out_dir).values() for n in names}
    years = sorted({n.rsplit(":", 1)[0] for n in dead})
    pages = {k: r for k, r in pages.items() if k not in dead}
    first = sorted(pages, key=lambda k: pages[k]["first_utc"])
    return {"no_answer": len(years), "no_answer_eg": years[:5], "pages": len(pages), "areas": sorted({r["area"] for r in pages.values()}, key=lambda x: (len(x), x))[:10],
            "oldest_utc": pages[first[0]]["first_utc"] if first else None, "eg": first[:5]}


def owed_areas(out_dir: str = OUT) -> tuple[dict, int]:
    """({area: newest owed record} for every area not yet published at that md5, unreadable line count)."""
    owed, bad1 = _read_lines(os.path.join(out_dir, OWED_FILE))
    pub, bad2 = _read_lines(os.path.join(out_dir, PUBLISHED_FILE))
    newest: dict = {}
    for r in owed:                       # file order is append order: the last line per area wins
        newest[str(r["area"])] = r
    done = {(str(r["area"]), r["md5"]) for r in pub}
    return {a: r for a, r in newest.items() if (a, r["md5"]) not in done}, bad1 + bad2
