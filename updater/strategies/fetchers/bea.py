"""S2 fetcher - U.S. Bureau of Economic Analysis: refresh the stored dataset tree in place (v1, 2026-09-23).

WHAT CHANGED AND WHY. Until 2026-09-23 this fetcher refreshed ONE file, bea.parquet (NIPA +
NIUnderlyingDetail, 17,699 series), while 913,230 series are served from twelve dataset directories
that jobs/ingest_bea_full.py wrote once and nothing revisited (ledger R762/R766). Worse, every one
of bea.parquet's keys also sits in a subdirectory that sorts first, so the refreshed copy never
served. The registry always described the intended mechanism - read each group file's newest year,
re-pull recent years, merge back - and this is it.

SEVEN DATASETS ALWAYS HAD SOUND KEYS (see SOUND). A design review (ledger R1104) measured
566,894 of 913,230 keys COLLIDING across tables in Regional, InputOutput, MNE, ITA and GDPbyIndustry:
the key omitted the table, so one id held different values in different files and users downloaded a
patchwork. Each file of those five is refreshed from the day on which its keys name the table
(_bea_rekeyed.py; tools/publish_bea_regional.py writes them); until then it is left alone and named.

PER GROUP, under a RotationCycle (ok = every group refreshed since the last ok):
  * the stored file's profile - rows, newest year, EXACT duplicate rows, CONFLICTING (key, date)
    pairs. Conflicts refuse the merge (a sound dataset should hold none); exact duplicates collapse
    in the merge, so the shrink guard is set to exactly (rows - exact duplicates) / rows;
  * the year window: newest stored year - LOOKBACK_YEARS through next year (BEA's Year is a LIST,
    not a range: "2023,2027" returns only 2023 - measured). A group whose newest year is more than
    DISCONTINUED_YEARS old is skipped between yearly full re-pulls; every group is re-pulled with
    Year=ALL once a year (FULL_REPULL_DAYS), and on its FIRST cycle, so old revisions are not
    spliced under a newer vintage;
  * the fetch goes through the ingester's OWN parse (fetch_* in jobs/ingest_bea_full.py) with
    strict=True: a call that exhausts its retries raises instead of reading as an empty answer, and
    an empty answer for a window that starts inside the stored data is a failure too;
  * COVERAGE, AT CALL GRAIN (reviews R1106, R1109): a stored key with an observation inside the
    window that did not come back keeps the group owed IF ITS CALL RETURNED NOTHING - one
    silently-empty call cannot pass as "nothing new". A key missing from a call that DID answer
    (other keys of the same frequency / IIP type / country came back) is a series BEA sent no
    value for: measured 2026-09-23, IIP GoldReserveAssets:ChgPosXRate:A and
    StDebtSecAssets:ChgPosPrice:A come back with DataValue '' for every year, and the parse drops
    blanks. Owing those held the whole cycle open for ever. DECIDED: their STORED ROWS ARE KEPT
    (never-shrink; for these two, one row each, 2025 = 0.0) and served as last published. Each
    group's such series are named in the run log, with one summary line per pass - the log only:
    the digest does not print an ok row's note, and a note appended to the result broke health's
    deferral match (review R1116);
  * merge.merge_and_write (keep-new, never-shrink) REPORTS THE CHANGED KEYS - revisions included -
    and those, not the fetched keys, are returned as changed_keys: a revision-only pass is a change
    and reaches the served CSVs; the group is visited only if nothing failed.

bea.parquet is no longer written, and is kept (retiring it would be a deletion). _tree_frontier
still reports the whole served tree's newest observation; the run prints each dataset's.

REQUIRES BEA_API_KEY (environment, then .env); absent -> TransientError, never a silent no-op.
"""
from __future__ import annotations

import datetime as dt
import json
import os

import pyarrow as pa
import pyarrow.compute as pc

from ... import blob, config, merge
from ...errors import DefinitiveError, TransientError, raise_if_unit_timeout
from ..base import Result
from ._state_file import load_state
from . import _bea_rekeyed as rekeyed
from ._common import (CURSOR_CAP, Deadline, RotationCycle, Tally, api_key, cursors_from_table,
                      finalize, load_rotation, merge_cursor_map, rotate_after, save_rotation)

SOURCE = "bea"
DEDUP = ("series_key", "obs_date")
BUDGET_MIN = float(os.environ.get("AQUEDUCT_BEA_BUDGET_MIN", "35"))
# Years of overlap re-requested each run. BEA revises prior years on a normal schedule, so a
# window that starts exactly at the stored frontier would never see those corrections.
LOOKBACK_YEARS = 3
# THE DATASETS WHOSE KEYS WERE ALWAYS SOUND (bea design review R1104, 2026-09-23). The other five -
# Regional (`LineCode:GeoFips`), InputOutput (`Row|Col`), MNE, ITA (no frequency) and GDPbyIndustry
# (a dimension dropped) - had 566,894 keys whose values COLLIDE across tables. A file of theirs is
# refreshed when its keys have the new form, and only then: see _bea_rekeyed.py.
SOUND = ("NIPA", "NIUnderlyingDetail", "FixedAssets", "UnderlyingGDPbyIndustry", "IIP",
         "IntlServTrade", "IntlServSTA")
# Per-group refresh record (blob-routed): {"<Dataset>/<stem>.parquet": {"last_full": "YYYY-MM-DD"}}.
GROUP_STATE = "_group_refresh.json"
# {"<Dataset>/<stem>.parquet": {"id", "by", "at"}}: an edition without some of our numbers that a person accepted
# (tools/accept_edition.py writes it, this module only reads it).
ACCEPTED = "_accepted_editions.json"
# The way the answer is parsed. A group whose last full pull was made with another one gets a full pull again.
# 2 (2026-12-23): a cell with a mark is stored empty; version 1 (no "parser" on record) stored a 0.
PARSER = 2
# THE CHANGED KEYS OF A MERGE THAT NOBODY WAS TOLD ABOUT. A pass reports them when it returns; a pass that is killed or
# timed out after a merge did not, and the next merge of the same data finds no change: the old CSV would stay and nobody
# would owe it. So the keys of a group are written beside GROUP_STATE before its merge (every key of the answer; the
# changed ones after it), and "changed_in" of the group names the pass. The next pass reports them again, until state.db
# holds the build receipt of a pass that reported them. run_once writes it after that pass has booked its CSVs, and not
# when the CSV phase crashed before it had an id for the keys, or stopped at the time fence.
CHANGED_FILE = "_changed_keys.{}.json"
# Once a year a group is re-pulled with Year=ALL, so revisions older than the lookback are not
# spliced under a newer vintage for ever (review R1104, condition 4).
FULL_REPULL_DAYS = 365
# THE FIRST CYCLE IS Year=ALL (review R1106): the 2026-06-03 ingest is NOT a sound baseline -
# revisions older than any window already exist (IntlServSTA 1999 stored 631,208, BEA now
# 629,189), and a Year=ALL cycle costs about what a windowed one does (1,812 calls, ~21-24 min,
# measured). A group with no `last_full` on record is therefore due a full pull.
# A group whose newest stored year is this far behind is DISCONTINUED (NIPA holds tables ending in
# 1966): between yearly full re-pulls it is skipped, and it does not drag any window back.
DISCONTINUED_YEARS = 3


def current_vintage(unit):
    """None by design: BEA publishes no library-wide vintage or last-modified feed, so the
    cadence gates the fetch and merge dedup makes a re-pull harmless. A fabricated token would
    either freeze the source or make it re-pull for ever."""
    return None


def _tree_frontier(out_dir: str) -> dt.date | None:
    """Newest obs_date across the WHOLE bea tree — which is the store that actually serves.

    _resolve_bea opens `clean_full/bea/` as ONE dataset and exact-matches series_key, so the
    served store is every parquet under that directory: 591 per-dataset files from an earlier
    full ingest (67,445,770 rows / 913,230 series) PLUS the bea.parquet this fetcher writes
    (106,074 rows / 17,699 series). Taking the frontier from bea.parquet alone read
    2026-01-01 while the tree was already at 2026-04-01 — three months stale, from a file
    holding under 2% of the series.

    Too-early a start is only wasteful (merge dedups the overlap), so this was not losing
    data. But it is the wrong store: if the grouped file were ever AHEAD of the tree the
    window would begin after data the tree still lacks, and the gap would be silent.

    Uses per-file column STATISTICS, not a read: pulling 67.4M obs_date values to compute one
    max would cost more than the fetch it is sizing.

    R36 — THIS WALKED THE TREE WITH A RAW LOCAL GLOB, so it did nothing in the only place it
    matters. `glob.glob(out_dir/**)` and `pq.ParquetFile(path)` both address the local disk;
    under AQUEDUCT_BACKEND=r2 that directory does not exist on the runner, so the loop had
    nothing to iterate, `best` stayed None, and the caller fell back to the grouped
    bea.parquet — reinstating, silently and only in CI, the exact 2026-01-01-vs-2026-04-01
    staleness this function was written to remove. It looked correct in every local run,
    which is what let it survive: the local and blob paths resolve to the same file there.

    Both halves are now blob-routed. The listing must be RECURSIVE: bea is one of the stores
    that is not flat (clean_full/bea/<Dataset>/<Table>.parquet), and the default
    non-recursive listing returns [] for it — the same empty answer as a missing store.
    """
    best = None
    for rel in blob.list_parquets(out_dir, recursive=True):
        f = os.path.join(out_dir, rel)
        try:
            md = blob.read_metadata(f)
            idx = md.schema.names.index("obs_date") if "obs_date" in md.schema.names else None
            if idx is None:
                continue
            for rg in range(md.num_row_groups):
                st = md.row_group(rg).column(idx).statistics
                if st is None or st.max is None:
                    continue
                v = st.max
                v = v if isinstance(v, dt.date) else dt.date.fromisoformat(str(v)[:10])
                if best is None or v > best:
                    best = v
        except Exception:                                    # noqa: BLE001
            continue                                         # one unreadable file must not blind the rest
    return best


def _group_units(out_dir) -> list:
    """The refreshable units: every stored group file of a SOUND dataset, as
    '<Dataset>/<stem>.parquet'. Only files that exist - a table the manifest lists but the ingest
    never wrote has no served series to keep fresh."""
    units = []
    for rel in blob.list_parquets(out_dir, recursive=True):
        rel = rel.replace("\\", "/")
        parts = rel.split("/")
        if len(parts) == 2 and parts[0] in SOUND:
            units.append(rel)
    return sorted(units)


def _fetch(ig, M, rel, year) -> "pa.Table":
    """One group, through the ingester's own parse (jobs/ingest_bea_full.fetch_*), strict: a call
    that exhausts its retries raises instead of reading as an empty answer."""
    dataset, fname = rel.split("/")
    stem = fname[:-len(".parquet")]
    extra = None
    if dataset in ("NIPA", "NIUnderlyingDetail"):
        sk, ds, vs, ns = ig.fetch_table_freq(dataset, stem, year=year, strict=True)
    elif dataset == "FixedAssets":
        sk, ds, vs, ns = ig.fetch_fixedassets(stem, year=year, strict=True)
    elif dataset == "UnderlyingGDPbyIndustry":
        sk, ds, vs, ns = ig.fetch_under_gdpbyindustry(M, stem[1:], year=year, strict=True)
    elif dataset == "IIP":
        sk, ds, vs, ns, extra = ig.fetch_iip(M, year=year, strict=True)
    elif dataset == "IntlServTrade":
        sk, ds, vs, ns, extra = ig.fetch_intlservtrade(M, year=year, strict=True)
    elif dataset == "IntlServSTA":
        sk, ds, vs, ns, extra = ig.fetch_intlservsta(M, year=year, strict=True)
    else:
        raise ValueError(f"not a sound dataset: {dataset}")
    cols = {"series_key": pa.array(sk, pa.string()), "obs_date": pa.array(ds, pa.date32()),
            "value": pa.array(vs, pa.float64()), "value_note": pa.array(ns, pa.string())}
    if extra is not None:
        cols["time_series_id"] = pa.array(extra, pa.string())
    return ig.number_before_mark(pa.table(cols))


def _changed_path(out_dir, rel) -> str:
    return os.path.join(out_dir, CHANGED_FILE.format(rel.replace("/", ".")[:-len(".parquet")]))


def _receipt() -> "str | None":
    """The pass whose CSV bookings state.db holds (run_once, _record_build_receipt), or None when that cannot be read:
    then the keys are reported again, which costs a derive and loses nothing."""
    import sqlite3                                                   # noqa: PLC0415
    try:
        con = sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=5)
        try:
            r = con.execute("SELECT receipt FROM build_receipt WHERE source_id=? AND unit_id='_all'",
                            (SOURCE,)).fetchone()
        finally:
            con.close()
        return r[0] if r else None
    except sqlite3.Error as e:
        print(f"[{SOURCE}] no build receipt can be read ({type(e).__name__}): the changed keys of the pass before are "
              f"reported again, if it left any", flush=True)
        return None


def _left_over(out_dir, gstate, pass_id) -> dict:
    """{group: {key: date or None}} that an earlier pass changed and did not report; the groups then belong to pass_id."""
    done, out = None, {}
    waiting = [rel for rel, g in gstate.items() if isinstance(g, dict) and g.get("changed_in")]
    if waiting:
        done = _receipt()
    for rel in waiting:
        if gstate[rel]["changed_in"] == done:
            del gstate[rel]["changed_in"]
            continue
        try:
            out[rel] = dict(json.loads(blob.read_bytes(_changed_path(out_dir, rel)).decode("utf-8")))
        except (AttributeError, TypeError, ValueError):              # no file, or not ours: every key of the group
            out[rel] = dict.fromkeys(_stored_keys_since(os.path.join(out_dir, rel), 0))
        gstate[rel]["changed_in"] = pass_id
    return out


def _is_empty(path: str, cell: str) -> bool:
    """Is this stored cell, "<series key> <date>" as in a loss record, empty? A cell that is not there is not empty."""
    key, day = cell.rsplit(" ", 1)
    t = blob.read_table(path, columns=["series_key", "obs_date", "value"])
    return any(k == key and str(d) == day and v is None for k, d, v in zip(
        *(t.column(c).to_pylist() for c in ("series_key", "obs_date", "value"))))


def _numbers(tbl) -> "pa.Table":
    """The rows with a number: what a cursor, a newest date or a new series may be read from."""
    return tbl.filter(pc.is_valid(tbl.column("value")))


def _without_new_marked_keys(tbl, stored: set) -> "pa.Table":
    """tbl without the empty rows of a series that has no number, neither stored nor in this answer. A cell that BEA
    marks replaces the number that we hold for it; it must not create a series of empty cells that no page lists."""
    known = stored | set(_numbers(tbl).column("series_key").to_pylist())
    keep = [v is not None or k in known
            for k, v in zip(tbl.column("series_key").to_pylist(), tbl.column("value").to_pylist())]
    return tbl if all(keep) else tbl.filter(pa.array(keep, pa.bool_()))


# A LIMIT ON NUMBERS THAT BECOME EMPTY IN ONE PASS. BEA can withdraw a few cells in a release. Many at once mean that the
# answer or the parser changed: the group is refused, its stored rows stay, and the unit says so.
# STORED ZEROS ARE JUDGED APART: they have no limit. The old parser stored a 0 where BEA printed a 0 beside a mark, so the
# first pass with this parser must empty many of them; a limit would refuse exactly the repair. The run log gives their count.
# A LARGER LOSS THAT A PERSON ACCEPTED AS WITHDRAWN goes through by an entry in updater/bea_withdrawals.yaml, not by a wider
# limit. The entry names exactly these cells (count and hash) and is good for one loss.
# EVERY accepted loss, and the count of the stored zeros, goes to state.db (values_withdrawn): health and the daily mail
# show it.
EMPTIED_FREE = 5                 # this many numbers other than 0 of a group are always accepted
EMPTIED_MAX_SHARE = 0.01         # above that: at most this share of the stored numbers other than 0 that the answer covers
WITHDRAWALS_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                                "bea_withdrawals.yaml")
WITHDRAWAL_MAX_DAYS = 7
_WITHDRAWAL_KEYS = ("group", "cells", "cells_sha256", "reason_quote", "reason_url", "by", "acked_utc", "expires_utc")
EMPTIED_KEPT_DAYS = 30           # a group's record of its accepted losses stays in GROUP_STATE this long (longer than
                                 # WITHDRAWAL_MAX_DAYS: an entry that was used is known while it is valid)


def _withdrawals(today, path=None) -> tuple:
    """({group: entry} valid today, None), or ({}, why): updater/withdrawals.py, for the groups of the refreshed datasets."""
    import re                                                        # noqa: PLC0415
    from ... import withdrawals                                      # noqa: PLC0415
    return withdrawals.load(
        today, path or WITHDRAWALS_FILE,
        lambda g: re.fullmatch(r"[A-Za-z0-9]+/[A-Za-z0-9_-]+\.parquet", g) is not None and g.split("/")[0] in SOUND + rekeyed.SETS,
        "'<Dataset>/<stem>.parquet' of a refreshed dataset")


def _emptied(path, tbl) -> dict:
    """What a merge of `tbl` does to stored numbers: covered = stored numbers other than 0 at a (key, date) of the answer;
    zeros and nonzero = the stored zeros and the other numbers that the answer marks as empty; sample = a few of the
    latter; sha256 = the hash of all of the latter (None without one), see bea_withdrawals.yaml; zero_cell = one of the
    zeros (None without one)."""
    import hashlib                                                   # noqa: PLC0415
    import duckdb                                                    # noqa: PLC0415
    copy = blob.local_copy(path)
    if copy is None:
        raise FileNotFoundError(path)
    try:
        con = duckdb.connect()
        try:
            f = copy[0].replace("\\", "/").replace("'", "''")
            con.register("answer", tbl.select(["series_key", "obs_date", "value"]))
            con.execute(
                f"CREATE TEMP TABLE hit AS SELECT s.series_key AS k, s.obs_date AS d, any_value(s.value) AS old, "
                f"bool_and(a.value IS NULL) AS gone FROM read_parquet('{f}') s JOIN answer a "
                f"ON s.series_key = a.series_key AND s.obs_date = a.obs_date "
                f"WHERE s.value IS NOT NULL GROUP BY 1, 2")
            covered, zeros, nonzero, zero_cell = con.execute(
                "SELECT count(*) FILTER (WHERE old <> 0), count(*) FILTER (WHERE gone AND old = 0), "
                "count(*) FILTER (WHERE gone AND old <> 0), "
                "min(k || ' ' || CAST(d AS VARCHAR)) FILTER (WHERE gone AND old = 0) FROM hit").fetchone()
            cells = sorted(f"{k} {d}" for k, d in con.execute(
                "SELECT k, d FROM hit WHERE gone AND old <> 0").fetchall())
        finally:
            con.interrupt()
            con.close()
    finally:
        if copy[1]:
            try:
                os.remove(copy[0])
            except OSError:
                pass
    return {"covered": int(covered), "zeros": int(zeros), "nonzero": int(nonzero), "sample": cells[:5],
            "zero_cell": zero_cell,
            "sha256": hashlib.sha256("\n".join(cells).encode("utf-8")).hexdigest() if cells else None}


def _stored_profile(path) -> dict:
    """rows, newest year, EXACT duplicate rows, CONFLICTING (key, date) pairs - by DuckDB over one
    local copy (blob-routed). Measured by the review: 54 files of the sound datasets carry exact
    duplicates (NIPA 32, NIUnderlyingDetail 11, FixedAssets 11; worst 16.6%), which the merge
    collapses - past the default 97% shrink guard."""
    import duckdb                                                    # noqa: PLC0415
    copy = blob.local_copy(path)
    if copy is None:
        raise FileNotFoundError(path)
    try:
        con = duckdb.connect()
        try:
            f = copy[0].replace("\\", "/").replace("'", "''")
            rows, mx, kdv, kd = con.execute(
                f"SELECT count(*), max(obs_date), "
                f"count(DISTINCT (series_key, obs_date, value)), "
                f"count(DISTINCT (series_key, obs_date)) FROM read_parquet('{f}')").fetchone()
        finally:
            con.interrupt()
            con.close()
    finally:
        if copy[1]:
            try:
                os.remove(copy[0])
            except OSError:
                pass
    return {"rows": int(rows), "max_year": mx.year if mx else None,
            "exact_dups": int(rows) - int(kdv), "conflicts": int(kdv) - int(kd)}


def _stored_keys_since(path, year) -> set:
    """Distinct stored series_keys with an observation in `year` or later - what a correct fetch of
    that window must bring back (review R1106: a strict call cannot see an empty answer the API
    phrased as an unknown error, but a missing key can be counted)."""
    import duckdb                                                    # noqa: PLC0415
    copy = blob.local_copy(path)
    if copy is None:
        raise FileNotFoundError(path)
    try:
        con = duckdb.connect()
        try:
            f = copy[0].replace("\\", "/").replace("'", "''")
            return {r[0] for r in con.execute(
                f"SELECT DISTINCT series_key FROM read_parquet('{f}') "
                f"WHERE year(obs_date) >= {int(year)}").fetchall()}
        finally:
            con.interrupt()
            con.close()
    finally:
        if copy[1]:
            try:
                os.remove(copy[0])
            except OSError:
                pass


def _call_unit(dataset: str, key: str) -> str:
    """The ONE BEA call a stored key comes from, read off the key the ingester built
    (jobs/ingest_bea_full.fetch_*): a frequency for NIPA / NIUnderlyingDetail /
    UnderlyingGDPbyIndustry ('code:fr', 'Ttid:ind:fr'), a TypeOfInvestment for IIP
    ('type:comp:fr'), a country for IntlServTrade / IntlServSTA ('...:country'), and the one
    table call for FixedAssets."""
    parts = key.split(":")
    if dataset == "IIP":
        return parts[0]
    if dataset == "FixedAssets":
        return ""
    return parts[-1]


def _uncovered(dataset: str, missing: set, fetched_keys) -> tuple[set, set]:
    """Split the stored keys that did not come back into (owed, dropped).

    The coverage check exists to catch a CALL that failed while reading as an empty answer
    (R1106 P1). A call that returned other keys demonstrably succeeded, so a key missing from it
    is a series BEA sent no value for - measured in the dry run of 2026-09-23: IIP
    GoldReserveAssets:ChgPosXRate:A and StDebtSecAssets:ChgPosPrice:A, each one stored row (2025,
    0.0), come back in calls that answered the rest of their type, with DataValue '' for every year,
    which the parse drops. Owing those for ever kept IIP out of every cycle. never-shrink keeps their
    stored rows either way."""
    answered = {_call_unit(dataset, k) for k in fetched_keys}
    owed = {k for k in missing if _call_unit(dataset, k) not in answered}
    return owed, missing - owed


# A table BEA has taken off its own list. Measured 2026-12-03 (F:/work/econ_finish/bea_t20900/probe_out.txt):
# NIPA T20900 answers APIErrorCode 201 "Data for this table and frequency are not currently available" for
# A, Q and M and for an explicit year list, while GetParameterValues(NIPA, TableName) lists 252 tables and
# T20900 is not one of them; control T10101 returns 2,400 rows and a bogus table answers a DIFFERENT 201
# ("Invalid TableName"). The empty answer was booked transient on every pass (24 runs since 2026-10-13),
# so bea could never read ok. A group whose table is absent from BEA's LIVE list is now a named skip:
# stored rows kept, not an attempt, visited for this rotation cycle and asked again in the NEXT cycle (if
# BEA lists it again it is fetched again). BEA's own text says "check BEA's release schedule", so this may
# be a hold rather than a removal: nothing calls the table discontinued.
_TABLE_DATASETS = ("NIPA", "NIUnderlyingDetail", "FixedAssets")
_LIVE_LIST_MIN = 50          # a list shorter than this is not believed (fail closed: stay transient)
# The list is believed only when it names at least this share of the dataset's STORED tables (review
# VERDICT F1): if BEA renamed the id field, _pk falls back to the first string (the Description), the
# 252 descriptions pass the length guard, and every listed table would read as unlisted - silently
# skipping real failures every cycle. A real list names nearly every stored table.
_LIVE_LIST_COVERAGE = 0.90


def _live_tables(ig, dataset: str, cache: dict, stored: "set[str] | None" = None):
    """BEA's CURRENT TableName list for one dataset, or None when it cannot be told. Cached per pass.
    `stored`: the dataset's stored table names (upper-case); the list must contain at least
    _LIVE_LIST_COVERAGE of them, else it is not believed."""
    if dataset in cache:
        return cache[dataset]
    names = None
    try:
        ig._rate_limit_acquire()
        r = ig._session().get(ig.API, params={"UserID": ig.KEY, "method": "GetParameterValues",
                                               "ResultFormat": "JSON", "datasetname": dataset,
                                               "ParameterName": "TableName"}, timeout=240)
        if r.status_code == 200:
            res = r.json().get("BEAAPI", {}).get("Results", {})
            if isinstance(res, list):
                res = res[0] if res else {}
            pv = res.get("ParamValue") if isinstance(res, dict) else None
            if isinstance(pv, list):
                got = {str(k).upper() for k in ig._keys(pv)}
                names = got if len(got) >= _LIVE_LIST_MIN else None
                if names is not None and stored:
                    if len(stored & names) < _LIVE_LIST_COVERAGE * len(stored):
                        names = None
    except Exception as e:                                   # noqa: BLE001 - cannot tell = None
        raise_if_unit_timeout(e)
        names = None
    cache[dataset] = names
    return names


def _unlisted(ig, rel: str, cache: dict, units=()) -> bool:
    """True only when BEA's live list was read, is believed, and does NOT contain this group's table."""
    dataset, fname = rel.split("/")[0], rel.split("/")[-1]
    if dataset not in _TABLE_DATASETS:
        return False
    stored = {u.split("/")[-1][:-len(".parquet")].upper() for u in units
              if u.split("/")[0] == dataset and u.endswith(".parquet")}
    names = _live_tables(ig, dataset, cache, stored or None)
    return names is not None and fname[:-len(".parquet")].upper() not in names


def update(unit, since) -> Result:
    """v1 (2026-09-23): refresh every stored group of the seven SOUND datasets, and every file of the other five
    that has the new keys (_bea_rekeyed.py), in place, under a RotationCycle. The bea.parquet loop that wrote a
    shadowed copy is retired (every one of its 17,699 keys is also in a subdirectory, and the subdirectory sorts first, so it never served)."""
    key = api_key("BEA_API_KEY")
    if not key:
        raise TransientError(
            f"{SOURCE}: BEA_API_KEY is not set (checked the environment and .env), so nothing "
            f"can be fetched. Existing data kept.")
    os.environ.setdefault("BEA_API_KEY", key)
    from jobs import ingest_bea_full as ig                   # rate limiter + parser + keys

    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    try:
        M = ig.load_manifest()
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"{SOURCE}: BEA parameter manifest unavailable: {e!r}") from e

    units = _group_units(out_dir)
    if not units:
        raise TransientError(f"{SOURCE}: no group file of a sound dataset is visible under "
                             f"{out_dir} - the store is unreachable, not current")
    gstate = load_state(out_dir, GROUP_STATE, SOURCE)
    new_form, old_form = rekeyed.units(out_dir)
    units = sorted(units + new_form)
    new_form = set(new_form)

    def _save_gstate():
        blob.write_bytes_atomic(os.path.join(out_dir, GROUP_STATE),
                                json.dumps(gstate, indent=1, sort_keys=True)
                                .encode("utf-8"))

    tally = Tally()
    dl = Deadline(minutes=BUDGET_MIN)
    today = dt.date.today()
    cycle = RotationCycle(out_dir, units)
    old_parser = [u for u in units if (gstate.get(u) or {}).get("last_full") and gstate[u].get("parser") != PARSER]
    if any(cycle.done(u) for u in old_parser):
        cycle.forget(old_parser)             # refreshed this cycle, but with the old parser
    ready = (getattr(unit, "config", None) or {}).get("release_ready_utc")     # updater/release_calendar.py; None: no calendar was read
    if ready and cycle.forget_if_started_before(dt.datetime.fromisoformat(ready)):
        print(f"[{SOURCE}] BEA released new data after this cycle began: every group is asked again", flush=True)
    cursors: dict[str, str] = {}
    changed: dict[str, str | None] = {}      # merge-measured: {series_key: newest changed date}
    pass_id = dt.datetime.now(dt.timezone.utc).isoformat()
    left = _left_over(out_dir, gstate, pass_id)
    for ks in left.values():
        for k, d in ks.items():
            if k not in changed or (d or "") > (changed[k] or ""):
                changed[k] = d
    if left:
        _save_gstate()
        print(f"[{SOURCE}] {len(changed):,} changed series of {len(left)} group(s) are reported again: the pass that "
              f"merged them did not come to its end", flush=True)

    def _note_changed(rel, keys) -> None:
        """Owe the CSVs of `keys` and of what an earlier pass left of this group."""
        keys = {**left.get(rel, {}), **keys}
        if keys:
            blob.write_bytes_atomic(_changed_path(out_dir, rel), json.dumps(keys).encode("utf-8"))
            gstate[rel]["changed_in"] = pass_id
        else:
            gstate[rel].pop("changed_in", None)
    no_value: list[str] = []                 # 'group:key' BEA sent no value for in an answered call
    marked_cells = 0                         # cells that BEA prints with a mark and no number, merged as empty
    emptied: list[str] = []                  # stored numbers other than 0 that BEA now marks, in merged groups
    emptied_n = 0
    emptied_zeros = 0                        # stored zeros that BEA marks: not zeros
    withdrawals, bad_withdrawals = _withdrawals(today)
    if bad_withdrawals:
        print(f"[{SOURCE}] updater/bea_withdrawals.yaml is VOID: {bad_withdrawals}; no entry of it counts", flush=True)
    marks_with_number = ig.STATS["mark_with_number"]
    asked = rekeyed.Pass(ig, M, today)
    same_edition = 0                         # files of the new form whose edition at BEA is the one that we loaded
    kept_absent: list[str] = []              # stored numbers that a whole answer does not have, kept
    new_series: dict[str, int] = {}          # file -> its keys that the store did not have
    raw = blob.read_bytes(os.path.join(out_dir, ACCEPTED))
    accepted = json.loads(raw.decode("utf-8")) if raw else {}

    def _refuse_edition(rel, r):
        tally.transient_unit(f"{rel}: refused - the new edition has no row for {r['n']:,} of {r['of']:,} stored numbers, "
                             f"e.g. {r['sample']}; a person must look, stored rows kept")
    discontinued = 0
    unlisted: list[str] = []                 # groups whose table BEA's live list no longer names
    live_lists: dict = {}                    # dataset -> live TableName set (or None), per pass
    total = 0
    frontier_by_ds: dict[str, str] = {}
    order = rotate_after(units, load_rotation(out_dir))     # fixed now: save_rotation moves the bookmark
    # THE HARD LIMIT ENDS THE PASS. Every `except Exception` of this loop asks for it first, before the group is booked as
    # failed: the merged groups have their keys on record, and the next pass reports them.
    for rel in order:
        raise_if_unit_timeout()
        if cycle.done(rel):
            # refreshed this cycle: no work owed (R1105 P1); its rows still count (AR-123)
            total += blob.row_count(os.path.join(out_dir, rel))
            continue
        if dl.spent():
            n = cycle.defer_unvisited(tally, label=lambda u: f"{u} (budget {BUDGET_MIN:.0f} min)")
            print(f"[{SOURCE}] budget of {BUDGET_MIN:.0f} min spent; {n} group(s) not yet "
                  f"refreshed this cycle", flush=True)
            # Every group this pass did not reach still holds its rows: count them, or obs (served
            # as obs_count) drops on every budget-stopped pass (AR-124 P7, found here as R1109 P9).
            for rest in order[order.index(rel):]:
                total += blob.row_count(os.path.join(out_dir, rest))
            break
        save_rotation(out_dir, rel)
        path = os.path.join(out_dir, rel)
        cycle.begin(rel)                     # a raise or kill inside it counts (AR-127 P5)
        fails_before = cycle.failures(tally)
        if rel in new_form:
            try:
                same = asked.nothing_new(rel, gstate.get(rel) or {})
                refused = (gstate.get(rel) or {}).get("refused")
                refused = refused if (refused and refused["edition"] and refused["edition"] == asked.edition(rel)
                                      and (accepted.get(rel) or {}).get("id") != refused["id"]) else None
            except Exception as e:                           # noqa: BLE001
                raise_if_unit_timeout(e)
                tally.transient_unit(f"{rel}: BEA did not say which edition it has - {type(e).__name__}: {str(e)[:140]}")
                total += blob.row_count(path)
                cycle.visit(rel, failed=True)
                continue
            if refused:                                      # the same edition as before, and nobody accepted it: not loaded again
                _refuse_edition(rel, refused)
                total += blob.row_count(path)
                cycle.visit(rel, failed=True)
                continue
            if same:
                if gstate.get(rel, {}).pop("refused", None):  # BEA is back at the edition that we hold
                    _save_gstate()
                same_edition += 1
                total += blob.row_count(path)
                cycle.visit(rel)
                continue
        try:
            prof = _stored_profile(path)
        except Exception as e:                               # noqa: BLE001
            raise_if_unit_timeout(e)
            tally.transient_unit(f"{rel}: stored group unreadable - {type(e).__name__}: {e}")
            cycle.visit(rel, failed=True)
            continue
        if prof["conflicts"]:
            # A sound dataset should hold none; a merge would silently pick one value per pair.
            tally.structural_unit(f"{rel}: {prof['conflicts']:,} (key, date) pair(s) with "
                                  f"different values in the stored file - not merged")
            total += prof["rows"]
            cycle.visit(rel, failed=True)
            continue
        g = gstate.setdefault(rel, {"last_full": None})
        full_due = (g.get("last_full") is None or g.get("parser") != PARSER or
                    (today - dt.date.fromisoformat(g["last_full"])).days >= FULL_REPULL_DAYS)
        if rel in new_form and asked.whole(rel):
            full_due = True
        mx = prof["max_year"]
        if not full_due and (mx is None or mx < today.year - DISCONTINUED_YEARS):
            # NOT tallied: a skip is not an attempt, and counting it empty tripped finalize's
            # all-empty guard on a clean pass (review R1106, P3)
            discontinued += 1
            total += prof["rows"]
            cycle.visit(rel)
            continue
        if full_due or mx is None:
            year = "ALL"
            start = None
        else:
            start = mx - LOOKBACK_YEARS
            # BEA's Year is a LIST, not a range (measured, see the old loop's note in git history)
            year = ",".join(str(y) for y in range(start, today.year + 2))
        try:
            tbl = asked.fetch(rel, year, g) if rel in new_form else _fetch(ig, M, rel, year)
        except Exception as e:                               # noqa: BLE001
            raise_if_unit_timeout(e)
            tally.transient_unit(f"{rel}: fetch failed - {type(e).__name__}: {str(e)[:140]}")
            total += prof["rows"]
            cycle.visit(rel, failed=True)
            continue
        raise_if_unit_timeout()
        if tbl.num_rows == 0 and _unlisted(ig, rel, live_lists, units):
            # BEA has taken this table off its own list (see _live_tables): not an attempt, not a
            # failure, stored rows kept; asked again in the next rotation cycle.
            unlisted.append(rel)
            total += prof["rows"]
            cycle.visit(rel)
            continue
        if tbl.num_rows == 0:
            # The window starts inside the stored data, so a correct answer is never empty: an
            # empty one is a failure the strict call did not see (an unknown API error reads as
            # 'no data'), never a quiet group (review R1104, condition 3).
            tally.transient_unit(f"{rel}: 0 rows for Year={year[:40]} although the store holds "
                                 f"data through {mx}")
            total += prof["rows"]
            cycle.visit(rel, failed=True)
            continue
        since_year = start if start is not None else (mx - LOOKBACK_YEARS if mx else None)
        try:
            owed_keys = _stored_keys_since(path, since_year) if since_year is not None else set()
            all_stored = _stored_keys_since(path, 0) if tbl.column("value").null_count else set()
        except Exception as e:                               # noqa: BLE001
            raise_if_unit_timeout(e)
            tally.transient_unit(f"{rel}: coverage check could not read the store - {e!r}")
            total += prof["rows"]
            cycle.visit(rel, failed=True)
            continue
        fetched_keys = set(tbl.column("series_key").to_pylist())
        accepts = False
        if rel in new_form:
            missing, dropped = set(), set()
            try:
                gone, gone_cells = rekeyed.absent(path, tbl, start or 0)
            except Exception as e:                           # noqa: BLE001
                raise_if_unit_timeout(e)
                tally.transient_unit(f"{rel}: the comparison with the stored file could not read the store - {e!r}")
                total += prof["rows"]
                cycle.visit(rel, failed=True)
                continue
            if gone["n"] > max(EMPTIED_FREE, EMPTIED_MAX_SHARE * gone["of"]):
                yes = accepted.get(rel) or {}
                if yes.get("id") != gone["id"]:
                    g["refused"] = {**gone, "edition": asked.edition(rel),
                                    "since": (g.get("refused") or {}).get("since") or today.isoformat()}
                    _save_gstate()
                    _refuse_edition(rel, gone)
                    total += prof["rows"]
                    cycle.visit(rel, failed=True)
                    continue
                accepts = True
                print(f"[{SOURCE}] {rel}: BEA's new edition without {gone['n']:,} of our numbers was accepted by {yes['by']}, "
                      f"{yes['at'][:10]}; they stay as last published", flush=True)
            if gone["n"]:
                kept_absent.append(f"{rel}: {gone['n']:,}, e.g. {gone['sample']}")
        else:
            missing, dropped = _uncovered(rel.split("/")[0], owed_keys - fetched_keys, fetched_keys)
        if dropped:
            # BEA SENT NO VALUE for these (a blank DataValue, or no row) in a call that answered -
            # it has not necessarily stopped publishing them (review AR-130: the two IIP series
            # still come back, blank). Stored rows kept; counted into the run's note below.
            no_value.extend(f"{rel}:{k}" for k in sorted(dropped))
            print(f"[{SOURCE}] {rel}: BEA sent no value for {len(dropped):,} stored series in calls "
                  f"that answered (stored rows kept), e.g. {sorted(dropped)[:3]}", flush=True)
        if tbl.column("value").null_count:
            tbl = _without_new_marked_keys(tbl, all_stored)
        if rel in new_form and (n_new := len(set(tbl.column("series_key").to_pylist()) - (all_stored or _stored_keys_since(path, 0)))):
            new_series[rel] = n_new
        numbers = _numbers(tbl)
        lost = None
        if numbers.num_rows < tbl.num_rows:
            try:
                lost = _emptied(path, tbl)
            except Exception as e:                           # noqa: BLE001
                raise_if_unit_timeout(e)
                tally.transient_unit(f"{rel}: the check of marked cells could not read the store - {e!r}")
                total += prof["rows"]
                cycle.visit(rel, failed=True)
                continue
        # A LOSS WITHOUT "merged" is from a pass that was killed. If this pass does not find the same loss again, the store
        # says what happened: the cell is empty = that merge was done (and its entry is used); else it never happened.
        # The zero_cell decides between two losses of zeros only: a cell that a done merge made empty is in no later loss.
        now_lost = (lost["sha256"], lost["zeros"], lost["zero_cell"]) if lost else (None, 0, None)
        if any(not x.get("merged") and (x["sha256"], x["zeros"], x["zero_cell"]) != now_lost for x in g.get("emptied") or []):
            try:
                kept = []
                for x in g["emptied"]:
                    if x.get("merged") or (x["sha256"], x["zeros"], x["zero_cell"]) == now_lost:
                        kept.append(x)
                    elif _is_empty(path, x["sample"][0] if x["sample"] else x["zero_cell"]):
                        kept.append({**x, "merged": True})
            except Exception as e:                           # noqa: BLE001
                raise_if_unit_timeout(e)
                tally.transient_unit(f"{rel}: the check of an earlier loss could not read the store - {e!r}")
                total += prof["rows"]
                cycle.visit(rel, failed=True)
                continue
            g["emptied"] = kept
            _save_gstate()
        if lost:
            allowed = withdrawals.get(rel)
            over = lost["nonzero"] > max(EMPTIED_FREE, EMPTIED_MAX_SHARE * lost["covered"])
            if not allowed:
                why = "no valid entry in updater/bea_withdrawals.yaml"
            elif (allowed["cells"], allowed["sha256"]) != (lost["nonzero"], lost["sha256"]):
                why = f"the entry in bea_withdrawals.yaml is for {allowed['cells']:,} other cell(s)"
            elif any(x.get("by_entry") and x.get("merged") and x.get("sha256") == lost["sha256"]
                     for x in g.get("emptied") or []):
                why = "the entry in bea_withdrawals.yaml was used already"
            else:
                why = None
            if over and why:
                print(f"[{SOURCE}] {rel}: refused; for an entry in updater/bea_withdrawals.yaml, after a person has looked: "
                      f"cells {lost['nonzero']}, cells_sha256 {lost['sha256']}, e.g. {lost['sample']}", flush=True)
                # partial, not structural: finalize RAISES on a structural unit, and the CSVs of the groups that this
                # pass did merge would not be written
                tally.transient_unit(
                    f"{rel}: refused - {lost['nonzero']:,} of {lost['covered']:,} stored numbers other than 0 would "
                    f"become empty (limit {EMPTIED_MAX_SHARE:.0%} or {EMPTIED_FREE}; {why}), stored rows kept")
                total += prof["rows"]
                cycle.visit(rel, failed=True)
                continue
        marked_cells += tbl.num_rows - numbers.num_rows
        loss = None
        if lost and (lost["nonzero"] or lost["zeros"]):
            # ON RECORD BEFORE THE MERGE: a pass that is killed after the merge must not lose it (a later pass finds the
            # cells empty and counts nothing). Taken back when the merge refuses. "merged" is set and saved directly after
            # the merge: a record without it, of the same loss, is from a pass that was killed before its merge, and this
            # one takes its place.
            loss = {"noted_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "cells": lost["nonzero"],
                    "zeros": lost["zeros"], "covered": lost["covered"], "sample": lost["sample"], "sha256": lost["sha256"],
                    "zero_cell": lost["zero_cell"],
                    "by_entry": over, "merged": False,
                    "allowed_by": (f"accepted by a person as withdrawn ({allowed['by']}, {allowed['acked']}, "
                                   f"bea_withdrawals.yaml)" if over else "within the limit, no person looked")}
            g["emptied"] = [x for x in g.get("emptied") or [] if x.get("merged")
                            or (x["sha256"], x["zeros"], x["zero_cell"]) != now_lost] + [loss]
        _note_changed(rel, dict.fromkeys(tbl.column("series_key").to_pylist()))
        _save_gstate()                                       # the loss and the keys are on record before the merge
        ratio = ((prof["rows"] - prof["exact_dups"]) / prof["rows"]) if prof["exact_dups"] else 0.97
        try:
            n, md, ch = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP,
                                              min_ratio=min(0.97, ratio), report_changed_keys=True,
                                              changed_keys_cap=max(tbl.num_rows, 1), own_guard=True)
        except Exception as e:                               # noqa: BLE001
            raise_if_unit_timeout(e)                         # the keys and the loss stay on record, as after a kill
            if isinstance(e, (DefinitiveError, ValueError)):
                tally.structural_unit(f"{rel}: merge refused - {str(e)[:160]}")
                if loss is not None:
                    g["emptied"].remove(loss)
                _note_changed(rel, {})                       # a refusal publishes nothing: only what was left before
                _save_gstate()
            else:
                # It may have published (a PUT that succeeded and answered with an error): the full list of keys and the
                # loss stay on record, as after a kill.
                tally.structural_unit(f"{rel}: merge did not end - {type(e).__name__}: {str(e)[:140]}")
            total += prof["rows"]
            cycle.visit(rel, failed=True)
            continue
        if loss is not None:
            loss["merged"] = True
            _save_gstate()                                   # first of all: the entry is used now
        if lost:
            emptied_zeros += lost["zeros"]
        if loss is not None:
            emptied_n += lost["nonzero"]
            emptied.extend(f"{rel}:{s}" for s in lost["sample"])
        total += n
        newest_number = cursors_from_table(numbers, cap=0) if tbl.num_rows > numbers.num_rows else None
        dates = {}
        for k, d in ch.items():
            ds_ = str(d) if d is not None else None
            if newest_number is not None and ds_ is not None:
                # the date that we report for a changed series is one that has a number
                newest = newest_number.get(k)
                ds_ = min(ds_, str(newest)) if newest is not None else None
            dates[k] = ds_
            if k not in changed or (ds_ is not None and ds_ > (changed[k] or "")):
                changed[k] = ds_
        _note_changed(rel, dates)
        # the COUNT OF CHANGED SERIES is this group's change, revisions included (R1106, P4)
        tally.added_unit(len(ch), rel)
        if missing:
            # merged what came back (never-shrink keeps the rest), but the group stays OWED
            tally.transient_unit(f"{rel}: coverage - {len(missing):,} stored key(s) with data since "
                                 f"{since_year} did not come back (e.g. {sorted(missing)[:3]})")
        merge_cursor_map(cursors, cursors_from_table(numbers, cap=CURSOR_CAP), cap=CURSOR_CAP)
        if year == "ALL":
            g["last_full"], g["parser"] = today.isoformat(), PARSER
        if rel in new_form:
            asked.loaded(rel, g)
            g.pop("refused", None)
            if accepts:
                rekeyed.know(path, gone_cells)
        _save_gstate()
        ds_name = rel.split("/")[0]
        if md and str(md) > frontier_by_ds.get(ds_name, ""):
            frontier_by_ds[ds_name] = str(md)
        cycle.visit(rel, failed=cycle.failures(tally) > fails_before)
    asked.close()
    cycle.close_if_complete(tally)
    if frontier_by_ds:
        print(f"[{SOURCE}] newest merged per dataset this pass: "
              + ", ".join(f"{k} {v}" for k, v in sorted(frontier_by_ds.items())), flush=True)
    if old_form:
        by_set = {s: sum(1 for x in old_form if x.startswith(s + "/")) for s in rekeyed.SETS}
        why = "their keys still have the old form" if rekeyed.cutover.mark_is_here() else "they wait for the switch to our own server"
        print(f"[{SOURCE}] NOT refreshed, {why} (old keys collide across tables, R1104): "
              + ", ".join(f"{s} {n} file(s)" for s, n in by_set.items() if n), flush=True)
    if same_edition:
        print(f"[{SOURCE}] {same_edition} file(s): BEA was asked and has the edition that we hold, or the next question to "
              f"the service is not due", flush=True)
    if kept_absent:
        print(f"[{SOURCE}] {len(kept_absent)} file(s) hold numbers that BEA's new edition does not have (kept as last "
              f"published): {kept_absent[:5]}", flush=True)
    if new_series:
        print(f"[{SOURCE}] {sum(new_series.values()):,} series of {len(new_series)} file(s) are new at BEA. They are in the store; "
              f"without a catalogue row nobody can find them: {dict(list(new_series.items())[:5])}", flush=True)
    # The frontier of the WHOLE served tree, for the reason _tree_frontier gives.
    if discontinued:
        print(f"[{SOURCE}] {discontinued} discontinued group(s) skipped until their yearly full "
              f"re-pull", flush=True)
    if unlisted:
        print(f"[{SOURCE}] {len(unlisted)} group(s) skipped: BEA's live table list no longer names "
              f"them and they answered no data (stored rows kept, asked again next cycle): "
              f"{unlisted[:5]}", flush=True)
    if marked_cells:
        print(f"[{SOURCE}] {marked_cells:,} cell(s) of this pass have a mark and no number at BEA: stored empty, the "
              f"mark in value_note (jobs/ingest_bea_full.cell)", flush=True)
    if emptied_n:
        print(f"[{SOURCE}] {emptied_n:,} stored number(s) other than 0 became empty: BEA now prints a mark there "
              f"(e.g. {emptied[:5]})", flush=True)
    if emptied_zeros:
        print(f"[{SOURCE}] {emptied_zeros:,} stored 0 became empty: BEA prints a mark there, so it may not have been a zero", flush=True)
    marks_with_number = ig.STATS["mark_with_number"] - marks_with_number
    if marks_with_number:
        print(f"[{SOURCE}] {marks_with_number:,} cell(s) of BEA's answers hold a mark AND a number other than 0: the mark "
              f"was believed", flush=True)
    tf = _tree_frontier(out_dir)
    # The all-empty heuristic is OFF (floor above the attempts, as ssb/treasury do): a group that
    # re-fetched identical data is a healthy quiet group, and real breaks are caught per group
    # exactly (strict calls, coverage, conflicts, the merge guards) - review R1106, P3.
    res = finalize(tally, total, tf.isoformat() if tf else (since or None), source=SOURCE,
                   series_cursors=cursors or None, empty_window_floor=tally.attempted + 1)
    # COMPLETE by construction (every merge reports), so the orchestrator derives exactly these
    # and never needs the cursor cap's full re-derive (the fetched-key cursors hit 50,000 on every
    # full cycle - 63,238 keys - review R1106).
    res.changed_keys = changed
    if changed and res.status == "no_change":                # keys of an earlier pass only; run_once derives none then
        res.status = "ok"
    res.build_receipt = pass_id                              # recorded only after the CSVs of `changed` are booked
    # EVERY loss that GROUP_STATE still holds and that is known to be MERGED, not this pass's alone: a pass that ends in an
    # exception returns no result, and the next one then brings its losses. A record without "merged" says nothing yet: the
    # next pass that gets an answer for the group settles it (above). The state table keeps one row for each (group, time).
    oldest = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=EMPTIED_KEPT_DAYS)).isoformat(timespec="seconds")
    losses = []
    for rel, g in gstate.items():
        if isinstance(g, dict) and g.get("emptied"):
            g["emptied"] = [x for x in g["emptied"] if x["noted_utc"] >= oldest]
            losses += [{"group": rel, **x} for x in g["emptied"] if x.get("merged")]
    res.withdrawn_numbers = losses or None
    # all that wait for a person now; an empty list takes the earlier ones out of the mail
    res.refused_editions = [{"group": rel, **gstate[rel]["refused"]} for rel in sorted(new_form)
                            if (gstate.get(rel) or {}).get("refused")]
    if no_value:
        # ONE summary line in the run log. NOT appended to res.error (review R1116): the digest never
        # prints the error of an ok row, so the claim it would be seen there was false, and an
        # appended note broke health's anchored deferral match (a budget-deferral pass read
        # ATTENTION instead of ROTATING).
        print(f"[{SOURCE}] BEA sent no value for {len(no_value):,} stored series in calls that "
              f"answered this pass - stored rows kept (e.g. {no_value[:2]})", flush=True)
    return res
