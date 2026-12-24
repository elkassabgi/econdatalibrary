"""Shared machinery for the UNCTADstat successor family (#70) — one implementation,
thin per-source modules.

The publisher's own documented data API (contract proven live 2026-08-07): vintage is
KEYLESS — `GET /api/reportMetadata/{DS}` returns {version, lastUpdated}, the
publisher's own statement of the current release — and observations are keyed
(ClientId/ClientSecret via CI secrets or .env) through
`POST https://unctadstat-user-api.unctad.org/{DS}/cur/Facts`.

The metadata address has NO language segment: `.../reportMetadata/{DS}/en` answers 404 since
2026-10-29 (every unctad probe failed in updater-daily 41054519780). The address is built in ONE
place, jobs/ingest_unctad_ds.report_metadata_url; tests/test_unctad_metadata_url.py pins it.

Whole-dataset snapshot: re-pull ONLY when the vintage token moves, MERGE with dedup
(series_key, obs_date) so a revision updates in place and never-shrink holds. ALL parse
and key logic lives in jobs/ingest_unctad_ds.py and is called, never copied — the
insee_bdm/eurostat parity lesson (R-ledger 2026-08-08): a fetcher that re-types its
ingester's logic drifts silently.

HONEST-STATUS: metadata endpoint unreachable -> transient (no vintage claim). Facts
unreachable/HTTP-4xx -> transient_unit, data kept, retried by a later pass. A 200 that parses
ZERO rows, or a layout the generic job refuses -> structural_unit and the vintage is NOT
recorded, so a contract break resurfaces every run instead of being sealed in.

Per-source module (see unctad_trademerchtotal.py):

    from ._unctad import make
    current_vintage, update = make("US.TradeMerchTotal", "unctad_trademerchtotal")
"""
from __future__ import annotations

import os

import pyarrow as pa

from ... import blob, config, merge
from ..base import Result
from ._common import Tally, finalize

DEDUP = ("series_key", "obs_date")


def _job():
    # jobs/ is imported lazily so a broken jobs tree cannot break fetcher discovery.
    import importlib
    return importlib.import_module("jobs.ingest_unctad_ds")


def _token(meta: dict) -> "str | None":
    """The release token: the publisher's own {version, lastUpdated}. ONE function for the probe and
    for the token update() stamps, so the two can never be spelled differently. None when the
    metadata carries neither: "None|None" on both sides would match for ever and seal the unit
    (review R1154); None makes the strategy fetch and update() stamp nothing."""
    v, lu = meta.get("version"), meta.get("lastUpdated")
    if v is None and lu is None:
        return None
    return f"{v}|{lu}"


def make(ds: str, source: str, window: bool = False, disk: bool = False):
    """Return (current_vintage, update) bound to one UNCTADstat dataset.

    disk=True (2026-12-24, the three stores that no finished pass ever stamped): the windowed update with two differences.
    (1) The RELEASE RECORD, <store>.release.json, names the release the store was built from AND carries a print of the
    parquet it speaks about. When the publisher's release is that one, the pass is "no_change" after one GET: no walk, no
    merge. A store without a record, or with a record of another file, is never guessed at: the pass walks. The first
    record of a store that was built by hand is written by tools/prove_unctad_release.py, which refuses what it
    cannot prove. (2) The ASSEMBLY IS ON DISK, see "THE ASSEMBLY ON DISK" below.

    window=True opts that source into the WINDOWED update (see _windowed below); five modules do, listed in
    "THE WINDOWED UPDATE". Every module that passes nothing gets exactly the update it had before."""

    def current_vintage(unit):
        j = _job()
        return _token(j.report_metadata(ds))

    if window or disk:
        return current_vintage, _windowed(ds, source, disk=disk)

    def update(unit, since) -> Result:
        j = _job()
        out_dir = config.source_dir(source)
        os.makedirs(out_dir, exist_ok=True)
        path = os.path.join(out_dir, f"{source}.parquet")
        before = blob.row_count(path)
        tally = Tally()

        try:
            cid, key = j.creds()
            meta = j.report_metadata(ds)
            rows_k, rows_d, rows_v = j.pull_rows(ds, cid, key, meta)
        except j.UnsupportedLayout as e:
            # NAMED. This used to discard the exception, so every failure of any unctad source
            # rendered as a bare "1/1 sub-unit(s) ..." and the reason was gone. The label is
            # what finalize renders through _named into unit_state.last_error, the run note and
            # the digest.
            tally.structural_unit(f"{ds}: unsupported layout — {str(e)[:160]}")
            return finalize(tally, before, None, source=source, merged_rows=0)
        except Exception as e:                           # noqa: BLE001 — network/contract
            # Credentials travel as ClientId/ClientSecret HEADERS, not URL parameters
            # (jobs/ingest_unctad_ds.py), so the exception text carries no secret. Truncated
            # because a label is a signpost, not a stack trace.
            tally.transient_unit(f"{ds}: {type(e).__name__} — {str(e)[:160]}")
            return finalize(tally, before, None, source=source, merged_rows=0)

        if not rows_k:
            # A reachable API that yields zero parseable observations is a CONTRACT
            # change, not an empty release — do not record the vintage. Named for the same
            # reason as the handlers above: a bare count cannot be investigated.
            tally.structural_unit(f"{ds}: 200 but zero parseable observations")
            return finalize(tally, before, None, source=source, merged_rows=0)

        # A CHANGED KEY SHAPE IS A RE-KEY, NEVER A MERGE (R22). The windowed update below has had
        # this check; this path had none, so a key change (adding a dimension to a dataset's key,
        # e.g. Flow for the two TradeFoodProcCat RCA datasets) would merge new 4-part keys beside the
        # old 3-part ones - nothing collides, the store grows, never-shrink passes, the run books ok
        # and stamps the release, and the mixed store stays for ever. Refused here; the operator
        # replaces the store in a clean re-pull (this path writes no <store>.keyshape.json, so after
        # the replace the shape is read from the new file's footer).
        #
        # SUBSET, NOT EQUALITY (review VERDICT_CODE F1). Without a sidecar, _store_shape reads only
        # the footer min/max - two keys per row group - so it can UNDER-report the part counts of a
        # store whose codes sometimes contain a dot ("020100.01.M7110" beside "030000.M7110": footer
        # [3], every key [2, 3]). Strict equality would then refuse an unchanged store for ever, and
        # no re-pull could clear it. A re-key changes the shape of EVERY key, so it shows up as a
        # stored part count the release no longer has: refuse only when the store's counts are not
        # all present in the release.
        if before > 0:
            shape_new = sorted({_key_parts(k) for k in rows_k})
            shape_store = _store_shape(path)
            if shape_store is not None and not set(shape_store) <= set(shape_new):
                tally.structural_unit(
                    f"{ds}: the release's keys have {shape_new} part(s), the store's {shape_store} - a "
                    f"changed key shape is an operator re-key (R22 clean re-pull), REFUSED, nothing merged")
                return finalize(tally, before, None, source=source, merged_rows=0)

        tbl = pa.table({"series_key": pa.array(rows_k, pa.string()),
                        "obs_date": pa.array(rows_d, pa.date32()),
                        "value": pa.array(rows_v, pa.float64())})
        merge.merge_and_write(path, tbl, mode="merge", whole=True, dedup_keys=list(DEDUP))
        after = blob.row_count(path)
        tally.added_unit(max(0, after - before))
        cursors = {}
        for k, d in zip(rows_k, rows_d):
            if k not in cursors or d > cursors[k]:
                cursors[k] = d
        # finalize's THIRD positional is last_obs (a date); cursors go in the KEYWORD —
        # the dict passed positionally bound into state.db's last_obs_date column
        # ("type 'dict' is not supported"), caught by the first real orchestrator run.
        res = finalize(tally, after, max(rows_d), source=source,
                       series_cursors={k: v.isoformat() for k, v in cursors.items()})
        # THE RELEASE TOKEN, NOT finalize's "date-tail" PLACEHOLDER. finalize() stamps new_vintage=
        # "date-tail" on every Result (it is shared with the date-tail fetchers), and
        # bulk_snapshot_if_changed only fills in the probed token when a fetcher returns None - so
        # every unctad unit stored "date-tail", the probe never matched, and every tick re-pulled the
        # whole dataset: unctad_oceantrade spent ~47 min a week to report no_change, and ~16 h of
        # no_change runs in 30 days went to units with this placeholder (faostat already overrides it
        # the same way). The token is the one read BEFORE the pull, so a release that lands during
        # the pull reads as changed next tick - a re-pull, never a skipped release. Only on a clean
        # ok/no_change; the orchestrator also keeps the old vintage for anything it demotes.
        if res.status in ("ok", "no_change") and _token(meta) is not None:
            res.new_vintage = _token(meta)
        return res

    return current_vintage, update


def _store_print(path: str) -> "str | None":
    """A print of the stored parquet, from its footer alone: the rows, sizes and key range of each row group. It ties a
    release record to ONE file: a store that is restored, replaced or merged by another writer has another print, and
    then the record says nothing. None when the footer cannot be read."""
    import hashlib
    try:
        md = blob.read_metadata(path)
        h = hashlib.sha256(repr((md.num_rows, md.num_row_groups, md.created_by)).encode())
        for i in range(md.num_row_groups):
            rg = md.row_group(i)
            for c in range(rg.num_columns):
                col = rg.column(c)
                st = col.statistics if col.is_stats_set else None
                span = (st.min, st.max) if st is not None and st.has_min_max else None
                h.update(repr((rg.num_rows, col.path_in_schema, col.total_compressed_size,
                               col.total_uncompressed_size, span)).encode())
        return h.hexdigest()
    except Exception:                                        # noqa: BLE001 - unknown is not a proof
        return None


def _proved_release(path: str) -> "dict | None":
    """The release record of this store, only when it speaks about the parquet that is there NOW: {"token", ...}. None
    for no record, one that cannot be read, one without a print, or one of another file: then the pass walks."""
    try:
        raw = blob.read_bytes(_release_path(path))
        rec = _json.loads(raw.decode("utf-8")) if raw is not None else None
    except Exception:                                        # noqa: BLE001
        return None
    if not (isinstance(rec, dict) and isinstance(rec.get("token"), str) and rec["token"]
            and isinstance(rec.get("store"), str) and rec["store"]):
        return None
    if rec["store"] != _store_print(path):
        print(f"[unctad] the release record beside {os.path.basename(path)} is of ANOTHER file (the store was replaced "
              f"since): not used", flush=True)
        return None
    return rec


# ================================================================================================
# THE WINDOWED UPDATE (opt-in, make(..., window=True); PLAN R10.3 step 4, 2026-10-30)
#
# Opted in: unctad_nonplasticsubststradebypartner (2026-10-30) and, from 2026-11-06 (review AR-450),
# unctad_creativegoodsvalue, unctad_gstptradematrix, unctad_criticalmineralstradebypart (the three sibling turns
# the assembly reserve below was measured on) and unctad_tradeservcatbypartner (14M rows). The food pair and
# unctad_biotrademerch have the assembly ON DISK (disk=True, below). Every other unctad module
# calls make(ds, source) and runs the update above, unchanged (tests/test_unctad_window_cap.py pins the set and
# that difference).
#
# WHY (measured, receipts in the PR): its stored vintage is NULL, so every due turn is forced to pull. Its
# 2026-10-08 desktop turn re-walked release 10009 from nothing and was killed by the ps1 hard stop at
# 8,326 s while still FETCHING chunks (first spill 00:30:22Z, last 02:48:27Z, kill booked 02:48:33Z), before
# any merge. Whether the store already holds 10009 is not known. On main the pull never reads the window
# end, one request may take ~6 x 900 s plus retry sleeps, a kill after the merge leaves a debt nothing
# records, and a revision with no new row reads no_change and is sealed.
#
#   * STOP: the NETWORK phase ends at orchestrate._RUN_DEADLINE_TS minus AQUEDUCT_UNCTAD_ASSEMBLY_RESERVE_MIN.
#     Before every network request of the walk (never before a chunk re-read from the spill) the network
#     time left must be at least max(AQUEDUCT_UNCTAD_MARGIN_MIN floor, 2 x the longest request this pass);
#     every attempt is clamped to the network time left and every retry sleep counts against it, so a
#     request's WHOLE retry ladder ends before the reserve (jobs.ingest_unctad_ds.Window). ALL measures are
#     walked first; the reserve is checked again before the parse and merge, EXCEPT on a pass that made no
#     Facts request (chunk or size-cap probe; replay-only: stopping it could never progress). A stop books the rest as
#     deferred (finalize's ROTATING sentence), merges nothing, reports merged_rows=0, keeps every chunk and
#     every size-cap answer on disk, and stamps no vintage, so a later pass resumes the walk. A stopped
#     pass's run row still reads about its window's minutes, so the orchestrator's admission reserve keeps
#     treating this unit as large (PLAN DESKTOP STALL); this module does not change admission.
#     The floor is CHOSEN (5 min; the largest gap between two spill writes of the 10-08 turn was 42 s). The
#     ASSEMBLY RESERVE is MEASURED on three sibling turns (ASSEMBLY_RESERVE_MIN_DEFAULT). The phase timing
#     lines (walk per measure, parse, shape+table, merge, read-back + cursors) re-measure it on this source.
#   * CHANGE SIGNAL (c): merge_and_write(report_changed_keys=True), per-call cap = the table's own rows;
#     Result.changed_keys is the derive set; a revision with no added row is revised_unit (ok, so the CSV
#     step runs). A refused report runs the plain merge and every key is handed over.
#   * OWED MARK (b)(j)(n): data/clean_full/<source>/_unctad_owed.json through blob, the imf_imts_direct form
#     ("merging" before the merge - fails closed -, "owed" after it, "handed" with a token settled from
#     unit_state.last_error). An ABSENT mark beside an existing store is owed ONCE (main left no mark).
#     ROUTE B: a structural refusal while something is owed returns partial WITH every stored key.
#     WHAT THE MARK CANNOT DO FOR A PROBE-GATED SOURCE (review AR-411 U1; a STATED RESIDUAL): it is read
#     only by update(), and update() runs only when the release probe does NOT match the stored vintage.
#     After a pass that ends ok and stamps the token, every later pass is probe-matched: run_once books
#     no_change and goes on without calling update(), and without draining csv_retry_queue (that drain runs
#     only inside a deriving run). So a hand-over the CSV phase did not finish - the csv fence, or the
#     derive budget's deferrals parked in csv_retry_queue - is NOT re-handed and NOT drained until UNCTAD's
#     NEXT release. Size: the first completing pass reads the absent mark as owed once and hands over every
#     stored key, which maps to all 22,079 catalogued table ids; at ~0.98 ids/s (review AR-347) that is
#     ~6 h of CSV phase against a 45-min derive budget, so most of it parks in csv_retry_queue for up to a
#     release interval (annual data) while the run reads green. tests/test_unctad_window_cap.py pins this
#     behaviour through the real probe path. The general fix (drain the queue on probe-matched passes) is
#     a shared-orchestrator change for every source, outside this one-source change.
#   * SPILLS (k): gated on the full release token version|lastUpdated, so a re-issue under the same version
#     wipes the chunks AND the size-cap answers (_capped.tsv, same directory) at the walk's start. A legacy
#     bare-version token is accepted only when the release's lastUpdated is earlier than every spilled
#     chunk (jobs.ingest_unctad_ds._spill_token_matches). The spills are NOT cleared after a merge: the
#     vintage is stamped later (orchestrator + state push), and a lost CAS or a kill before the push must not
#     turn a later pass into a full network re-walk. Disk is held until the next release, as on main.
#     The DIMENSION code lists are cached beside the spills under the same token rules (_dims.json, review
#     AR-411 U2), so a fully spilled walk asks the network nothing after the metadata GET and reaches the
#     assembly; without that a tight window stopped every pass after measure 1's replay - a livelock.
#   * PRESENCE WALK (review AR-411 B2/B3): the walk needs only the size-cap answers, the dimension lists
#     and which chunk files EXIST, so a reused chunk costs a stat and the walk reaches the chunks it lacks at
#     once, in the network window; every chunk's text is read once, one file at a time, in the parse after
#     the assembly check. A chunk unreadable there is removed and the pass ends transient (a later pass
#     fetches it again). So a re-read never eats the network window, and missing chunks late in the walk
#     are all fetched in the first pass the window allows.
#   * RELEASE RECORD (review AR-411 P3r/P3L): after a merge (and its post-merge mark) <store>.release.json
#     records the release token merged. A pass whose probed release equals it does not walk or assemble:
#     it returns no_change with the token (or, with a debt, ok handing every stored key over from the
#     store), so a lost vintage stamp - a kill or a lost state push after the merge, or the NULL vintage
#     this source starts from - can never make every pass replay and stop before the assembly. With NO
#     record (the first passes after the switch from main, or after a merge whose record was lost) a fully
#     spilled walk replays every chunk, and because it made NO Facts request (dimension lists aside) it does
#     not take the reserve stop: it assembles as main does (review AR-411 U3), bounded by the ps1 hard stop.
#     THE SIDECARS MOVE WITH THE STORE: <store>.release.json, _unctad_owed.json and <store>.keyshape.json
#     describe that store. If the store is restored or replaced from an older copy (a T0 move, a backup
#     restore, an operator re-pull) while the release record survives, that release is skipped as "already
#     merged" - so move, restore or delete them together with the parquet. The already-merged-with-debt
#     path reads two columns of the whole store (100,233,168 rows here) into Python lists.
#   * KEY SHAPE (l): the number of key parts is pinned to the store (a sidecar <store>.keyshape.json, seeded
#     once from the footer statistics); a release whose keys have another shape is STRUCTURAL (Route B when
#     something is owed, never green): the text names it a re-grain, an operator re-key (R22 clean re-pull),
#     never a merge.
# STATED RESIDUALS: a DIRECTORY at a chunk's spill path makes every pass transient (as on main; the operator
# removes it); a replay-only pass ignores the reserve, so a replay plus assembly longer than the run
# budget plus 10 min is still killed by the ps1 hard stop, as on main (the kill loses nothing: the publish is
# atomic and the 'merging' mark precedes it); a server that delays its first byte while the
# client ignores the clamped read timeout is bounded only by that client (requests honours it; review
# AR-411 P3st vs P3sth); the parse reads one spilled chunk at a time, but the parsed ROWS of every measure are
# held as Python lists before the merge (about 2.7 GB of spill text becomes ~100M rows here; the 36.5 GB
# and 116 GB spill sets of the three giants cannot be assembled this way: they use the assembly on disk below);
# report_metadata (one GET, a line this change does not touch) and the dimension GETs are
# bounded per read, not in total, against a body that drips; the parse and the merge cannot be interrupted,
# so the assembly reserve is the only bound on them; a lastUpdated move inside a multi-turn walk restarts the
# walk (no recorded case: 0 of 2 recorded token transitions kept the version); the other 95 unctad modules
# keep main's version-only spill gate, so a same-version re-issue there still reuses old chunks (AR-411 S8lu);
# the key-shape seed reads the footer min/max (2 keys per row group): measured {5} for this store and a full
# census of its 100,233,168 keys gives {5} too, but in another module a code containing '.' or a mixed store
# could make the seed a subset; outside the orchestrator (no state.db) a kill after the return is not
# covered, as in census and wid.
# ================================================================================================

import json as _json
import math as _math
import secrets as _secrets
import shutil as _shutil
import sqlite3 as _sqlite3
import sys as _sys
import time as _time

from ...errors import DefinitiveError, TransientError

MARGIN_FLOOR_MIN_DEFAULT = 5.0        # CHOSEN (largest spill gap measured on the 10-08 turn: 42 s)
# MEASURED, n=3 replay-only desktop turns of sibling giants (file mtimes vs runs/unit_state, UTC; see the
# PR): gstptradematrix 10-08 (76,643,660 rows) last walk start 00:20:57 -> unit end 00:29:20 = 8.4 min;
# creativegoodsvalue 10-04 (75,560,775) last network request 13:03:32 -> end 13:12:09 = 8.6 min;
# criticalmineralstradebypart 10-05 (109,956,508) last request 14:03:51 -> end 14:27:52 = 24.0 min (that end
# includes the orchestrator's CSV mapping). Scaled by rows to this store (100,233,168): 11.0 / 11.4 / 21.9
# min. ON MAIN each interval holds the LAST measure's re-read and parse plus the merge; THIS update parses
# EVERY measure after the walk, and this store has 2 measures (M0100 50,312,430 rows, M2200 49,920,738; a
# DuckDB census of the desktop store copy), so the bound is 2 x 21.9 = 43.8 min (as if each interval were
# all parse). WITH THE PRESENCE WALK the parse also RE-READS every spilled chunk of every measure (about
# 2.7 GB here), so the whole replay-only turns are the better bound (they hold every measure's re-read, the
# parse and the merge): gstptradematrix 10-08, 3.2 GB / 76,643,660 rows in 14.8 min -> 19.4 min scaled by
# rows (12.5 by bytes); creativegoodsvalue 10-04, 3.9 GB / 75,560,775 rows in 44.8 min -> 59.4 min by rows
# (31.0 by bytes) - but ~36 min of that turn was network size-cap probing (12:27:24 -> 13:03:32), so its
# re-read + parse + merge was at most ~8.6 min. Reserve = 60 min: ~3.1 x the gstptradematrix bound and just
# over the creativegoodsvalue whole-turn bound, network included. ESTIMATED from siblings, not measured on
# this source. On top of it: + <= ~6 min for the change report on a mostly-revised pass (measured on
# imf_imts_direct: about 3.6 us per changed row, review AR-410); NOT measured at all: the cursor fold
# (_fold) and the key-shape pass over 100M strings that this update adds. The phase timing lines below
# measure them on the first admitted pass.
ASSEMBLY_RESERVE_MIN_DEFAULT = 60.0
OWED_FILE = "_unctad_owed.json"
_MERGING, _OWED, _HANDED = "merging", "owed", "handed"
_FORMS = (_MERGING, _OWED, _HANDED)
_FENCE_NOTE = "csv phase exceeded its"     # orchestrate's csv-fence note: the hand-over was NOT derived
_DEBT_LABEL = "owed keys of an earlier merge (mark kept; a pass that merges hands them over)"


def _utc(ts) -> str:
    import datetime as _dt
    return _dt.datetime.fromtimestamp(ts, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def windowed_admission_reserve_min(source: str) -> float:
    """The start gate's reserve for a source on the WINDOWED update, in minutes: margin floor + assembly
    reserve, through the SAME env reads as _windowed (AQUEDUCT_UNCTAD_MARGIN_MIN 5, chosen, +
    AQUEDUCT_UNCTAD_ASSEMBLY_RESERVE_MIN 60, measured on siblings). The assembly reserve MUST be in it: a
    replay-only pass (no Facts request) parses and merges WITHOUT checking the reserve, so a unit admitted
    with less than it could assemble past the ceiling. Exposed per source by the opted-in module as
    window_admission_reserve_min(); only modules that declare `window_stop: true` may expose that.
    Plus ADMISSION_NETWORK_MIN of network time, so an admitted pass can spill at least some chunks (one
    durable unit of progress; review AR-415 B): 75 min by default."""
    return (_env_num(source, "AQUEDUCT_UNCTAD_MARGIN_MIN", MARGIN_FLOOR_MIN_DEFAULT) + ADMISSION_NETWORK_MIN
            + _env_num(source, "AQUEDUCT_UNCTAD_ASSEMBLY_RESERVE_MIN", ASSEMBLY_RESERVE_MIN_DEFAULT))


def windowed_stop_tail_min(source: str) -> float:
    """WHERE the windowed update STOPS, in minutes before the run ceiling (for tools/measure_ci_lag.py's replay;
    nothing in the updater calls it): margin floor + assembly reserve, through the SAME env reads as _windowed.
    The network phase ends at the ceiling minus the assembly reserve, and a request needs at least
    max(floor, 2 x the longest request) of network time; a WindowStop merges nothing and returns at once. The
    2 x longest term is NOT in this figure."""
    return (_env_num(source, "AQUEDUCT_UNCTAD_MARGIN_MIN", MARGIN_FLOOR_MIN_DEFAULT)
            + _env_num(source, "AQUEDUCT_UNCTAD_ASSEMBLY_RESERVE_MIN", ASSEMBLY_RESERVE_MIN_DEFAULT))


# The network time the start gate adds to the windowed update's reserve. CHOSEN: the largest gap between two
# spill writes measured on the 10-08 turn was 42 s, so 10 min is about 14 chunks; not a measured need.
ADMISSION_NETWORK_MIN = 10.0


def _window_end_ts():
    """The pass's run ceiling as an epoch timestamp, or None. Read through sys.modules (as wid, census and
    imf_imts_direct do), so this module never imports the orchestrator."""
    orch = _sys.modules.get("updater.orchestrate")
    ts = getattr(orch, "_RUN_DEADLINE_TS", None) if orch is not None else None
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not _math.isfinite(ts):
        return None
    return float(ts)


def _env_num(source: str, name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        v = float(raw)
    except (TypeError, ValueError):
        v = float("nan")
    if not (_math.isfinite(v) and v >= 0):
        print(f"[{source}] {name}={raw!r} is not a finite number >= 0 - using {default:g}", flush=True)
        return default
    return v


def _owed_path(out_dir: str) -> str:
    return os.path.join(out_dir, OWED_FILE)


def _load_owed(out_dir: str, ds: str, source: str):
    """{} (nothing owed), a mark, or None when ABSENT (the caller decides). FAILS CLOSED: a read that
    raises -> TransientError; present content that is not a mark -> DefinitiveError naming its recovery."""
    try:
        raw = blob.read_bytes(_owed_path(out_dir))
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"{source}: owed mark {OWED_FILE} unreadable: {e!r}") from e
    if raw is None:
        return None
    try:
        obj = _json.loads(raw.decode("utf-8"))
        ok = isinstance(obj, dict) and (obj == {} or (
            obj.get("ds") == ds and obj.get("form") in _FORMS and isinstance(obj.get("utc"), str)
            and (obj["form"] != _HANDED or (isinstance(obj.get("token"), str) and bool(obj["token"])))))
    except (ValueError, UnicodeDecodeError):
        ok = False
    if not ok:
        raise DefinitiveError(
            f"{source}: owed mark {OWED_FILE} is present but is not a mark; existing data kept. RECOVERY "
            f'(operator): overwrite it through blob with {{"ds": "{ds}", "form": "owed", "utc": "<now>"}} - '
            f"the source's next merging pass then hands every stored key to the CSV step and settles the mark. An explicit "
            f"{{}} instead would drop the keys it owes.")
    return obj


def _save_owed(out_dir: str, mark: dict, source: str) -> bool:
    try:
        blob.write_bytes_atomic(_owed_path(out_dir),
                                _json.dumps(mark, indent=1, sort_keys=True).encode("utf-8"))
        return True
    except Exception as e:                                   # noqa: BLE001
        print(f"[{source}] owed mark NOT saved ({e!r})", flush=True)
        return False


def _handed_recorded(source: str, token: str):
    """(recorded, why) - the imf_imts_direct rule: settled only when unit_state.last_error carries the
    token without the csv-fence note; anything unreadable counts as NOT recorded; no state.db at all means
    the update ran outside the orchestrator, and the hand-over went to its caller.

    This is read only when update() runs, i.e. on a pass whose release probe did not match: for this
    probe-gated source a 'not recorded' verdict re-hands the keys only at the next UNCTAD release, never
    on the probe-matched passes in between (see "WHAT THE MARK CANNOT DO" above)."""
    if not os.path.exists(config.STATE_DB):
        return True, "no state.db: not run under the orchestrator, so the hand-over went to its caller"
    try:
        con = _sqlite3.connect(f"file:{config.STATE_DB}?mode=ro", uri=True, timeout=5)
        try:
            rows = con.execute("SELECT last_error FROM unit_state WHERE source_id=?", (source,)).fetchall()
        finally:
            con.close()
    except Exception as e:                                   # noqa: BLE001
        return False, f"state not readable ({type(e).__name__})"
    for (err,) in rows:
        if err and token in err:
            if _FENCE_NOTE in err:
                return False, "recorded, but the csv phase was abandoned at its fence"
            return True, "recorded"
    return False, "not recorded (a kill before the orchestrator's CSV step?)"


def _key_parts(k: str) -> int:
    return str(k).split("|", 1)[0].count(".") + 1


def _store_shape(path: str):
    """The stored keys' part counts: from <store>.keyshape.json, else (seeded once) from the footer
    statistics of the series_key column. None when it cannot be told (then nothing is refused on shape)."""
    try:
        raw = blob.read_bytes(path + ".keyshape.json")
        if raw is not None:
            v = _json.loads(raw.decode("utf-8")).get("key_parts")
            if isinstance(v, list) and v and all(isinstance(x, int) and not isinstance(x, bool) for x in v):
                return sorted(set(v))
    except Exception:                                        # noqa: BLE001
        pass
    try:
        md = blob.read_metadata(path)
        col = md.schema.to_arrow_schema().get_field_index("series_key")
        shapes = set()
        for i in range(md.num_row_groups):
            st = md.row_group(i).column(col).statistics
            if st is None or st.min is None or st.max is None:
                return None
            for v in (st.min, st.max):
                shapes.add(_key_parts(v.decode() if isinstance(v, bytes) else v))
        return sorted(shapes) or None
    except Exception:                                        # noqa: BLE001
        return None


class _AlreadyMerged(Exception):
    """Internal: the release probed is the one the release record says the store already holds."""


def _release_path(path: str) -> str:
    return path + ".release.json"


def _release_record(path: str):
    """The release token the windowed update last merged into this store (<store>.release.json, through blob),
    or None - absent, unreadable or malformed all read as None, which only means 'walk as usual'."""
    try:
        raw = blob.read_bytes(_release_path(path))
        if raw is None:
            return None
        v = _json.loads(raw.decode("utf-8")).get("token")
        return v if isinstance(v, str) and v else None
    except Exception:                                        # noqa: BLE001
        return None


def _save_release(path: str, ds: str, tok: str, source: str, proof: "str | None" = None, last_obs=None,
                  store_print: "str | None" = None) -> None:
    """With `proof` (one line: how it is known that the store holds this release) the record also carries the print of
    the store, so that _proved_release can use it. `store_print`: the print of the file that was PROVED; a caller that
    read the store for a while gives it, or a file that came in the meantime would get the old release."""
    rec = {"ds": ds, "token": tok, "utc": _utc(_time.time())}
    try:
        if proof is not None:
            rec.update(proof=proof, last_obs=str(last_obs) if last_obs is not None else None, store=store_print or _store_print(path),
                       rows=blob.row_count(path))
        blob.write_bytes_atomic(_release_path(path), _json.dumps(rec, sort_keys=True).encode("utf-8"))
    except Exception as e:                                   # noqa: BLE001
        print(f"[{source}] release record NOT saved ({e!r}); a later pass of this release walks again", flush=True)


def _fold(keys, dates) -> dict:
    cursors = {}
    for k, d in zip(keys, dates):
        if k not in cursors or d > cursors[k]:
            cursors[k] = d
    return {k: v.isoformat() for k, v in cursors.items()}


# THE ASSEMBLY ON DISK (make(..., disk=True), 2026-12-24): unctad_tradefoodprocbycat, unctad_tradefoodcatbyproc,
# unctad_biotrademerch. The update above holds every row in Python lists, which 337 million to 2.3 billion rows do not allow.
#   * PARTS: jobs/ingest_unctad_ds.pull_to_parts writes the rows as parquet parts (one row path, iter_rows) and compares
#     the files with their entries before the merge: a lost, a changed or an extra part ends the pass, nothing merged.
#   * ONE SORTED MERGE, ONE REPLACE: merge.merge_and_write_bounded reads store and parts in DuckDB under DISK_MEMORY,
#     one key range after the other, writes one new file beside the store and replaces the store at the end. It
#     refuses when a row was not read back or when the release holds a key twice. A cut before the replace leaves the
#     old store; the parts stay and the next pass takes them.
#   * THE WINDOW: the time kept for the merge is 60 min or more (DISK_ROWS_PER_MIN below). The parse can stop between two parts. A pass that
#     fetched nothing and wrote no part goes on whatever the time (as above: stopping it could never make progress).
#   * TABLE GRAIN: cursors and changed keys name the table (the first two codes), as the catalogue does: 20,578 to 6,666
#     names, not 22 to 112 million series. The orchestrator maps such a name to itself (_dot_table_ids).
#   * NO OWED MARK beside a store whose record is proved is no debt: this code writes the mark before each merge, so the
#     store was not merged by it since. That the served CSVs are those of the store is NOT shown by this.
# MEASURED on made-up rows, 2026-12-24, as many new rows as stored ones, below normal priority on a busy disk: 100 million
# stored rows 5.9 min (6 key ranges), 394 million 23 min (20 ranges). That is 17 million stored rows a minute; the whole
# process had 4.4 GB at most and nothing was spilled. The reserve counts 10 million a minute, for the merge alone.
# NOT MEASURED on a real store: the time of the parse and of the merge, and the memory of the whole process (DuckDB's part
# is limited; one part's rows and one batch are held beside it, for each parse worker the rows of one part).
DISK_MEMORY = "8GB"
DISK_BATCH_ROWS = 1 << 21
DISK_ROWS_PER_MIN = 10_000_000        # rows of the store that one minute of the merge reserve stands for. MEASURED above
#                                       in a store that is sorted by key; the first merge of one that is not takes longer
PARSE_WORKERS = 4                     # CHOSEN; AQUEDUCT_UNCTAD_PARSE_WORKERS


def _stored_cursors(path: str, disk: bool) -> tuple:
    """({key: last date}, rows) of the stored parquet: for each series, or (disk) for each table, without holding rows."""
    if not disk:
        t = blob.read_table(path, columns=["series_key", "obs_date"])
        return _fold(t.column("series_key").to_pylist(), t.column("obs_date").to_pylist()), t.num_rows
    import duckdb
    local, is_tmp = blob.local_copy(path)
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{DISK_MEMORY}'")
        con.execute("SET threads=2")
        got = con.execute("SELECT regexp_extract(series_key, '^[^.]*(\\.[^.]*)?') AS t, max(obs_date), count(*) "
                          "FROM read_parquet(?) GROUP BY 1", [local]).fetchall()
    finally:
        con.interrupt()                                      # else close() can wait for a query that the alarm ended
        con.close()
        if is_tmp:
            os.remove(local)
    return {t: d.isoformat() for t, d, _n in got if t is not None and d is not None}, sum(n for *_x, n in got)


def _store_points(path: str, step: int) -> list:
    """(key, rows that it stands for) of one stored row in `step`, for the key_cuts of the job. The key column is read
    once, whole. NOT the first keys of the row groups: the three stores were written in the order of the download, each group holds keys
    of the whole key space (footers read 2026-12-24, review U5). The rows are drawn by a hash of their number, so no order
    in the file can lean on the draw; a range of 20 million stored rows is counted from about 4,900 of them."""
    import duckdb
    local, is_tmp = blob.local_copy(path)
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{DISK_MEMORY}'")
        con.execute("SET threads=2")
        got = con.execute(f"SELECT series_key FROM read_parquet(?, file_row_number=true) WHERE series_key IS NOT NULL AND "
                          f"hash(file_row_number) % {int(step)} = 0", [local]).fetchall()
    finally:
        con.interrupt()
        con.close()
        if is_tmp:
            os.remove(local)
    return [(k, step) for k, in got]


def _windowed(ds: str, source: str, disk: bool = False):
    def update(unit, since) -> Result:
        j = _job()
        say = lambda m: print(f"[{source}] {m}", flush=True)          # noqa: E731
        out_dir = config.source_dir(source)
        os.makedirs(out_dir, exist_ok=True)
        path = os.path.join(out_dir, f"{source}.parquet")
        before = blob.row_count(path) if blob.exists(path) else 0
        tally = Tally()
        end_ts = _window_end_ts()
        floor_s = _env_num(source, "AQUEDUCT_UNCTAD_MARGIN_MIN", MARGIN_FLOOR_MIN_DEFAULT) * 60
        reserve_s = _env_num(source, "AQUEDUCT_UNCTAD_ASSEMBLY_RESERVE_MIN",
                             max(ASSEMBLY_RESERVE_MIN_DEFAULT, before / DISK_ROWS_PER_MIN) if disk
                             else ASSEMBLY_RESERVE_MIN_DEFAULT) * 60
        win = j.Window(end_ts, floor_s=floor_s, say=say, reserve_s=reserve_s)
        t_pass = _time.time()
        say(f"windowed pull of {ds}; run ceiling {_utc(end_ts) if end_ts is not None else 'none'}; margin "
            f"floor {floor_s / 60:g} min (chosen), assembly reserve {reserve_s / 60:g} min "
            + ("(chosen by the size of the store; assembly on disk)" if disk else
               "(measured on three sibling turns, scaled; see ASSEMBLY_RESERVE_MIN_DEFAULT)")
            + f"; store {before:,} rows")

        # a kill's leftovers are never reusable: a chunk's .tmp (its spill), an owed-mark .tmp (local mirror)
        sd = j._spill_dir(ds)
        store_tmp = os.path.basename(path) + "."              # blob.write_table_atomic's <store>.<pid>.<id>.tmp
        for d, pred in ((sd, lambda f: f.endswith(".tmp")),
                        (out_dir, lambda f: (f.startswith(OWED_FILE + ".") or f.startswith(store_tmp))
                         and f.endswith(".tmp"))):
            if os.path.isdir(d):
                for f in os.listdir(d):
                    if pred(f):
                        try:
                            os.remove(os.path.join(d, f))
                        except OSError:
                            pass

        debt = {"on": False}
        owed = _load_owed(out_dir, ds, source)
        held = _proved_release(path) if disk and before > 0 else None
        if owed is None:
            if held is not None:
                owed = {}
                say(f"no owed mark, and the release record is of this store ({held['token']}): nothing is owed")
            elif before > 0:
                owed = {"ds": ds, "form": _OWED, "utc": _utc(_time.time())}
                say(f"no owed mark beside a store of {before:,} rows (the first pass after the switch from "
                    f"main, or a lost mark) - every stored key goes to the CSV step once")
            else:
                owed = {}
        if owed.get("form") == _HANDED:
            recorded, how = _handed_recorded(source, owed["token"])
            if recorded:
                say(f"owed mark settled: {owed['token']} was recorded by the orchestrator after its CSV step")
                _save_owed(out_dir, {}, source)
                owed = {}
            else:
                debt["on"] = True
                say(f"owed mark {owed['token']} {how} - every stored key is handed over again")
        elif owed:
            debt["on"] = True
            say(f"owed mark '{owed['form']}' ({owed['utc']}): an earlier merge's keys were never handed "
                f"over - every stored key goes to the CSV step")

        def _fin(**kw):
            if debt["on"]:
                tally.deferred_unit(_DEBT_LABEL)
            return finalize(tally, before, None, source=source, **kw)

        def _handed(res):
            token = f"hand-over {_utc(_time.time())}-{_secrets.token_hex(6)}"
            if _save_owed(out_dir, {"ds": ds, "form": _HANDED, "utc": _utc(_time.time()), "token": token},
                          source):
                say(f"owed mark -> handed ({token}); settled by the first later pass that finds it recorded")
            res.error = f"{token}: {res.error or ''}"
            return res

        def _hand_over_all(why: str):
            if not blob.exists(path):
                _save_owed(out_dir, {}, source)
                raise DefinitiveError(f"{why}; owed mark RELEASED: the store holds no object, so nothing "
                                      f"can be derived")
            try:
                cur, n_rows = _stored_cursors(path, disk)
            except Exception as e:                           # noqa: BLE001
                raise DefinitiveError(f"{why}; owed mark kept - the store could not be read to hand its "
                                      f"keys over ({e!r})") from e
            say(f"{why} - ROUTE B: {len(cur):,} owed key(s) handed over anyway")
            mx = max(cur.values()) if cur else None
            return _handed(Result(
                status="partial", obs=n_rows, last_obs_date=mx, new_vintage="date-tail",
                series_cursors=cur, changed_keys=dict(cur),
                error=f"{why}; {len(cur):,} key(s) owed by an earlier merge handed over to the CSV step"))

        def _refuse(label: str):
            tally.structural_unit(label)
            try:
                return _fin(merged_rows=0)                   # raises DefinitiveError (structural)
            except DefinitiveError as e:
                if not debt["on"]:
                    raise                                    # nothing owed: as before
                return _hand_over_all(str(e))

        def _already_merged(tok):
            if disk:                                         # a cut after the record was written can leave them
                _shutil.rmtree(j.parts_dir(ds), ignore_errors=True)
            if not debt["on"]:
                say(f"release {tok} is already merged into the store (release record) - no walk and no "
                    f"assembly; nothing owed")
                return Result(status="no_change", obs=before, new_vintage=tok, changed_keys={}, merged_rows=0,
                              last_obs_date=(held or {}).get("last_obs"),
                              error="no new rows; this release is already merged into the store (release record)")
            try:
                cur, n_rows = _stored_cursors(path, disk)
            except Exception as e:                           # noqa: BLE001
                tally.transient_unit(f"{ds}: store not readable to hand the owed keys over ({e!r})"[:200])
                return _fin(merged_rows=0)
            say(f"release {tok} is already merged into the store (release record) - no walk; {len(cur):,} owed "
                f"key(s) handed over from the store")
            return _handed(Result(
                status="ok", obs=n_rows, last_obs_date=max(cur.values()) if cur else None, new_vintage=tok,
                series_cursors=cur, changed_keys=dict(cur), merged_rows=0,
                error=f"no new rows; this release is already merged into the store (release record); "
                      f"{len(cur):,} key(s) owed by an earlier merge handed over"))

        def before_assembly():
            left = win.left()
            if win.posts == 0:
                # A REPLAY-ONLY PASS (review AR-411 U3): every chunk and size-cap answer came from the spill -
                # the walk POSTed nothing (a dimension list it had to ask for is cached now and keeps no chunk
                # work, so it does not count). Stopping here
                # would leave the next pass exactly where this one is - a livelock main does not have. It
                # assembles as main does; the outer bound is the ps1 hard stop (run budget + 10 min). A kill
                # inside the merge loses nothing: the publish is one atomic replace (blob.write_table_atomic)
                # and the 'merging' owed mark was stored before it.
                say(f"replay-only pass (no Facts request this pass): assembling regardless of "
                    f"the {reserve_s / 60:g}-min reserve"
                    + (f" with {left / 60:.1f} min left" if left is not None else ""))
            elif left is not None and left < reserve_s:
                raise j.WindowStop(f"{left / 60:.1f} min left, under the {reserve_s / 60:g}-min assembly "
                                   f"reserve before the parse and merge")
            say(f"walk timing: every measure walked in {_time.time() - t_pass:.1f}s; "
                f"{win.requests:,} request(s), longest {win.longest:.1f}s")

        made = {"parts": 0}

        def may_start(what: str):
            """On disk: before each part and before the merge. A pass that made no progress yet is not stopped here."""
            left = win.left()
            if left is not None and left < reserve_s and (win.posts or made["parts"]):
                raise j.WindowStop(f"{left / 60:.1f} min left, under the {reserve_s / 60:g} min kept for the merge, before "
                                   f"{what}; {made['parts']:,} part(s) written this pass")

        meta = tok = got = None
        try:
            win.before_request("the release metadata")
            cid, key = j.creds()
            meta = j.report_metadata(ds)
            tok = _token(meta)
            # THE RELEASE RECORD (review AR-411 U2/P3L): this release was ALREADY merged into the store by an
            # earlier pass whose vintage stamp was lost (a kill or a lost state push after the merge, or the
            # NULL vintage this source starts from). Re-walking and re-assembling it would change nothing, and
            # in a window shorter than the replay it would stop before the assembly on every pass, for ever.
            rec = _release_record(path) if (tok is not None and before > 0) else None
            if disk:
                rec = held["token"] if held is not None else None           # only a record of THIS file counts
            if rec is not None and rec == tok:
                raise _AlreadyMerged()
            if disk:
                got = j.pull_to_parts(
                    ds, cid, key, meta, win, tok or f"{meta.get('version')}", may_start, made=made, progress=j.log,
                    workers=int(_env_num(source, "AQUEDUCT_UNCTAD_PARSE_WORKERS", PARSE_WORKERS)))
            else:
                rows_k, rows_d, rows_v = j.pull_rows(
                    ds, cid, key, meta, progress=j.log, window=win,
                    spill_token=tok or f"{meta.get('version')}", before_assembly=before_assembly)
        except _AlreadyMerged:
            return _already_merged(tok)
        except j.WindowStop as e:
            tally.deferred_unit(f"{ds}: stopped before the window end - {str(e)[:200]}")
            say(f"STOP before the window end: {e}; every chunk and size-cap answer stays on disk for a later "
                f"pass ({_time.time() - t_pass:.1f}s into the pass)")
            res = _fin(merged_rows=0)
            # THE WINDOW-STOP SIGNAL (Result.window_stop; registry window_stop: true): durable progress is a
            # Facts POST completed this pass (win.posts counts them after they return; its chunk or size-cap
            # answer is kept on disk). Without one the orchestrator records no unit state for the stop.
            res.window_stop = "progress" if win.posts > 0 or made["parts"] else "none"
            return res
        except j.UnsupportedLayout as e:
            return _refuse(f"{ds}: unsupported layout — {str(e)[:160]}")
        except Exception as e:                               # noqa: BLE001 — network/contract
            tally.transient_unit(f"{ds}: {type(e).__name__} — {str(e)[:160]}")
            return _fin(merged_rows=0)

        if not (got["rows"] if disk else rows_k):
            return _refuse(f"{ds}: 200 but zero parseable observations")
        t_asm = _time.time()
        shape_new = got["shapes"] if disk else sorted({_key_parts(k) for k in rows_k})
        if before > 0:
            shape_store = _store_shape(path)
            # on disk: the shape of these stores comes from the footer the first time, which can miss a count (a code
            # with a dot in it): SUBSET, as in the plain update above
            if shape_store is not None and (not set(shape_store) <= set(shape_new) if disk
                                            else shape_new != shape_store):
                return _refuse(f"{ds}: the release's keys have {shape_new} part(s), the store's {shape_store} - "
                               f"a changed key shape is an operator re-key (R22 clean re-pull), REFUSED, nothing "
                               f"merged")
        tbl = None if disk else pa.table({"series_key": pa.array(rows_k, pa.string()),
                                          "obs_date": pa.array(rows_d, pa.date32()),
                                          "value": pa.array(rows_v, pa.float64())})
        t_tbl = _time.time()
        if disk:
            try:
                cuts = j.key_cuts(got["points"] + (_store_points(path, j.KEY_STEP) if before > 0 else []))
            except Exception as e:                           # noqa: BLE001
                if merge._interrupted(e) or merge._unit_timeout_fired():
                    raise                                    # the unit's alarm, in DuckDB's form: it ends the unit
                tally.transient_unit(f"{ds}: the stored keys could not be counted ({e!r}) - not merged"[:200])
                return _fin(merged_rows=0)
            say(f"merge of {before:,} stored and {got['rows']:,} new rows in {len(cuts) + 1:,} key range(s)")
        # TWO-PHASE MARK, phase 1, FAIL CLOSED: if it is not stored, nothing is merged (the chunks stay).
        if not _save_owed(out_dir, {"ds": ds, "form": _OWED if debt["on"] else _MERGING,
                                    "utc": _utc(_time.time())}, source):
            tally.transient_unit("merge: pre-merge owed mark not saved - not merged, chunks kept")
            return _fin(merged_rows=0)
        try:
            try:
                if disk:
                    _n, _last, changed = merge.merge_and_write_bounded(
                        path, new_path=got["paths"], dedup_keys=list(DEDUP), report_changed_keys=True,
                        changed_keys_cap=got["rows"], memory_limit=DISK_MEMORY, batch_rows=DISK_BATCH_ROWS,
                        key_cuts=cuts, fold_key=j.table_of)
                else:
                    _n, _last, changed = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=list(DEDUP),
                                                               report_changed_keys=True,
                                                               changed_keys_cap=max(tbl.num_rows, 1))
            except ValueError as e:
                if disk or not str(e).startswith("report_changed_keys refused"):
                    raise
                say(f"change report refused ({e}) - plain merge, every key handed over")
                merge.merge_and_write(path, tbl, mode="merge", dedup_keys=list(DEDUP))
                changed = None
        except DefinitiveError as e:
            _save_owed(out_dir, owed, source)                # nothing was published
            if not debt["on"]:
                raise
            return _hand_over_all(f"{ds}: merge refused ({e})")
        t_merged = _time.time()
        owes = debt["on"] or changed is None or bool(changed)
        mark_ok = _save_owed(out_dir, {"ds": ds, "form": _OWED, "utc": _utc(_time.time())} if owes else {},
                             source)
        if tok is not None:
            # after the merge AND the post-merge mark: the store now holds this release, whatever happens to
            # the vintage stamp (the orchestrator writes it later). A failed save only costs a later re-walk.
            _save_release(path, ds, tok, source, **({"proof": "merged by the update", "last_obs": max(
                got["cursors"].values())} if disk else {}))
        if disk:                                             # the store holds them now; the chunks stay (see below)
            _shutil.rmtree(j.parts_dir(ds), ignore_errors=True)
        after = blob.row_count(path)
        added = max(0, after - before)
        if added:
            tally.added_unit(added, ds)
        elif changed is None or changed:
            tally.revised_unit(ds)                           # served values changed, no row added
        else:
            tally.added_unit(0, ds)
        cursors = got["cursors"] if disk else _fold(rows_k, rows_d)
        ck = dict(cursors) if (debt["on"] or changed is None) else dict(changed)
        try:
            blob.write_bytes_atomic(path + ".keyshape.json",
                                    _json.dumps({"ds": ds, "key_parts": shape_new}).encode("utf-8"))
        except Exception as e:                               # noqa: BLE001
            say(f"key-shape sidecar not saved ({e!r}); a later pass reads the footer statistics")
        # THE SPILLS ARE KEPT after the merge (review AR-411 O2): the vintage is stamped only later, by the
        # orchestrator and the state push, so a lost CAS or a kill before the push would otherwise make the
        # a later pass re-walk the whole release over the network. A re-issue cannot reuse them: the walk wipes
        # chunks AND size-cap answers at its start under any other full release token.
        if not mark_ok:
            say("post-merge owed mark not saved - the 'merging' mark stays (an over-report, never a loss)")
        say(f"assembly timing: shape+table {t_tbl - t_asm:.1f}s, merge {t_merged - t_tbl:.1f}s, read-back+"
            f"cursors {_time.time() - t_merged:.1f}s; store {after:,} rows; "
            f"{len(changed) if changed is not None else 'unknown'} key(s) changed"
            + (f", {len(ck):,} handed over (owed mark)" if debt["on"] else ""))
        mx = max(cursors.values()) if disk else max(rows_d)
        try:
            res = finalize(tally, after, mx, source=source, series_cursors=cursors)
        except DefinitiveError as e:
            if not owes:
                raise
            say(f"{e} - ROUTE B: {len(ck):,} changed/owed key(s) handed over anyway")
            res = Result(status="partial", obs=after, last_obs_date=mx, new_vintage="date-tail",
                         series_cursors=cursors,
                         error=f"{e}; {len(ck):,} changed/owed key(s) handed over to the CSV step")
        res.changed_keys = ck
        if res.status in ("ok", "no_change") and tok is not None:
            res.new_vintage = tok
        if debt["on"] and res.status == "no_change":
            res.status = "ok"
            res.error = f"{res.error}; {len(ck):,} key(s) carried from an earlier merge's owed mark"
        return _handed(res) if owes else res

    return update
