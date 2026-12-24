"""S3 (extend_by_date) fetcher — U.S. Census Economic Indicators Time Series (EITS).

SCOPE IS EITS + intltrade. clean_full/census holds 80 parquets across SIXTY distinct schemas,
and census is _NATIVE_ONLY (tidy_ok=False) with two resolvers:
  * eits__<flow>.parquet — uniform shape, 1,965,285 rows / 10,950 series, served by
    _resolve_census. Real time series; the API supports a date tail.
  * the other 60 — hundreds of string columns each, served at TABLE grain by
    _resolve_census_table.

THIS SCOPE USED TO BE EITS ONLY, ON A CLAIM THAT WAS FALSE. The line here read: the others "are
periodic snapshots ... A date tail is the wrong instrument: they do not gain periods, they gain
a whole new reference year." Census's own catalogue says otherwise — api.census.gov/data.json
lists every one of them as a `timeseries` dataset with c_vintage null: intltrade, qwi, asm,
aies, bds, govs*, poverty/saipe, healthins/sahie, idb, soma, hhpulse, pseo, hps. They gain
PERIODS. Measured 2026-08-03, 16 intltrade flows sat at 2026-03 while upstream served 2026-04
and 2026-05 — exports/hs alone had 45,659 rows waiting — and that had been true, silently, for
as long as the claim stood. A scope note that asserts why something is out of scope is a claim
like any other, and this one was never checked.

intltrade is now tailed (all 24 flows). What is still out, and WHY for each, is written against
FAMILIES below rather than summarised here, because the reasons differ per family and a summary
is how the original error survived.

WHY IT EXISTS: census is catalogued, served and reachable, and NOTHING updated it. Measured
2026-08-02, all 20 flows probed with zero failures: 19 are BEHIND upstream — monthly flows by
1-2 periods, qfr and qpr by 5 quarters (ours 2025-10 vs upstream 2026-Q1).

THE ONE FLOW THAT IS NOT BEHIND IS NOT A BUG. eits__mhs sits at 2014-10-01: it is the RETIRED
Manufactured Housing Survey, and its replacement eits__mhs2 is present and current. Any
freshness sweep will flag it forever. Do not "repair" it.

API CONTRACT (each clause below was a 400 until it was right):
    GET https://api.census.gov/data/timeseries/eits/<flow>
    time=from YYYY   — a REAL SPACE. The registry note says "time=from+YYYY", which is the
                       URL-ENCODED form; sending the literal string "from+2026" transmits
                       from%2B2026 and returns 400 "unsupported date/time format: +2026".
    get=...          — MUST include time_slot_id. Omit it and every flow except marts returns
                       400 "missing required variable/predicate: time_slot_id".
    for=us:*         — `us` and `time` come back as columns without being asked for.
Verified: the response carries every native column the store holds, so a merged row is never
null in a column the existing data populates.

KEY CONSTRUCTION — RECOVERED FROM THE STORE, NOT RE-CLASSIFIED. ingest_census builds series_key
by joining the columns its heuristic classifier calls dimensions:
    eits/marts|data_type_code=MPCSM|seasonally_adj=yes|category_code=452|program_code=MARTS|
    geo_level_code=US|error_data=no|us=1
Re-running that classifier here would be a silent catastrophe: if it classified ONE column
differently than it did at ingest time, the keys we write would not equal the keys we store,
merge's dedup on (series_key, obs_date) would not match, and every series would DOUBLE. So the
dimension list is parsed back out of an existing stored key instead — the store is the only
authority on what its own keys mean. Same defect class as the cursor key-shape bugs fixed in
fed_board, fhfa and adb.

COVERAGE, NOT JUST FRESHNESS. A date tail asks each flow for periods at or after the newest one
we hold. Over a flow whose history was truncated by an earlier budget-capped ingest, that
freezes the gap permanently while reporting success — the bls failure (R230). So every flow's
series count is compared before and after: a flow that comes back with FEWER distinct series
than we store has not been fully covered, and the run says so rather than reporting a clean ok.

HONEST STATUS (Tally + finalize):
  added_unit(n)     rows merged for a flow
  empty_unit()      flow legitimately returned no rows at/after our boundary (it is current)
  transient_unit()  timeout / 5xx / 429 / unparseable -> partial, existing data untouched
  structural_unit() a 200 with a real header and 0 usable rows from a BOUNDARY re-fetch, which
                    must always re-return at least the boundary period -> DefinitiveError
  revised_unit()    the merge changed stored values and added no row (compared here, _tail_diff)
  deferred_unit()   a stop (budget or window end) or the tail cap left the flow behind -> partial
When finalize raises while some table changed or is owed, the pass is `partial` WITH those tables
(Route B, hagstofa's shape); it raises only when nothing changed.

WINDOW END AND OWED TABLES (PLAN R10.3 step 4, 2026-10-30): see MARGIN_FLOOR_MIN_DEFAULT and
OWED_FILE below. Stated residuals: a requests timeout bounds the connect and each read gap, not a
whole body, so a body that keeps trickling can still pass the ceiling, and its ONLY bound is the
ps1 HARD STOP (ceiling + its grace); _tail_diff reads the merged flow's whole store object a
second time (one more whole-object GET per merged flow under r2); a kill between the final
marker save and the orchestrator's CSV step loses that pass's hand-over; the CSV-phase time is not
measured, so the 5-min floor is a choice; a split slice that answers 204 counts as complete, so once
the stored max passes that month the slice is never asked again; an unreadable owed marker stops
census (fail closed); tables merged by a pass that died BEFORE this change carry no mark and are
re-derived only when a later merge changes them.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import io
import json
import math
import os
import re
import sys
import time
import types

import pyarrow as pa
import requests

from ... import config, blob, merge
from ...error_text import no_request_query
from ...errors import TransientError, DefinitiveError
from ..base import Result
from ._common import (CURSOR_CAP, ROTATION_FILE, Deadline, Tally, _named, api_key,
                      cursors_from_table, finalize, load_rotation, merge_cursor_map, rotate_after,
                      save_rotation)
from . import _census_retired as _retired
from . import _census_revision as _revision

SOURCE = "census"
BASE = "https://api.census.gov/data/timeseries"
DEDUP = ("series_key", "obs_date")
PREFIX = "eits__"

# Store-file families this fetcher will tail. A family is added ONLY after its tail has been
# probed against the live API, because "looks stale" and "is behind" are different facts:
# asm/industry sits at 2016 and is exactly current (2017 and 2018 both 204), while intltrade sat
# at 2026-03 with 2026-04 and 2026-05 published. Unprobed families are tracked in task #62.
FAMILIES = ("eits", "intltrade")
# THE REST OF THE NON-EITS SURVEY, so nobody re-probes what has been probed (2026-08-03). Every
# one of these is a /data/timeseries/ dataset with c_vintage null, so the framing in the module
# docstring above — "periodic snapshots ... they gain a whole new reference year" — is wrong for
# all of them; they gain PERIODS. What differs is whether they are behind and what a tail costs.
#   soma            LEVEL. 5,244 rows at its stored 2025-Q4, 0 at 2026-Q1.
#   hps             LEVEL at 2020, and it is the discontinued Household Pulse Survey. 0 at 2021.
#   asm/aies/govs/poverty/healthins   LEVEL (measured separately). asm/industry is CURRENT at
#                   2016 — 2017 and 2018 both 204 — so a freshness sweep will flag it forever.
#   hhpulse         UNRESOLVED, not level: it returns 0 rows even for its OWN stored frontier
#                   (2024), so the request shape is wrong rather than the source being current.
#                   Do not read that 0 as "up to date".
#   pseo/earnings, pseo/flows   NOT date-tailable at all — no `time` column; the grain is a
#                   graduation cohort (GRAD_COHORT_YEARS), not a period.
#   idb/1year, idb/5year   COMPLETE through 2026 (1978..2026, 49 periods, 2,763,360 rows for
#                   1year) and NOT behind in any staleness sense. Upstream answers 2027, 2030,
#                   2050 and 2100 with identical row counts (68,781 / 227) because the IDB
#                   PROJECTS to 2100. Ingesting those is a product decision about whether we
#                   serve forward projections — ~74 further periods, ~5.1M rows for 1year — and
#                   it is a backfill, not a tail. The module already treats forward-dated periods
#                   as not-evidence-of-recency; this is the other half of that same question.
#
# qwi IS NOT HERE BECAUSE IT IS NOT BEHIND. All three (qwi/rh, qwi/sa, qwi/se) sit at 2025-Q3
# and that is upstream's latest: for=state:01 returns 6 rows at 2025-Q3 and ZERO at 2025-Q4 and
# 2026-Q1. Worth writing down because adding it would not be cheap — qwi rejects for=state:* with
# 400 "wildcard not supported in 'for' clause for this hierarchy", so a tail means one request
# per state per period, and its variables.json requires THIRTEEN predicates (education, year,
# ownercode, seasonadj, ethnicity, industry, firmsize, firmage, race, sex, agegrp, periodicity,
# quarter) against the five dimensions the store's key carries. That is a per-state iteration
# mechanism, and none of it is needed while the source is current. Re-probe before building it.
#
# bds IS NOT HERE, AND THE REASON IS NOT THE OBVIOUS ONE. It is genuinely behind (stored 2022,
# upstream publishing 2023) and its under-keying is solvable — (series_key, obs_date, NAICS) is
# unique at 5,910 = 5,910, which is why _EXTRA_DIMS still carries it. What stops it is the
# COLUMN SET: asking for the 21 columns the store holds returns 5,910 rows for 2022 and ZERO
# for 2023, while asking for just three required variables returns 5,516 rows for 2023. Every
# one of the 21 is known to the API, so this is not an unknown-variable rejection — the 2023
# vintage simply does not populate them all, and Census answers an empty result rather than
# nulls. `time=from 2022` also returns 2022 ONLY, so the annual from-tail cannot reach it either.
# Tailing bds needs a PER-VINTAGE column set, which is a different mechanism from a date tail.

# Flows whose `for=` predicate is NOT the us/state pair. Census answers us:* and state:* with
# 400 "unknown/unsupported geography hierarchy" for these; their geography.json lists
# world / usitc standard international regions / ... instead. Discovered by asking the API
# rather than guessing, and the 16 intltrade flows NOT listed here need no `for` at all.
_WORLD_GEO_SUFFIXES = ("export", "import")

# FLOWS THAT CANNOT BE TAILED BECAUSE THEIR DEDUP KEY DOES NOT IDENTIFY A ROW. Empty today.
#
# merge_and_write dedups on the key it is given. If a store holds many rows sharing one, the
# first incremental merge does not add a tail — it collapses the file; never-shrink refuses that
# below min_ratio, so the flow fails every run with a baffling "refusing shrink 3,356,888->4,400"
# that reads as a fetcher bug and is not one.
#
# It bit here. I enabled the intltrade family before checking, and tools/audit_dedup_uniqueness.py
# then found 11 of its 24 flows holding many rows per (series_key, obs_date) — statehs 3,356,888
# rows under 4,400 pairs, imports/usda 8,773 under 390. They were excluded by name.
#
# THE EXCLUSION IS GONE BECAUSE THE DIAGNOSIS WAS INCOMPLETE, not because the risk was. Looking
# at one collapsed group: 44 rows sharing a (key, obs_date) differ by DISTRICT — '01' PORTLAND
# ME, '02' ST. ALBANS VT — a real dimension the ingester left out of series_key. The rows are
# distinct observations, so the key was too narrow; the STORE was not wrong. And because these
# tables are served at TABLE grain (_resolve_census_table: ids are `census:<table>[#part]`,
# predicate obs_date.is_valid()), series_key plays no part in resolution — so widening the dedup
# key repairs the merge and changes NO published id. See _dedup_for. Verified unique on the FULL
# data of all 11 files: distinct(key) == rows, 11 of 11.
#
# Kept as an empty dict rather than deleted: the exclusion path below is still the right home for
# the next flow whose rows a wider key cannot separate either.
_UNDER_KEYED: dict = {}

# Most month-grained periods one flow will walk in a single run. A DISCLOSED bound: a file that
# has fallen a long way behind converges over ticks rather than spending the whole budget in one
# flow, and the caller says how many it deferred instead of pretending it caught up.
_MAX_TAIL_MONTHS = int(os.environ.get("CENSUS_MAX_TAIL_MONTHS", "6"))


def _store_name(flow: str) -> str:
    """flow path -> store file stem. The inverse of _flows()'s '__' -> '/'."""
    return flow.replace("/", "__")


# Period-suffixed measure columns. intltrade puts every measure in a column ending _MO or _YR
# (ALL_VAL_MO, GEN_CIF_YR, VES_WGT_MO, CAL_DUT_YR, CC_MO, ...); everything else is a dimension.
_MEASURE_SUFFIXES = ("_MO", "_YR")

# DIMENSIONS THE series_key OMITS, per flow, where the period-suffix rule does not apply.
#
# The _MO/_YR split works for intltrade because every measure there is period-suffixed. It does
# NOT generalise: bds's measures are FIRM, ESTAB, EMP, JOB_CREATION, ... — no suffix at all — so
# the same rule would sweep the measures INTO the key and a revised value would duplicate
# instead of overwriting, which is exactly the failure treasury's identity rule exists to avoid.
#
# bds measured: 5,910 rows under 15 distinct (series_key, obs_date); one collapsed group of 394
# rows differs only by NAICS ('00', '11', '113', '1131' — hierarchical industry codes), the
# dimension the ingester left out. (series_key, obs_date, NAICS) is UNIQUE at 5,910 = 5,910,
# with all 18 measure columns excluded.
#
# An explicit list rather than another heuristic, because a heuristic that is right for one
# family and silently wrong for the next is worse than no heuristic. The principled source when
# this grows is the API's own <flow>/variables.json `required` list — those are the predicate
# (dimension) variables — but one entry does not justify a cached fetch per flow.
_EXTRA_DIMS = {
    "bds": ("NAICS",),
}


def _dedup_for(flow: str, data_cols: list) -> tuple:
    """The dedup key for THIS flow.

    WHY intltrade NEEDS A WIDER KEY THAN (series_key, obs_date). The ingester built series_key
    from only some of each table's dimensions, so the pair does not identify a row: measured on
    the full files, intltrade/exports/statehs holds 3,356,888 rows under 4,400 distinct pairs
    and imports/usda 8,773 under 390. Inspecting one collapsed group shows why — 44 rows sharing
    a (key, obs_date) differ by DISTRICT ('01' PORTLAND ME, '02' ST. ALBANS VT, ...), a real
    dimension the key simply omits. Deduping on the pair would not extend the file, it would
    collapse it; never-shrink refuses that below 97%, so 11 of 24 flows could never be tailed.

    RE-KEYING THE STORE IS NOT REQUIRED, and this is the part worth stating: these tables are
    served at TABLE grain (_resolve_census_table — catalog ids are `census:<table>[#part]` and
    the predicate is simply obs_date.is_valid()), so series_key plays no part in resolution.
    Widening the dedup key changes NO published id — unlike #46's re-key class.

    MEASURES ARE EXCLUDED, following treasury's reasoning exactly: a revised value must
    overwrite its row rather than form a new key and duplicate. In intltrade every measure is
    period-suffixed (_MO/_YR) and every dimension is not, so the split is mechanical rather than
    a guess. Verified on the FULL data of all 11 affected files: distinct(key) == rows in 11 of
    11, i.e. the wider key identifies a row exactly.

    EITS IS DELIBERATELY UNTOUCHED. Its measure is `cell_value`, which has no period suffix and
    would therefore be read as a dimension here — putting the measure in the key, so a revision
    would duplicate instead of overwriting. Its own key is already unique (eits__marts: 58,562
    rows, 58,562 distinct pairs), so it keeps DEDUP.
    """
    if flow.startswith("intltrade/"):
        dims = [c for c in data_cols
                if c not in ("series_key", "obs_date", "time")
                and not c.upper().endswith(_MEASURE_SUFFIXES)]
        return tuple(["series_key", "obs_date"] + dims)
    extra = [c for c in _EXTRA_DIMS.get(flow, ()) if c in data_cols]
    return tuple(list(DEDUP) + extra) if extra else DEDUP
BUDGET_MIN = float(os.environ.get("CENSUS_BUDGET_MIN", "20"))

# THE WINDOW END (PLAN R10.3 step 4, the wid template of econ #205). BUDGET_MIN above is this
# fetcher's OWN budget, and on the desktop it is not even that: run_local_heavy.ps1 sets
# AQUEDUCT_BUDGET_MIN_OVERRIDE=360, which Deadline uses in its place. So census never knew when the
# pass ends; it started flows until the ps1 HARD STOP killed it ten minutes after the run ceiling,
# with no Result, no cursors and no CSV step for what it had already merged. Now, when the
# orchestrator has set a run ceiling (orchestrate._RUN_DEADLINE_TS, from AQUEDUCT_RUN_BUDGET_MIN,
# which the ps1 clamps to the time left before the CI window), census stops starting work when
# the time left is below the margin:
#     margin = floor + 2 x (longest request + longest merge seen this pass)
# A stop check precedes every request (each flow, each time window, each split part), and what
# can follow one check is at most one request and this flow's merge. Each request is also CLAMPED
# to end by (ceiling - floor): its timeout is cut to the time left and no retry starts after it
# (_fetch). The floor is the TAIL reserved for the last merge, finalize and the orchestrator's CSV
# step. It is AQUEDUCT_CENSUS_MARGIN_MIN, default 5 min, a CHOSEN value, not a measurement: the plan's
# measured margin (W3: from >= 7 days of the per-flow timing lines this module now prints) does
# not exist yet. With no ceiling (CI, a bare --source run) the window check does nothing.
MARGIN_FLOOR_MIN_DEFAULT = 5.0

# OWED TABLES (two-phase marks), data/clean_full/census/_census_owed.json: {table_id: form}.
# census's CSVs are TABLE grain (catalogue ids census:<store file>[#part]), so a table's served
# CSVs are re-derived whenever its id is in a Result's series_cursors and the pass reaches the CSV
# step. Before this, a pass killed after a merge published (or one whose finalize raised on a
# structural flow) returned no Result, and the next pass handed the table over again ONLY if some
# flow added a row: a re-merge of rows already stored, or a revision-only republish, booked
# added=0, the pass ended no_change and the CSV step never ran (measured on main 5084a528d,
# F:/work/econ_census_cap_tmp/pk_main.log S1/S2). Forms:
#   "merging"  written BEFORE a merge publishes; if that save fails the merge is not attempted.
#   "owed"     the merge landed (and changed the table, or the table was owed already).
# Both forms mean the same thing to the next pass: hand the table over (its id in series_cursors,
# whatever happens to its flow) and do not end no_change. A mark is removed only at the end of an
# update that returns a Result carrying it. Over-reporting re-derives identical CSVs; it never
# leaves a changed one behind.
OWED_FILE = "_census_owed.json"
_MERGING = "merging"
_OWED = "owed"
_MARK_FORMS = (_MERGING, _OWED)
RATE = 0.3
TIMEOUT = 120
TIMEOUT_LARGE = int(os.environ.get("CENSUS_TIMEOUT_LARGE", "420"))   # month-grained bulk flows
MAX_ATTEMPTS = 3
_TRANSIENT_HTTP = (429, 500, 502, 503, 504)

# Columns the API returns without being listed in get= (they are the predicates).
_IMPLICIT = ("time", "us", "world")
# `world` joined this list for the same reason `us` is in it: Census returns the GEOGRAPHY as a
# column named after the hierarchy you asked for, without being asked. The 8 intltrade
# *export/*import flows use for=world:*, so their stored schema carries a `world` column, and
# sending it in get= earns 400 "unknown variable 'world'" — the geography is a response column,
# never a request variable. Found by running the real get list: an earlier hand-probe with three
# hand-picked columns worked precisely because it happened not to include it.
# Never requested in get=: derived here, not served by the API.
_DERIVED = ("series_key", "obs_date")

# NEVER A PIN, compared lower-case: the geography and time columns the API returns BECAUSE of the
# request (for=us:* / for=world:* / for=state:*, time=...), and the query's own parameter names.
#
# WHY. The pins (_dims_from_store) are read from the store: any column holding one value
# everywhere becomes `<col>=<value>` on the request. `us` (EITS, '1') and `world` (the 8 BETA
# intltrade flows, '1') hold one value everywhere - because they ARE the geography we asked for -
# and they sit in the stored series_key too. They were removed from get= (_IMPLICIT) but not from
# the pins, so from 345fa2dec (2026-09-21) every EITS and BETA request sent us=1 or world=1 and
# Census answered HTTP 400 "unknown predicate variable". Run 2701 (2026-10-10): 29 of 45 flows
# refused, 8 BETA + 21 EITS; in its 45 pinning lines exactly those 29 carry us or world. Checked
# against the publisher's own variables.json for all 29 (2026-10-26): us and world are not
# variables at all, and every other pin name is a declared string predicate - except eits/qtax's
# NATION, which variables.json lists with NO predicateType, like STATE, because it is the
# nation-level geography column (qtax's geography.json levels are us and state). So `nation` is
# dropped wherever the flow sends for=us:* (_GEO_ALIASES), and only there.
#
# `state` and `nation` ARE NOT in this fixed set, on purpose (review AR-388): intltrade's statehs /
# statenaics carry STATE as an ordinary grain variable in series_key and send no for= at all
# (imports/statehs even splits its request on STATE); dropping a single-valued STATE there would
# widen the request to every state - the CTY_CODE double count. STATE is dropped only when THIS
# flow sends for=state:* (EITS, see _predicates), NATION only when it sends for=us:*.
#
# Dropping one of these pins narrows nothing: the `for=` predicate already selects that geography.
# This is the opposite of dropping CTY_CODE (a real grain selector, whose loss double-counts).
#
# APPLIED TO THE FINAL pins dict, in update(), whatever produced the pin: on 20 of the 21 EITS
# flows `us=1` is a series_key dimension and comes from the key-derived pins, on eits/qtax and the
# 8 BETA flows it comes from _single_valued_columns (review AR-388).
_NEVER_PIN_REQUEST = frozenset({"time", "us", "world",
                                "get", "for", "in", "key", "ucgid"})
# Columns that ARE the geography of a hierarchy under another name: for=us:* also returns the
# nation-level column NATION on eits/qtax (variables.json: no predicateType).
_GEO_ALIASES = {"us": ("nation",)}


def _request_pins(pins: dict, preds=()) -> tuple[dict, list]:
    """(pins safe to send, names dropped). Drops _NEVER_PIN_REQUEST and, for every `for=`
    predicate this flow sends, its hierarchy name ('us:*' -> 'us', 'state:*' -> 'state') and that
    hierarchy's aliases (_GEO_ALIASES), case-insensitively. Every other pin is returned unchanged
    and in order."""
    blocked = set(_NEVER_PIN_REQUEST)
    for p in preds:
        if p:
            h = p.split(":", 1)[0].strip().lower()
            blocked.add(h)
            blocked.update(_GEO_ALIASES.get(h, ()))
    keep = {k: v for k, v in pins.items() if k.lower() not in blocked}
    dropped = [k for k in pins if k.lower() in blocked]
    return keep, dropped


def implemented() -> bool:
    return True


def _api_key() -> str | None:
    """CENSUS_API_KEY from the environment, else from .env (registry key_env).

    Thin wrapper over the shared _common.api_key, which bea now uses too — the same
    "the key is in .env and nothing loads .env" problem, found twice in one day.
    """
    return api_key("CENSUS_API_KEY")


def _ingest():
    """The ingester, for parse_obs_date and series_key_of. Reused, never reimplemented."""
    root = config.ROOT
    if root not in sys.path:
        sys.path.insert(0, root)
    from jobs import ingest_census as J
    return J


def _flows(out_dir: str, excluded: list | None = None, today=None, environ=None) -> list[str]:
    """Full flow PATHS that already exist on disk, e.g. "eits/marts", "intltrade/exports/hs".
    We never mint a new flow here — a flow that has never been ingested is backfill, not a
    date tail.

    A flow the PUBLISHER retires (_census_retired.RETIRED_UPSTREAM, the one list the full
    re-ingest job reads too) is left out from its effective date, with a loud line per flow, and
    appended to `excluded` so the caller can name it in the run note. See that module for when the
    switch takes effect and why.

    WAS EITS-ONLY, AND THAT WAS A MEASUREMENT ERROR, NOT A DESIGN. The module docstring called
    the other files "periodic snapshots ... they do not gain periods, they gain a whole new
    reference year". Census's own catalogue disagrees: api.census.gov/data.json lists every one
    of them as a `timeseries/` dataset with c_vintage null — intltrade, qwi, asm, aies, bds,
    govs*, poverty/saipe, healthins/sahie, idb, soma, hhpulse, pseo, hps. They gain PERIODS, so
    the same date tail applies, and 17 were measured behind on 2026-08-03: the 16 intltrade
    flows sat at 2026-03 while upstream served 2026-04 and 2026-05 (exports/hs alone had 45,659
    rows waiting), and bds sat at 2022 against an available 2023.

    FAMILIES ARE OPT-IN, deliberately. Only families whose tail has actually been probed are
    listed: asm/industry looks ten years stale at 2016 and is EXACTLY current (2017 and 2018
    both return 204), so adding a family before measuring it invents work and then reports
    failure at it. The rest stay out until probed — see task #62 for what is still unmeasured.
    """
    names = [f for f in blob.list_parquets(out_dir) if not f.endswith("__series.parquet")]
    out = []
    for f in names:
        if not f.endswith(".parquet"):
            continue
        stem = f[:-len(".parquet")]
        if stem.split("__", 1)[0] not in FAMILIES:
            continue
        flow = stem.replace("__", "/")
        if flow in _UNDER_KEYED:
            # Excluded LOUDLY, not silently: a flow quietly missing from the tail is
            # indistinguishable from one that is up to date, and that is how a source reports
            # health it does not have.
            rows, pairs = _UNDER_KEYED[flow]
            print(f"[{SOURCE}] {flow}: NOT tailed — store holds {rows:,} rows under only "
                  f"{pairs:,} distinct (series_key, obs_date); a merge would collapse it. "
                  f"Re-key first (tools/audit_dedup_uniqueness.py).", flush=True)
            continue
        out.append(flow)
    kept, gone = _retired.split_retired(sorted(out), today=today, environ=environ)
    for flow, eff, notice in gone:
        print(_retired.exclusion_line(f"[{SOURCE}]", flow, eff, notice), flush=True)
        if excluded is not None:
            excluded.append(flow)
    return kept


# NEVER PINNED, however single-valued the store looks. LAST_UPDATE is a revision marker, not a
# grain selector: pinning it to the value we happen to hold would silently exclude exactly the rows
# a refresh exists to collect - the revised ones.
_NEVER_PIN = {"LAST_UPDATE", "TIME", "YEAR", "MONTH", "QUARTER"}


def _dims_from_store(path: str) -> tuple[list[str], list[str], list, dict]:
    """(dim_cols, data_cols) recovered from the stored data itself.

    dim_cols come from parsing one existing series_key — see the module docstring for why
    re-running the ingest classifier here would silently double every series. data_cols is
    every non-derived column the parquet holds, so what we write matches what is there.
    """
    schema = blob.read_schema(path)
    cols = [c for c in schema.names if c not in _DERIVED]
    tbl = blob.read_table(path, columns=["series_key"])
    if tbl.num_rows == 0:
        # FOUR values on EVERY path. This returned a 2-tuple while the caller unpacked four,
        # which is a ValueError that kills the whole source - unreachable today only because
        # `mx is None` short-circuits before it, so it would have waited for an unrelated edit.
        return [], cols, [], {}

    # THE UNION ACROSS EVERY KEY SHAPE, NOT ONE SAMPLE.
    #
    # series_key_of omits a dimension whose value is empty, so a flow with heterogeneous
    # geography has MORE THAN ONE key shape and no single key lists them all. eits/qtax is
    # the case: its US rows carry `us` and no STATE (STATE is null at national level), its
    # state rows carry STATE and no `us`. Sampling key[0] — a US row — produced a dimension
    # list with `us` and without STATE, so every state row got built with the wrong shape.
    # That is what created 1,209 duplicate series before the shape guard existed.
    #
    # Taking the union restores both: on a US row STATE is empty and drops out, on a state
    # row `us` is absent and drops out, and each reproduces its own stored shape exactly.
    # Order is first-seen so keys stay byte-identical to what the ingester wrote.
    dims: list[str] = []
    seen: set = set()
    shapes: dict = {}
    first: dict = {}          # dim -> the first value seen
    single: dict = {}         # dim -> has it held exactly ONE value so far
    present: dict = {}        # dim -> in how many keys it appears
    n_keys = 0
    for k in tbl.column("series_key").to_pylist():
        if not k:
            continue
        n_keys += 1
        order = [seg.split("=", 1)[0] for seg in k.split("|")[1:] if "=" in seg]
        shapes.setdefault(frozenset(order), order)           # one ORDER per dimension SET
        for seg in k.split("|")[1:]:
            if "=" not in seg:
                continue
            name, val = seg.split("=", 1)
            present[name] = present.get(name, 0) + 1
            if name not in first:
                first[name], single[name] = val, True
            elif single[name] and val != first[name]:
                single[name] = False
        for name in order:
            if name not in seen:
                seen.add(name)
                dims.append(name)
    # THE GRAIN WE STORE, expressed as request pins. A dimension the store holds at exactly ONE
    # value, in EVERY key, is not a dimension we vary - it is a slice we took. Asking the API for
    # it unpinned makes it return every value of that dimension, which is how this fetcher came to
    # request every country while storing only the country aggregate: ~200x the rows, and an
    # HTTP 500 rather than data (measured 2026-09-20; pinning returned exactly the stored row
    # count). Present-in-every-key is required so a heterogeneous shape cannot be narrowed away.
    pins = {n: first[n] for n in dims
            if single.get(n) and present.get(n) == n_keys and n.upper() not in _NEVER_PIN}
    # AND THE SINGLE-VALUED COLUMNS THAT ARE NOT IN THE KEY. This is where the worst case lives.
    # exports/hs, imports/hs and imports/statehs each store exactly ONE CTY_CODE ('-', the
    # all-countries total the ingester deliberately requests) - but CTY_CODE is not part of their
    # series_key, so a key-only derivation cannot see it and the request still asks for every
    # country. Those rows come back at a FINER grain than we store, and because the key omits
    # CTY_CODE a per-country row rebuilds the SAME series_key as the world total: it passes the
    # known-series filter and ADDS, because the dedup keys do include CTY_CODE. That is silent
    # double counting under a published id, which is worse than the 500 it replaces.
    pins.update(_single_valued_columns(path, [c for c in cols if c not in pins]))
    # These are the STORE's single-valued columns, geography included. update() removes the
    # request's own geography/time (_request_pins) before anything is sent, and prints what it
    # removed - done there, once, because only there are the flow's `for=` predicates known.
    return dims, cols, list(shapes.items()), pins


# FLOWS THAT NEED THEIR REQUEST SPLIT, DECLARED - not inferred from a failure.
#
# An explicit list rather than another heuristic, following this file's own precedent. A fallback
# that split whenever a request raised was reviewed and rejected: TransientError carries no status
# and no timing, so a network blip would fan out into seven requests, and at 3 attempts x ~150 s a
# failing value costs 457 s before the next one is even tried.
#
# Two flows need it, and each was shown to work before being added. Row counts, not status codes:
# the one split accepted on a 200 alone turned out to be 109x the stored grain (R1066).
#
#   exports/naics, split on COMM_LVL. With pins alone it returns HTTP 500 at ~151 s; split, every
#   value succeeds and the parts reproduce the stored month EXACTLY (2026-03):
#       '-' 137, MAN 134, NA2 1,016, NA3 3,656, NA4 11,612, NA5 21,029, NA6 36,044
#       summed 73,628 against 73,628 stored, 0 failures, ~537 s for the month.
#
#   imports/statehs, split on STATE. Also 500 with pins alone. All 53 stored states fetched:
#       summed 4,935 against 4,935 stored, 0 failures, 0 per-state mismatches, 2.0 min
#       for the month at 2.3 s a slice - 53 requests is affordable precisely because each
#       one is ~93 rows.
# Cost is the reason this is a list and not a rule: a split multiplies request count, so it is
# earned per flow by measurement, not applied wherever a dimension happens to be available.
_SPLIT_DIM = {"intltrade/exports/naics": "COMM_LVL",
              "intltrade/imports/statehs": "STATE"}


def _split_requests(flow: str, path: str, dims: list, pins: dict) -> list:
    """The pin dicts to request for one (time, pred) slice - normally one, or one per stored value
    of this flow's declared split dimension.

    The dimension MUST be part of the series_key: splitting on a dimension the key omits would
    iterate values the key cannot distinguish, and rows for a value we do not store would rebuild
    an existing key and merge as if they belonged to it.
    """
    d = _SPLIT_DIM.get(flow)
    if not d or d not in dims:
        return [pins]
    try:
        vals = sorted({v for v in blob.read_table(path, columns=[d]).column(d).to_pylist() if v})
    except Exception:
        return [pins]                      # cannot enumerate -> one request, as before
    return [dict(pins, **{d: v}) for v in vals] or [pins]


def _single_valued_columns(path: str, candidates: list) -> dict:
    """{column: value} for columns holding exactly ONE value in the whole file.

    Read from parquet ROW-GROUP STATISTICS (min == max in every group, and the same value in all
    of them), so this costs metadata rather than a scan - the alternative, reading twenty string
    columns of an 8.7M-row file, is not something a fetcher should do. Returns {} when the file is
    not reachable as a local parquet or any statistic is missing: an unprovable column is simply
    not pinned, which is the safe direction (R900 - it never guesses single-valued).
    """
    try:
        import pyarrow.parquet as _pq
        if not os.path.isfile(path):
            return {}
        md = _pq.ParquetFile(path).metadata
    except Exception:
        return {}
    names = {n: i for i, n in enumerate(md.schema.names)}
    out = {}
    for col in candidates:
        # Pin identifiers, never their labels. CTY_NAME is single-valued precisely BECAUSE
        # CTY_CODE is, so pinning it adds no narrowing - it only adds a way to fail, since the
        # label text is the publisher's prose and a filter on it is not something the ingester
        # ever relies on (jobs/ingest_census.py pins the CODE).
        if col.upper() in _NEVER_PIN or col.upper().endswith("_NAME") or col not in names:
            continue
        j, val, ok = names[col], None, True
        for g in range(md.num_row_groups):
            st = md.row_group(g).column(j).statistics
            if st is None or not st.has_min_max or st.min != st.max:
                ok = False
                break
            if val is None:
                val = st.min
            elif st.min != val:
                ok = False
                break
        if ok and val is not None:
            out[col] = val
    return out


def _key_for(J, row, hidx, dims, shapes, path):
    """Rebuild a row's series_key using the ORDER of the stored shape it belongs to.

    A flat dimension list is not enough. series_key_of joins in the order it is given, so a
    row whose dimensions are correct but ORDERED differently yields a permuted key — which
    merge treats as a brand-new series, not an update. eits/qtax stores STATE fourth in its
    state keys while a union built over its US-majority rows appends STATE last; feeding that
    union to series_key_of produced 1,209 keys the store had never held.

    So: work out which dimensions this row actually populates, find the stored shape with
    exactly that dimension SET, and join in THAT shape's order. Returns None when no stored
    shape matches — a genuinely new shape, which the caller refuses rather than invents.
    """
    present = frozenset(
        c for c in dims
        if (i := hidx.get(c)) is not None and i < len(row)
        and row[i] is not None and row[i] != "")
    for keyset, order in shapes:
        if keyset == present:
            return J.series_key_of(row, hidx, order, path)
    return None


def _stored_max(path: str):
    """Newest obs_date we hold for a flow, or None."""
    try:
        tbl = blob.read_table(path, columns=["obs_date"])
        if tbl.num_rows == 0:
            return None
        import pyarrow.compute as pc
        return pc.max(tbl.column("obs_date")).as_py()
    except Exception:                                        # noqa: BLE001
        return None


def _geo_col(cols: list[str]) -> str | None:
    for c in cols:
        if c.lower() == "geo_level_code":
            return c
    return None


def _store_geo_levels(path: str, gcol: str) -> set:
    try:
        tbl = blob.read_table(path, columns=[gcol])
        return {v for v in tbl.column(gcol).to_pylist() if v}
    except Exception:                                        # noqa: BLE001
        return set()


def _predicates(levels: set) -> list[str]:
    """`for=` predicates this tail requests. US ONLY, deliberately — see below.

    20 of the 21 EITS flows are entirely geo_level_code=US, so us:* is complete for them.
    eits/qtax is not: it stores 77 US series and 1,344 STATE ones, and a us-only tail cannot
    refresh those. I tried adding `for=state:*` and REVERTED it, because the state response
    does not carry the same dimensions as the stored state rows:

        stored  ...|GEO_ID=0400000US32|...|STATE=32|...|GEO_LEVEL_CODE=NV
        state:* ...|GEO_ID=0400000US01|...            |GEO_LEVEL_CODE=AL|us=01

    No STATE, an extra us — so series_key_of produces a key SHAPE the store has never held,
    and the merge adds 1,209 brand-new series instead of extending the 1,344 that exist.
    Measured in a sandbox: qtax went 1,421 -> 2,630 distinct series. That is silent
    duplication of real data, which is far worse than the gap it was meant to close.

    Two causes, one fixed and one not:
      * _dims_from_store sampled ONE key. qtax's US rows carry `us` and no STATE (null at
        national level); its state rows carry STATE and no `us`. A single sampled US key
        produced a dimension list with no STATE at all. FIXED — the dimension list is now
        the union across every stored key.
      * ORDER still differs. The stored state key places STATE fourth
        (GEO_ID|CATEGORY_CODE|SEASONALLY_ADJ|STATE|ERROR_DATA|...), while a first-seen union
        over US-majority rows appends it last. series_key_of joins in dim order, so the
        rebuilt key is a permutation of the stored one — a DIFFERENT key. Re-enabling
        state:* with the union still produced 1,209 unknown shapes; the guard refused all of
        them, which is the guard working.
    Both are fixed: dimensions come from the union across stored keys, and each row is keyed
    with the ORDER of the stored shape whose dimension set it matches (see _key_for). A row
    matching no stored shape is dropped rather than invented, and the shape guard remains as
    the backstop.
    """
    preds = []
    if not levels or "US" in levels:
        preds.append("us:*")
    if levels - {"US"}:
        preds.append("state:*")
    return preds or ["us:*"]


def _predicates_for(flow: str, levels: set) -> list:
    """`for=` predicates for THIS flow. A list entry of None means send no `for` at all.

    The us/state reasoning above is EITS-specific and stays exactly as it was. The other
    families were probed on 2026-08-03 and answer differently:
      * 16 intltrade flows accept get= + time= with NO `for` — sending one is not required and
        the request succeeds without it (exports/hs returned 44,997 rows for 2026-03 that way).
      * the 8 *export/*import variants REQUIRE one, and it is not us/state: both return
        400 "unknown/unsupported geography hierarchy". Their geography.json lists
        world / usitc standard international regions / usitc standard countries and areas, and
        `for=world:*` is accepted (enduseexport 16,137 rows at 2025-12, sitcimport 85,288).
    Determined by asking <flow>/geography.json, not by guessing — the two wrong guesses cost a
    round of 400s each.
    """
    if flow.startswith("eits/"):
        return _predicates(levels)
    if flow.startswith("intltrade/"):
        leaf = flow.rsplit("/", 1)[-1]
        return ["world:*"] if leaf.endswith(_WORLD_GEO_SUFFIXES) else [None]
    return _predicates(levels)


_SHAPE = re.compile(r"=[^|]*")


def _shape(key: str) -> str:
    """A series_key with its VALUES blanked: the structural signature of the key."""
    return _SHAPE.sub("=*", key)


def _store_keys(path: str) -> set:
    """Every series_key the flow already publishes."""
    try:
        return {k for k in
                blob.read_table(path, columns=["series_key"]).column("series_key").to_pylist()
                if k}
    except Exception:                                        # noqa: BLE001
        return set()


def _stored_series(path: str) -> int:
    try:
        import pyarrow.compute as pc
        return pc.count_distinct(
            blob.read_table(path, columns=["series_key"]).column("series_key")).as_py()
    except Exception:                                        # noqa: BLE001
        return 0


def _time_windows(flow: str, mx) -> list[str]:
    """The `time=` values to request for this flow, from its stored frontier forward.

    EITS ASKS FOR A WHOLE YEAR AND THAT IS CORRECT FOR IT — `time=from YYYY` in one request,
    because a flow like eits/marts answers ~1,000 rows for a year over ~10 columns.

    intltrade CANNOT be fetched that way, and this was found by running it, not by reading it:
    `time=from 2026` on intltrade/imports/naics (47 stored columns, ~69k rows in a SINGLE
    month) read-timed-out at 120s. exports/hs is ~45k rows/month. A whole-year pull there is
    hundreds of thousands of rows over 47 columns in one response — the request is not slow,
    it is the wrong shape.

    So month-grained families walk forward one period at a time from the stored max. The
    boundary month is re-requested (merge dedups it) so a same-month revision is not missed,
    and the walk stops at today because a future month is a 204 and costs a round trip to
    learn. Bounded: at most _MAX_TAIL_MONTHS, so a long-frozen file cannot spend the whole
    budget in one flow — it converges over ticks instead, like every other bounded sweep here.

    WHAT IS MERGED IS WHAT IS ASKED (_tail_floor, R1830). intltrade asks from the boundary month and
    merges from it. EITS asks `from <boundary year>` and merges EVERY row it gets back from 1 January
    of that year, so a revised earlier month of the boundary year overwrites its stored row (keyed on
    (series_key, obs_date); nothing is deleted). Until 2026-11 the row filter kept only rows dated at
    or after the stored max MONTH and threw the rest of the year away although the request had
    fetched it: measured 2026-11-06 against the 2026-10-27 store, marts 652, ftd 30 and resconst 67
    such rows differed from the API (AR-449).

    FORWARD ONLY BEFORE THAT YEAR, AND THAT IS WHY THE ANNUAL RE-PULL EXISTS (R1819). Nothing older
    than the boundary month (intltrade) or the boundary year (EITS) is asked by the tail, so the
    publisher's restatement of complete prior years never reached the store: imports/hitech
    2023-01..2025-12 differs from what the API serves (AR-442), and EITS marts 2021 differs in 929 of
    2,016 rows and 2024 in 1,099 (AR-449). Both families are re-pulled by _census_revision.py, each
    OFF until its own activation is set.
    """
    if not flow.startswith("intltrade/"):
        return [f"from {mx.year}"]
    today = dt.date.today()
    out, y, m = [], mx.year, mx.month
    while len(out) < _MAX_TAIL_MONTHS:
        out.append(f"{y:04d}-{m:02d}")
        if (y, m) >= (today.year, today.month):
            break
        m += 1
        if m > 12:
            m = 1
            y += 1
    return out


def _tail_floor(flow: str, mx):
    """The oldest obs_date the tail MERGES for this flow: the first period its request asks for.

    intltrade: the stored max (its first window is the boundary month). EITS: 1 January of the stored
    max's year, because `from <year>` returns the whole year and every month of it is a row the
    publisher may have revised (R1830)."""
    if flow.startswith("intltrade/"):
        return mx
    return dt.date(mx.year, 1, 1)


def _why(e: Exception, limit: int = 120) -> str:
    """A one-line reason for a sub-unit note: the exception's type and its message, trimmed.

    Kept short on purpose - these notes are concatenated into one `unit_state.last_error` across
    every failing sub-unit, so a full traceback per flow would push the useful part out of view.
    Never returns an empty string: a note that says nothing is what this exists to stop.
    """
    msg = " ".join(no_request_query(str(e)).split())[:limit]
    return f"{type(e).__name__}: {msg}" if msg else type(e).__name__


# A BROKEN STREAM IS RETRIED LIKE A DROPPED CONNECTION. requests raises ChunkedEncodingError when
# census.gov resets the connection while the body is streaming ("Connection broken:
# ConnectionResetError(10054 ...)"), and ContentDecodingError for a body cut inside its compression.
# Neither is a requests.ConnectionError: both derive from RequestException only. So they escaped
# this retry loop and update() itself, and the orchestrator booked the WHOLE source transient_fail
# with no Result - no cursors, no CSV derive for flows already merged in that pass. It happened
# twice: run 542 (2026-08-06, 7,055 s) and run 3437 (2026-10-27, 1,933 s, during exports/naics's
# 7-way split, the largest bodies of the pass), the post-merge proof pass of the pin fix. Same
# tuple as faostat/gleif/statcan already use; after MAX_ATTEMPTS it is a TransientError, i.e. a
# named transient sub-unit for THAT flow, and every other flow keeps its result.
_RETRYABLE = (requests.Timeout, requests.ConnectionError,
              requests.exceptions.ChunkedEncodingError, requests.exceptions.ContentDecodingError)


class _Refused(DefinitiveError):
    """A non-200, non-204, non-retryable HTTP answer (400, 404, ...): the API REFUSED the request.

    Still a DefinitiveError, so nothing about how the source fails changes. It exists so the run
    note can say what happened. finalize()'s shared text calls every structural sub-unit "returned
    200 but parsed 0 rows", which was false for all 29 HTTP 400s of run 2701 (2026-10-10) and sent
    the reader looking for a schema break; update() reports these by status code instead.
    """

    def __init__(self, msg: str, status: int, reason: str):
        super().__init__(msg)
        self.status = status
        self.reason = reason


class _WindowStop(Exception):
    """A request that cannot finish before the reserved tail (the run ceiling minus the margin
    floor): not started, or its retry abandoned. A STOP, never a failure - the caller defers."""


def _said(label: str) -> str:
    """Print a failed sub-unit to the run log and return its label for the tally.

    Until this, a refusal reached ONLY the state note: run 2701's log (2026-10-10) holds no
    "HTTP 400" line although 29 flows were refused, so the log could not show that a pass was
    clean. The post-merge proof greps for these lines."""
    print(f"[{SOURCE}] SUB-UNIT FAILED - {label}", flush=True)
    return label


def _gone_early(flow: str, e: Exception) -> bool:
    """True when a flow on the retired-upstream list answers 404/410 BEFORE its listed date.

    THE RETIREMENT ARRIVED EARLY, or the recorded date is wrong (review AR-388). Booked as
    structural it would fail the WHOLE source, which is exactly what the list exists to prevent.
    So it is skipped loudly and named in the note instead. Never for an unlisted flow (a 404 there
    stays a refusal), and never for any other status.
    """
    if not (isinstance(e, _Refused) and e.status in (404, 410)
            and _retired.effective_from(flow) is not None):
        return False
    print(f"[{SOURCE}] {flow}: RETIRED UPSTREAM EARLY - HTTP {e.status} before its listed date; "
          f"not fetched, stored data kept", flush=True)
    return True


def _fetch(sess: requests.Session, flow: str, get_cols: list[str], time_value: str,
           key: str | None, pred: str = "us:*", pins: dict | None = None,
           req_end_ts: float | None = None):
    """One flow's date tail -> the raw JSON matrix. Raises TransientError on flaky failures,
    DefinitiveError on a hard 4xx that is not a rate limit (a broken request, not a bad day).

    `pins` narrows the request to the grain the store actually holds (see _dims_from_store). They
    are sent as ordinary query parameters, which the API honours: an unknown value answers 204 with
    an empty body rather than ignoring the pin, measured 2026-09-20 on two different dimensions."""
    params = {"get": ",".join(get_cols), "time": time_value}
    for pin_name, pin_value in (pins or {}).items():
        params[pin_name] = pin_value
    # pred None means "send no `for` at all" — the 16 intltrade flows require its ABSENCE, and
    # a `for=` they do not recognise is a 400, not a harmless extra.
    if pred is not None:
        params["for"] = pred
    if key:
        params["key"] = key
    # `flow` is a FULL path now ("eits/marts", "intltrade/exports/hs"), so the family is no
    # longer hardcoded here. It used to read f"{BASE}/eits/{flow}", which is why this module
    # could only ever see EITS.
    url = f"{BASE}/{flow}"
    # 120s fits EITS, whose biggest flow answers ~1,000 rows over ~10 columns. It does not fit
    # intltrade: exports/statehs is 24 stored columns and ~10k rows for ONE month, imports/hs
    # ~25k, exports/hs ~45k, and those read-timed-out at 120s even after the switch to
    # month-grained windows. The request is correct and the server is working — it is simply a
    # much larger body, so the ceiling is raised for that family rather than the flow being
    # reported as a transient failure it is not.
    timeout = TIMEOUT_LARGE if flow.startswith("intltrade/") else TIMEOUT
    # THE REQUEST IS CLAMPED TO THE WINDOW (AR-407 O1). With a run ceiling, req_end_ts is the
    # ceiling minus the reserved tail. Each attempt's timeout is at most the time left to it, and
    # no attempt or backoff starts once that is spent - otherwise one request (3 attempts x
    # TIMEOUT_LARGE 420 s plus backoff, ~21 min) could run far past the stop check before it. A
    # requests timeout bounds the connect and each read GAP, not the whole body (residual).
    def _left() -> float | None:
        return None if req_end_ts is None else req_end_ts - time.time()

    last = None
    for attempt in range(MAX_ATTEMPTS):
        left = _left()
        if left is not None and left <= 0:
            raise _WindowStop(f"request not started: the reserved tail before the run ceiling is "
                              f"reached (attempt {attempt + 1})")
        eff = timeout if left is None else max(1.0, min(float(timeout), left))
        try:
            r = sess.get(url, params=params, timeout=eff)
        except _RETRYABLE as e:
            last = no_request_query(f"{type(e).__name__}: {e}", key)
            left = _left()
            if left is not None and (left <= 2 ** attempt or (
                    eff < timeout and isinstance(e, requests.Timeout))):
                raise _WindowStop(f"request abandoned at the window end ({last})") from None
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 200:
            # A MISSING KEY IS AN HTTP *200*. Census answers an unauthenticated request with
            # status 200 and an HTML "Missing Key" page — not 401, not 403. Anything that
            # trusted the status code would record a clean empty run every day forever, which
            # is the same false green this fetcher's coverage check exists to prevent. Detect
            # it by content and refuse DEFINITIVELY: a missing credential is a configuration
            # fault that retrying cannot fix, and the existing data must be kept untouched.
            ctype = (r.headers.get("Content-Type") or "").lower()
            if "html" in ctype or r.text.lstrip()[:6].lower() == "<html":
                if "missing key" in r.text[:2000].lower():
                    raise DefinitiveError(
                        f"{SOURCE}: CENSUS_API_KEY is not set, so nothing can be fetched "
                        f"(the API returns HTTP 200 with a 'Missing Key' page). Existing data "
                        f"kept. The key lives in .env on the workstation — this source is "
                        f"routed run_location: local for exactly that reason.")
                raise TransientError(f"{SOURCE} {flow}: HTML body on a 200 (upstream error page)")
            try:
                return r.json()
            except Exception as e:                           # noqa: BLE001
                raise TransientError(f"{SOURCE} {flow}: unparseable 200 body: {e!r}") from e
        if r.status_code == 204:
            return []                                        # no content at/after boundary
        if r.status_code in _TRANSIENT_HTTP:
            last = f"HTTP {r.status_code}"
            left = _left()
            if left is not None and left <= 2 ** attempt:
                raise _WindowStop(f"retry abandoned at the window end ({last})")
            time.sleep(2 ** attempt)
            continue
        reason = " ".join((r.text or "")[:160].split())
        raise _Refused(f"{SOURCE} {flow}: HTTP {r.status_code}: {reason}", r.status_code, reason)
    raise TransientError(f"{SOURCE} {flow}: {last} after {MAX_ATTEMPTS} attempts")


def _margin_floor_s() -> float:
    """AQUEDUCT_CENSUS_MARGIN_MIN in seconds, read at each update. A value that is not a finite
    number >= 0 falls back to the default and says so: a bad value must not remove the margin."""
    raw = os.environ.get("AQUEDUCT_CENSUS_MARGIN_MIN")
    if raw is None or raw == "":
        return MARGIN_FLOOR_MIN_DEFAULT * 60
    try:
        v = float(raw)
    except (TypeError, ValueError):
        v = float("nan")
    if not (math.isfinite(v) and v >= 0):
        print(f"[{SOURCE}] AQUEDUCT_CENSUS_MARGIN_MIN={raw!r} is not a finite number >= 0 - using "
              f"{MARGIN_FLOOR_MIN_DEFAULT:g} min", flush=True)
        return MARGIN_FLOOR_MIN_DEFAULT * 60
    return v * 60


# ONE DURABLE UNIT OF PROGRESS, for the start gate (window_admission_reserve_min): one request and its
# flow's merge. The request term is the code's own per-request bound, TIMEOUT_LARGE (a request is clamped
# to end by ceiling - floor). The merge term is CHOSEN, not measured: no census pass has run on the
# per-flow timing lines since #206, and the older logs carry no per-flow times (review AR-415 D).
ADMISSION_MERGE_MIN = 5.0


def window_admission_reserve_min() -> float:
    """THE START GATE'S RESERVE for census, in minutes (registry `window_stop: true`; read by
    orchestrate._window_stop_reserve): margin floor + one request (TIMEOUT_LARGE) + one merge
    (ADMISSION_MERGE_MIN) = 17 by default. With less, a pass could only stop, record a partial, and (no
    success on record) wait out the partial clock for nothing (review AR-415 B). The floor is read through
    the SAME helper the stop check reads (AQUEDUCT_CENSUS_MARGIN_MIN, default 5, chosen), and the request
    term is the same TIMEOUT_LARGE the requests use, so the gate and the fetcher cannot disagree."""
    return _margin_floor_s() / 60.0 + TIMEOUT_LARGE / 60.0 + ADMISSION_MERGE_MIN


def window_stop_tail_min() -> float:
    """WHERE census STOPS, in minutes before the run ceiling (for tools/measure_ci_lag.py's replay; nothing in
    the updater calls it): the margin floor, through the SAME helper update()'s stop check reads. Every request
    is preceded by that check (end - now < floor + 2 x (longest request + longest merge) this pass) and clamped
    to end by ceiling - floor (`req_end_ts`), so before any request is timed the stop point is ceiling - floor.
    The 2 x longest term grows as the pass runs and is NOT in this figure."""
    return _margin_floor_s() / 60.0


def window_stop_piece_min() -> float:
    """The window a census stop needs to count as PROGRESS, in minutes: 0. update() reports window_stop "none"
    only when no flow was attempted and nothing is carried (the WINDOW-STOP SIGNAL at the end of update), and a
    flow is attempted whenever the first stop check passes - so any window past the floor is progress."""
    return 0.0


def _window_end_ts():
    """The pass's run ceiling as an epoch timestamp, or None when none is set. Read through
    sys.modules (as wid and _giant do), so this module never imports the orchestrator."""
    orch = sys.modules.get("updater.orchestrate")
    ts = getattr(orch, "_RUN_DEADLINE_TS", None) if orch is not None else None
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not math.isfinite(ts):
        return None
    return float(ts)


def _load_owed(out_dir) -> dict:
    """{table_id: form} from OWED_FILE. FAILS CLOSED: an absent marker is {} (nothing owed); a read
    that raises is a TransientError (retry later, nothing merged); content that is not a
    {str: "merging"|"owed"} object is a DefinitiveError. Returning {} for an unusable marker would
    silently drop every owed table, and the CSVs it owes would never be derived."""
    path = os.path.join(out_dir, OWED_FILE)
    try:
        raw = blob.read_bytes(path)
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"{SOURCE}: owed-table marker {OWED_FILE} unreadable: {e!r}") from e
    if raw is None:
        return {}
    try:
        obj = json.loads(raw.decode("utf-8"))
        ok = isinstance(obj, dict) and all(isinstance(k, str) and v in _MARK_FORMS
                                           for k, v in obj.items())
    except (ValueError, UnicodeDecodeError):
        ok = False
    if not ok:
        raise DefinitiveError(
            f"{SOURCE}: owed-table marker {OWED_FILE} is present but not a {{table: "
            f"'merging'|'owed'}} object; existing data kept. Recovery: re-derive every census "
            f"table CSV (full re-derive) together with removing the marker - removing it alone "
            f"loses every owed table.")
    return obj


def _save_owed(out_dir, owed: dict) -> bool:
    """Persist the marker; True when written. Callers may ignore a failure after a merge (the mark
    left behind over-reports); the pre-merge "merging" save is checked and fails closed."""
    try:
        blob.write_bytes_atomic(os.path.join(out_dir, OWED_FILE),
                                json.dumps(owed, indent=1, sort_keys=True).encode("utf-8"))
        return True
    except Exception as e:                                   # noqa: BLE001
        print(f"[{SOURCE}] owed-table marker NOT saved: {e!r}", flush=True)
        return False


def _tail_diff(path: str, tbl, dedup_keys, floor):
    """What merging `tbl` would do to the stored rows dated >= `floor`, keyed on the flow's full row
    identity (its dedup key), whole rows compared as Python objects (null == null):

        {"changed": stored keys whose other columns differ (overwritten in place by the merge),
         "added":   keys the store lacks in the window (new rows under series already published),
         "held":    stored keys in the window the fetch did not return (KEPT - merge never deletes),
         "dup_new": fetched rows beyond one per key, "dup_store": stored rows beyond one per key}

    A non-zero dup_* means the key does not identify a row, so a merge would collapse rows or pick a
    value arbitrarily: the caller REFUSES that merge (R280). None when the store cannot be read - the
    caller treats that as changed (over-reporting re-derives identical CSVs, it never leaves a
    changed one behind). Only the window is read back: every row of `tbl` is dated >= floor (the
    caller's filter), so nothing older can collide."""
    try:
        import pyarrow.compute as pc
        cols = list(tbl.column_names)
        st = blob.read_table(path, columns=cols)
        st = st.filter(pc.greater_equal(st.column("obs_date"), pa.scalar(floor, pa.date32())))
    except Exception as e:                                   # noqa: BLE001
        print(f"[{SOURCE}] {os.path.basename(path)}: stored tail unreadable for the change "
              f"check ({e!r}) - treated as changed", flush=True)
        return None
    keys = [k for k in dedup_keys if k in cols]
    vals = [c for c in cols if c not in keys]

    def _rows(t):
        kc = [t.column(k).to_pylist() for k in keys]
        vc = [t.column(c).to_pylist() for c in vals]
        vv = zip(*vc) if vc else (() for _ in range(t.num_rows))
        return dict(zip(zip(*kc), vv)) if kc else {}
    old = _rows(st)
    new = _rows(tbl)
    return {"changed": sum(1 for k, v in new.items() if k in old and old[k] != v),
            "added": sum(1 for k in new if k not in old),
            "held": sum(1 for k in old if k not in new),
            "dup_new": tbl.num_rows - len(new), "dup_store": st.num_rows - len(old)}


def _level_mirror(path: str) -> bool:
    """Make the LOCAL file at `path` hold the store object's bytes. Local backend: the file is the
    store, nothing to do (True when it exists). r2: the object is streamed down (blob.local_copy)
    and replaces the local mirror atomically. False when the store holds no such object."""
    got = blob.local_copy(path)
    if got is None:
        return False
    src, is_tmp = got
    if is_tmp:
        for attempt in range(6):
            try:
                os.replace(src, path)
                break
            except PermissionError:
                if attempt == 5:
                    raise
                time.sleep(0.2 * (2 ** attempt))
    return True


def _save_bookmark(out_dir, key: str) -> bool:
    """The rotation bookmark, in _common.save_rotation's exact format, but a failure is SAID
    (AR-407 S5): save_rotation swallows it, and three capped passes then all started at the same
    flow with no line anywhere saying why. Still never fatal - a lost bookmark costs a re-walk."""
    try:
        blob.write_bytes_atomic(os.path.join(out_dir, ROTATION_FILE),
                                json.dumps({"after": key}, indent=1).encode("utf-8"))
        return True
    except Exception as e:                                   # noqa: BLE001
        print(f"[{SOURCE}] rotation bookmark {ROTATION_FILE} NOT saved ({e!r}) - a later pass "
              f"starts where this one did", flush=True)
        return False


def update(unit, since) -> Result:
    out_dir = config.source_dir(SOURCE)
    os.makedirs(out_dir, exist_ok=True)
    retired: list[str] = []          # flows the publisher retired, skipped loudly (_census_retired)
    refused: list[tuple] = []        # (label, HTTP status) of sub-units the API refused
    flows = _flows(out_dir, excluded=retired)
    if not flows:
        raise DefinitiveError(
            f"{SOURCE}: no {'/'.join(FAMILIES)} parquet in {out_dir}; run the first-pass ingest "
            f"(jobs/ingest_census.py) before incremental updates")

    J = _ingest()
    key = _api_key()
    sess = requests.Session()
    sess.headers.update({"User-Agent": "Econ-Fin Data Library admin@hfdatalibrary.com"})

    tally = Tally()
    dl = Deadline(minutes=BUDGET_MIN)
    cursors: dict[str, str] = {}
    total = 0
    max_last = None
    under: list[str] = []
    deferred = 0

    # OWED TABLES first (see OWED_FILE): a table an earlier pass merged and never handed over is
    # handed over by THIS Result, whether or not its flow is reached. Fails closed (_load_owed).
    owed = _load_owed(out_dir)
    carried: list[str] = []          # owed tables this Result hands over
    released: list[str] = []         # owed tables whose store object no longer exists
    settle: set = set()              # marks this Result hands over (cleared at the very end)

    # THE STOP CHECK (see MARGIN_FLOOR_MIN_DEFAULT). Once it fires it stays fired.
    floor_s = _margin_floor_s()
    end_ts = _window_end_ts()        # read HERE, at update time, never at import
    if end_ts is None:
        print(f"[{SOURCE}] no run ceiling set - the window-end check is off "
              f"(budget {dl.budget_min:g} min only)", flush=True)
    else:
        print(f"[{SOURCE}] run ceiling "
              f"{dt.datetime.fromtimestamp(end_ts, dt.timezone.utc):%Y-%m-%dT%H:%M:%S}Z "
              f"({(end_ts - time.time()) / 60:.1f} min left); margin floor {floor_s / 60:g} min",
              flush=True)
    longest_req = 0.0                # the longest single request (retries included) this pass
    longest_merge = 0.0              # the longest merge this pass
    capped_by = None                 # "budget" or "window" once fired
    cap_left_s = cap_margin_s = 0.0

    def _stop_now() -> bool:
        nonlocal capped_by, cap_left_s, cap_margin_s
        if capped_by is None:
            margin_s = floor_s + 2.0 * (longest_req + longest_merge)
            if dl.spent():
                capped_by = "budget"
            elif end_ts is not None and end_ts - time.time() < margin_s:
                capped_by = "window"
                cap_left_s, cap_margin_s = end_ts - time.time(), margin_s
        return capped_by is not None

    def _force_window_stop() -> None:
        """A request clamped at the reserved tail (_WindowStop) fires the window stop."""
        nonlocal capped_by, cap_left_s, cap_margin_s
        capped_by = "window"
        cap_left_s = (end_ts - time.time()) if end_ts is not None else 0.0
        cap_margin_s = floor_s

    # THE OWED TABLES, under the stop check (AR-407 review 3 i): leveling a mirror can download a
    # whole object, so each one is a timed step like a request, and a stop leaves the mark for a
    # later pass (deferred, never failed).
    for tid in sorted(owed):
        if _stop_now():
            tally.deferred_unit(f"{tid}: owed table not handed over before the stop - mark kept")
            continue
        opath = os.path.join(out_dir, f"{tid}.parquet")
        # THE DERIVE READS THE LOCAL MIRROR (R383/R151; AR-407 O6). On the desktop
        # AQUEDUCT_BACKEND=r2 and a carried table's flow may not be visited this pass, so its local
        # file is whatever an earlier pass left. It is replaced by the store object's own bytes
        # first, so the CSVs this mark settles on are derived from what the store holds.
        l0 = time.time()
        try:
            leveled = _level_mirror(opath)
        except Exception as e:                               # noqa: BLE001
            # A read that FAILED: the mark stays, the pass is partial, and a pass that can read
            # the store hands the table over.
            tally.transient_unit(_said(f"{tid}: owed table not readable from the store ({e!r}) "
                                       f"- mark kept"))
            continue
        finally:
            longest_req = max(longest_req, time.time() - l0)
        if not leveled:
            # THE STORE HOLDS NO SUCH OBJECT (AR-407 review 3 ii). There is nothing a CSV could be
            # derived from, so keeping the mark would make every pass partial for ever with no
            # release path (R231). It is RELEASED, by name, and does not demote the pass. (A table
            # that comes back is a new merge, which marks it again.)
            released.append(tid)
            owed.pop(tid, None)
            continue
        omx = _stored_max(opath)
        if omx is None:
            # Present but unreadable: never cleared on an empty answer; the mark stays (partial).
            tally.transient_unit(_said(f"{tid}: owed table's stored rows unreadable - mark kept"))
            continue
        iso = omx if isinstance(omx, str) else omx.isoformat()
        if cursors.get(tid, "") < iso:
            cursors[tid] = iso
        carried.append(tid)
        settle.add(tid)
    if released:
        _save_owed(out_dir, owed)
        print(f"[{SOURCE}] {len(released)} owed table(s) RELEASED - the store holds no object for "
              f"them, so nothing can be derived: {released[:8]}", flush=True)
    if carried:
        print(f"[{SOURCE}] {len(carried)} table(s) merged by an earlier pass and never handed over "
              f"(owed mark) - handed over now: {carried[:8]}{'...' if len(carried) > 8 else ''}",
              flush=True)

    # Resume just after wherever the last run stopped, wrapping around (R190). An unknown or
    # empty bookmark degrades to "start at the top", so a first run or a renamed flow never
    # skips anything. A READ THAT RAISES is a named TransientError (AR-407 S6), not a bare OSError
    # that the orchestrator books as UNEXPECTED.
    try:
        start_bookmark = load_rotation(out_dir)
    except Exception as e:                                   # noqa: BLE001
        raise TransientError(f"{SOURCE}: rotation bookmark {ROTATION_FILE} unreadable: "
                             f"{e!r}") from e
    bookmark_failed = False
    flows = rotate_after(flows, start_bookmark)
    last_flow = ""
    n_flows = len(flows)

    for k_flow, flow in enumerate(flows, 1):
        path = os.path.join(out_dir, f"{_store_name(flow)}.parquet")
        before_rows = blob.row_count(path)
        total += before_rows
        if _stop_now():
            deferred += 1
            continue
        c0 = time.time()
        n_req = 0
        t_req = 0.0
        t_merge = None

        def _done(outcome: str) -> None:
            """ONE timing line per flow worked (W3 step 1: the margin is to be measured from these)."""
            parts_ = f"{n_req} request(s) {t_req:.1f}s" + (
                f", merge {t_merge:.1f}s" if t_merge is not None else "")
            print(f"[{SOURCE}] flow {k_flow}/{n_flows} done {flow}: {outcome}; {parts_}; "
                  f"total {time.time() - c0:.1f}s", flush=True)
        # AFTER the deferral check, never before. The bookmark means "the last flow this run
        # actually WORKED ON"; setting it at the top of the loop would stamp a flow that was
        # deferred on budget, and the next run — starting just after it — would skip the very
        # flow the deferral promised to come back to. Same off-by-one that makes a rotation
        # look correct while quietly dropping one sub-unit per run.
        last_flow = flow
        # SAVED HERE, NOT ONLY AT THE END, AND THE FIRST REAL RUN IS WHY. I had argued the
        # end-of-function save was safe because census's deadline is cooperative and BUDGET_MIN
        # (20) leaves a wide margin under the orchestrator's 45-minute HARD cap. Measured: the
        # run spent its 20-minute budget after 35.6 MINUTES — the deadline is only consulted
        # between flows, so one slow flow overruns it, and 35.6 against 45 is not a wide margin.
        # A hard kill there loses the bookmark entirely and the rotation silently reverts to
        # re-walking the same prefix (R273 — twelve of fourteen rotating sources have never
        # persisted one, for exactly this reason). One small write per flow buys immunity from
        # an assumption I have already seen bend once.
        # A FAILED save is said out loud (AR-407 S5): save_rotation swallows it, and three capped
        # passes then started at the same flow with nothing anywhere saying why.
        if not _save_bookmark(out_dir, flow):
            bookmark_failed = True
        tid = _store_name(flow)

        mx = _stored_max(path)
        if mx is None:
            tally.empty_unit(flow)
            _done("empty or unreadable store file")
            continue
        dim_cols, data_cols, shapes, pins = _dims_from_store(path)
        if not dim_cols:
            tally.structural_unit(_said(f"{flow}: no dimensions recoverable from stored series_key"))
            _done("structural (no dimensions)")
            continue
        get_cols = [c for c in data_cols if c.lower() not in _IMPLICIT]
        gcol = _geo_col(data_cols)
        levels = _store_geo_levels(path, gcol) if gcol else set()
        # The second filter, against the predicates THIS flow sends (see _NEVER_PIN_REQUEST).
        pins, dropped_pins = _request_pins(pins, _predicates_for(flow, levels))
        if dropped_pins:
            print(f"[census] {flow}: not pinning {dropped_pins} - the request's own "
                  f"geography/time", flush=True)
        if pins:
            print(f"[census] {flow}: pinning {pins} - the grain the store holds", flush=True)

        # EACH PREDICATE KEEPS ITS OWN HEADER. They are not the same shape: `for=us:*`
        # answers qtax with 16 columns ending in `us`, `for=state:*` with 17 ending in
        # `state`. Concatenating the bodies under the first header — which is what this did
        # first — shifts every column of the second response, so the dimensions read as
        # garbage, no stored shape matches, and the rows are dropped. Silently, because the
        # drop counter was not reported either. Parse each response against its own header.
        #
        # AND EACH TIME WINDOW IS ITS OWN REQUEST for month-grained families. EITS still asks
        # for a whole year in one call; intltrade cannot (see _time_windows — a year of
        # imports/naics over 47 columns read-timed-out at 120s). Every response is still parsed
        # against its OWN header, which is what the paragraph above is about, so adding a second
        # loop changes nothing about that invariant.
        failed = False
        gone = False                 # a listed retired flow answered 404/410 early: skipped, named
        stopped = False              # the stop check fired inside this flow (budget or window end)
        empty_slices: list = []
        # THE CONTIGUOUS PREFIX OF COMPLETE WINDOWS (AR-407 O4). A window is COMPLETE when every
        # predicate (qtax: us:* and state:*) and every split part of it answered without failure
        # (a 204 counts as answered). Only that prefix, from the boundary forward, is merged - on a
        # stop AND on a failure. Merging a later window over an incomplete one would leave a
        # permanent hole: the next pass tails from the new stored max (rows dated before the flow's
        # _tail_floor are skipped below).
        # And an incomplete window is never merged at all: a part-month written as if complete is
        # worse than no month (the rule the old mid-split deferral stated).
        complete: list = []          # [(tv, [parts of that window])]
        last_window_rows = False     # did the LAST complete window return any row?
        # Computed once per flow: the split set depends on the store, not on the time window.
        reqs = _split_requests(flow, path, dim_cols, pins)
        if len(reqs) > 1:
            print(f"[census] {flow}: {len(reqs)} requests per window, split on "
                  f"{_SPLIT_DIM.get(flow)} - the whole request 500s, the parts do not", flush=True)
        windows = _time_windows(flow, mx)
        req_end_ts = None if end_ts is None else end_ts - floor_s
        for tv in windows:
            wparts: list = []
            wrows = False
            for pred in _predicates_for(flow, levels):
                for req_pins in reqs:
                    # THE STOP CHECK PRECEDES EVERY REQUEST: each flow, each time window, each
                    # split part. A split turns one request into seven, which is how a 20-minute
                    # budget was once spent after 35.6 min when the deadline was only consulted
                    # between flows. A stop is a DEFERRAL, never a failure (R303: ecb read
                    # "252/540 sub-unit(s) transient-failed" when 0 of 288 attempted had failed).
                    if _stop_now():
                        stopped = True
                        break
                    r0 = time.time()
                    try:
                        # The request itself is clamped to end before the reserved tail (AR-407 O1):
                        # one request could otherwise run 3 x TIMEOUT_LARGE plus backoff past a check.
                        part = _fetch(sess, flow, get_cols, tv, key, pred, req_pins,
                                      req_end_ts=req_end_ts)
                    except _WindowStop as e:
                        print(f"[{SOURCE}] {flow} time={tv}: {e}", flush=True)
                        if capped_by is None:
                            _force_window_stop()
                        stopped = True
                        break
                    except TransientError as e:
                        # CARRY THE REASON. Until 2026-09-17 both branches discarded the exception,
                        # so the run note read `intltrade/imports/sitc time=2026-03 for=None` and
                        # nothing else. Eight sub-units failed that way for three days and the only
                        # way to learn why was to replay the request by hand - a timeout, a 429 and
                        # an upstream error page are three different problems wearing one message.
                        tally.transient_unit(_said(f"{flow} time={tv} for={pred} - {_why(e)}"))
                        failed = True
                        break
                    except DefinitiveError as e:
                        label = f"{flow} time={tv} for={pred} - {_why(e)}"
                        if _gone_early(flow, e):     # a LISTED flow already removed: named skip
                            retired.append(f"{flow} (HTTP {e.status} before its listed date)")
                            gone = True
                            failed = True
                            break
                        tally.structural_unit(_said(label))
                        if isinstance(e, _Refused):
                            refused.append((label, e.status))
                        failed = True
                        break
                    finally:
                        took_r = time.time() - r0
                        n_req += 1
                        t_req += took_r
                        longest_req = max(longest_req, took_r)
                    time.sleep(RATE)
                    if part and len(part) >= 2:
                        wparts.append(part)
                        wrows = True
                    elif len(reqs) > 1:
                        # A SPLIT SLICE THAT CAME BACK WITH NO ROWS IS SAID OUT LOUD. Unsplit, an
                        # empty body leaves `parts` empty and the structural guard below fires.
                        # Split, it is one slice of several: the others merge and the flow reports
                        # success over a month that is quietly short. It can be legitimate - a
                        # commodity level with nothing published this month - so it is reported
                        # rather than failed, but it is never silent.
                        empty_slices.append(f"{tv}/{_SPLIT_DIM.get(flow)}="
                                            f"{req_pins.get(_SPLIT_DIM.get(flow))}")
                if failed or stopped:
                    break
            if failed or stopped:
                break                                # this window is incomplete: not kept
            complete.append((tv, wparts))
            last_window_rows = wrows
        parts = [p for _tv, wp in complete for p in wp]
        # STILL BEHIND AFTER THE TAIL CAP (AR-407 O8). The walk stops at _MAX_TAIL_MONTHS windows.
        # The flow is still behind only when the LAST window returned data: a store far behind an
        # upstream that publishes nothing newer answers 204 there, and must not read partial for
        # ever (R231).
        tail_capped = (not failed and not stopped and len(windows) >= _MAX_TAIL_MONTHS > 1
                       and last_window_rows
                       and windows[-1] < f"{dt.date.today():%Y-%m}")
        stop_label = None
        if stopped:
            stop_label = (f"{flow}: stopped at the {'window end' if capped_by == 'window' else 'budget'}"
                          f" after {len(complete)} of {len(windows)} window(s)")
        if empty_slices:
            print(f"[census] {flow}: {len(empty_slices)} split slice(s) returned no rows - "
                  f"{empty_slices[:6]}", flush=True)

        if failed and not parts:
            _done("retired upstream early, skipped" if gone else "failed (see SUB-UNIT FAILED)")
            continue
        if stopped and not parts:
            # NO PROGRESS: the bookmark is NOT wound back (AR-407 O3, R313). It already names this
            # flow, so the next pass starts AFTER it and the rotation moves on; a flow that cannot
            # finish one window in the time a pass has left must not hold the head for ever.
            tally.deferred_unit(stop_label + " - nothing merged; the bookmark moves past it")
            _done("stopped before any complete window (deferred, bookmark advanced past it)")
            continue
        if not parts:
            if failed or stopped:
                if stopped:
                    tally.deferred_unit(stop_label + " - nothing merged")
                _done("no rows in the complete windows before the stop/failure")
                continue
            # A BOUNDARY re-fetch must re-return at least the boundary period. Nothing at all
            # means the shape we ask for is gone, not that the flow is quiet.
            tally.structural_unit(_said(f"{flow}: boundary re-fetch returned no rows"))
            _done("structural (boundary re-fetch returned no rows)")
            continue

        def _book_stop() -> None:
            """A merged flow that the stop or the tail cap left behind is DEFERRED, never ok (R311)."""
            if stopped:
                tally.deferred_unit(stop_label + " - the complete windows were merged")
            if tail_capped:
                tally.deferred_unit(f"{flow}: {len(windows)}-month tail cap reached at {windows[-1]} "
                                    f"and that month returned data - later months not asked yet")

        # CASE-INSENSITIVE for the two well-known columns. eits/qtax names its variables in
        # UPPERCASE both in our store and upstream (CELL_VALUE, TIME_SLOT_ID, ...) while the
        # other 20 flows are lowercase — and it is not cosmetic: asking qtax for `cell_value`
        # returns 400 "unknown variable". A case-sensitive lookup here found no cell_value,
        # counted a structural break, and finalize turned that into a DefinitiveError, so ONE
        # oddly-cased flow failed the entire source every run. dim_cols and the get= list are
        # both read from the store, so they already carry each flow's own casing; only these
        # two fixed names needed it.
        cols: dict[str, list] = {c: [] for c in data_cols}
        unknown_shape = 0
        empty_measure = 0
        # The oldest date this flow's request asked for: EITS 1 January of the boundary year,
        # intltrade the boundary month (see _tail_floor; R1830).
        floor = _tail_floor(flow, mx)
        keys: list[str] = []
        dates: list[dt.date] = []
        seen_series: set = set()
        got_levels: set = set()
        broke = False
        for part in parts:
            header = part[0]
            hidx = {c: i for i, c in enumerate(header)}
            lidx = {c.lower(): i for i, c in enumerate(header)}
            ti = lidx.get("time")
            vi = lidx.get("cell_value")
            # `cell_value` IS EITS'S SHAPE, NOT CENSUS'S. Every EITS flow returns one measure in
            # a column of that name, so requiring it was right while this module only saw EITS.
            # intltrade does not have it at all — it carries many measures per row (ALL_VAL_MO,
            # ALL_VAL_YR, GEN_VAL_MO, CNT_WGT_YR, ...) and the loop below already copies every
            # data_col generically. Left as-is, the check would record a structural break for
            # all 24 intltrade flows on their first tick and never fetch a row.
            # `time` is still required of everyone: without it there is no obs_date.
            needs_value_col = flow.startswith("eits/")
            if ti is None or (needs_value_col and vi is None):
                tally.structural_unit(_said(f"{flow}: response lacks time"
                                            + ("/cell_value" if needs_value_col else "")))
                broke = True
                break
            gi = lidx.get("geo_level_code")
            for row in part[1:]:
                d = J.parse_obs_date(row[ti])
                if d is None or d < floor:
                    continue                                 # before what the request asked for
                # Skip the empty-measure row only where there IS a single measure column to
                # judge. A flow with many measures (intltrade) has no one cell to call empty,
                # and dropping on any single one would silently discard rows that carry the
                # others.
                if vi is not None and row[vi] in (None, ""):
                    empty_measure += 1
                    continue
                sk = _key_for(J, row, hidx, dim_cols, shapes, f"timeseries/{flow}")
                if sk is None:
                    unknown_shape += 1
                    continue
                keys.append(sk)
                dates.append(d)
                seen_series.add(sk)
                if gi is not None and gi < len(row) and row[gi]:
                    got_levels.add(row[gi])
                for c in data_cols:
                    i = hidx.get(c)
                    cols[c].append(row[i] if i is not None and i < len(row) else None)
        if broke:
            if stopped:
                tally.deferred_unit(stop_label + " - nothing merged")
            _done("structural (response lacks time/cell_value)")
            continue

        # A DROP MUST NEVER BE SILENT. Rows whose dimension set matches no stored shape are
        # skipped rather than invented — correct — but skipping thousands of rows without
        # saying so is how a fetcher looks healthy while covering a fraction of its source.
        if unknown_shape:
            print(f"[{SOURCE}] {flow}: DROPPED {unknown_shape:,} row(s) whose dimension set "
                  f"matches no stored key shape", flush=True)
            under.append(f"{flow} unknown-shape x{unknown_shape}")

        if not keys:
            _receipt(flow, floor, 0, 0, path)
            if not failed:
                tally.empty_unit(flow)                       # already at the publisher's frontier
            _book_stop()
            _done("no tail rows (at the publisher's frontier)")
            continue

        # THIS IS A TAIL, NOT A BACKFILL — merge only series the flow ALREADY publishes.
        #
        # merge dedups on (series_key, obs_date), so an unrecognised key does not update a
        # series, it CREATES one: silently, with real values, and nothing downstream looks
        # broken. Two distinct ways that happened here, both caught by diffing distinct
        # series counts against production rather than by any error:
        #   * a permuted key (dimensions right, ORDER wrong) — qtax 1,421 -> 2,630
        #   * genuinely NEW coverage — `for=state:*` returns GEO_LEVEL_CODE=DC, which this
        #     store has never held, adding 23 real series that no catalogue row describes
        # The first is corruption; the second is legitimate data that still must not arrive
        # this way, because a date tail that widens the published id space produces series
        # users cannot find (same rule the boc fetcher states for its extra 3,044 series).
        #
        # So: keep what we publish, count what we skip, and let a deliberate backfill decide
        # about the rest. The shape check is subsumed — an unknown shape cannot be a known key.
        known = _store_keys(path)
        skipped_new = 0
        if known:
            keep = [i for i, k in enumerate(keys) if k in known]
            skipped_new = len(keys) - len(keep)
            if skipped_new:
                print(f"[{SOURCE}] {flow}: skipped {skipped_new:,} row(s) for "
                      f"{len({keys[i] for i in range(len(keys)) if keys[i] not in known}):,} "
                      f"series this flow does not yet publish (new coverage needs a backfill "
                      f"and a catalogue row, not a tail)", flush=True)
            if not keep:
                _receipt(flow, floor, 0, skipped_new, path)
                if not failed:
                    tally.empty_unit(flow)
                _book_stop()
                _done("no tail rows for series the flow publishes")
                continue
            keys = [keys[i] for i in keep]
            dates = [dates[i] for i in keep]
            for c in data_cols:
                cols[c] = [cols[c][i] for i in keep]
            seen_series = set(keys)

        held = _stored_series(path)
        arrays = {"series_key": pa.array(keys, pa.string()),
                  "obs_date": pa.array(dates, pa.date32())}
        for c in data_cols:
            arrays[c] = pa.array([None if v is None else str(v) for v in cols[c]], pa.string())
        tbl = pa.table(arrays)

        # The key that IDENTIFIES a row in this flow — wider than (series_key, obs_date) for
        # intltrade, whose series_key omits real dimensions like DISTRICT. See _dedup_for; without
        # it 11 of 24 flows collapse instead of extending.
        dk = _dedup_for(flow, data_cols)
        # DID THIS MERGE CHANGE A SERVED VALUE, AND HOW? `n - before_rows` counts rows ADDED only, so a
        # pure revision, or a re-merge of rows an earlier killed pass already published, read as
        # EMPTY: the pass ended no_change and the CSV step never ran (S1/S2). merge's own report
        # (report_changed_keys) cannot answer it for census: it compares a column named `value`,
        # census has none (cell_value, ALL_VAL_MO, ...), and without one it reports EVERY
        # boundary collision as changed. So the window's rows are compared here, whole rows by the
        # dedup key, before the merge (_tail_diff). None = could not tell -> changed.
        diff = _tail_diff(path, tbl, dk, floor)
        if diff is None:
            print(f"[{SOURCE}] {flow}: window>={floor} not compared (store unreadable) - the merge "
                  f"is treated as a change", flush=True)
        else:
            print(f"[{SOURCE}] {flow}: window>={floor} changed={diff['changed']} "
                  f"added={diff['added']} held={diff['held']} (held = stored rows the fetch did not "
                  f"return, kept); not merged: empty-measure={empty_measure} "
                  f"unknown-shape={unknown_shape} new-series={skipped_new}", flush=True)
            if diff["dup_new"] or diff["dup_store"]:
                # THE KEY IS NOT A KEY (R280): merge would collapse rows or keep an arbitrary value.
                tally.transient_unit(_said(
                    f"{flow}: merge refused - key {list(dk)} is not unique in the window >= {floor} "
                    f"({diff['dup_new']} duplicate fetched row(s), {diff['dup_store']} duplicate "
                    f"stored row(s)); nothing merged, stored rows kept"))
                _book_stop()
                _done("transient (merge refused: key not unique)")
                continue

        # TWO-PHASE MARK, phase 1 (see OWED_FILE): "merging" goes to the marker BEFORE the merge
        # publishes, so a kill between the publish and the Result leaves a mark that the next pass
        # hands over. FAIL CLOSED: if the mark is not stored, do not merge.
        prev_mark = owed.get(tid)
        owed[tid] = prev_mark or _MERGING
        if not _save_owed(out_dir, owed):
            if prev_mark is None:
                owed.pop(tid, None)
            else:
                owed[tid] = prev_mark
            tally.transient_unit(_said(f"{flow}: pre-merge owed mark not saved - not merged"))
            _book_stop()
            _done("transient (pre-merge owed mark not saved; not merged)")
            continue
        m0 = time.time()
        try:
            n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=dk)
        except (DefinitiveError, ValueError):
            # ValueError too (AR-407 O5): merge raises it for a malformed request of its own, and
            # it must cost this flow, not escape update() as an UNEXPECTED whole-source failure.
            if prev_mark is None:
                owed.pop(tid, None)
            else:
                owed[tid] = prev_mark
            _save_owed(out_dir, owed)
            t_merge = time.time() - m0
            tally.transient_unit(_said(f"{flow}: merge refused"))
            _book_stop()
            _done("transient (merge refused)")
            continue
        t_merge = time.time() - m0
        longest_merge = max(longest_merge, t_merge)
        added = max(0, n - before_rows)
        # A revision of any row in the window (changed) is a change: the table is owed, cursored and
        # handed to the CSV step, exactly like an added row.
        changed_tbl = bool(added) or diff is None or bool(diff["changed"] or diff["added"])
        # TWO-PHASE MARK, phase 1 done: a merge that changed the table (or a table already owed)
        # is OWED until this update returns a Result carrying it; an identical merge owes nothing.
        if changed_tbl or prev_mark:
            owed[tid] = _OWED
            settle.add(tid)
        else:
            owed.pop(tid, None)
        _save_owed(out_dir, owed)
        _receipt(flow, floor, len(keys), skipped_new, path)

        # COVERAGE IS A STRUCTURAL QUESTION — "did we ASK for everything?" — not a statistical
        # one. The first version of this guard compared distinct series returned against
        # distinct series stored, and it conflated two unrelated things:
        #   * eits/qtax 66 of 1,421 — REAL: the us-only predicate could not reach 1,344 state
        #     series, so they would never have refreshed. Our fault, and invisible.
        #   * eits/bfs 336 of 462, mrts 555 of 568 — NORMAL: those flows are 100% geo US, we
        #     asked for all of them, and the publisher simply did not release every series in
        #     the window. Nothing is behind.
        # A count test flags both, so it would have reported `partial` forever on healthy
        # flows — the same cry-wolf that eits/mhs already caused once. What actually matters
        # is whether a geography we STORE was one we never REQUESTED, which is exact.
        if gcol:
            missed = levels - got_levels                     # accumulated across ALL predicates
            if missed:
                under.append(f"{flow} geo {','.join(sorted(missed)[:4])}"
                             f"{'...' if len(missed) > 4 else ''}")

        total += added
        if not failed:              # a failed flow is already booked; its prefix merge is extra
            if added:
                tally.added_unit(added, flow)
            elif changed_tbl:
                tally.revised_unit(flow)       # changed served values without adding a row
            else:
                tally.added_unit(0, flow)      # merged and identical
        _book_stop()
        if md and (max_last is None or str(md) > str(max_last)):
            max_last = str(md)
        # Cursors are reported at TABLE grain (2026-08-05): the catalog serves census
        # as one id per store FILE (`census:eits__advm3`, split parts as `#<part>`), so
        # a store-key cursor ('eits/advm3|dim=val|...') could never map under §5.7 —
        # 12,019 changed keys unmapped, every run partial, the table CSVs never
        # re-derived. _store_name(flow) IS the catalog id suffix; split parts are
        # expanded by the orchestrator's `#`-suffix rule. md is the merge's own max
        # obs_date, i.e. post keep-filter — a dropped new-coverage row cannot advance it.
        # ONLY A CHANGED TABLE IS CURSORED (AR-407 O2), plus the owed tables handed over above. An
        # identical re-merge was cursored before, so every visited table was re-derived by every
        # ok pass: CSV-phase time spent after the window stop for bytes that did not move.
        if md and (changed_tbl or prev_mark):
            iso = md if isinstance(md, str) else md.isoformat()
            if cursors.get(tid, "") < iso:
                cursors[tid] = iso
        elif tid in settle and tid not in cursors:
            settle.discard(tid)                                  # never settle a mark not carried
        # WIND-BACK (R298), only when the stopped flow made PROGRESS - its stored max advanced
        # (AR-407 O3 ii). The next pass then starts AT this flow and continues its walk; without
        # progress the bookmark stays on this flow, so the rotation moves past it (R313). BOUND: a
        # flow can lead consecutive passes only while each one advances its stored max by at least
        # one complete window, so at most (months it is behind) passes in a row.
        md_d = md if not isinstance(md, str) else dt.date.fromisoformat(md[:10])
        if stopped and md_d and md_d > mx:
            back = flows[k_flow - 2] if k_flow > 1 else start_bookmark
            if not _save_bookmark(out_dir, back):
                bookmark_failed = True
            print(f"[{SOURCE}] {flow}: stopped with progress ({mx} -> {md_d}); the source's next "
                  f"walk resumes AT this flow (bookmark wound back to {back or 'the top'!r})",
                  flush=True)
        elif stopped:
            print(f"[{SOURCE}] {flow}: stopped without advancing its stored max; the bookmark "
                  f"stays on it, so the rotation moves past it (R313)", flush=True)
        print(f"[{SOURCE}] {flow}: +{max(0, n - before_rows):,} row(s) "
              f"({len(seen_series):,} series at/after {floor})", flush=True)
        _done(f"{'changed' if changed_tbl else 'identical'}, +{added:,} rows"
              + (", stopped" if stopped else "") + (", tail cap" if tail_capped else "")
              + (", failed after a merged prefix" if failed else ""))

    if deferred or capped_by:
        why = (f"{cap_left_s / 60:.1f} min left before the run ceiling, under the "
               f"{cap_margin_s / 60:.1f}-min margin" if capped_by == "window"
               else f"budget of {dl.budget_min:g} min spent after {dl.elapsed_min():.1f} min")
        print(f"[{SOURCE}] {why}; {deferred} of {len(flows)} flow(s) deferred to a later pass",
              flush=True)

    # R190. "Deferred to the next tick" is only true if the next tick STARTS SOMEWHERE ELSE.
    # _flows() sorts, so the order is fixed and every "eits/..." precedes every "intltrade/...";
    # with a 20-minute budget over 45 flows the EITS half would consume the run and the 24
    # intltrade flows — the ones actually behind, which is the whole reason they were added —
    # would be deferred FOREVER, while the source reported `partial` with a reassuring reason.
    # That is the exact silent, self-certifying outage R190 describes, and adding the family
    # without this would have re-created it.
    #
    # NO END-OF-FUNCTION SAVE ANY MORE (AR-407 O3 i, R311). The bookmark is written before every
    # flow worked, so the last flow worked is already the resume point after a complete pass, and
    # the wrap goes through that same per-flow write. The final save that used to stand here
    # (save_rotation(last_flow)) would OVERWRITE a wind-back - the stat_estonia defect.

    # THE ANNUAL REVISION RE-PULL (R1819, R1830; _census_revision.py). The tail above never asks a period
    # older than each flow's boundary month (intltrade) or boundary year (EITS) again, so a publisher's
    # restatement of prior years never reached the store. Off until activated (intltrade and EITS each
    # have their own switch); runs after the tail, under the same stop check, and its published
    # tables go through the same owed-mark + cursor path as a tail merge.
    rev_prev: dict = {}

    def _note_req(s: float) -> None:
        nonlocal longest_req
        longest_req = max(longest_req, s)

    def _note_merge(s: float) -> None:
        nonlocal longest_merge
        longest_merge = max(longest_merge, s)

    def _mark_merging(tid: str) -> bool:
        rev_prev[tid] = owed.get(tid)
        owed[tid] = rev_prev[tid] or _MERGING
        if _save_owed(out_dir, owed):
            return True
        _mark_cancel(tid)
        return False

    def _mark_cancel(tid: str) -> None:
        if rev_prev.get(tid) is None:
            owed.pop(tid, None)
        else:
            owed[tid] = rev_prev[tid]
        _save_owed(out_dir, owed)

    def _mark_owed(tid: str) -> None:
        owed[tid] = _OWED
        settle.add(tid)
        _save_owed(out_dir, owed)

    rev_notes: list = []
    rev_ctx = types.SimpleNamespace(
        sess=sess, key=key, J=J, stop_now=_stop_now, force_stop=_force_window_stop,
        req_end_ts=None if end_ts is None else end_ts - floor_s, note_req=_note_req,
        note_merge=_note_merge, mark_merging=_mark_merging, mark_owed=_mark_owed,
        mark_cancel=_mark_cancel)
    try:
        rev = _revision.run(rev_ctx, flows, out_dir, _retired.today_utc())
    except DefinitiveError as e:
        # A malformed revision state stops the RE-PULL, never the tail (fail closed, named).
        tally.transient_unit(_said(f"annual revision not run - {_why(e, 200)}"))
        rev = None
    if rev is not None:
        for lbl, status in rev.structural:
            tally.structural_unit(_said(lbl))
            if status is not None:
                # An HTTP refusal is reported as one (_refused_message), never as "returned 200 but
                # parsed 0 rows" - review AR-444 R1827.
                refused.append((lbl, status))
        for lbl in rev.transient:
            tally.transient_unit(_said(lbl))
        for lbl in rev.deferred:
            tally.deferred_unit(lbl)
        for flow in rev.published:
            tally.revised_unit(f"{flow} (annual revision)")
        for tid, iso in rev.cursors.items():
            if cursors.get(tid, "") < iso:
                cursors[tid] = iso
        rev_notes = list(rev.notes)
        for n_ in rev_notes:
            print(f"[{SOURCE}] {n_}", flush=True)

    retired_note = (f"{len(retired)} flow(s) RETIRED UPSTREAM, not fetched, stored data kept"
                    + _named(retired)) if retired else ""
    try:
        res = finalize(tally, total, max_last or (since or None), source=SOURCE,
                       series_cursors=cursors or None,
                       empty_window_floor=max(10, len(flows)))
    except DefinitiveError as e:
        why = _refused_message(tally, refused, retired_note) if refused else str(e)
        if not cursors:
            # Nothing changed and nothing is owed: the whole-source refusal stands as before.
            raise DefinitiveError(why) from e
        # ROUTE B (hagstofa's shape, AR-407 O7). A structural or refused flow used to raise here
        # AFTER other flows had merged, so the pass had no Result and nothing it merged was derived
        # for as long as that flow kept failing (R1694: weeks). Now the pass is `partial` WITH the
        # tables it changed or carried, and the refusal text still names every refused flow. The
        # owed marks of those tables settle below; a failing flow's own data is untouched.
        print(f"[{SOURCE}] {why} - {len(cursors)} changed/owed table(s) handed over anyway",
              flush=True)
        res = Result(status="partial", obs=total, last_obs_date=max_last or (since or None),
                     new_vintage="date-tail", series_cursors=dict(cursors),
                     merged_rows=None, cursor_cap_hit=False, changed_keys=None,
                     error=f"{why}; {len(cursors)} changed/owed table(s) handed over to the CSV step")

    # Never a clean result over flows whose tail did not span them, and never over a run that
    # stopped on its budget with flows untouched.
    if under or deferred:
        note = []
        if under:
            note.append("tail UNDER-COVERED " + ", ".join(sorted(under)[:6]))
        if deferred:
            note.append(f"{deferred} flow(s) deferred "
                        + ("at the window end" if capped_by == "window" else "on budget"))
        msg = "; ".join(note)
        print(f"[{SOURCE}] {msg}", flush=True)
        if res.status in ("ok", "no_change"):
            res = Result(status="partial", obs=res.obs, last_obs_date=res.last_obs_date,
                         new_vintage=res.new_vintage, series_cursors=res.series_cursors,
                         merged_rows=res.merged_rows, cursor_cap_hit=res.cursor_cap_hit,
                         changed_keys=res.changed_keys, window_stop=res.window_stop,
                         build_receipt=res.build_receipt, turn_end_ts=res.turn_end_ts,
                         csv_batch=res.csv_batch, withdrawn_numbers=res.withdrawn_numbers, refused_editions=res.refused_editions, mail_note=res.mail_note,
                         error=msg)
        elif deferred:
            res = dataclasses.replace(res, error="; ".join(x for x in (res.error, msg) if x))
    if carried and res.status == "no_change":
        # Nothing new this pass, but owed tables are handed over: the CSV step must run, and only
        # ok/partial reach it (orchestrate._should_derive_csvs).
        res = dataclasses.replace(res, status="ok", error=(
            f"{res.error}; {len(carried)} table(s) carried from an earlier pass's owed mark"))
    if not cursors:
        # NOTHING CHANGED AND NOTHING IS OWED, said in the one form the orchestrator reads
        # (AR-407 O2): without it a capped pass that merged nothing books full_rederive_owed and
        # "csv coherence unmet" (orchestrate.py, the no-cursors branches of the CSV step).
        res = dataclasses.replace(res, merged_rows=0)
    if released:
        res = dataclasses.replace(res, error="; ".join(x for x in (
            res.error, f"{len(released)} owed table(s) RELEASED, no store object to derive from"
                       + _named(released)) if x))
    if bookmark_failed:
        res = dataclasses.replace(res, error="; ".join(x for x in (
            res.error, f"rotation bookmark {ROTATION_FILE} could NOT be saved - a later pass "
                       f"starts where this one did") if x))
    # The retired flows are NAMED in the note, never silent - and never a reason to demote: a
    # permanent, explained exclusion that reddened every run would be the "partial forever" this
    # change exists to end. Appended LAST so no branch above can drop it.
    if rev_notes:
        # Named on every pass while they stand (held rows, defects), never a reason to demote.
        res = dataclasses.replace(res, error="; ".join(x for x in [res.error] + rev_notes if x))
    if retired_note:
        res = dataclasses.replace(res, error="; ".join(x for x in (res.error, retired_note) if x))
    # TWO-PHASE MARK, the end: this Result carries every settled table (series_cursors), so the
    # marks are removed. A kill between this save and the orchestrator's CSV step is NOT covered
    # (stated residual, as in wid).
    done_marks = [t for t in settle if t in cursors and t in owed]
    if done_marks:
        for t in done_marks:
            owed.pop(t, None)
        _save_owed(out_dir, owed)
    if capped_by == "window":
        # THE WINDOW-STOP SIGNAL (Result.window_stop; registry window_stop: true). "none" only when no flow
        # was attempted (deferred_unit does not count as attempted) and nothing is handed over: then the
        # orchestrator records no unit state, so the stop does not put census on the partial clock.
        res = dataclasses.replace(res, window_stop=(
            "none" if (tally.attempted == 0 and not cursors) else "progress"))
    return res


def _rows_since(path: str, mx) -> int | None:
    """Rows the store holds with obs_date >= mx, or None if it cannot be read."""
    try:
        import pyarrow.compute as pc
        od = blob.read_table(path, columns=["obs_date"]).column("obs_date")
        return int(pc.sum(pc.greater_equal(od, pa.scalar(mx, pa.date32()))).as_py() or 0)
    except Exception:                                        # noqa: BLE001
        return None


def _receipt(flow: str, mx, returned: int, skipped_new: int, path: str) -> None:
    """ONE line per tailed flow: rows the API returned for the window (after the known-series
    filter) against rows the store holds for it AFTER the merge. The post-merge proof of the pin
    fix reads exactly this line for every one of the 29 flows refused on 2026-10-10 (review AR-387:
    rows returned == rows stored, per flow, no sampling - R236/R1695). MATCH needs equality; a
    store that cannot be read prints UNREAD, never MATCH."""
    stored = _rows_since(path, mx)
    verdict = "UNREAD" if stored is None else ("MATCH" if stored == returned else "DIFFER")
    print(f"[{SOURCE}] {flow}: RECEIPT window>={mx} returned={returned} "
          f"skipped_new={skipped_new} stored={stored} {verdict}", flush=True)


def _refused_message(tally: Tally, refused: list, retired_note: str = "") -> str:
    """The DefinitiveError text when the API REFUSED sub-units with a non-200 status.

    Same outcome as finalize()'s structural raise - the whole source fails, existing data kept -
    but each class is reported as what it was: HTTP refusals by status code (the reason text is in
    each label), and only the remaining structural sub-units as "returned 200 but parsed 0 rows".
    The shared finalize() text is untouched; every other fetcher still uses it.
    """
    labels = [lbl for lbl, _st in refused]
    codes: dict = {}
    for _lbl, st in refused:
        codes[st] = codes.get(st, 0) + 1
    by_code = ", ".join(f"HTTP {c} x{n}" for c, n in sorted(codes.items()))
    parts = [f"{SOURCE}: {len(refused)}/{tally.attempted} sub-unit(s) REFUSED by the API with a "
             f"non-200 status ({by_code}); existing data kept" + _named(labels)]
    rest = [lbl for lbl in tally.structural_ids if lbl not in set(labels)]
    other = tally.structural - len(refused)
    if other > 0:
        parts.append(f"{other}/{tally.attempted} sub-unit(s) returned 200 but parsed 0 rows "
                     f"(schema/structural break)" + _named(rest))
    if retired_note:
        parts.append(retired_note)
    return "; ".join(parts)
