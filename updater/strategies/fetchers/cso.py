"""S1 fetcher — CSO Ireland (Central Statistics Office, PxStat).

License CC BY 4.0, no key (ws.cso.ie JSON-RPC + REST). The data lives in ~44+ per-
subject grouped parquets under clean_full/cso/<SbjCode>_<SbjValue>.parquet, each with
schema (series_key, obs_date, value) and series_key = "CSO:<MtrCode>:<dim>=<code>:...".
A table revision lands in its owning subject parquet, so we read-existing + append +
dedup on (series_key, obs_date) per subject (NEVER skip a whole subject).

PxStat's ReadDataset has NO startPeriod param, so we can't do an SDMX-style server-side
date delta — we re-pull WHOLE changed tables. Change detection is the PxStat collection's
per-table `updated` release datetime: `PxStat.Data.Cube_API.ReadCollection` returns a
JSON-stat collection of every dataset carrying {extension.matrix -> updated}. We gate on
that: re-pull + overwrite only matrices whose `updated` moved vs. the stored cursor.

  current_vintage(unit): cheap-ish probe — ReadCollection restricted to a recent window
      (trailing ~120d via the `datefrom` param) returns only RECENTLY-revised tables (a few
      MB, ~1-2k matrices vs. the full 22MB/12.7k). Hash the {matrix: updated} map of that
      window: it changes iff any table was revised recently. None if it can't be fetched.
  update(unit, since): full ReadCollection {matrix: updated}; diff against stored
      _collupd.json; re-fetch only NEW/CHANGED matrices (newest-revision-first, bounded by
      MAX_TABLES per run so a run stays finite and converges across ticks); route each into
      its owning subject parquet (from the cached _catalog.json) and merge.merge_and_write
      (mode='merge', dedup (series_key,obs_date)). Persist the release-date cursor only for
      matrices actually pulled, so a transient mid-run failure re-pulls on a later pass.
      Tables that ReadCollection omits come from Search, one request per subject (core/cso_search.py).
      A subject that was not read makes the pass partial. CSO_ONLY_MATRICES names tables for one run.
"""
from __future__ import annotations
import datetime as dt
import importlib.util
import json
import os
import time

import pyarrow as pa
import pyarrow.compute as pc
import requests

from core import cso_search

from ... import config, blob, merge
from ..base import NOT_HOSTED_NOTE, Result
from . import _cso_copies as copies
from ._common import CURSOR_CAP, Deadline, Tally, finalize
from ._vintage import content_hash, UA

# MAX_TABLES bounds how MANY changed matrices a run pulls; this bounds how LONG. CSO's
# ReadDataset endpoint is rate-throttled by the ingester, so a batch of large tables can
# outlast the whole run on its own while every serial source behind it waits.
BUDGET_MIN = 20

SOURCE = "cso"
DEDUP = ("series_key", "obs_date")
JSONRPC_URL = "https://ws.cso.ie/public/api.jsonrpc"
COLLECTION_METHOD = "PxStat.Data.Cube_API.ReadCollection"
VINTAGE_WINDOW_DAYS = 120     # trailing window for the cheap probe
COLL_EPOCH = "2000-01-01"     # datefrom for the full collection (everything)
MAX_TABLES = int(os.environ.get("CSO_MAX_TABLES", "60"))  # cap re-pulls per run (bounded/convergent)


def _parse_period(s, _orig):
    """Date parser that ALSO handles PxStat's bare-numeric TLIST period codes (the live API
    returns monthly periods as 'YYYYMM' e.g. '197511', quarterly as 'YYYYQ' e.g. '20223',
    weekly as 'YYYYWW') which the ingester's parse_date — written for the 'YYYYMmm' form —
    drops to None, silently yielding 0 parsed rows for whole tables (e.g. CPM01). We try the
    bare-numeric forms first, then fall back to the ingester's original parser so every other
    format keeps its exact existing behaviour (the published day-of-month convention is day=1
    for sub-annual periods, matching parse_date's '2022M01'->2022-01-01)."""
    t = (s or "").strip()
    if t.isdigit():
        if len(t) == 6:                      # YYYYMM monthly  (e.g. 197511)
            yr, mo = int(t[:4]), int(t[4:6])
            if 1 <= mo <= 12:
                return dt.date(yr, mo, 1)
        if len(t) == 5:                      # YYYYQ quarterly (e.g. 20223 -> Q3)
            yr, q = int(t[:4]), int(t[4])
            if 1 <= q <= 4:
                return dt.date(yr, (q - 1) * 3 + 1, 1)
        if len(t) == 8:                      # YYYYYYYY, a two-year code: '20112012' labelled '2011/12'
            # The COMPACT form of the split/academic year the ingester already dates ('2011-2012' ->
            # 2011-12-31, R288's one-year-span rule) - so it is handed over in that form and dated by the
            # same rule, not a new one. Found 2026-09-29 (HSPAE136: 14 codes '20112012'..'20242025', a
            # real body that parsed to 0 rows, booked transient every run). A wider window ('20182021',
            # EIIA15) is NOT dated here: parse_date returns None for it and _why_unparsed names it
            # span_time, the convention not yet chosen. As a date YYYYMMDD these codes are impossible
            # (month '20'/'19'), and classification values never reach parse_date (is_time_dim uses its
            # own regex; review AR-167: 0 of 13,077 live matrices lack an authoritative time axis). The
            # bounds are is_time_dim's own plausible-year range, 1800..2100 - a projection axis
            # ('20302031') must not be cut off after now+2, which a first draft did.
            y1, y2 = int(t[:4]), int(t[4:])
            if 1800 <= y1 <= 2100 and y2 > y1:
                return _orig(f"{y1}-{y2}")
    return _orig(s)


# ---- reuse the production ingester's URL(s) + JSON-stat2 parse logic verbatim -------------
def _ingester():
    path = os.path.join(config.JOBS_DIR, "ingest_cso_ireland.py")
    spec = importlib.util.spec_from_file_location("_cso_ingest", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    # parse_jsonstat2 calls the module-global parse_date by name; wrap it at runtime (we may
    # only edit our own fetcher, not the shared ingester file) so reused parsing handles the
    # live API's bare-numeric period codes instead of silently producing 0 rows.
    _orig = mod.parse_date
    mod.parse_date = lambda s, _o=_orig: _parse_period(s, _o)
    return mod


# The tables whose time axis holds spans ('2016-2021'), dated since 2026-12-24 (jobs/cso_span_tables.tsv).
SPAN_TABLES = frozenset(_ingester().SPAN_TABLES)


def _out_dir():
    d = config.source_dir(SOURCE)
    os.makedirs(d, exist_ok=True)
    return d


def _catalog_path():
    return os.path.join(_out_dir(), "_catalog.json")


def _cursor_path():
    return os.path.join(_out_dir(), "_collupd.json")


def fold_unlisted(search_vintages_map, listing, scope):
    """Which SCOPED matrices Search knows about that the collection listing does not.

    A real function rather than an expression inline in update(), because the test for it
    used to retype the expression in its own body and therefore agreed with itself by
    construction -- deleting the fold from production left the suite green (R511 rule 4).

    SCOPE MATTERS. Search carries 5,764 matrices we do not catalogue and ~180 of those are
    unlisted too. Folding them wholesale would seed the HEAD of the queue with unheld
    strangers (unheld sorts first) and pulling them would mint store objects for series
    nobody published.
    """
    return {m for m in search_vintages_map if m not in listing and m in scope}


UNLISTED_RESERVED_FRAC = 0.25
# SERVED DATA MUST NOT WAIT BEHIND STRANGERS (review AR-346 R3, 2026-10-19). Class 0 ("not held")
# sorts first, and once the 59 undatable heads stop blocking it, the next ~3,441 class-0 matrices
# are ones we have never stored and do not catalogue (0 of them in the 7,896-matrix catalogue).
# At 60 a run that is ~58 runs, about 29 days, in which no matrix we SERVE gets a revision. Half of
# every batch is therefore held for matrices the store already holds, newest revision first.
HELD_RESERVED_FRAC = 0.5


def take_batch(ordered, cap, unlisted=frozenset(), held=frozenset()):
    """The bounded slice a run actually pulls, with a RESERVED share for the unlisted set.

    WHY A RESERVATION AND NOT JUST A RANK (R511, second attempt). Giving the unlisted set its
    own priority class moved it from queue position 12,318 to 5,191 -- and `cap` is 60, so
    the number of them a run reached went from zero to zero. Class 0 is "not held", and the
    publisher lists 12,985 matrices of which 5,191 are not in our store, so class 0 alone is
    86 runs deep. Measured by the reviewer against live PxStat and the production sidecars:
    the healthy run and the fully-degraded run pulled an IDENTICAL first 60.

    Rank is a statement about ORDER. Reachability is a statement about the CUTOFF. A set that
    is 5,191 deep in a 60-wide window is not scheduled, whatever its class says, and the
    honest test is `index < cap`, never `is in the list`.

    So a fixed fraction of every batch is held for matrices that could not be selected AT ALL
    before R510. They are a finite backlog (495 today), not a standing claim: once they carry
    a cursor they stop differing from it and drop out of `changed` naturally, and the
    reservation costs nothing on a run where none are pending.

    The same reasoning, second reservation: `held` (what the store already holds) gets
    HELD_RESERVED_FRAC of the batch, counting any held matrix the unlisted share already took. When
    the head of `ordered` is held anyway (the steady state) and no unlisted matrix waits beyond it,
    the batch equals `ordered[:cap]`; the held share only bites when class 0 crowds the window.
    """
    # A NEGATIVE cap (CSO_MAX_TABLES=-1) used to slice ordered[:-1] = almost the whole queue
    # (review AR-346 R1627). No cap means no batch, never "everything but one".
    cap = max(0, int(cap))
    if cap == 0 or (not unlisted and not held):
        return ordered[:cap]
    picked, taken = [], set()
    if unlisted:
        quota = max(1, int(cap * UNLISTED_RESERVED_FRAC))
        for m in ordered:
            if len(picked) >= quota:
                break
            if m in unlisted:
                picked.append(m)
                taken.add(m)
    if held:
        h_quota = max(1, int(cap * HELD_RESERVED_FRAC))
        have = sum(1 for m in picked if m in held)
        for m in ordered:
            if have >= h_quota or len(picked) >= cap:
                break
            if m in held and m not in taken:
                picked.append(m)
                taken.add(m)
                have += 1
    rest = [m for m in ordered if m not in taken]
    return picked + rest[:cap - len(picked)]


def order_changed(changed, cur_upd, held, unlisted=frozenset()):
    """Run order for a bounded cso batch. Module-level and pure so the scheduling rule can be
    asserted directly.

    THREE priority classes, best first:
      0. UNHELD          - catalogued with no rows at all; we serve nothing for these.
      1. UNLISTED        - absent from the publisher's collection listing, so until R510 they
                           could never enter `changed` AT ALL. Nothing else in the queue has
                           been starved by construction.
      2. everything else - ordinary revisions, newest first.

    WHY CLASS 1 HAD TO EXIST (R511). Making the unlisted set visible was not enough and I
    shipped that mistake once. They are HELD by definition, and their vintages are 2020-era —
    the oldest in the corpus — so under the previous two-class rule they sorted last in the
    last group. Simulated against the live listing and the production sidecars: all of them
    landed at queue positions 12,318-12,377 of 12,378, zero inside a 60-table batch, roughly
    six to twelve months from being pulled, while every run printed a line that read like
    success. A queue position is a MEASURABLE thing; "it is in the list now" is not.

    Unheld still outranks unlisted: no rows at all is worse than stale rows. The 27 matrices
    that are catalogued with zero rows AND unlisted are in both classes and sort first, which
    is right — they are the ones a reader can reach and get nothing from.

    Stable passes, least-significant key first: a single tuple key cannot express it because
    the keys need opposite directions (class ascending, revision descending).
    """
    out = list(changed)
    out.sort(key=lambda m: (cur_upd.get(m) or ""), reverse=True)
    out.sort(key=lambda m: 0 if m not in held else (1 if m in unlisted else 2))
    return out


SEARCH_METHOD = "PxStat.System.Navigation.Navigation_API.Search"


def _read_search(want, dl) -> "cso_search.Found":
    """What CSO's Search says: every table (one request per subject), or only the NAMED ones (one each).

    WHY SEARCH AT ALL. ReadCollection omits tables that we serve (R510: 495 of 7,896 on 2026-08-30, 487 on
    2026-12-24). `changed` is built from it, so those could never be selected and stood still in silence.

    WHY NOT ONE CALL. CSO refuses a Search with no filter since 2026-09-12. The old code took that as an empty
    list, printed a line and went on: 149 cloud runs until 2026-12-24, none of which said it in its result. A
    failure is now booked by _book_search, so the pass is partial and names it.
    """
    # At most half of what is left: a slow Search must leave time for the tables, or the queue would stand still.
    minutes = min(cso_search.MINUTES, max(0.0, dl.budget_min - dl.elapsed_min()) / 2)
    return cso_search.by_table(want, UA, minutes=minutes) if want else cso_search.by_subject(UA, minutes=minutes)


def _some(names, n=8) -> str:
    return ", ".join(names[:n]) + (f" +{len(names) - n} more" if len(names) > n else "")


def _book_search(got, tally, what: str) -> None:
    """One transient unit for each CAUSE. The log has every name, the unit has the first eight."""
    for why, names in got.reasons().items():
        print(f"[cso] {SEARCH_METHOD} by {what}: {len(names)} of {got.asked} not read ({why}): {', '.join(names)}. "
              f"The tables we know there stay as they are; none is called withdrawn (R510)", flush=True)
        tally.transient_unit(f"Search by {what}, {len(names)} of {got.asked} not read ({why}): {_some(names)}")


def _key_dims(key: str) -> frozenset:
    """The dimension names of one series key: CSO:<table>:<dim>=<code>:... The span at the end of a key of SPAN_TABLES
    ('PERIOD=2016-2021') is time, no dimension that CSO lists."""
    parts = key.split(":")
    if parts[1:2] and parts[1] in SPAN_TABLES and parts[-1].startswith("PERIOD="):
        parts.pop()
    return frozenset(p.split("=", 1)[0] for p in parts[2:] if "=" in p)


def _stored_dims(path) -> dict:
    """{table: {set of dimension names}} for every table of one subject file."""
    return {t: {_key_dims(f) for f in fs} for t, fs in copies.forms(path).items()}


def _check_stored_dims(out_dir, subjects, found, tally, dl) -> None:
    """Name each stored table whose keys have other dimensions than CSO lists (found 2026-12-24: tables with the
    time axis in the key, or with one dimension lost). A merge never removes such a key, so a person must."""
    bad = []
    for sbj in subjects:
        if dl.spent():
            print(f"[cso] {sbj}: stored dimensions not checked, the time budget is spent", flush=True)
            continue
        try:
            stored = _stored_dims(os.path.join(out_dir, f"{sbj}.parquet"))
        except Exception as e:                                   # noqa: BLE001
            if type(e).__name__ == "UnitTimeout":                # the orchestrator's alarm, not a bad file
                raise
            print(f"[cso] {sbj}: stored dimensions not read ({type(e).__name__}: {str(e)[:120]})", flush=True)
            tally.transient_unit(f"{sbj}: stored dimensions not read ({type(e).__name__})")
            continue
        for m, shapes in sorted(stored.items()):
            want = cso_search.dimensions(found.get(m) or {})
            if want and shapes != {want}:
                bad.append(m)
                print(f"[cso] {m}: {sbj}.parquet has keys with {[sorted(s) for s in shapes if s != want]}, "
                      f"CSO lists {sorted(want)}", flush=True)
    if bad:
        tally.transient_unit(f"{len(bad)} stored tables have keys with other dimensions than CSO lists: {_some(bad)}")


# FIVE HALF-YEAR TABLES AND THEIR FILES (2026-12-24). Until then the code '20202' under TLIST(H1) was read as a quarter, so the
# second half of a year stands at 1 April in the store. It is 1 July. A merge adds the July rows and never removes the April
# ones, so a load before the repair would show each second half two times, and one of them would never be updated again.
# The store itself says when the repair is done: no row in April is left. Then these tables load as any other.
HALF_YEAR_TABLES = {"HMAA01": "23_Housing_&_Households", "HMAA03": "23_Housing_&_Households",
                    "HMAA04": "23_Housing_&_Households", "HMAA05": "23_Housing_&_Households",
                    "RIH02": "43_Residential_Tenancies_Board"}


def _held_for_repair(out_dir, sbj, mtr) -> str:
    """Why this half-year table must not be stored yet; "" when it may. A file that cannot be read is a reason (R261).
    The file of CSO's present subject is read too: a table can move."""
    for name in sorted({HALF_YEAR_TABLES[mtr], sbj}):
        path = os.path.join(out_dir, f"{name}.parquet")
        try:
            if not blob.exists(path):
                continue
            for b in blob.iter_batches(path, columns=["series_key", "obs_date"]):
                mine = b.filter(pc.starts_with(b.column("series_key"), f"CSO:{mtr}:"))
                if pc.any(pc.equal(pc.month(mine.column("obs_date")), 4)).as_py():
                    return f"{name}.parquet has second half-years at 1 April, not loaded before the repair"
        except Exception as e:                                   # noqa: BLE001
            if type(e).__name__ == "UnitTimeout":                # the orchestrator's alarm, not a bad file
                raise
            return f"{name}.parquet not read ({type(e).__name__}), so the repair of its half-years is not proved"
    return ""


_UNREADABLE = object()   # memo value: the subject file could not be read this run


def _stored_in_subject(out_dir, sbj, mtr, cache=None):
    """Does the subject parquet hold any row of matrix `mtr`? True / False when READ, None when it
    could not be (never read as False: 'I could not look' must not become 'nothing is there', R261).
    A missing subject file is a real False - nothing of that subject is stored.

    `cache` (a dict the caller keeps for ONE run) holds, per subject, the set of matrix codes that
    have at least one `CSO:<m>:` key. Under r2, blob.read_table GETs the WHOLE object, and the 59
    never-stored matrices of 2026-10-18 sit in two subject files (42 in 76_Census_2022, 17 in
    2_Education): without the memo the first run after a release downloads each file once per
    matrix. The set keeps the exact `CSO:<m>:` semantics (a key needs a third ':'-part), so HRD511's
    rows still do not make HRD51 look stored."""
    path = os.path.join(out_dir, f"{sbj}.parquet")
    if cache is not None and sbj in cache:
        got = cache[sbj]
        if got is _UNREADABLE:
            print(f"[cso] {mtr}: {path} could not be read earlier this run - treated as stored",
                  flush=True)
            return None
        return mtr in got
    try:
        if not blob.exists(path):
            present = frozenset()
        else:
            keys = blob.read_table(path, columns=["series_key"]).column("series_key")
            import pyarrow.compute as _pc
            keys = _pc.filter(keys, _pc.starts_with(keys, "CSO:"))
            parts = _pc.split_pattern(keys, pattern=":", max_splits=2)
            three = _pc.greater_equal(_pc.list_value_length(parts), 3)
            mids = _pc.list_element(_pc.filter(parts, three), 1)
            present = frozenset(m for m in _pc.unique(mids).to_pylist() if m is not None)
    except Exception as e:                                   # noqa: BLE001
        print(f"[cso] {mtr}: could not read {path} to tell whether it is stored "
              f"({type(e).__name__}: {str(e)[:120]}) - treated as stored", flush=True)
        if cache is not None:
            cache[sbj] = _UNREADABLE
        return None
    if cache is not None:
        cache[sbj] = present
    return mtr in present


def _held_path():
    """Which matrices the STORE holds — distinct from _collupd.json, which records the
    publisher REVISION we last saw. Held answers "can we serve this at all", the cursor
    answers "is what we hold current"; conflating them is what let a bounded run re-pull
    held matrices while catalogued-but-empty ones waited. Seeded by
    tools/seed_cso_held.py, extended by every successful pull."""
    return os.path.join(_out_dir(), "_held.json")


def _report_table(cursors: dict, rows) -> bool:
    """Put the changed series of one loaded table in `cursors`. True when some did not fit under CURSOR_CAP.

    EVERY LOADED TABLE IS REPORTED, whatever the cap says (2026-12-24). The CSV phase makes the public CSVs of the
    tables that it finds in this report, and one key is enough: a cso CSV is a whole table. Before, the first tables
    of a pass could fill the 50,000 places. Each later one got its rows and its release cursor and no word here, so
    its CSV stayed old until CSO changed the table again. 73 of 151 cloud passes hit the cap. So the newest series
    of the table goes in first, past the cap if it must (at most MAX_TABLES keys more), and the rest as it fits.
    """
    newest: dict = {}
    for key, d, _v in rows:
        if d is not None and (key not in newest or d > newest[key]):
            newest[key] = d
    if not newest:
        return False
    first = max(newest, key=lambda k: (newest[k], k))
    cursors[first] = max(cursors.get(first) or "", newest.pop(first).isoformat())
    left_out = False
    for key, d in newest.items():
        if key in cursors or len(cursors) < CURSOR_CAP:
            cursors[key] = max(cursors.get(key) or "", d.isoformat())
        else:
            left_out = True
    return left_out


def _subject_key(t) -> str:
    """Reproduce the ingester's per-subject file stem EXACTLY (so revisions land in the
    same parquet the ingest wrote)."""
    s = f"{t['SbjCode']}_{str(t.get('SbjValue', ''))[:30].replace(' ', '_').replace('/', '_')}"
    return s[:50]


def _matrix_subject_map(found: "dict | None" = None) -> dict[str, str]:
    # R36: read the sidecar through blob. os.path.exists/open address the LOCAL disk, and under
    # AQUEDUCT_BACKEND=r2 that directory holds only what this run wrote — so on a runner this
    # returned {} and every changed matrix lost its owning subject parquet.
    #
    # Measured 2026-08-03: _catalog.json is 3,140,483 B on the workstation and ABSENT from
    # r2://econ-data/clean_full/cso/ entirely, because only the INGESTER ever wrote it and it
    # wrote it locally. Routing the read alone would not have helped — the object simply is not
    # there — so if the store has no copy we BUILD one from CSO's own Search API and cache it to
    # the store, and the next run finds it, and the source stops depending on a file that happens
    # to exist on one machine.
    #
    # ROWS ARE ONLY ADDED (2026-12-24). `found` = the rows this run read from Search. The cache was once
    # written only when ABSENT, so a stale one froze and 222 matrices stayed unroutable; then a miss
    # replaced it whole, which with one failed subject would lose every known table of that subject.
    # A table that the cache knows keeps its subject: another one would put a second copy of its rows
    # in a second parquet, and the public CSV reads all of them.
    raw = blob.read_bytes(_catalog_path())
    cat = None
    if raw:
        try:
            cat = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            cat = None
    cat = cat or []
    if not cat and found is None:
        found = cso_search.by_subject(UA).rows
    known = {t.get("MtrCode") for t in cat}
    new = [cso_search.catalogue_row(r) for m, r in (found or {}).items() if m not in known]
    if new:
        cat = cat + new
        try:
            blob.write_bytes_atomic(_catalog_path(),
                                    json.dumps(cat).encode("utf-8"))
        except Exception as e:                               # noqa: BLE001 - a cache: the next pass reads Search again
            print(f"[cso] the table list was not kept ({type(e).__name__}); a later pass asks again", flush=True)
    return {t["MtrCode"]: _subject_key(t) for t in cat if t.get("MtrCode")}


def _subject_from_metadata(mtr: str, timeout: int = 60) -> "str | None":
    """Per-matrix routing fallback (2026-08-05). SIH13/SIA208 (and up to 222 more) EXIST
    upstream with full metadata — probed live, label 'At Risk of Poverty Rate Threshold' —
    yet are absent from CSO's Search API listing, so the Search-built map can never route
    them and they retried forever, consuming ~45% of every run's budget (the R61 class:
    absence from a LISTING is not absence from the API). ReadMetadata's extension.subject
    carries {code, value} — exactly the fields _subject_key needs. One bounded RPC per
    still-unroutable matrix per run; a pulled matrix leaves `changed`, so it is not repaid."""
    body = {"jsonrpc": "2.0", "id": 1, "method": "PxStat.Data.Cube_API.ReadMetadata",
            "params": {"matrix": mtr, "language": "en",
                       "format": {"type": "JSON-stat", "version": "2.0"}}}
    hdr = {"User-Agent": UA["User-Agent"], "Content-Type": "application/json"}
    try:
        r = requests.post(JSONRPC_URL, json=body, headers=hdr, timeout=timeout)
        if r.status_code != 200:
            return None
        sub = ((r.json().get("result") or {}).get("extension") or {}).get("subject") or {}
        if sub.get("code") is None:
            return None
        return _subject_key({"SbjCode": sub["code"], "SbjValue": sub.get("value", "")})
    except (requests.RequestException, ValueError):
        return None


def _collection_updates(datefrom: str, timeout: int, tries: int = 3):
    """{MtrCode: updated_iso} from PxStat ReadCollection >= datefrom. Returns (map, error_kind).
    error_kind in {None, 'transient', 'structural'}; map is {} on error.

    The full collection is a ~22MB chunked response, so the body can end prematurely mid-stream
    (ChunkedEncodingError) — that, like a timeout/5xx, is TRANSIENT (retried, then surfaced as
    'partial'), never laundered into success. Only a clean 200 with a 0-matrix body is structural."""
    body = {"jsonrpc": "2.0", "id": 1, "method": COLLECTION_METHOD,
            "params": {"datefrom": datefrom, "language": "en"}}
    hdr = {"User-Agent": UA["User-Agent"], "Content-Type": "application/json"}
    d = None
    for attempt in range(tries):
        if attempt:
            time.sleep(min(2 ** attempt, 15))  # backoff between retries (don't hammer a flaky host)
        try:
            # Stream + accumulate so a mid-body truncation is caught cleanly and retried, rather
            # than letting requests buffer the whole 22MB and fail atomically with no diagnostics.
            r = requests.post(JSONRPC_URL, json=body, headers=hdr, timeout=timeout, stream=True)
            if r.status_code in (429, 500, 502, 503, 504):
                r.close()
                continue
            if r.status_code != 200:
                r.close()
                return {}, "structural"
            chunks = bytearray()
            for chunk in r.iter_content(chunk_size=1 << 16):
                if chunk:
                    chunks.extend(chunk)
            r.close()
            d = json.loads(bytes(chunks))  # truncated body -> JSONDecodeError -> retry (transient)
            break
        except requests.RequestException:  # Timeout/Connection/ChunkedEncoding/etc. -> transient
            continue
        except ValueError:  # truncated/non-JSON body -> transient (retry), not a clean structural break
            continue
    if d is None:
        return {}, "transient"
    if d.get("error"):
        return {}, "structural"
    res = d.get("result")
    items = (res or {}).get("link", {}).get("item", []) if isinstance(res, dict) else []
    out = {}
    for it in items:
        mtr = (it.get("extension") or {}).get("matrix")
        if mtr:
            out[mtr] = it.get("updated")
    # A 200 JSON-stat collection that yields zero matrices is a structural break, not a quiet day.
    if not out:
        return {}, "structural"
    return out, None


def current_vintage(unit) -> str | None:
    """Cheap probe: hash the {matrix: updated} map of the trailing-window collection. Changes
    iff any table was revised in the window. None if the probe can't be fetched cheaply
    (the strategy then re-fetches anyway, which is safe — merge dedups + never shrinks)."""
    since = (dt.date.today() - dt.timedelta(days=VINTAGE_WINDOW_DAYS)).isoformat()
    upd, err = _collection_updates(since, timeout=120)
    if err or not upd:
        return None
    blob_bytes = json.dumps(upd, sort_keys=True).encode("utf-8")
    return f"coll120:{content_hash(blob_bytes)}:{len(upd)}"


def _series_maxes(tbl):
    out = {}
    if tbl.num_rows == 0:
        return out
    for k, d in zip(tbl.column("series_key").to_pylist(), tbl.column("obs_date").to_pylist()):
        if d is None:
            continue
        if k not in out or d > out[k]:
            out[k] = d
    return {k: v.isoformat() for k, v in out.items()}


def update(unit, since) -> Result:
    out_dir = _out_dir()
    tally = Tally()
    # ONE CLOCK FOR THE WHOLE PASS, the lists of CSO too. It started after them, so a slow Search (up to 10 minutes)
    # came on top of the 20. The hard limit of the source is 45 minutes, and a pass that is killed there has merged
    # its rows and not written its release cursor.
    dl = Deadline(minutes=BUDGET_MIN)

    # 1) Full per-table release-date map (the vintage source).
    cur_upd, err = _collection_updates(COLL_EPOCH, timeout=300)
    if err == "transient":
        # Named like the per-matrix failures, and for a stronger reason: this one is the WHOLE
        # run. Without the collection map there is no diff, so nothing is fetched at all — a
        # very different fact from "23 of 26 tables were flaky", and previously the two were
        # reported identically as an anonymous transient.
        print(f"[cso] ReadCollection ({COLLECTION_METHOD}) failed transiently — no vintage map, "
              f"so no matrices could be diffed this run", flush=True)
        tally.transient_unit("ReadCollection: transient (no vintage map)")
        return finalize(tally, _total_rows(out_dir), None, source=SOURCE)
    if err == "structural" or not cur_upd:
        tally.structural_unit()  # 200 collection that parsed 0 matrices -> schema break
        return finalize(tally, _total_rows(out_dir), None, source=SOURCE)

    # 2) Diff against stored release-date cursor -> NEW or CHANGED matrices.
    cur_path = _cursor_path()
    stored = {}
    # R36: read through blob — see _write_cursor. A local read here means stored={} on every
    # runner, which makes every matrix look changed and prevents convergence entirely.
    _raw = blob.read_bytes(cur_path)
    if _raw:
        try:
            stored = json.loads(_raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            stored = {}

    held = set()
    _rawh = blob.read_bytes(_held_path())
    if _rawh:
        try:
            held = set(json.loads(_rawh.decode("utf-8")) or [])
        except (ValueError, UnicodeDecodeError):
            held = set()

    # R510/R511: FOLD IN THE MATRICES ReadCollection DOES NOT LIST.
    # `changed` is built from `cur_upd`, so anything missing from the listing can never be
    # selected for a re-pull — 495 of our 7,896 catalogued matrices were frozen that way, in
    # silence. Search indexes all of them (verified 495/495, and 0 of our catalogue absent).
    #
    # SCOPED, NOT WHOLESALE. Search carries 5,764 matrices we do not catalogue, and ~180 of
    # those are absent from the listing too. Folding them all would seed the HEAD of the queue
    # with unheld STRANGERS — unheld sorts first — starving the very set this rescues, and
    # pulling them would mint store objects for series nobody published (the R487 shape).
    #
    # Scope = what we HOLD, plus anything an operator names explicitly. `held` covers the 468
    # matrices with stale rows. The other 27 of R510's 495 are catalogued with ZERO rows, so
    # they are not in `_held.json` and the fetcher has no way to know they exist — that is
    # catalogue knowledge it does not carry. CSO_ONLY_MATRICES is the mechanism that already
    # exists for exactly this ("a known set of holes filled out-of-band in one pass"), so
    # naming them there now reaches them, instead of my inventing a second catalogue here.
    _only_raw = os.environ.get("CSO_ONLY_MATRICES", "").strip()
    want = {x.strip() for x in _only_raw.split(",") if x.strip()} if _only_raw else set()
    # FAIL CLOSED ON A DEGENERATE VALUE. `CSO_ONLY_MATRICES=","` parses to an empty set, and
    # treating that as "unset" turns an operator's malformed restriction into a full,
    # unrestricted 60-table batch -- the opposite of what they asked for, silently.
    _only_degenerate = bool(_only_raw) and not want
    if _only_degenerate:
        print("[cso] CSO_ONLY_MATRICES was set but names no matrix (%r) - refusing to run "
              "unrestricted; fix the value or unset it" % _only_raw, flush=True)
        tally.transient_unit("CSO_ONLY_MATRICES names no table, nothing was asked")   # never `no_change`
        return finalize(tally, _total_rows(out_dir), None, source=SOURCE, series_cursors={})
    mode = copies.switch()
    if mode not in copies.MODES:
        print(f"[cso] {copies.SWITCH}={mode!r} is not `list` or `yes`: no old copy is looked at", flush=True)
        tally.transient_unit(f"{copies.SWITCH} has a value that is not list or yes, nothing was replaced")
        mode = ""
    # The tables of SPAN_TABLES are no strangers: the owner said yes to each by name (2026-12-24).
    scope = held | want | SPAN_TABLES
    got = _read_search(want, dl)
    found = got.rows
    _book_search(got, tally, "table" if want else "subject")
    if not want and got.complete:
        # COVERAGE FLOOR, against the listing in hand, so that it moves with the publisher: a subject that is
        # missing from CSO's own subject list shows here, because its listed tables do. 0 of 13,339 on 2026-12-24.
        gone = sorted(m for m in cur_upd if m not in found)
        if gone:
            print(f"[cso] {len(gone):,} listed tables are not in {SEARCH_METHOD}, so its list is not full: "
                  f"{', '.join(gone[:50])}", flush=True)
            tally.transient_unit(f"Search shows {len(found):,} tables but not {len(gone):,} listed ones: "
                                 f"{_some(gone)}")
        unseen = sorted(m for m in held if m not in found and m not in cur_upd)
        if unseen:
            print(f"[cso] {len(unseen):,} tables we hold are in no list of CSO: {', '.join(unseen[:50])}. Their rows "
                  f"stay; a table that no list shows is not withdrawn for that reason (R510)", flush=True)
    # What a list with a hole does show is still true, so it is used: only the subjects not read wait.
    unlisted = fold_unlisted(found, cur_upd, scope)
    if unlisted:
        cur_upd = {**cur_upd, **{m: found[m]["RlsLiveDatetimeFrom"] for m in unlisted}}
        print(f"[cso] {len(unlisted):,} catalogued matrices are absent from "
              f"{COLLECTION_METHOD} and were invisible to the diff (R510); vintages taken "
              f"from {SEARCH_METHOD} and given their own queue priority", flush=True)

    # NORMALISE THE VINTAGE STRINGS BEFORE COMPARING. ReadCollection says
    # '2020-11-10T11:00:00Z' and Search says '2020-11-10T11:00:00' -- the same instant,
    # differing only by a trailing 'Z', and 0 of 12,985 matrices agree byte-for-byte across
    # the two endpoints. Comparing raw would make every matrix that moves between the two
    # vocabularies look changed on every run, for ever. No churn today (all 732 stored
    # cursors end in 'Z' and none of the folded matrices has one yet), which is exactly when
    # to fix it.
    changed = [m for m, u in cur_upd.items()
               if (stored.get(m) or "").rstrip("Z") != (u or "").rstrip("Z")
               # Before 2026-12-24 a table of spans was skipped and its cursor moved ("nothing to store"), so CSO's
               # release alone would not bring it back. One that the store does not hold is asked for until it does.
               or (m in SPAN_TABLES and m not in held)]
    # UNHELD MATRICES FIRST, then newest revisions.
    #
    # Newest-first alone is right only when the store is level with the cursor. It was not:
    # the cursor is written through the blob layer as of 2026-08-03 (see _write_cursor) and
    # therefore RESTARTED EMPTY, while the store already held 7,608 matrices. With 120 of
    # the publisher's 12,908 timestamps stored, nearly everything looks "changed", so a
    # bounded 60-matrix run spent itself re-pulling data we already had while 290 CATALOGUED
    # matrices with zero rows in the store waited — ~213 runs away at 60/run, and a run is
    # already at its time budget (2,017.8 s measured for 60), so MAX_TABLES cannot buy this.
    #
    # `_held.json` is the set of matrices the store can actually serve (seeded by
    # tools/seed_cso_held.py, extended below by each run's successful pulls). Sorting unheld
    # first fills real holes before re-pulls. It asserts nothing about freshness: a held
    # matrix is still re-pulled whenever its publisher revision differs from the cursor, it
    # merely yields priority to a matrix that has no rows at all.
    # (`held` is loaded ABOVE the diff now — the unlisted fold scopes on it.)
    # TARGETED BACKFILL. CSO_ONLY_MATRICES=<comma-list> restricts this run to named
    # matrices, so a known set of holes can be filled out-of-band in one pass instead of
    # waiting ~86 scheduled runs for the rotation to reach them. It only ever NARROWS the
    # set the normal diff already selected, so it cannot pull something the cursor says is
    # current, and it leaves every other mechanism (subject routing, merge, cursor and held
    # advancement on pulled_ok only) untouched. Unset in normal operation.
    if want:
        others = [m for m in changed if m not in want]
        changed = [m for m in changed if m in want]
        print(f"[cso] CSO_ONLY_MATRICES: {len(want)} named, {len(changed):,} of them changed; {len(others):,} other "
              f"changed tables wait for a normal run", flush=True)
        # A NARROWED PASS IS NOT A FULL ONE. These were dropped before the tally, so a targeted run could end `ok`
        # and hold an `irregular` source for 7 days. A named table that no list has is booked by _book_search.
        for m in others:
            tally.deferred_unit(m)
        for m in sorted(want - set(changed)):
            print(f"[cso] {m}: named, NOT pulled - " + (f"our copy is of its last release, {cur_upd[m]}"
                  if m in cur_upd else "no list of CSO shows it"), flush=True)
    changed = order_changed(changed, cur_upd, held, unlisted)
    if held:
        _unheld = sum(1 for m in changed if m not in held)
        print(f"[cso] {len(changed):,} changed; {_unheld:,} are NOT in the store and go "
              f"first (store holds {len(held):,} matrices)", flush=True)

    if not changed:
        # Nothing moved upstream, so the cursor already says what the lists say. A TARGETED run gets here with
        # thousands of OTHER changed tables: writing `cur_upd` would mark each of them as loaded, and none would be
        # asked again until CSO moved it. And a table that this run could not see keeps its entry.
        if not want:
            _write_cursor(cur_path, {**stored, **cur_upd})
        tally.empty_unit()
        return finalize(tally, _total_rows(out_dir), None, source=SOURCE,
                        series_cursors={})

    batch = take_batch(changed, MAX_TABLES, unlisted, held)
    # THE CAP REMAINDER IS A DEFERRAL, NOT NOTHING (2026-10-18). Matrices beyond the batch used to
    # be dropped without a tally, so a capped pass over 10,844 changed matrices could report `ok`
    # as if it had covered them (the R311 shape). `ok` stamps last_success_utc, and is_due then
    # holds an `irregular` source for 7 days: 60 matrices a week against a publisher inflow of
    # ~84 a week (361 release stamps in the 30 days to 2026-10-18), a queue that never drains.
    # Tallied as deferred (not attempted, not failed, R303), the pass is `partial` while a
    # backlog exists, stays due on both daily crons, and returns `ok` once the backlog is gone.
    _in_batch = set(batch)
    beyond_cap = [m for m in changed if m not in _in_batch]
    for m in beyond_cap:
        tally.deferred_unit(m)
    if beyond_cap:
        print(f"[cso] {len(beyond_cap):,} changed matrices are beyond this run's "
              f"{MAX_TABLES}-matrix cap - deferred, not failed; a later pass takes them",
              flush=True)
    m2s = _matrix_subject_map(found)
    ing = _ingester()

    # 3) Group changed matrices by owning subject parquet, fetch + parse each table.
    by_subject: dict[str, dict] = {}   # subject_key -> {"keys":[],"dates":[],"vals":[],"matrices":[]}
    pulled_ok = []                      # matrices we successfully pulled (advance cursor for these)
    confirmed_nothing = []              # never-stored, nothing to store at this release (cursor only)
    skip_reason: dict[str, str] = {}    # confirmed_nothing matrix -> its outcome, for the note
    stored_cache: dict = {}             # subject -> matrix codes present, read once per run
    series_cursors: dict[str, str] = {}
    cursors_capped = False

    fresh: dict = {}                    # the switch only: table -> (subject, rows of CSO's whole answer)

    for mtr in batch:
        if dl.spent():
            # MAX_TABLES bounds the COUNT per run; this bounds the TIME. A matrix not
            # reached is simply left out of pulled_ok, which drives the cursor write, so
            # it stays "changed" and is picked up first by a later pass.
            print(f"[cso] budget {BUDGET_MIN} min spent — {mtr} not pulled this run; "
                  f"a later pass retries it", flush=True)
            tally.deferred_unit(mtr)
            continue
        sbj = m2s.get(mtr)
        if not sbj:
            # The matrix's OWN metadata is the authority the listing is not (R61).
            sbj = _subject_from_metadata(mtr)
            if sbj:
                print(f"[cso] {mtr}: routed via its own ReadMetadata subject "
                      f"(absent from the Search listing)", flush=True)
                m2s[mtr] = sbj
        if not sbj:
            # Still unroutable after Search AND the metadata probe: genuinely retired
            # upstream (metadata 404/empty). Transient rather than dropped, so it re-tries.
            #
            # NAMED IN THE LOG, not only in the tally. This was the one failure branch that
            # recorded itself in the error string and printed NOTHING — which is why 27 of 36
            # failures were invisible in CI while the other 9 were diagnosable at a glance.
            print(f"[cso] {mtr}: no subject mapping in catalog — cannot route to a subject "
                  f"parquet; a later pass retries it", flush=True)
            tally.transient_unit(f"{mtr}: no subject mapping in catalog")
            continue
        wait = _held_for_repair(out_dir, sbj, mtr) if mtr in HALF_YEAR_TABLES else ""
        if wait:                         # before the request; the cursor stays, so the table comes again after the repair
            print(f"[cso] {mtr}: HELD - {wait}", flush=True)
            tally.transient_unit(f"{mtr}: {wait}")
            continue
        # EVERY FAILURE BELOW NAMES ITSELF. These four branches used to call transient_unit()
        # with no argument and no log line, so a run could report "23/26 sub-unit(s)
        # transient-failed" and there was NOTHING anywhere saying whether that was a timeout, a
        # 429, a 403, a parse error or an empty 200 — four different problems with four
        # different fixes. Measured 2026-08-03: CI failed 23 of 26 (and 60 of 60 the run
        # before) while the SAME matrices fetched fine from the workstation seconds later
        # (AKA03/AKM01/AKM02/AKM03, 4 of 4, ~1s each), which points at upstream throttling the
        # runner — but the fetcher's own output could not distinguish that from a schema break,
        # so the routing decision had no evidence to stand on. Tally.transient_unit already
        # takes an id (the branch above uses it); these simply never passed one.
        try:
            # _detailed, so an unreadable body is not reported as the publisher's bad hour.
            rows, outcome = ing.fetch_table_detailed(mtr)
        except (requests.Timeout, requests.ConnectionError) as e:
            print(f"[cso] {mtr}: network {type(e).__name__}: {str(e)[:120]}", flush=True)
            tally.transient_unit(f"{mtr}: {type(e).__name__}")
            continue
        except Exception as e:                                   # noqa: BLE001
            print(f"[cso] {mtr}: {type(e).__name__}: {str(e)[:160]}", flush=True)
            tally.transient_unit(f"{mtr}: {type(e).__name__}")
            continue
        if not rows:
            # The ingester's get_json() retries then returns None on a persistent network
            # failure (premature stream / timeout / 5xx), and fetch_table() also returns []
            # for a 200 that parsed 0 obs — the two are indistinguishable from the return
            # value. Classify as TRANSIENT (re-pulls next tick; cursor NOT advanced) rather
            # than structural, so a flaky-upstream empty can't false-raise DefinitiveError.
            # A real structural break recurs and is still re-pulled every tick (never frozen).
            #
            # Named anyway. The classification stays TRANSIENT — that reasoning is unchanged —
            # but "which matrices came back empty" is the evidence that tells a persistent
            # schema break apart from a flaky hour, and discarding the id threw exactly that
            # away. An unnamed failure is one nobody can act on.
            # NO LONGER ONE SENTENCE FOR TWO OPPOSITE CAUSES. Saying "network failure after
            # retries, or a 200 that parsed 0 obs" made a permanent parser gap read as the
            # publisher's bad hour, and nine matrices sat that way holding ~6M rows (R299).
            # undated_time (2026-10-18): the same reasoning, for an authoritative time axis
            # carrying no code the grammar dates ('2021/2022', '2012/17', '2023/2024'). 59 such
            # never-stored matrices sat at the HEAD of the queue (unheld sorts first) and failed
            # 59 of 60 slots on every run, so about one useful matrix per run moved. Not dated
            # here: which date '2021/2022' (IE 2022 + NI 2021) stands for is the owner's call. He decided it on
            # 2026-12-24 for the tables of SPAN_TABLES; any other table with such an axis still comes here.
            if outcome in ("all_null", "span_time", "undated_time") and mtr not in held and \
                    _stored_in_subject(out_dir, sbj, mtr, stored_cache) is False:
                # A NEVER-STORED matrix whose body the publisher left empty (all_null) or whose
                # time axis is a multi-year window we do not date (span_time) has nothing to
                # store, and re-pulling it every run changes nothing: 12 such matrices were
                # booked transient on every run, keeping cso partial (2026-09-23). Its release
                # cursor advances, so it is fetched again the moment CSO changes it; it is NOT
                # claimed as held. Not tallied: a confirmed-nothing-to-store is neither a failure
                # nor an empty sub-unit that could trip the wholesale-outage floor.
                # "NEVER STORED" IS READ FROM THE STORE, not from _held.json: review R1113 found
                # 67 matrices with stored rows missing from it (the repull tools never add to it),
                # 40 of them still listed - a blanked one of those must stay loud. A matrix we DO
                # serve that comes back like this stays transient: the publisher removed data.
                why = _SKIP_WHY[outcome]
                print(f"[cso] {mtr}: no CSO:{mtr}: key in {sbj}.parquet and nothing to store - "
                      f"{why}; skipped until CSO updates it", flush=True)
                confirmed_nothing.append(mtr)
                skip_reason[mtr] = outcome
                continue
            if outcome == "unparsed":
                print(f"[cso] {mtr}: HTTP 200 with a real body that parsed 0 observations — "
                      f"this is OURS, not the publisher's, and retrying will not fix it "
                      f"(unhandled period grammar or dimension shape)", flush=True)
            else:
                print(f"[cso] {mtr}: no body after retries (network/5xx) — publisher-side, "
                      f"a later pass retries it", flush=True)
            # Classification stays TRANSIENT for both: the cursor must not advance over a matrix
            # we failed to read, and a structural break recurs and is re-pulled every tick rather
            # than frozen. What changed is that the two are now distinguishable in the log, which
            # is the only thing that would have surfaced the parser gap.
            tally.transient_unit(f"{mtr}: {outcome}")
            continue
        dims, theirs = _key_dims(rows[0][0]), cso_search.dimensions(found.get(mtr) or {})
        if theirs and dims != theirs:
            # Not stored: a merge never removes a key, so a wrong shape would stay for ever.
            print(f"[cso] {mtr}: our keys have {sorted(dims)}, CSO lists {sorted(theirs)} - NOT stored", flush=True)
            tally.transient_unit(f"{mtr}: other dimensions than CSO lists, not stored")
            continue
        buf = by_subject.setdefault(sbj, {"keys": [], "dates": [], "vals": []})
        for key, d, v in rows:
            buf["keys"].append(key)
            buf["dates"].append(d)
            buf["vals"].append(v)
        # BOUNDED (2026-07-30) — found by tools/audit_cursor_blowup.py.
        # 49,057,386 store rows folded one cursor per series with no cap.
        cursors_capped |= _report_table(series_cursors, rows)
        if outcome != "ok":
            # A table with a part of its periods looks complete to a user, so this pass is partial and names it. What
            # was read is stored and the cursor moves: a week 53 in a year of 52 (THA25) has no date in any rule, and
            # to load such a table in each pass would only take the place of another one.
            print(f"[cso] {mtr}: {outcome} - the other periods are stored", flush=True)
            tally.transient_unit(f"{mtr}: {outcome}")
        pulled_ok.append(mtr)
        if mode and theirs:              # judged only where CSO's own list says that the shape is right
            fresh[mtr] = (sbj, rows)

    # 4) Merge each affected subject parquet (atomic, dedup, never-shrink). One Tally unit
    #    per subject-publish so the honest status reflects what was actually written.
    last_obs = None
    for sbj, buf in by_subject.items():
        if not buf["vals"]:
            tally.empty_unit()
            continue
        tbl = pa.table({
            "series_key": pa.array(buf["keys"], pa.string()),
            "obs_date":   pa.array(buf["dates"], pa.date32()),
            "value":      pa.array(buf["vals"],  pa.float64()),
        })
        path = os.path.join(out_dir, f"{sbj}.parquet")
        before = blob.row_count(path)
        n, md = merge.merge_and_write(path, tbl, mode="merge", dedup_keys=DEDUP)
        tally.added_unit(max(0, n - before))
        if md and (last_obs is None or md > last_obs):
            last_obs = md

    # 4b) The old copies of the tables just stored, only with the switch (_cso_copies says why and in what order).
    #     Before the cursor: a process that dies here loads the table again and looks again.
    #     Each loaded table is in series_cursors, so the CSV phase makes its public CSV again.
    copies.replace(out_dir, fresh, tally, mode)
    fresh.clear()

    _written = [s for s, buf in by_subject.items() if buf["vals"]]
    by_subject.clear()                       # the pulled rows are published; free them before the next read
    buf = tbl = None

    # 5) Advance the release-date cursor ONLY for matrices we actually pulled (a transient
    #    mid-batch failure re-pulls next tick; never stamps unfetched tables as fresh).
    new_cursor = dict(stored)
    for mtr in pulled_ok + confirmed_nothing:
        new_cursor[mtr] = cur_upd[mtr]
    _write_cursor(cur_path, new_cursor)

    # 5b) Record that the store now HOLDS these matrices, so the next run's ordering does not
    #     send it back to ground we have already covered. Same pulled_ok gate as the cursor:
    #     a matrix we failed to pull is not claimed as held. Union, never replace — this file
    #     is seeded from the whole store (tools/seed_cso_held.py) and a run only ever adds.
    if pulled_ok:
        if held:
            held.update(pulled_ok)
        else:
            # No seed present: start from what this run proved, rather than writing an empty
            # set that would assert the store holds nothing.
            held = set(pulled_ok)
        blob.write_bytes_atomic(
            _held_path(), json.dumps(sorted(held), separators=(",", ":")).encode("utf-8"))

    _check_stored_dims(out_dir, _written, found, tally, dl)      # after the cursor: it can only cost time

    if cursors_capped:
        print(f"[cso] cursor set hit the {CURSOR_CAP:,} cap — further changed series are "
              f"not individually reported; each of the {len(pulled_ok)} loaded tables is, so its CSV is made", flush=True)
    res = finalize(tally, _total_rows(out_dir), last_obs, source=SOURCE,
                   series_cursors=series_cursors)
    # A NON-FAILURE tail (NOT_HOSTED_NOTE prefix): health._deferral_only drops it segment by
    # segment, so a pure deferral pass that also skipped a matrix still reads ROTATING (AR-346 R2).
    res.error = "; ".join(x for x in (res.error, skipped_note(skip_reason)) if x) or None
    return res


# What each skip outcome means, in the log line and the note. One table so the two cannot drift.
_SKIP_WHY = {
    "all_null": "CSO publishes it with every value null",
    "span_time": ("its time axis holds only multi-year windows (e.g. '2019-2023'), and it is "
                  "not in jobs/cso_span_tables.tsv, the tables whose windows are dated"),
    "undated_time": ("its time axis holds no code our grammar dates (e.g. '2021/2022', "
                     "'2012/17'), and it is not in jobs/cso_span_tables.tsv"),
}
_SKIP_SHORT = {"undated_time": "time axis not dated", "all_null": "all values null",
               "span_time": "multi-year windows"}


def skipped_note(skip_reason: dict) -> str:
    """The note clause for never-stored matrices skipped this run - NEVER A SILENT DROP.

    Before 2026-10-18 these were printed in the log only, so a skipped matrix existed nowhere in
    state. Each one is reported here once per CSO release: its cursor then matches the stamp and it
    is not asked again until CSO moves it. Names are bare (no 'X: outcome'), so they can never be
    read as a transient label; the count is authoritative and an elision is stated, like _named.
    """
    if not skip_reason:
        return ""
    n = len(skip_reason)
    by = {}
    for m, o in skip_reason.items():
        by[o] = by.get(o, 0) + 1
    parts = ", ".join(f"{_SKIP_SHORT.get(o, o)}: {c}" for o, c in sorted(by.items()))
    names = sorted(skip_reason)
    kept, used = [], 0
    for m in names:
        if kept and used + len(m) + 2 > 700:
            break
        kept.append(m)
        used += len(m) + 2
    more = f", +{n - len(kept)} more" if n > len(kept) else ""
    # No "; " inside: health drops a note SEGMENT by its prefix (R1127); the caller joins it.
    return (f"{NOT_HOSTED_NOTE} {n} never-stored matrix/matrices held back until CSO re-releases "
            f"them ({parts}) [{', '.join(kept)}{more}]")


def _write_cursor(path, mapping):
    """Persist the per-matrix LastUpdated cursor to the STORE, not the runner's disk.

    THIS IS WHY cso COULD NEVER CONVERGE. The cursor decides what to fetch:
        changed = [m for m, u in cur_upd.items() if stored.get(m) != u]
    It was written with open()/os.replace and read with os.path.exists/open — the LOCAL disk.
    Under AQUEDUCT_BACKEND=r2 that file is ephemeral scratch on the runner, so every run began
    with stored={}, saw EVERY matrix as changed, pulled the newest MAX_TABLES=60, and threw the
    cursor away. Next run: identical. Measured — neither _catalog.json nor _cursor.json exists
    in r2://econ-data/clean_full/cso/ at all, and cso's last run was "60/60 sub-unit(s)
    transient-failed" on a store of 48,960,271 rows it can never finish revisiting.

    blob.write_bytes_atomic is the same store-routed, atomic path ons_uk's sidecar already uses.
    """
    blob.write_bytes_atomic(path, json.dumps(mapping, sort_keys=True).encode("utf-8"))


def _total_rows(out_dir) -> int:
    # R36: the read (blob.row_count) was routed but the LISTING was a raw local glob, so under
    # AQUEDUCT_BACKEND=r2 there is no such directory on the runner, the loop iterates nothing,
    # and this reports 0 rows — a number rather than an error, so nothing downstream objects.
    total = 0
    for name in blob.list_parquets(out_dir):
        total += blob.row_count(os.path.join(out_dir, name))
    return total
