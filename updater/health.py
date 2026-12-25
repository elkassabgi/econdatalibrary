"""updater/health.py — freshness / staleness monitor (CONTINUOUS_UPDATE_DESIGN.md section 7).

Reads ONLY the StateStore (+ registry for cadence expectations). This is the layer
that makes silent staleness impossible to miss: a source past its SLA, a source
whose newest observation has drifted beyond its cadence, or a unit stuck in
partial/failed — each surfaces RED even when the last job "succeeded". It is the
enforcement behind the project's core promise (continuously-updated, no whack-a-mole)
and the standing answer to the "a quiet no_change looks fresh forever" hazard:
freshness is judged on DATA recency (last_obs drift), not just on last_success.

  python -m updater.health           # colored table + write data/_aqueduct/health.json
  python -m updater.health --json    # emit JSON only
  python -m updater.health --red     # only show sources needing attention; exit 1 if any
  python -m updater.health --stuck   # the stuck-run alarm (same failure run after run), read-only; writes nothing
"""
from __future__ import annotations
import json
import os
import re as _re
import sys
from collections import Counter
from datetime import date, datetime, time as dtime, timedelta, timezone

from core import coverage_dates, cutover
from . import config, registry
from .error_text import no_request_query
from .calendars import closed_test, daily_data_clock, holiday_test, weekends_open
from .state import CSV_DRAIN_ALL, StateStore
from .notes import ACCEPTED_COUNT_NOTE, REST_NOTE
from .strategies.base import CADENCE_DAYS, NON_FAILURE_NOTES, PROBE_NOTE

# A source is RED once it is this many cadence-periods past its last success / newest obs.
SLA_TOLERANCE = 2.0
# Extra slack (in periods) for DATA recency, since a publication can legitimately lag a period.
DATA_SLACK_PERIODS = 1.0
ATTENTION_STATUSES = ("partial", "definitive_fail", "transient_fail", "running")
STUCK_TRANSIENT_DAYS = 14   # actively attempted, failing, and this far from a success
# STUCK-RUN ALARM (repeat_failures below; phase 1 = SHOWN in health.json, `--stuck` and the digest, NOT gated).
# Measured on the state copy of 2026-11-17 (4,428 runs rows): unit-grain N = 2, 3 and 4 fire the same 6 eligible
# units and N = 5 drops a weekly giant with 4 runs over 80 days, so 3; the 24 h span keeps three retries inside one
# night from firing. Sub-unit grain N = 4, 5 and 6 fire the same 9 tokens in 2 sources, so 5, over at least 7 days.
STUCK_RUNS = 3
STUCK_MIN_SPAN_HOURS = 24.0
STUCK_SUBUNIT_RUNS = 5
STUCK_SUBUNIT_MIN_SPAN_DAYS = 7.0
# An acknowledgement in updater/stuck_acks.yaml lives at most this long: it MOVES a line, it never mutes one (R762).
STUCK_ACK_MAX_DAYS = 60
# How long an `upstream_verified` claim is trusted before it must be re-probed. A
# dataset that is finished today can resume publishing tomorrow, so the exemption it
# buys is deliberately perishable rather than permanent.
UPSTREAM_RECHECK_DAYS = 180.0
# Per-series staleness uses a CONSERVATIVE absolute floor rather than the source
# cadence: a single source mixes frequencies (a monthly series inside a "daily"
# source is not stale at >3 days). >2 years with no new obs is genuinely dead for
# any frequency up to annual, so it flags real death without false-alarming slow series.
STALE_SERIES_DAYS = 730
# CSV-RETRY BACKLOG (2026-11-17): a source whose OLDEST csv_retry_queue row is more than this many days old is
# held at ATTENTION. Until then nothing read the queue: on the state copy of 2026-11-14 it held 848,541 ids in 20
# sources, the oldest from 2026-08-23, and every one of those sources could read OK. A held id is a served CSV
# that nobody has shown to be current: it MAY lag the store. NOT in the CI gate yet (gate_failures skips a row this signal alone holds): on that copy
# 18 of the 20 sources were past 7 days, and a gate that is red every day is not read.
CSV_RETRY_BACKLOG_DAYS = 7.0


# The lateness clock's period for a cadence where it differs from the scheduling one: an irregular
# publisher is judged on a year, not on the 7-day check cadence (see assess()).
LATENESS_PERIOD = {"irregular": 365}


def publication_lag_cap(lat_cadence, fallback_period=7) -> float:
    """The most a `publication_lag_days` declaration may add to the data clock: 2 data periods.
    ONE predicate, used by assess() to clamp and by tests/test_health_publication_lag.py to bound
    the registry, so the two cannot disagree (review round 2: they did for irregular sources)."""
    return 2.0 * LATENESS_PERIOD.get(lat_cadence, CADENCE_DAYS.get(lat_cadence, fallback_period))


def _adapter_ready(e):
    """True if this source's strategy is implemented AND (for fetcher-backed strategies)
    its per-source fetcher exists — i.e. it SHOULD be producing state. A source whose
    adapter isn't built yet is 'pending' (expected during rollout), not a failure; a source
    that IS built but has produced no state is a real problem (RED-UNRUN)."""
    from .strategies import REGISTRY as SREG
    from .strategies.fetchers import implemented as fimpl
    strat = e.get("strategy")
    if strat not in SREG:
        return False
    # MUST match orchestrate._has_adapter's strategy list exactly. It previously
    # checked fetchers for only 2 of the orchestrator's 5 fetcher-backed
    # strategies, so ~35 unbuilt-fetcher sources (sdmx_delta / manual_vintage /
    # bulk_snapshot_if_changed) showed RED-UNRUN ("built but never ran") when the
    # orchestrator was correctly no-opping them as PENDING ("no adapter built").
    # Found 2026-07-14 ground-truthing the first-pass rollout: CI runs exited 0
    # while ingesting nothing.
    if strat in ("extend_by_date", "overwrite_if_changed", "sdmx_delta",
                 "manual_vintage", "bulk_snapshot_if_changed"):
        return fimpl(e.get("source_id"))
    return True


def _age_days(iso, now):
    """Age in days; FUTURE-dated values (forecasts/auction calendars like CBO GDPPOT
    to 2036 or Treasury auctions) are not stale -> clamped to 0 (fresh)."""
    if not iso:
        return None
    s = str(iso)
    if len(s) == 10:  # a bare YYYY-MM-DD obs_date
        s += "T00:00:00+00:00"
    try:
        age = (now - datetime.fromisoformat(s)).total_seconds() / 86400.0
    except Exception:
        return None
    return max(0.0, age)


def _business_age_days(iso, now, calendar=None) -> "float | None":
    """Age counted in BUSINESS days (Mon-Fri) — for market/FX sources with a daily
    data clock that legitimately publish nothing on weekends. A Friday observation
    checked Monday 08:45 UTC is 3.04 calendar days old but only ~1 business day
    old; the calendar version red-flagged every live FX source every Monday
    morning (observed 2026-07-13: cnb + frankfurter, succ_age 0d, gate failure).
    Weekend days between the observation and now simply don't count.

    `calendar` is the source's registry `business_calendar` (updater/calendars.py), and
    calendars.closed_test(calendar) is the whole rule for which days do not count.
    us_federal_reserve: that publisher's holidays do not count either, exactly as a Saturday
    does not (ofr read RED-DATA on 2026-11-27 holding OFR's own newest obs (11-24) because
    Thanksgiving 11-26 counted as a business day, 3.4 > 3). every_day: NO day is deducted -
    the publisher dates observations seven days a week (defillama), so the result is the
    calendar age. None, or a name calendars.py does not know, means weekends only: the
    pre-2026-11-27 arithmetic, pinned against a verbatim copy of it by
    tests/test_health_business_calendar.py."""
    cal = _age_days(iso, now)
    if cal is None:
        return None
    s = str(iso)
    if len(s) == 10:
        s += "T00:00:00+00:00"
    try:
        obs = datetime.fromisoformat(s)
    except Exception:
        return cal
    _closed = closed_test(calendar)   # Sat/Sun, plus a declared calendar's holidays; nothing for every_day

    weekend = 0.0   # whole and partial days the publisher is closed: Sat/Sun, plus declared holidays
    d = obs.date()
    while d < now.date():
        if _closed(d):  # whole Sat/Sun (and declared holiday) days between obs and now
            weekend += 1.0
        d += timedelta(days=1)
    # ...and the PARTIAL day we are standing in. The loop stops at now.date(), so the
    # hours elapsed so far TODAY were previously counted as business time even when today
    # is a Saturday or Sunday. That lone gap re-created the exact false alarm this function
    # exists to prevent: on Sat 2026-07-25 an obs of Wed 07-22 scored 3.27 "business" days
    # and tripped the >3.0 daily gate, while bcrp and ofr in fact held their upstreams'
    # newest observation (both verified 2026-07-22 by direct query). Deducting today's
    # elapsed fraction makes weekend ages land on whole days, so a source that is level
    # with upstream stays quiet Sat/Sun and only goes RED once a business day passes it by.
    # A declared holiday today is treated the same way.
    if _closed(now.date()):
        weekend += (now - datetime.combine(now.date(), dtime(0), tzinfo=now.tzinfo)).total_seconds() / 86400.0
    # Round before returning: cal and weekend are both fractions of a day, so their
    # difference lands on values like 3.0000000000000004 at some times of day but 3.0 at
    # others. Compared against a whole-day threshold that made the gate flap by the HOUR —
    # red at 13:00 Sunday, green at 02:00 and 23:00 the same day, on identical data.
    return round(max(0.0, cal - weekend), 6)


def _recency_signal(obs_vals, now, has_uv_claim=False) -> "tuple[str | None, str | None]":
    """(frontier, newest_obs) from per-series cursors + unit last_obs dates.

    frontier   = max over everything, projections included — display only.
    newest_obs = the recency signal: max over values <= today — EXCEPT in the
    dead-minority-beside-projections shape, where it becomes None (UNKNOWN).

    A per-series cursor holds only that series' LAST period, so in a source
    whose living MAJORITY ends in a projection, the <=-today population is the
    DEAD series — and max() over them reports the death date of retired history
    as the store's currency. Measured 2026-08-25 (run 32816867502):
    unctad_poptotal held 918 live cursors at 2050-12-31 beside 36 dead ones
    ending 2011-12-31; the store carries every year 1950..2050, yet the gate
    printed newest_obs=2011-12-31 and RED-DATA'd three complete, current
    sources — the R244 crying-wolf class.

    The suppression fires ONLY when all three hold (adversarial review
    2026-08-25 — the first cut fired on 11 sources and broke two shapes):
      1. the frontier is forward-dated, AND
      2. the <=-today max is discontinued-old (> STALE_SERIES_DAYS), AND
      3. the <=-today cursors are a MINORITY (< half) of all values — the
         composition test that separates the artifact from a REAL freeze. In a
         true freeze every series' cursor is <= today (observed ~100%), so the
         red stands at any age and cannot self-clear by getting older;
         imf_psbs_direct (13,933 of 14,019 cursors <= today, max 2021 = the
         store's genuine currency, 86 projection cursors) keeps its honest max.
    And NEVER when the registry entry carries a structured `upstream_verified`
    claim (has_uv_claim): those sources (fao_ga/gb/ge/gr/gt/gy) earn their OK
    through a probed, EXPIRING claim (UPSTREAM_RECHECK_DAYS) — a structural,
    permanent suppression would silently revoke that deliberate perishability.

    Unchanged shapes: all-forward stays UNKNOWN; a finished dataset with no
    forward frontier (imf_hpd ends 2015) keeps its old max so RED-DATA still
    fires; a mixed store with a fresh <=-today max (abs) keeps its signal."""
    today_iso = now.date().isoformat() if hasattr(now, "date") else str(now)[:10]
    observed = [v for v in obs_vals if str(v)[:10] <= today_iso]
    frontier = max(obs_vals) if obs_vals else None      # incl. projections, display only
    newest_obs = max(observed) if observed else None    # recency signal
    if (not has_uv_claim
            and newest_obs and frontier and str(frontier)[:10] > today_iso
            and len(observed) * 2 < len(obs_vals)
            and (_age_days(newest_obs, now) or 0) > STALE_SERIES_DAYS):
        newest_obs = None
    return frontier, newest_obs


# The EXACT note finalize() emits for a zero-failure budgeted sweep, anchored end to end:
# 'N sub-unit(s) attempted, none failed; M deferred by budget, not reached in this pass[ ids...]'.
# TWO TAILS ARE ACCEPTED, AND ONLY TWO. finalize wrote "... and taken next tick" until this tail
# changed; that promise is false for a unit that has never succeeded (base.Strategy.is_due makes
# it wait min(cadence, 7) x 0.9 days after a partial, R1558/R1096). The new tail promises nothing
# about later passes either: ROTATING says the source took a slice with zero failures, NOT that its
# deferred units are ever reached - a fetcher that re-walks one sorted prefix reads ROTATING for
# ever (R190/R377; ilostat, AR-328/R1586). Check that the deferred list moves run over run.
# Stored rows - unit_state.last_error and runs.note, pulled from R2 on every run - still carry
# the old tail, and a unit
# keeps its last note until it next runs, so the matcher reads both: dropping the old one would
# turn every rotator that has not re-run since into ATTENTION. _DEFERRAL_OLD is the only place
# in updater/ where the old tail may appear, and _DEFERRAL_BASE below is the only expression that
# may read that name (tests/test_no_false_next_tick.py pins both).
# attempted must be >= 1 ([1-9]) — a ZERO-attempt deferral note is a wedged rotator wearing
# the deferral costume (class-D breakage), never healthy rotation. Anything appended beyond
# the optional _named() id suffix — 'csv_derive crashed', a transient tail, a clipped note
# (orchestrate._clip_err announces truncation mid-string) — fails the anchor and the source
# stays ATTENTION: the WHITELIST direction, demanded by adversarial review 2026-08-26 after
# the first cut's substring BLACKLIST accepted unsdg's live note '46 sub-unit(s) attempted,
# none failed; 667 deferred by budget and <old tail>; csv_derive crashed (50564 series
# queued): UnitTimeout(...)' — a demoting tail the blacklist simply had no entry for (R382:
# a filter picked from the examples, not the mechanism).
_DEFERRAL_NOW = "deferred by budget, not reached in this pass"
_DEFERRAL_OLD = "deferred by budget and taken next tick"   # the stored form (old rows)
_DEFERRAL_BASE = _re.compile(
    r"^[1-9]\d* sub-unit\(s\) attempted, none failed; "
    r"\d+ (?:" + _re.escape(_DEFERRAL_NOW) + "|" + _re.escape(_DEFERRAL_OLD) + r")"
    r"(?: \[[^\]]*\])?$")


def _deferral_only(units) -> bool:
    """True when EVERY attention-status unit is a pure budget-deferral partial —
    the note finalize() emits when a bounded sweep ran out of slice with ZERO
    failures ('N sub-unit(s) attempted, none failed; M deferred by budget, not
    reached in this pass', _common.py finalize; the drift test pins matcher to
    emitter, R349). Rows stored before that wording carry the older tail, which
    _DEFERRAL_BASE also accepts (see _DEFERRAL_OLD).

    WHY A CLASS OF ITS OWN. finalize books `partial` on any deferral because the
    tick did not cover everything — honest for the VINTAGE, but the gate turned
    that honesty into a permanent failure: a budget-bounded source (ecb 540
    files / 35 min, abs 1,222 units / 45 min...) can NEVER run deferral-free,
    so it is ATTENTION by construction, and on 2026-08-26 the CI gate carried
    22 such sources red on EVERY run — 40+ consecutive failures nobody could
    act on, which is exactly how gates stop being read (R244, R359: a check the
    median healthy source cannot pass measures its own policy, not the fleet).

    SAID PLAINLY, NOT OVERSOLD: ROTATING certifies that nothing FAILED and the
    budget stopped the sweep — it does NOT certify the rotation is advancing or
    that the un-reached tail is fresh. Neither did ATTENTION: tail-rot is
    invisible to every signal this module reads (newest_obs is a MAX, so one
    fresh head series keeps it green — the R379/R190 ecb episode). The honest
    instrument for rotation PROGRESS is a run-over-run position check
    (R377/R285: does run N+1 start where run N did not), which reads the runs
    table, not a state snapshot — still owed, tracked in TODO. Anything mixed
    in with the deferrals — a transient, a csv_derive failure, coherence unmet,
    missing cursors — keeps the source in ATTENTION and the gate."""
    att = [u for u in units if u.get("status") in ATTENTION_STATUSES]
    if not att:
        return False
    for u in att:
        if u.get("status") != "partial":
            return False
        err = str(u.get("last_error") or "")
        # 'csv coverage note:' tails are NON-failures by design (R372: budget-deferred
        # derive ids, proven-uncatalogued residue, an abandoned csv fence — none demote)
        # and may be joined onto the deferral note; so may a fetcher's NOT_HOSTED_NOTE
        # (ksh_stadat's link-only tables, R1121). Strip them, then the remainder must
        # match the anchored emitter grammar EXACTLY.
        # SEGMENT BY SEGMENT, NOT "CUT AT THE FIRST NOTE" (review R1127). The orchestrator joins
        # its csv verdict AFTER the fetcher's error with "; ", so cutting at the first non-failure
        # tail threw away a "csv_derive failed ..." that followed a rotation note - and ksh carries
        # a rotation note on every pass for months. Only segments that START with a known
        # non-failure prefix are dropped; everything else must still read as the deferral note.
        # (No non-failure note may contain "; " itself - tests/test_ksh_stub_tables.py pins that.)
        if not _is_clean_deferral_note(err):
            return False
    return True


def _is_clean_deferral_note(err) -> bool:
    """The ONE reading of "this note is a pure budget deferral": drop the segments that start with a
    known non-failure prefix, then the rest must match _DEFERRAL_BASE end to end. Shared by
    _deferral_only (unit_state.last_error) and _rotation_success_utc (runs.note) - both columns
    are written from the same err_note on every path (orchestrate.run_once, _record), so one
    predicate must read both or the gate and the anchor could disagree about one string."""
    err = str(err or "")
    base = "; ".join(seg for seg in err.split("; ")
                     if not seg.startswith(NON_FAILURE_NOTES)).strip()
    return bool(_DEFERRAL_BASE.match(base))


def _rotation_success_utc(store, sid, units):
    """For a registry `rotating: true` source: per transient unit, the ts_utc of that unit's newest
    `partial` runs row whose note is a CLEAN deferral (_is_clean_deferral_note). Returns the OLDEST
    of those per-unit anchors - one unit's clean pass never vouches for a sibling - or None when any
    transient unit has none, or when the runs table cannot be read (the caller then falls back to
    last_success_utc, the direction toward RED; a read error must never crash assess() for the
    whole fleet).

    WHY IT EXISTS. A rotator's passes end `partial` by design and never set last_success_utc
    (R231), so measured from that field ecb was 117 days "since success" on 2026-11-11 while it had
    run 37 clean deferral passes since 10-20 - and its FIRST transient (an HTTP 504 on /dataflow,
    2026-11-10) read RED-SLA. A clean deferral pass is the rotator's success: it fetched its slice
    and nothing failed. A pass with ANY failure (the real 2026-11-03 row '1/35 sub-unit(s)
    transient-failed') is not an anchor.

    STRICTER THAN THE PUBLIC RULE, ON PURPOSE. core/freshness_vocab.py's "not late" reading of a
    rotator's latest pass tolerates some failed files; the gate's anchor is the exact deferral
    grammar the gate already uses for ROTATING, so it can only ever certify a pass the gate itself
    would have called clean."""
    want = [u.get("unit_id") for u in units if u.get("status") == "transient_fail"]
    if not want:
        return None
    try:
        anchors = []
        for uid in want:
            hit = None
            for ts, note in store.partial_runs(sid, uid):
                if _is_clean_deferral_note(note):
                    hit = ts
                    break
            if hit is None:
                return None
            anchors.append(hit)
        return min(anchors)
    except Exception as e:                                   # noqa: BLE001 - never blind the gate
        print(f"[health] {sid}: could not read rotation runs ({type(e).__name__}: {str(e)[:100]}) - "
              f"judging on last_success_utc", flush=True)
        return None


def _stuck_transient(units, succ_age, sla_days, attempt_age) -> bool:
    """True when a "transient" failure has outlived any honest reading of the word.

    ATTENTION is evaluated BEFORE the age branches, so a status in ATTENTION_STATUSES
    pinned a source at amber no matter how long it had been failing. istat sat there for
    40 DAYS: attempted on every run, recorded transient_fail every time, never escalating,
    while its only working host had been dead since 2026-07-14. A label that predicts
    recovery must expire when recovery does not arrive, or it is just a way of not looking.

    Deliberately narrow, and the narrowness is the point:

      * only `transient_fail`, never `partial`. A big multi-unit source is permanently
        partial by design and NEVER sets last_success, so escalating on age would redden
        ecb, defillama, eia, ssb, sec_edgar, norgesbank, insee_melodi and stat_estonia -
        all eight measured FRESH on R2 today, ecb having written to the bucket this
        morning while its last_success read 38 days old. That is the wolf-crying this
        file already warns about, and it would bury the one real signal.

        A ROTATOR CAN STILL TRANSIENT-FAIL. Earlier text here said ecb is "partial, never
        transient_fail"; that was false. A whole-pass failure - the /dataflow enumeration
        answering HTTP 504 (2026-11-10), an IncompleteRead, the hard time limit - records
        `transient_fail`, and measured from last_success_utc (2026-07-16) ecb then read RED-SLA
        on its first one. So for a registry `rotating: true` source the caller passes the age
        of its newest CLEAN deferral pass instead (_rotation_success_utc), never older than
        last_success_utc. A transient after a clean pass yesterday is ATTENTION; no clean pass
        for longer than the SLA (2 days for daily ecb) is still RED-SLA.

      * only when a real last_success EXISTS and is past SLA. A source that has never
        succeeded keeps its current handling; "never" is a different diagnosis from
        "stopped", and it is not this branch's job to conflate them.

    Measured blast radius when added: 4 sources carry transient_fail (istat, census,
    hagstofa, imf_imts_direct) and only istat has a real last_success, so exactly one
    classification changes.
    """
    if not any(u.get("status") == "transient_fail" for u in units):
        return False
    if succ_age is None:
        return False        # never succeeded is a different diagnosis; not this branch
    # Past its own SLA: unambiguous.
    if sla_days is not None and succ_age > sla_days:
        return True
    # Or: being ATTEMPTED and failing on every pass. This is the case cadence hides.
    # istat is monthly, so 2x SLA is 60 days and 40 days of continuous nightly failure
    # was still "within tolerance" - the clock said waiting, the reality was failing. A
    # source touched in the last two days that has not succeeded in fourteen is not
    # waiting for its cadence, it is broken.
    return attempt_age is not None and attempt_age <= 2 and succ_age > STUCK_TRANSIENT_DAYS


def _stuck_succ_age(store, sid, entry, units, succ_age, now):
    """The success age _stuck_transient judges, and ONLY it (every other branch and the displayed
    last_success_age_d keep last_success_utc). Unchanged for every source not declared
    `rotating: true`; for a declared rotator the younger of last_success_utc and the newest clean
    deferral pass (_rotation_success_utc)."""
    if (entry or {}).get("rotating") is not True:
        return succ_age
    anchor = _rotation_success_utc(store, sid, units)
    if anchor is None:
        return succ_age
    a = _age_days(anchor, now)
    if a is None:
        return succ_age
    return a if succ_age is None else min(succ_age, a)


def giant_skip_held(entry: dict) -> bool:
    """Is this a registry `desktop_lane: skip` source? The scheduled desktop pass never attempts it
    (orchestrate._giant_lane_skip), so its store does not refresh: it is
    HELD at ATTENTION or worse, never OK or ROTATING, whatever its state rows say (review AR-467 C4). One rule
    for the health gate and the digest. A `desktop_lane: last` source is still attempted and is not held."""
    return (entry or {}).get("desktop_lane") == "skip"


def paused_reason(entry: dict) -> str | None:
    """The registry `paused:` reason of a source that no scheduled run picks up, else None. One rule for the health
    table and the digest. A source that is still `live` is NOT held here, whatever `paused` says: registry.validate
    refuses that pair, and a gate must not go quiet on it."""
    pz = (entry or {}).get("paused")
    if isinstance(pz, str) and pz.strip() and not bool(entry.get("live", False)):
        return pz.strip()
    return None


def _resolver_prefix_grain() -> set | None:
    """Sources the client resolver serves by a key PREFIX (`econdl._resolve._FLOW_GRAIN` and
    `_DOT_TABLE_GRAIN`): one catalogue id serves every store key under it. Imported, never retyped
    (R191/R192). None when the resolver cannot be imported - the caller then knows nothing and keeps
    the registry's word (tools/derive_csv_bulk.py refuses a campaign on that same failure)."""
    import os                                                            # noqa: PLC0415
    try:
        p = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "clients", "python")
        if p not in sys.path:
            sys.path.insert(0, p)
        from econdl import _resolve                                      # noqa: PLC0415
        return set(_resolve._FLOW_GRAIN) | set(_resolve._DOT_TABLE_GRAIN)
    except Exception:                                                    # noqa: BLE001
        return None


def csv_drain_crash_text(r, queue) -> str:
    """The line of one StateStore.csv_drain_crashes() row. `queue`: StateStore.csv_retry_backlog(), or None when it
    could not be read. The digest uses it too. It gives the day of the last crash, so an old one does not look new."""
    n, quiet = int(r["crashes"] or 1), int(r["quiet"] or 0)
    if queue is None:
        wait = "the number of ids that wait is unknown"
    else:
        ids = sum(int(v[0] or 0) for s, v in queue.items() if r["source_id"] in (s, CSV_DRAIN_ALL))
        wait = f"{ids:,} ids still wait" if ids else "no id waits"
    return (f"CSV RETRY DRAIN: last crash {str(r['last_utc'])[:16]} UTC, {r['reason']}"
            + (f" ({n} crashes, the first {str(r['first_utc'])[:16]})" if n > 1 else "")
            + f"; since then {quiet} drains ended without a crash, {wait}")


def csv_retry_backlog_of(entry, now) -> "dict | None":
    """The CSV-RETRY BACKLOG of one source, or None when it has none past CSV_RETRY_BACKLOG_DAYS.

    `entry` is StateStore.csv_retry_backlog()'s (ids, oldest enqueued_utc, ids with no stamp) for the source, or
    None. Flagged when the oldest stamped row is MORE than CSV_RETRY_BACKLOG_DAYS old, or when any row has no
    readable stamp (its age cannot be shown to be young, so it is not called young). Returns {"ids",
    "oldest_days" (None when unknown), "unstamped", "text"}; the digest uses the same rule through this function."""
    if not entry:
        return None
    n, lo, nul = (tuple(entry) + (0,))[:3]
    n, nul = int(n or 0), int(nul or 0)
    if n <= 0:
        return None
    age = None
    if lo:
        # a stamp with no zone reads as UTC (now_utc() writes +00:00; a legacy row may not), the digest's rule
        try:
            t = datetime.fromisoformat(str(lo).replace("Z", "+00:00"))
            t = t if t.tzinfo is not None else t.replace(tzinfo=timezone.utc)
            age = max(0.0, (now - t).total_seconds() / 86400.0)
        except (ValueError, TypeError):
            age = None
    unreadable = bool(lo) and age is None
    if nul == 0 and not unreadable and (age is None or age <= CSV_RETRY_BACKLOG_DAYS):
        return None
    if age is not None and age > CSV_RETRY_BACKLOG_DAYS:
        oldest = f"oldest {age:.0f} days"
    else:
        age = None
        oldest = "oldest unknown"
    if nul:
        oldest += f" ({nul:,} with no enqueued time)"
    elif unreadable:
        oldest += f" (enqueued time unreadable: {str(lo)[:32]})"
    return {"ids": n, "oldest_days": None if age is None else round(age, 1), "unstamped": nul,
            "text": f"CSV-RETRY BACKLOG: {n:,} ids, {oldest} - served CSVs may lag the store"}


# ==================================================================================== CATALOGUED WITHOUT DATA
_NO_DATA_HOLD = _re.compile(r"CATALOGUED WITHOUT DATA since (\S+) \[([^\]]*)\]")


def no_data_hold_of(last_error, now) -> "dict | None":
    """The public series without any stored row that a unit's last pass named (updater/strategies/fetchers/bls.py), or None.

    Read whatever the status is: the pass keeps the status that its data earned, so that the other series of the source
    keep a true date, and this line is the only sign that a user can find a series which has nothing to download."""
    m = _NO_DATA_HOLD.search(last_error or "")
    if not m:
        return None
    age = _age_days(m.group(1), now)
    return {"since": m.group(1), "age_days": None if age is None else round(age, 1),
            "text": f"CATALOGUED WITHOUT DATA since {m.group(1)[:10]} "
                    f"({'age unknown' if age is None else f'{age:.0f} days'}): {m.group(2)[:400]} - take them out of the "
                    f"catalogue, or close them with a reason (registry.yaml, csv_debt_closed)"}


# ============================================================================================== KEY FORM HOLD
_KEY_FORM_HOLD = _re.compile(r"KEY FORM HOLD since (\S+) \(([^)]*)\): (.*)", _re.S)


def key_form_hold_of(last_error, now) -> "dict | None":
    """The key-form hold that a unit's last pass reported (updater/strategies/fetchers/_key_hold.KeyHold.note), or None.

    Such a source gets no data, or data whose meaning changed, until a person decides. It is read from the error text
    because that text is the only thing about it that the state store carries to this process."""
    m = _KEY_FORM_HOLD.search(last_error or "")
    if not m:
        return None
    age = _age_days(m.group(1), now)
    days = "age unknown" if age is None else f"{age:.0f} days"
    return {"since": m.group(1), "age_days": None if age is None else round(age, 1),
            "text": f"KEY FORM HOLD since {m.group(1)[:10]} ({days}): {m.group(3)[:300]} [{m.group(2)}]"}


# =============================================================================================== STUCK-RUN ALARM
# THE SAME FAILURE RUN AFTER RUN (2026-11-18). Nothing above reads the run HISTORY: _stuck_transient reads
# unit_state, which is the LAST run only, is blind to `partial` by design, to sub-units, and to `killed_external`,
# which writes no unit_state row. usda failed every run for 10 days with the same 404, and its digest row read the
# same on day 1 and day 45, because `tried=` makes it look fresh.
#
# The rules read ONLY the `runs` rows, grouped per (source_id, unit_id) and ordered by (ts_utc, id), so a later
# success clears an alarm at once and there is no memory between days (R277: a digest is not a queue of ghosts).
#   SUCCESS      ok, no_change, or a partial that is not all-failed (a clean deferral partial is a success)
#   NON-SUCCESS  transient_fail, definitive_fail, killed_external, or a partial whose first "(a)/(b) sub-unit(s)
#                transient-failed | returned 200 but parsed 0 | REFUSED" has a == b, searched in the FULL note.
#                NOT when the note holds a rest note (notes.REST_NOTE): such a pass asks ONLY what is lost, so
#                "1/1 failed" is one lost table, not a dead source. Rule S names that table.
#   NEUTRAL      window_stopped, running, and a transient_fail that reports "(+N rows)" with N > 0: a capped or
#                hard-limited pass that merged rows is PROGRESSING, not stuck. Replayed over 60 days of runs,
#                eurostat (capped, +3-17M rows a pass) turned this alarm on and off 4 times without it.
#                NEUTRAL neither extends nor breaks a streak.
#   any other status is UNKNOWN: it breaks the streak and the section counts it, so it is never silent.
# Rule U: >= STUCK_RUNS trailing NON-SUCCESS runs spanning >= STUCK_MIN_SPAN_HOURS. The error text need not be the
#   same (insee_melodi's 12-run streak had 5 normalised classes; an equal-class rule resets on a reworded message),
#   but the line says SAME or "n classes". KILLED when the streak holds a killed_external run: that unit cannot
#   finish inside its window, and a retry will not fix it.
# Rule S: a failed-sub-unit token named in the unit's runs of the last STUCK_SUBUNIT_MIN_SPAN_DAYS (back to its
#   newest ok/no_change), and named in >= STUCK_SUBUNIT_RUNS runs over >= STUCK_SUBUNIT_MIN_SPAN_DAYS. Walking back, only ok/no_change, or a partial whose COMPLETE deferral list
#   (and complete failure list) leaves the token out - so the token was attempted and did not fail - breaks the
#   streak. Any other run that does not name it is UNKNOWN: a rotating slice that never attempted the token
#   (stat_slovenia's 1012308S/1517309S), or a truncated bracket ("+N more]"). UNKNOWN neither counts nor breaks,
#   and the line prints how many there were.
# Lines that share one error class and one first-failure day are ONE line (on 2026-10-31 one upstream outage would
# otherwise be 66 lines). A registry `desktop_lane: skip` unit is listed apart, under "held by the registry", with
# its exit: the scheduled pass does not attempt it, so its streak cannot clear by itself (giant units section).
# PHASE 1 CHANGES NO VERDICT AND NO GATE. A gate that turns red at once on standing items is R244's "always red,
# so not read". Gating an unacknowledged line is a separate reviewed change after 14 days of digests.
# Denylisted sources are NEVER named or counted here (R888), and free text is scrubbed of their ids, failing closed.
_STUCK_FAIL_STATUSES = ("transient_fail", "definitive_fail", "killed_external")
_STUCK_NEUTRAL_STATUSES = ("window_stopped", "running")
_STUCK_SUCCESS_STATUSES = ("ok", "no_change", "partial")
_STUCK_ALL_FAILED = _re.compile(r"(\d+)/(\d+) sub-unit\(s\) (?:transient-failed|returned 200 but parsed 0|REFUSED)")
# finalize's other sentence for a pass without one row. Until 2026-12-24 it was not read here: "partial" with it counted
# as a good day and ended the count of the failed ones.
_STUCK_ALL_EMPTY = _re.compile(r"\ball \d+ attempted sub-units returned empty/404")
_STUCK_PROGRESS = _re.compile(r"\(\+([1-9]\d*) (?:new )?rows\)")
# The failed-sub-unit brackets _common.finalize (and census's REFUSED note) write.
_STUCK_BRACKET = _re.compile(
    r"sub-unit\(s\) (?:transient-failed; will retry\s*|returned 200 but parsed 0 rows[^\[]*|REFUSED by the API[^\[]*)"
    r"\[(.*?)\](?:;|$)", _re.S)
# The deferral bracket (_common.finalize, both wordings health._DEFERRAL_BASE reads): sub-units NOT attempted.
# Matched by the stable prefix of both stored tails (health._DEFERRAL_BASE is the one reader of the old tail's text).
_STUCK_DEFERRED = _re.compile(r"deferred by budget[^\[;]{0,40} \[(.*?)\](?:;|$)", _re.S)
_STUCK_ITEM_SPLIT = _re.compile(r", (?=[^,:\[\]]{1,120}: )")
_STUCK_MORE = _re.compile(r"(?:^|, )\+\d+ more$")          # _common._named's elision, always at the bracket's end
_STUCK_SHRINK = _re.compile(r"(?:^|\[|, )([^\s,\[\]]+?): refusing shrink")
STUCK_ACKS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stuck_acks.yaml")
DISCONTINUED_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "discontinued.yaml")
STUCK_ACK_MIN_NOTE = 20          # a note_contains shorter than this matches too much to scope an ack
STUCK_NEW_WITHIN_HOURS = 24.0    # NEW = fires now, and did not on its runs up to (newest runs row - this); fixed window
_ACK_KEYS = {"source_id", "unit_id", "token", "note_contains", "reason_quote", "reason_url", "ledger",
             "acked_utc", "expires_utc", "by"}
_ACK_REQUIRED = ("source_id", "unit_id", "note_contains", "reason_quote", "reason_url", "acked_utc", "expires_utc")
_RUNS_COLS = ("id", "ts_utc", "source_id", "unit_id", "status", "note")
STUCK_WITHHELD = "[withheld]"
STUCK_WITHHELD_NO_GATE = "[withheld: the denylist could not be read]"
# What this alarm cannot see, printed under every section so a quiet one is not read as "nothing is wrong".
STUCK_GAPS = ("  not seen here: units never attempted (the SLA gate and the route watchdog cover them), a probe "
              "that always answers no_change, deferral-only partials (tools/audit_sweep_advance.py); "
              "window_stopped handling has no real runs rows yet; and a local pass that loses the state push "
              "(another writer won) drops its runs rows, so the section undercounts after such a pass. "
              "\"new\" means: crossed within a fixed 24 h before the newest runs row, not since the last digest - "
              "after a skipped or late digest a 24-48 h old crossing is not marked new (it is still counted), and "
              "with no runs between two digests a line can be marked new twice")


def strip_probe_note(note):
    """A runs note without the shadow "probe note: <token>" segment orchestrate._with_probe_note appends to every
    full pass of a probe strategy. The token differs from pass to pass by design, so the alarm's error class
    (_stuck_norm) and its regexes must never see it. None stays None; a note that was only the probe note becomes
    None, as the row was before the note existed."""
    if note is None:
        return None
    s = str(note)
    if PROBE_NOTE not in s:
        return note
    kept = "; ".join(seg for seg in s.split("; ") if not seg.startswith(PROBE_NOTE))
    return kept or None


def read_runs(con) -> list:
    """Every `runs` row as a dict, ordered by (ts_utc, id): the ONE query the alarm reads, on ANY sqlite connection
    (StateStore.all_runs, `--stuck`'s read-only one, and the digest's own). Raises when there is no runs table:
    the callers SAY the alarm could not be read, never print an empty section. The shadow probe note is stripped
    (strip_probe_note)."""
    rows = [dict(zip(_RUNS_COLS, r)) for r in con.execute(
        "SELECT id, ts_utc, source_id, unit_id, status, note FROM runs ORDER BY ts_utc, id")]
    for r in rows:
        r["note"] = no_request_query(strip_probe_note(r["note"]))      # cleaned on read as well
    return rows


def read_runs_readonly(path) -> list:
    """read_runs over a READ-ONLY connection of its own. A missing file raises (mode=ro never creates one)."""
    import sqlite3                                                           # noqa: PLC0415
    if not os.path.isfile(path):
        raise FileNotFoundError(path)
    con = sqlite3.connect("file:" + str(path).replace("\\", "/") + "?mode=ro", uri=True)
    try:
        return read_runs(con)
    finally:
        con.close()


def discontinued_ids_or_none(path=None):
    """Source ids in updater/discontinued.yaml, or None when the file cannot be read (then nothing is excluded by
    that rule, and the section says so: an unreadable exclusion list must not hide lines)."""
    try:
        import yaml                                                          # noqa: PLC0415
        with open(path or DISCONTINUED_PATH, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh) or {}
        return {s["source_id"] for s in doc.get("sources", []) if isinstance(s, dict) and s.get("source_id")}
    except Exception:                                                        # noqa: BLE001
        return None


def load_stuck_acks_doc(path=None):
    """The parsed updater/stuck_acks.yaml, or the exception that reading it raised (repeat_failures reports it and
    ignores the whole file)."""
    try:
        import yaml                                                          # noqa: PLC0415
        with open(path or STUCK_ACKS_PATH, encoding="utf-8") as fh:
            return yaml.safe_load(fh)
    except Exception as e:                                                   # noqa: BLE001
        return e


def gated_ids_or_none():
    """The committed denylist's ids (lower case), or None when it cannot be read (then free text is withheld)."""
    try:
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if here not in sys.path:
            sys.path.insert(0, here)
        from core.gen_denylist import committed_gate                         # noqa: PLC0415
        return {s.lower() for s in committed_gate()}
    except Exception:                                                        # noqa: BLE001
        return None


def _stuck_ts(s):
    try:
        t = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _stuck_all_failed(note) -> bool:
    if any(seg.startswith(REST_NOTE) for seg in str(note).split("; ")):
        return False
    # each such sentence is read: updater/answers.py puts its own after the text of the pass
    return any(m.group(1) == m.group(2) for m in _STUCK_ALL_FAILED.finditer(str(note))) or bool(_STUCK_ALL_EMPTY.search(str(note)))


def _stuck_class(status, note) -> str:
    """'success' | 'fail' | 'neutral' | 'unknown' for one runs row (rules in the block comment above)."""
    if status in _STUCK_NEUTRAL_STATUSES:
        return "neutral"
    if status == "transient_fail" and _STUCK_PROGRESS.search(note):
        return "neutral"
    if status in _STUCK_FAIL_STATUSES:
        return "fail"
    if status == "partial" and _stuck_all_failed(note):
        return "fail"
    if status in _STUCK_SUCCESS_STATUSES:
        return "success"
    return "unknown"


def _stuck_norm_text(note) -> str:
    """Digits become N and URLs become URL, so a count or a date does not make two runs of one failure differ."""
    n = _re.sub(r"https?://\S+", "URL", str(note or ""))
    n = _re.sub(r"\d+", "N", n)
    return " ".join(n.split())


def _stuck_norm(status, note) -> str:
    """The error CLASS of a run: the status, the normalised text, and the URL HOSTS it names. The hosts are kept
    apart from the 70-character prefix so they cannot be cut off: two same-day 404s from different publishers are
    two failures, not one outage (review of #302)."""
    hosts = ",".join(sorted(set(_re.findall(r"https?://([^/\s'\"]+)", str(note or "")))))
    return f"{status}|{_stuck_norm_text(note)[:70]}" + (f"|{hosts}" if hosts else "")


def _stuck_items(body) -> list:
    if body.lstrip().startswith("{"):
        # ecb/estat name a failed dataflow by its key dict: "{'agency': 'ECB', 'id': 'CSEC', ...}: error, {...}".
        # Splitting that on ", " gave tokens such as 'dsd' and 'dsd_agency' (the replay of 2026-09-21).
        out = []
        for d in _re.findall(r"\{[^{}]*\}", body):
            ag, ident = _re.search(r"'agency':\s*'([^']*)'", d), _re.search(r"'id':\s*'([^']*)'", d)
            out.append(f"{ag.group(1)}/{ident.group(1)}" if (ag and ident) else d[:80])
        return out
    parts = _STUCK_ITEM_SPLIT.split(body) if ": " in body else body.split(", ")
    out = []
    for part in parts:
        t = part.split(": ")[0].strip()[:80]
        if t and not _re.fullmatch(r"\+\d+ more", t):
            out.append(t)
    return out


def _stuck_view(note) -> tuple:
    """(failed tokens, blind, deferred) for one note. `blind` is True when the run may hold failed sub-units this
    cannot see: a failure bracket ending in "+N more", or a "refusing shrink" with no parseable file. `deferred` is
    the set of sub-units the run did NOT attempt when its deferral bracket is complete, else None."""
    toks, blind = set(), False
    for m in _STUCK_BRACKET.finditer(note):
        body = m.group(1).strip()
        if _STUCK_MORE.search(body):
            blind = True
        toks.update(_stuck_items(body))
    for m in _STUCK_SHRINK.finditer(note):
        toks.add("shrink:" + m.group(1)[:80])
    if "refusing shrink" in note and not _STUCK_SHRINK.search(note):
        blind = True
    deferred = None
    for m in _STUCK_DEFERRED.finditer(note):
        body = m.group(1).strip()
        if _STUCK_MORE.search(body):
            deferred = None
            break
        deferred = (deferred or set()) | set(_stuck_items(body))
    return toks, blind, deferred


def _stuck_excerpt(note) -> str:
    return " ".join(str(note or "").split())[:100]


def _stuck_unit(runs):
    """Rule U for one unit's runs [(ts, id, status, note)], oldest first: the line dict, or None."""
    streak = []
    for ts, _rid, status, note in reversed(runs):
        kind = _stuck_class(status, note)
        if kind == "neutral":
            continue
        if kind == "fail":
            streak.append((ts, status, note))
            continue
        break
    k = len(streak)
    newest_t, first_t = (_stuck_ts(streak[0][0]), _stuck_ts(streak[-1][0])) if streak else (None, None)
    span_h = (newest_t - first_t).total_seconds() / 3600.0 if (newest_t and first_t) else -1.0
    if k >= STUCK_RUNS and span_h >= STUCK_MIN_SPAN_HOURS:
        classes = Counter(_stuck_norm(st, n) for _ts, st, n in streak)
        top, top_n = classes.most_common(1)[0]
        return {"grain": "KILLED" if any(st == "killed_external" for _ts, st, _n in streak) else "UNIT",
                "runs": k, "since": streak[-1][0], "span_d": round(span_h / 24.0, 1),
                "n_classes": len(classes), "class_key": top, "top_class": f"{top_n}x {top.split('|')[1]}",
                "excerpt": _stuck_excerpt(streak[0][2]),
                # what an ack is checked against: every run of the streak, NEWEST first (see _stuck_ack_for)
                "ack_texts": {None: [(ts, _stuck_norm_text(n)) for ts, _st, n in streak]},
                "tokens": [], "unknown": 0}
    return None


def _stuck_subunit(runs):
    """Rule S for one unit: (line dict or None, number of its runs that are blind to some sub-units)."""
    seq = []
    for ts, _rid, status, note in runs:
        rc = _stuck_class(status, note)
        if rc != "neutral":                    # a budget stop or a progressing pass says nothing of a sub-unit
            toks, blind, deferred = _stuck_view(note)
            seq.append((ts, status, note, toks, blind, deferred))
    n_blind = sum(1 for s in seq if s[4])
    if not seq:
        return None, n_blind
    # CANDIDATES: every token named in the last STUCK_SUBUNIT_MIN_SPAN_DAYS before the unit's newest run, back to
    # its newest ok/no_change. Not only the newest run's tokens: a rotator's newest slice often did not attempt
    # the token, and keying on it alone turned ecb's line on and off with the slices (replay, 2026-09-19..10-11).
    newest_t = _stuck_ts(seq[-1][0])
    cands: set = set()
    for ts, status, _note, toks, _blind, _deferred in reversed(seq):
        if status in ("ok", "no_change"):
            break
        t = _stuck_ts(ts)
        if newest_t and t and (newest_t - t).total_seconds() > STUCK_SUBUNIT_MIN_SPAN_DAYS * 86400:
            break
        cands |= toks
    fired = {}
    for tok in sorted(cands):
        count = unknown = 0
        first = last = None
        texts = []
        for ts, status, note, toks, blind, deferred in reversed(seq):
            if tok in toks:
                count += 1
                first = ts
                last = last or (ts, note)
                texts.append((ts, _stuck_norm_text(note)))
                continue
            if status in ("ok", "no_change") or (not blind and deferred is not None and tok not in deferred):
                break                          # attempted, and it did not fail
            unknown += 1
        a, b = _stuck_ts(first), _stuck_ts(last[0] if last else None)
        span_d = (b - a).total_seconds() / 86400.0 if (a and b) else -1.0
        if count >= STUCK_SUBUNIT_RUNS and span_d >= STUCK_SUBUNIT_MIN_SPAN_DAYS:
            fired[tok] = (count, unknown, first, span_d, last, texts)
    if not fired:
        return None, n_blind
    _lts, last_note = max(v[4] for v in fired.values())
    return {"grain": "SUBUNIT", "runs": max(v[0] for v in fired.values()),
            "unknown": max(v[1] for v in fired.values()), "since": min(v[2] for v in fired.values()),
            "span_d": round(max(v[3] for v in fired.values()), 1), "tokens": sorted(fired),
            "n_classes": 1, "class_key": "", "top_class": "", "excerpt": _stuck_excerpt(last_note),
            "ack_texts": {t: v[5] for t, v in fired.items()}}, n_blind


def _ack_date(v):
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    s = str(v).strip()
    return date.fromisoformat(s[:10]) if len(s) >= 10 else date.fromisoformat(s)


def _validate_stuck_acks(doc, today) -> tuple:
    """([valid ack], None) or ([], why). ONE bad entry voids the WHOLE file, and the section says so: the file
    fails loud and toward showing every line (an ack that cannot be trusted is not partly trusted)."""
    if isinstance(doc, BaseException):
        return [], f"could not be read ({type(doc).__name__})"
    if doc is None:
        return [], None
    if not isinstance(doc, dict) or set(doc) - {"acks"}:
        return [], "the top level must be a mapping whose only key is `acks`"
    items = doc.get("acks")
    if items is None:
        return [], None
    if not isinstance(items, list):
        return [], "`acks` must be a list"
    out = []
    for i, a in enumerate(items, 1):
        where = f"ack #{i}"
        if not isinstance(a, dict):
            return [], f"{where} is not a mapping"
        extra = sorted(set(a) - _ACK_KEYS)
        if extra:
            return [], f"{where} has unknown key(s) {extra}"
        for k in _ACK_REQUIRED:
            if a.get(k) is None or not str(a.get(k)).strip():
                return [], f"{where} has no {k}"
        if "token" in a and (not isinstance(a["token"], str) or not a["token"].strip()):
            return [], f"{where} has an empty token"
        for k in ("source_id", "unit_id", "token"):
            if k in a and any(c in str(a[k]) for c in "*?[]"):
                return [], f"{where}: {k} holds a wildcard"
        if len(str(a["note_contains"]).strip()) < STUCK_ACK_MIN_NOTE:
            return [], f"{where}: note_contains is shorter than {STUCK_ACK_MIN_NOTE} characters"
        quote = str(a["reason_quote"]).strip()
        if quote.startswith("<") and quote.endswith(">"):
            return [], f"{where}: reason_quote is a placeholder, not a verbatim quote"
        if not _re.fullmatch(r"https?://\S+", str(a["reason_url"]).strip()):
            return [], f"{where}: reason_url is not an http(s) URL"
        try:
            acked, expires = _ack_date(a["acked_utc"]), _ack_date(a["expires_utc"])
        except (TypeError, ValueError):
            return [], f"{where}: acked_utc / expires_utc is not a date"
        if acked > today:
            return [], f"{where}: acked_utc {acked} is in the future"
        if expires < acked or (expires - acked).days > STUCK_ACK_MAX_DAYS or (expires - today).days > STUCK_ACK_MAX_DAYS:
            return [], f"{where}: expires_utc {expires} is more than {STUCK_ACK_MAX_DAYS} days away"
        out.append({"source_id": str(a["source_id"]), "unit_id": str(a["unit_id"]),
                    "token": a.get("token"), "note_contains": str(a["note_contains"]).strip(),
                    "acked": acked, "expires": expires})
    return out, None


def _stuck_ack_for(acks, sid, uid, token, texts):
    """The ack covering this line, or (None, None). `texts` are the streak's (ts, normalised note), NEWEST first.
    It must match the NEWEST run's error AND every run since acked_utc: an error that changed after the ack was
    written is a new failure, and it alarms (review of #302: matching the dominant class kept a changed error
    out of K)."""
    for i, a in enumerate(acks):
        if not (a["source_id"] == sid and a["unit_id"] == uid and a["token"] == token and texts):
            continue
        nc = _stuck_norm_text(a["note_contains"])
        since = [t for ts, t in texts if (_stuck_ts(ts) is None or _stuck_ts(ts).date() >= a["acked"])]
        if nc in texts[0][1] and all(nc in t for t in since):
            return i, a
    return None, None


def _stuck_apply_acks(line, acks, today, used) -> list:
    """[(line, 'ack'|'stuck')]. An ack covers its exact source, unit, token and error text only: the newest run and
    every run since acked_utc must carry it, so a new token or a changed error on the same unit alarms normally.
    An EXPIRED ack puts the line back, marked ACK EXPIRED. Either way the line keeps its "failing since" (the ack
    does not restart the clock)."""
    sid, uid = line["source_id"], line["unit_id"]
    keys = line["tokens"] if line["grain"] == "SUBUNIT" else [None]
    acked, expired, open_ = {}, {}, []
    for tok in keys:
        i, a = _stuck_ack_for(acks, sid, uid, tok, line["ack_texts"].get(tok, []))
        if a is None:
            open_.append(tok)
            continue
        used.add(i)
        if today > a["expires"]:
            expired[tok] = a["expires"]
        else:
            acked[tok] = a["expires"]
    out = []
    if open_ or expired:
        v = dict(line)
        if line["grain"] == "SUBUNIT":
            v["tokens"] = sorted(t for t in open_ + list(expired))
        if expired:
            v["ack_expired"] = min(expired.values()).isoformat()
        out.append((v, "stuck"))
    if acked:
        v = dict(line)
        if line["grain"] == "SUBUNIT":
            v["tokens"] = sorted(acked)
        v["ack_expires"] = min(acked.values()).isoformat()
        out.append((v, "ack"))
    return out


def _stuck_group(lines) -> list:
    """Lines of the SAME single error class whose streaks began the SAME day become ONE line: one upstream outage
    is one thing to read, not 66 (the replay of 2026-10-31)."""
    buckets: dict = {}
    for l in lines:
        key = ((l["grain"], l["class_key"], str(l["since"])[:10])
               if l["grain"] in ("UNIT", "KILLED") and l["n_classes"] == 1 and not l.get("ack_expired") else None)
        buckets.setdefault(key if key else id(l), []).append(l)
    out = []
    for members in buckets.values():
        if len(members) == 1:
            out.append(members[0])
            continue
        members = sorted(members, key=lambda x: (x["source_id"], x["unit_id"]))
        g = dict(members[0])
        g.update(group=[f"{m['source_id']}/{m['unit_id']}" for m in members],
                 group_sources=sorted({m["source_id"] for m in members}),
                 runs=max(m["runs"] for m in members), runs_min=min(m["runs"] for m in members),
                 since=min(m["since"] for m in members), last_tried=max(m["last_tried"] for m in members),
                 last_success=max((m["last_success"] for m in members if m["last_success"]), default=None),
                 new=any(m.get("new") for m in members))
        out.append(g)
    return out


def _stuck_scrubber(gated):
    """A text filter for every free-text field. FAILS CLOSED: with no readable denylist nothing free is shown."""
    if gated is None:
        return lambda s: STUCK_WITHHELD_NO_GATE if s else s
    low = sorted(g for g in gated if g)
    if not low:
        return lambda s: s
    # WHOLE-WORD BY LETTERS: an id is withheld wherever no LETTER touches it on either side. Digits, "_", "/", "-",
    # "." and brackets are all bounds, so "<id>2", "2<id>", "<id>_table", "x/<id>", "<id>.csv" and "[<id>]" are
    # caught; only an id inside a longer word ("spilled") is not a mention. Digits were bounds-not on the first cut
    # and let "<id>2" through (re-verify of #302): a gated id is never named, so the rule leans to withholding.
    pat = _re.compile(r"(?<![a-z])(?:" + "|".join(_re.escape(g) for g in low) + r")(?![a-z])")
    return lambda s: STUCK_WITHHELD if (s and pat.search(str(s).lower())) else s


def repeat_failures(runs_rows, entries, discontinued, acks, now, gated=None) -> dict:
    """The stuck-run alarm, a PURE function of its inputs (the rules are in the block comment above).

    runs_rows    the whole `runs` table as mappings (read_runs); entries the registry's `sources` list;
    discontinued a set of source ids, or None when updater/discontinued.yaml could not be read;
    acks         the parsed updater/stuck_acks.yaml (or the exception reading it raised); gated the lower-case
                 denylist ids, or None (then every free-text field is withheld). now a tz-aware datetime.
    Returns {"stuck", "acknowledged", "held", "ack_expired", "stale_acks", "acks_error", "excluded",
    "excluded_named", "blind", "read", "discontinued_unreadable", "new"}. A source with no registry entry, or a
    denylisted one, is left out SILENTLY: neither named nor counted."""
    reg = {e.get("source_id"): e for e in (entries or []) if isinstance(e, dict)}
    disc = discontinued if discontinued is not None else set()
    scrub = _stuck_scrubber(gated)
    per: dict = {}
    n_rows, newest, unknown_status = 0, None, Counter()
    for r in runs_rows:
        n_rows += 1
        ts = r["ts_utc"]
        if ts is not None and (newest is None or str(ts) > newest):
            newest = str(ts)
        per.setdefault((str(r["source_id"]), str(r["unit_id"])), []).append(
            (str(ts or ""), r["id"] or 0, r["status"], str(r["note"] or "")))
    newest_t = _stuck_ts(newest)

    def excluded_why(sid):
        if gated is not None and sid.lower() in gated:
            return "gated"
        e = reg.get(sid)
        if e is None:
            return "no_registry"
        if not bool(e.get("live", False)):              # registry.to_units' reading of the flag (R676)
            return "not_live"
        if e.get("paused"):
            return "paused"
        if sid in disc:
            return "discontinued"
        return None

    def fires(runs):
        return _stuck_unit(runs) or _stuck_subunit(runs)[0]

    fired, held, excluded, excluded_named, blind = [], [], Counter(), {}, Counter()
    for (sid, uid), runs in sorted(per.items()):
        runs.sort(key=lambda x: (x[0], x[1]))
        why = excluded_why(sid)
        if why in ("gated", "no_registry"):
            continue                                    # silent: a count is a mention (R888)
        line = _stuck_unit(runs)
        sub, n_blind = _stuck_subunit(runs)
        hit = line or sub
        if why:
            if hit:
                excluded[why] += 1
                excluded_named.setdefault(why, set()).add(sid)
            continue
        for _ts, _rid, status, note in runs:
            if _stuck_class(status, note) == "unknown":
                unknown_status[str(status)] += 1
        if n_blind:
            blind[sid] += n_blind
        if not hit:
            continue
        # NEW: fires now, but did NOT fire on its runs up to the table's newest run minus STUCK_NEW_WITHIN_HOURS. A unit
        # can record 2-3 runs between digests; asking only whether its LAST run crossed left 8 of 12 real first
        # appearances unmarked in a 60-day replay (review of #302).
        # LIMIT, said in the section footer too: the window is a FIXED 24 h anchored on the newest runs row, NOT
        # "since the last digest" (nothing records when a digest was sent). After a skipped or late digest a crossing
        # 24-48 h old is not counted as new (it is still in K); with no runs between two digests a line can count as
        # new twice.
        if newest_t is None:
            is_new = False
        else:
            cutoff = newest_t - timedelta(hours=STUCK_NEW_WITHIN_HOURS)
            is_new = not fires([r for r in runs if (_stuck_ts(r[0]) or newest_t) <= cutoff])
        success = [ts for ts, _rid, st, note in runs if _stuck_class(st, note) == "success"]
        e = reg.get(sid) or {}
        hit = dict(hit, source_id=sid, unit_id=uid, last_tried=runs[-1][0], new=is_new,
                   last_success=max(success) if success else None)
        if giant_skip_held(e):
            hit["exit"] = " ".join(str(e.get("desktop_lane_exit") or "no desktop_lane_exit declared").split())[:200]
            held.append(hit)
            continue
        fired.append(hit)

    today = now.date()
    valid, acks_error = _validate_stuck_acks(acks, today)
    used: set = set()
    stuck, acknowledged = [], []
    for line in fired:
        for variant, where in _stuck_apply_acks(line, valid, today, used):
            if where == "ack":
                acknowledged.append(variant)
            else:
                stuck.append(variant)
    order = lambda x: (-x["runs"], x["source_id"], x["unit_id"])          # noqa: E731
    stuck = sorted(_stuck_group(stuck), key=order)
    acknowledged.sort(key=order)
    held.sort(key=order)

    def clean(l):
        l = {k: v for k, v in l.items() if k not in ("ack_texts", "class_key")}
        l["excerpt"], l["top_class"] = scrub(l["excerpt"]), scrub(l["top_class"])
        if l.get("exit"):
            l["exit"] = scrub(l["exit"])
        l["tokens"] = [scrub(t) for t in l["tokens"]]
        if gated is not None:
            l["unit_id"] = scrub(l["unit_id"])
        return l

    return {
        "stuck": [clean(l) for l in stuck], "acknowledged": [clean(l) for l in acknowledged],
        "held": [clean(l) for l in held],
        "new": sum(1 for l in stuck if l.get("new")),
        "ack_expired": [{"source_id": l["source_id"], "unit_id": l["unit_id"], "expired": l["ack_expired"]}
                        for l in stuck if l.get("ack_expired")],
        "stale_acks": [{"source_id": a["source_id"], "unit_id": a["unit_id"], "token": scrub(a["token"]),
                        "note_contains": scrub(a["note_contains"]), "expires": a["expires"].isoformat()}
                       for i, a in enumerate(valid) if i not in used],
        "acks_error": acks_error,
        "excluded": dict(excluded), "excluded_named": {k: sorted(v) for k, v in excluded_named.items()},
        "blind": dict(blind.most_common()),
        "read": {"rows": n_rows, "newest_ts": newest, "unknown_status": dict(unknown_status)},
        "discontinued_unreadable": discontinued is None,
    }


def _stuck_age(ts, now) -> str:
    t = _stuck_ts(ts)
    if t is None:
        return "?"
    h = (now - t).total_seconds() / 3600.0
    if h < 0:
        return "?"
    return f"{h:.0f}h ago" if h < 36 else f"{h / 24:.0f}d ago"


def stuck_line_text(l, now) -> str:
    """One alarm line, the same words in the text body, the HTML body and `--stuck`."""
    ls = _stuck_ts(l.get("last_success"))
    since_success = (f"{(now - ls).total_seconds() / 86400:.0f}d since a success" if ls
                     else "no success in the runs history")
    if l.get("group"):
        g = l["group"]
        head = [f"{len(g)} units, one error class: {', '.join(g[:3])}{', ...' if len(g) > 3 else ''}",
                l["grain"], f"{l['runs_min']}-{l['runs']} runs" if l["runs_min"] != l["runs"] else f"{l['runs']} runs"]
    else:
        head = [f"{l['source_id']}/{l['unit_id']}", l["grain"], f"{l['runs']} runs"]
    # A SUBUNIT line's unit may well "succeed" (a partial that is not all-failed) while one sub-unit fails on, so
    # the unit's last success says nothing about it and is not printed there.
    parts = head + [f"failing since {str(l['since'])[:10]}"]
    if l["grain"] != "SUBUNIT":
        parts.append(since_success)
    parts.append(f"last tried {_stuck_age(l['last_tried'], now)}")
    if l["grain"] == "SUBUNIT":
        toks = l["tokens"]
        parts.append(f"{len(toks)} sub-unit(s): {', '.join(toks[:3])}{', ...' if len(toks) > 3 else ''}")
        if l.get("unknown"):
            parts.append(f"{l['unknown']} run(s) unknown (slice or truncated)")
    else:
        parts.append("SAME" if l["n_classes"] == 1 else f"{l['n_classes']} classes (top {str(l['top_class'])[:60]})")
    if l.get("new"):
        parts.append("NEW")
    if l.get("ack_expired"):
        parts.append(f"ACK EXPIRED {l['ack_expired']}")
    if l.get("ack_expires"):
        parts.append(f"acknowledged (expires {l['ack_expires']})")
    if l.get("exit"):
        parts.append(f"exit: {l['exit']}")
    # the release watch's verdict for this unit (send_digest.release_watch_join sets it on the STRUCTURED hit; this
    # module never imports the watch). Absent everywhere else, so `--stuck` and the health gate are unchanged.
    rel = f' | {l["release"]}' if l.get("release") else ""
    return "  " + " · ".join(parts) + f' · "{l["excerpt"]}"' + rel


def stuck_section_lines(res, now) -> list:
    """The section, as lines. NEVER empty: it always says what it read, and says so when nothing is stuck."""
    k, a, n = len(res["stuck"]), len(res["acknowledged"]), res.get("new", 0)
    out = [f"Stuck: the same failure run after run - {k} stuck ({n} new)" + (f", +{a} acknowledged" if a else ""),
           f"  stuck alarm: read {res['read']['rows']} runs rows, newest {res['read']['newest_ts']}"]
    if res.get("acks_error"):
        out.append(f"  stuck_acks.yaml IGNORED: {res['acks_error']} - every line shows")
    if not res["stuck"]:
        out.append(f"  nothing stuck: no unit failed {STUCK_RUNS}+ runs in a row over {STUCK_MIN_SPAN_HOURS:.0f} h, "
                   f"and no sub-unit {STUCK_SUBUNIT_RUNS}+ runs over {STUCK_SUBUNIT_MIN_SPAN_DAYS:.0f} d")
    out += [stuck_line_text(l, now) for l in res["stuck"]]
    if res["acknowledged"]:
        out.append("  acknowledged (moved here, not hidden; updater/stuck_acks.yaml):")
        out += ["  " + stuck_line_text(l, now) for l in res["acknowledged"]]
    if res.get("held"):
        out.append("  held by the registry (desktop_lane: skip - not attempted by the scheduled pass, so these "
                   "cannot clear by themselves; not counted above; see the giant units section):")
        out += ["  " + stuck_line_text(l, now) for l in res["held"]]
    for s in res["stale_acks"]:
        out.append(f"  stale ack - remove it: {s['source_id']}/{s['unit_id']}"
                   + (f" token={s['token']}" if s.get("token") else "")
                   + f' note_contains="{str(s["note_contains"])[:60]}" matched nothing in the newest run')
    ex = res.get("excluded") or {}
    if ex:
        named = res.get("excluded_named") or {}
        bits = [f"{ex[w]} {label} ({', '.join(named.get(w, []))})"
                for w, label in (("not_live", "not live"), ("paused", "paused"), ("discontinued", "discontinued"))
                if ex.get(w)]
        out.append("  excluded, would fire: " + "; ".join(bits))
    if res.get("discontinued_unreadable"):
        out.append("  discontinued.yaml could not be read - no source is excluded as discontinued")
    if res.get("blind"):
        out.append("  sub-unit view partial for: " + ", ".join(
            f"{sid} ({n} runs truncated)" for sid, n in res["blind"].items()))
    unk = res["read"].get("unknown_status") or {}
    if unk:
        out.append("  runs with an unknown status, read as streak breaks: "
                   + ", ".join(f"{s} ({c})" for s, c in sorted(unk.items())))
    out.append(STUCK_GAPS)
    out.append("  (shown, not gated: this section changes no health verdict)")
    return out


def stuck_unreadable_lines(err) -> list:
    return ["Stuck: the same failure run after run - UNKNOWN",
            f"  stuck alarm: could not be read ({type(err).__name__}) - repeat failures are unknown this morning"]


def stuck_subject_prefix(res) -> str:
    k, a, n = len(res["stuck"]), len(res["acknowledged"]), res.get("new", 0)
    if not k:
        return ""
    return f"{k} stuck ({n} new" + (f", +{a} acknowledged" if a else "") + ") · "


def stuck_marks(res) -> dict:
    """{source_id: longest streak among its MAIN-list lines}: the digest's `!!` rows carry STUCKx<n>."""
    out: dict = {}
    for l in res["stuck"]:
        for sid in (l.get("group_sources") or [l["source_id"]]):
            out[sid] = max(out.get(sid, 0), l["runs"])
    return out


def stuck_report(store=None, now=None, entries=None) -> dict:
    """repeat_failures over a StateStore, with the committed acks, discontinued list and denylist."""
    store = store or StateStore()
    if entries is None:
        entries = registry.load().get("sources", [])
    return repeat_failures(store.all_runs(), entries, discontinued_ids_or_none(), load_stuck_acks_doc(),
                           now or datetime.now(timezone.utc), gated=gated_ids_or_none())


# ---- THE DATA CLOCK, READ BY assess() AND BY THE SCHEDULER (2026-11-25) ------------------------------------------
# Extracted from assess() unchanged, so orchestrate's data-clock re-check (orchestrate.recheck_verdict) reads the
# same `n` and `D` as the gate: one predicate, one place (Rules Digest #1). The WHY of each rule stays beside its
# call in assess(); tests/test_monthly_recheck.py pins the formula over every registry entry.

def data_clock_days(entry) -> float:
    """The source's data clock in days: its lateness period (data_cadence if declared, else cadence; an irregular
    publisher is judged on a year) x (SLA_TOLERANCE + DATA_SLACK_PERIODS), plus a measured `publication_lag_days`
    clamped to publication_lag_cap. See the comments at its call in assess()."""
    cadence = entry.get("cadence", "monthly")
    period = CADENCE_DAYS.get(cadence, 7)
    lat_cadence = entry.get("data_cadence") or cadence
    data_days = (LATENESS_PERIOD.get(lat_cadence,
                                     CADENCE_DAYS.get(lat_cadence, period))
                 * (SLA_TOLERANCE + DATA_SLACK_PERIODS))
    _lag = entry.get("publication_lag_days")
    if isinstance(_lag, (int, float)) and not isinstance(_lag, bool):
        data_days += min(max(0.0, float(_lag)), publication_lag_cap(lat_cadence, period))
    return data_days


def data_clock_age(entry, newest_obs, now) -> "float | None":
    """The age of `newest_obs` at `now` that assess() compares with data_clock_days(entry).

    A DAILY data clock (calendars.daily_data_clock: data_cadence if declared, else cadence, is daily) counts
    business days - Sat/Sun and any declared `business_calendar` holidays left out, nothing left out for
    `every_day`; every other clock counts calendar days, because data_clock_days counts calendar days.

    KEYED ON THE LATENESS CADENCE, NOT ON `cadence` (2026-11-28). data_clock_days has read `data_cadence or
    cadence` since dst's check cadence went monthly -> daily (2026-08-02, R233), but this switch kept reading
    `cadence`, so dst's MONTHLY 84-day clock was compared with a BUSINESS-day age and fired at ~116-118
    calendar days. registry.validate allows a business_calendar on exactly the entries this reads it for."""
    if daily_data_clock(entry):
        return _business_age_days(newest_obs, now, entry.get("business_calendar"))
    return _age_days(newest_obs, now)


def observed_values(units, cursors) -> list:
    """The values the recency signal reads: every non-empty per-series cursor, then every unit's last_obs_date."""
    obs_vals = [v for v in cursors.values() if v]
    obs_vals += [u.get("last_obs_date") for u in units if u.get("last_obs_date")]
    return obs_vals


def recency(entry, obs_vals, now) -> tuple:
    """(frontier, newest_obs) of `obs_vals` at `now`: _recency_signal, with the entry's structured upstream_verified
    claim switching off its dead-minority suppression."""
    return _recency_signal(obs_vals, now, has_uv_claim=isinstance(entry.get("upstream_verified"), dict))


def newest_observed(store, sid, entry, now):
    """The newest OBSERVED obs of `sid` at `now` - the value assess() judges the data clock on."""
    return recency(entry, observed_values(store.units_for_source(sid), store.series_cursors(sid)), now)[1]


def upstream_claim(entry, newest_obs, now) -> tuple:
    """(state, check_age, malformed) of the entry's upstream_verified claim against `newest_obs` at `now`.
    state: "live" (a structured claim our newest obs reaches, checked at most UPSTREAM_RECHECK_DAYS ago - assess
    reads OK), "expired" (the same claim, checked longer ago - ATTENTION) or None (no claim covers it - RED-DATA
    stands). malformed: the type name of an upstream_verified that is not a mapping (it cannot support a claim),
    else None. See the comments at its call in assess()."""
    uv = entry.get("upstream_verified")
    malformed = None
    if uv is not None and not isinstance(uv, dict):
        malformed = type(uv).__name__
        uv = {}
    uv = uv or {}
    u_latest, u_checked = uv.get("latest_obs"), uv.get("checked")
    check_age = _age_days(u_checked, now) if u_checked else None
    if (u_latest and newest_obs and str(newest_obs) >= str(u_latest)
            and check_age is not None):
        return ("expired" if check_age > UPSTREAM_RECHECK_DAYS else "live"), check_age, malformed
    return None, check_age, malformed


def upstream_claim_covers(entry, newest_obs, now) -> bool:
    """True only where assess() reads OK on the claim: a LIVE claim. An expired one does not cover (it is
    ATTENTION, and the data is owed a look)."""
    return upstream_claim(entry, newest_obs, now)[0] == "live"


def ended_csv_ids(entry, now) -> dict:
    """{id: date checked} of the entry's LIVE `csv_ended` claims: catalogued ids whose part the publisher no longer
    publishes in a file that it still updates (ilostat's HOW_TEMP_SEX_AGE_JBT_NB_Q#JBT_TIME_X). No derive can
    pay such a debt: there are no rows to derive. Like upstream_verified, a claim is measured, dated and lapses:
    checked more than UPSTREAM_RECHECK_DAYS ago, or in the future, or not readable, it covers nothing."""
    out = {}
    for c in entry.get("csv_ended") or []:
        if not isinstance(c, dict) or str(c.get("checked") or "9999") > now.date().isoformat():
            continue
        age = _age_days(c.get("checked"), now)
        if age is not None and age <= UPSTREAM_RECHECK_DAYS:
            out[c.get("series_id")] = str(c.get("checked"))
    return out


def csv_ended_lines(rows) -> list:
    """The excused CSV debts of a health report's source rows, as text lines; [] when there are none. One rule
    for the health check's own output and for the daily mail: an owed CSV that a claim excuses holds no verdict,
    so without these lines nobody would see that it is still owed."""
    out = []
    for r in rows:
        for c in r.get("csv_ended") or []:
            until = datetime.fromisoformat(c["checked"]).date() + timedelta(days=UPSTREAM_RECHECK_DAYS)
            out.append(f"     {c['series_id']}  checked {c['checked']}, the claim lapses after {until.isoformat()}")
    if not out:
        return []
    return [f"  csv debts excused because the publisher ended the part (registry csv_ended): {len(out)}. Each is "
            f"still booked as owed, and its served CSV keeps its last rows:"] + sorted(out)


def accepted_counts(db) -> dict:
    """{source: text} of notes.ACCEPTED_COUNT_NOTE in the newest full pass of the source. A pass that only asked the
    publisher's version, and one that failed, did not look at the tables and do not end the text."""
    out, seen = {}, set()
    marked = "SELECT DISTINCT source_id FROM runs WHERE note LIKE ?"
    for sid, note in db.execute(
            f"SELECT source_id, note FROM runs WHERE source_id IN ({marked}) AND status IN ('ok', 'partial', 'no_change') "
            f"AND COALESCE(note, '') NOT LIKE 'vintage probe matched%' ORDER BY id DESC", (f"%{ACCEPTED_COUNT_NOTE}%",)):
        if sid not in seen:
            seen.add(sid)
            seg = next((s for s in str(note or "").split("; ") if s.startswith(ACCEPTED_COUNT_NOTE)), None)
            if seg:
                out[sid] = seg[len(ACCEPTED_COUNT_NOTE):].strip()
    return out


def assess(store=None) -> dict:
    store = store or StateStore()
    now = datetime.now(timezone.utc)
    # Sources whose SERVED CSV corpus is known-stale relative to the store (§5.7 debt
    # rows) — see the owed branch inside the loop.
    owed = {r["source_id"]: r for r in store.full_rederives_owed()}
    # Flow-grain ids the cloud derive could not take (too large for the runner): a per-id
    # debt the desktop derive pays; until then those served CSVs sit at the previous vintage.
    dowed: dict = {}
    for r in store.csv_desktop_owed():
        dowed.setdefault(r["source_id"], []).append(r)
    crashed = {r["source_id"]: r for r in store.csv_drain_crashes()}
    # csv_retry_queue per source, ONE GROUP BY: {source_id: (ids, oldest enqueued_utc, ids with no stamp)}
    retry_q = store.csv_retry_backlog()
    # ids whose published CSV has dates that must not go to the catalogue: {source_id: {reason: ids}}. Shown only.
    refused_dates = store.coverage_refused_counts()
    other_counts = accepted_counts(store.db)     # shown only
    reg ={e["source_id"]: e for e in registry.load().get("sources", [])}
    # STUCK-RUN ALARM: computed ONCE per assess from the runs history. Shown in each row and in the table; it
    # changes NO verdict and NO gate (phase 1). An unreadable history is SAID (repeat_failure None + the error).
    try:
        stuck_res = stuck_report(store, now, list(reg.values()))
        stuck_by: dict = {}
        for _kind in ("stuck", "acknowledged", "held"):
            for _l in stuck_res[_kind]:
                for _sid in (_l.get("group_sources") or [_l["source_id"]]):
                    stuck_by.setdefault(_sid, []).append({
                        "list": _kind, "unit_id": _l["unit_id"], "grain": _l["grain"], "runs": _l["runs"],
                        "since": _l["since"], "last_success": _l["last_success"], "tokens": _l["tokens"][:3],
                        "ack_expires": _l.get("ack_expires"), "ack_expired": _l.get("ack_expired")})
        stuck_summary = {"stuck": len(stuck_res["stuck"]), "new": stuck_res["new"],
                         "acknowledged": len(stuck_res["acknowledged"]), "held": len(stuck_res["held"]),
                         "read": stuck_res["read"], "acks_error": stuck_res["acks_error"], "error": None}
    except Exception as _se:                                     # noqa: BLE001 - a section, never the verdict
        stuck_by = None
        stuck_summary = {"error": f"{type(_se).__name__}: {str(_se)[:160]}"}
    rows = []
    for sid, e in sorted(reg.items()):
        cadence = e.get("cadence", "monthly")
        period = CADENCE_DAYS.get(cadence, 7)
        sla_days = period * SLA_TOLERANCE

        # HOW OFTEN WE CHECK IS NOT HOW SOON DATA IS LATE. `period` comes from CADENCE_DAYS,
        # which drives SCHEDULING, and "irregular" is not a key there - it falls to the 7-day
        # default. That is right for checking (poll an unpredictable publisher weekly) and
        # wrong for lateness: it declares data RED after 21 days for sources that publish
        # every year or two. Judged that way, un_wpp went red 31 days after a release,
        # yale_epi at 578 days when the EPI is biennial, and gapminder and imf_weo on annual
        # data that was simply the publisher's own latest.
        #
        # This never mattered before because all four also carried forward-dated projections,
        # so their obs_age was negative and RED-DATA could not fire at all. Fixing the recency
        # signal (below) exposed the threshold underneath it. Correcting one without the other
        # would trade silent-green for four false reds - and the gate's own note says a
        # cry-wolf gate is how a real freeze gets ignored.
        #
        # So the LATENESS clock for an irregular publisher is a year: a genuine multi-year
        # freeze still turns red (365 * 3 = 1,095 days), while a normal annual or biennial
        # release cycle does not. Scheduling is untouched - CADENCE_DAYS still says 7.
        #
        # A source may also declare `data_cadence` — how often the PUBLISHER releases,
        # a different fact from `cadence` (how often WE poll). It affects ONLY the
        # lateness clock here; scheduling stays on CADENCE_DAYS[cadence].
        #
        # Forced by dst on 2026-08-02: its CHECK cadence had to go monthly -> daily so it
        # could converge on a publisher moving ~10 tables a day, but its DATA is monthly
        # (37 distinct obs_dates in the trailing 3 years). Judged on the check clock that
        # is a 3-day tolerance against a 62-day-old newest observation — a permanent false
        # red, and one that would have surfaced only once dst became HEALTHY, because
        # ATTENTION outranks the data check and was masking it.
        #
        # Every data_cadence in the registry is MEASURED (distinct obs_date over the
        # trailing 3 years, the number recorded in that entry's comment), never guessed.
        # This field CAN hide staleness, so declaring one without evidence is the abuse
        # case. It cuts both ways: a source polled annually that publishes monthly gets a
        # TIGHTER clock, not a looser one.
        #
        # data_clock_days(e) computes it, with the publication-lag allowance below: the SAME function
        # orchestrate's data-clock re-check reads, so the scheduler and the gate cannot disagree about D.
        #
        # A PUBLISHER'S OWN LAG (2026-09-23). The clock counts from the stored obs_date and allows
        # one period of lag (DATA_SLACK_PERIODS), which a monthly publisher releasing ~2 months late
        # outruns: measured on fhfa (FHFA calendar + the store's month-START dating), the newest
        # stored obs is 89-122 days old on release day, while the monthly clock is 84, so fhfa read
        # RED-DATA at 85 days on 2026-09-23 holding FHFA's latest release exactly.
        # `publication_lag_days` adds a MEASURED allowance: the worst age at fetch (release-day age
        # plus the polling delay) minus the clock. It can hide staleness, so it is bounded HERE -
        # a real int/float, clamped to 2 data periods (a string, a bool, inf or 1e9 cannot mute the
        # gate) - and by tests/test_health_publication_lag.py (a MEASURED comment beside it). It never
        # replaces the clock: a real freeze still turns red, only later by the allowance.
        data_days = data_clock_days(e)

        src = store.get_source(sid)
        units = store.units_for_source(sid)
        cursors = store.series_cursors(sid)

        last_success = src.get("last_success_utc") if src else None
        succ_age = _age_days(last_success, now)

        # HOW OLD IS THIS VERDICT? A `partial` never sets last_success_utc (R231), so the whole
        # ATTENTION column is a snapshot of whenever the source last RAN — which for many of
        # them is not recent. Measured 2026-08-02 on production state: of 54 partial sources,
        # 24 (44%) had not been attempted for 2+ days, the oldest 39 and 24 days, because the
        # daily run reaches ~20 of ~106 cloud sources within its budget (R246).
        #
        # Without this column a reader cannot tell "degraded now" from "last seen degraded
        # three weeks ago", and three sources I chased today — cso, insee_melodi and the
        # imf_*_direct family — turned out to be healthy upstream with a stale verdict. The
        # gate's severity ordering is unchanged; this only makes the age visible.
        # FALL BACK TO THE UNITS. The source-level row is written on SUCCESS, so a
        # permanently-partial source has no source_state row at all (R231) — which is exactly
        # the population this column exists to describe, and taking the source-level value
        # alone left it blank on every ATTENTION row. unit_state carries last_attempt_utc per
        # unit whether or not the unit succeeded, so the newest of those is when the source
        # was really last touched.
        _attempts = [u.get("last_attempt_utc") for u in units if u.get("last_attempt_utc")]
        last_attempt = (max(_attempts) if _attempts else None) \
            or (src.get("last_attempt_utc") if src else None) or last_success
        attempt_age = _age_days(last_attempt, now)

        attention = [f"{u['unit_id']}:{u['status']}" for u in units
                     if u.get("status") in ATTENTION_STATUSES]

        # DATA recency: newest obs across per-series cursors and unit-level last_obs.
        #
        # FORWARD-DATED PERIODS ARE NOT EVIDENCE OF RECENCY. Many sources legitimately publish
        # beyond today - ABS population/family/household projections run to 2046 and 2071,
        # UN WPP to 2101, IMF WEO forecasts to 2031, ABS CAPEX_EST records expected capital
        # expenditure a year out. Those rows are real data, not corruption (verified per
        # dataflow: dense annual runs, no nulls, plausible values). But taking max() over them
        # answers the wrong question. "Has this source received anything lately?" is about when
        # data ARRIVED; a projection to 2071 published in 2019 still reads 2071 for ever.
        #
        # Measured 2026-07-31: 28 of 93 units reported a frontier in the future, so their
        # obs_age was NEGATIVE and the staleness gate could never fire on them, whatever
        # happened upstream. abs sat at 2046-12-31 - 7,458 days "ahead" - while 805 of its
        # 1,222 sub-units were transient-failing.
        #
        # So recency is judged on the newest OBSERVED period, and the true frontier is kept
        # separately for display: the board should still be able to say the store reaches 2071.
        # If a unit holds nothing but forward-dated rows, recency is UNKNOWN (None) rather than
        # a fabricated "ahead of schedule" - last_success_utc still governs whether it ran.
        obs_vals = observed_values(units, cursors)
        # _recency_signal also refuses a dead-MINORITY max as the recency signal when the
        # frontier is forward-dated (unctad_pop*: the gate read retired series' 2011 end
        # date as the store's currency and RED-DATA'd three complete sources). Sources
        # with a structured upstream_verified claim keep the claim's expiring machinery.
        # recency() is that call; newest_observed() is the same read for the scheduler's re-check.
        frontier, newest_obs = recency(e, obs_vals, now)
        obs_age = _age_days(newest_obs, now)
        # staleness is judged in BUSINESS days for a source whose DATA CLOCK is daily (FX/market
        # feeds publish nothing Sat/Sun — calendar age red-flagged every Monday morning);
        # calendar days for everything else. Display keeps calendar obs_age. See data_clock_age.
        eff_obs_age = data_clock_age(e, newest_obs, now)
        # The calendar the data clock APPLIED (None when none was): shown in the row and the table, so an
        # OK that holds only because a holiday was deducted is never silent (review of PR #339, finding 5).
        bcal = (e.get("business_calendar")
                if daily_data_clock(e) and holiday_test(e.get("business_calendar")) is not None else None)

        # Discontinued series: individual series with no new obs in >2 years. These are
        # INFORMATIONAL only (old currencies like ATS/BEF/ECU, retired indicators) — a
        # source actively publishing fresh data is healthy even while it carries dead
        # history, so this never by itself makes a source RED (else every long-history
        # FX source would be permanently red). A genuine source-wide freeze is caught by
        # RED-DATA (newest_obs drift) instead.
        discontinued = sorted(k for k, v in cursors.items()
                              if (a := _age_days(v, now)) is not None and a > STALE_SERIES_DAYS)

        # Pure budget-deferral partials rotate by design and are not failures — see
        # _deferral_only. A rotator SKIPS the attention/RED-UNRUN/RED-SLA branches (a
        # partial never sets last_success_utc, R231, so the age branches would re-redden
        # every healthy rotator and rebuild the disease) but deliberately FALLS THROUGH
        # to the data-recency branch below: the one real alarm the old undifferentiated
        # red carried was the TOTAL-FREEZE case, and a rotator whose newest observation
        # ages past its data clock must go RED-DATA, not ROTATING-green (adversarial
        # review 2026-08-26 — measured live: abs at 238d and ilostat at 147d against
        # 90-day clocks re-redden under exactly this rule). The upstream_verified
        # machinery in that branch applies to rotators unchanged — one predicate, one
        # place (R10).
        rotating = bool(attention) and _deferral_only(units)
        if src is None and not units:
            # never produced state: RED only if its adapter is built (should have run);
            # PENDING if the adapter isn't built yet (expected during the rollout).
            health = "RED-UNRUN" if _adapter_ready(e) else "PENDING"
        elif _stuck_transient(units, _stuck_succ_age(store, sid, e, units, succ_age, now),
                              sla_days, attempt_age):
            # Explicitly RED, not merely "not ATTENTION". Bypassing the amber branch let
            # istat fall through every age check and land on OK - 40 days broken and
            # reading green, which is worse than the amber it replaced.
            health = "RED-SLA"
        elif attention and not rotating:
            health = "ATTENTION"
        elif succ_age is None and not rotating:
            health = "RED-UNRUN"   # has state rows but never succeeded -> surface it
        elif not rotating and succ_age > sla_days:
            health = "RED-SLA"            # job hasn't succeeded within tolerance
        elif eff_obs_age is not None and eff_obs_age > data_days:
            # "Our newest observation is old" answers a question about US. The
            # question that matters is whether we are BEHIND THE PUBLISHER, and those
            # differ whenever a dataset is simply finished. IMF's Historical Public
            # Debt ends at 2015 and Fiscal Decentralization at 2020 — upstream's own
            # latest, matched exactly by our copy. Calling those RED says we are
            # missing data that does not exist, and a gate that cries wolf on
            # complete sources is how a real freeze gets ignored (this is R73 from
            # the other side: measure against the publisher, not against a clock).
            #
            # So a source may declare an upstream check, and it is an ASSERTION WITH
            # AN EXPIRY, never a permanent mute: it must name the date upstream
            # actually ends and when that was verified, and it lapses to ATTENTION
            # once stale so somebody re-probes instead of trusting a claim made years
            # ago. If our data ever falls BEHIND the declared upstream end, the
            # declaration stops applying and RED-DATA stands.
            # ONE MALFORMED ENTRY MUST NOT KILL THE ASSESSMENT FOR ALL 217 SOURCES. This read
            # was `.get()` on whatever the registry held, and ten entries carry
            # `upstream_verified` as a free-text NOTE rather than the structured claim, so the
            # gate died on the first one it met:
            #     AttributeError: 'str' object has no attribute 'get'   (health.py:226)
            # It had been reddening the 06:00 UTC run daily WITHOUT ASSESSING ANYTHING — and a
            # gate that crashes is worse than one that fails, because a red run reads as a
            # verdict about the data rather than about the gate.
            #
            # A non-dict cannot carry latest_obs/checked, so it cannot suppress RED-DATA. That
            # is the safe direction: suppression is the privileged outcome and must never be
            # granted by accident. It is SURFACED rather than swallowed, because a field in the
            # wrong shape is a defect someone should fix, not one to route around in silence.
            # upstream_claim() reads the claim; upstream_claim_covers() (its "live" state) is what holds a unit
            # out of orchestrate's data-clock re-check.
            claim, check_age, malformed = upstream_claim(e, newest_obs, now)
            if malformed is not None:
                attention = list(attention) + [
                    f"upstream_verified is {malformed}, not a mapping with "
                    f"latest_obs/checked — cannot support a completeness claim, ignored"]
            if claim == "expired":
                health = "ATTENTION"  # claim has expired — re-verify upstream
                attention = list(attention) + [
                    f"upstream_verified is {check_age:.0f}d old "
                    f"(>{UPSTREAM_RECHECK_DAYS:.0f}d) — re-probe {sid}"]
            elif claim == "live":
                health = "OK"         # complete upstream, and we match it
            else:
                health = "RED-DATA"       # job 'succeeds' but our NEWEST data is stale
        else:
            health = "OK"

        # A rotator that survived the data clock (or holds a live upstream_verified
        # claim) reads ROTATING, never a bare OK — the deferral state stays visible in
        # the table, the summary and the digest. NOTE: like the gate, `--red` excludes
        # ROTATING (it means "needs attention", and gate parity is deliberate).
        if rotating and health == "OK":
            health = "ROTATING"

        # A full_rederive_owed row means the source's SERVED CSV corpus is stale
        # relative to the store: a fetcher merged observations but reported no
        # series_cursors (orchestrate §5.7), so per-series derive queuing was
        # impossible while the vintage sidecar already marked the pull "done". No
        # other signal in this module can see that — newest_obs reads the STORE,
        # which is exactly the half that IS current; noaa served 3,138,159 CSVs one
        # restatement behind with every instrument green. The row is written by the
        # orchestrator when the debt is incurred and cleared ONLY by
        # derive_csv_bulk's zero-error campaign stamp, so the source is held at
        # ATTENTION (never green, never ROTATING) until a completed campaign proves
        # the debt paid. A worse verdict (RED-*) stands — the note still shows.
        owe = owed.get(sid)
        if owe:
            # PREPENDED, not appended: attention is truncated to 10 for display, and a
            # note that CHANGES THE VERDICT must survive the truncation — appended, a
            # ≥10-unit rotator would flip ATTENTION with its reason cut off (the
            # reviewer's finding; abs carried 805 attention units in R379's episode).
            # THE REMEDY DEPENDS ON THE CATALOGUE GRAIN (R882). For a flow-grain source
            # (registry `csv_grain: flow`: one catalogue id serves a whole store file) the
            # series-grain bulk tool writes 0 objects with --only-catalogued and ~772.7M
            # wrong-grain objects without it, so naming it here is worse than naming
            # nothing. The flow-grain path is: mirror the changed flows from R2, derive them
            # with core.derive_csv --only, read every served CSV back against R2's parquet,
            # THEN clear with --clear-owed-only. The prefix is pinned by tests and must not
            # change. The cloud has no catalog.db, so the grain comes from the registry.
            if e.get("csv_grain") == "flow":
                _remedy = (f"this source is FLOW-grain (one catalogue id = one store file): "
                           f"sync the changed flows' parquets from R2, run "
                           f"`python -m core.derive_csv --bucket econ-data --source {sid} "
                           f"--only <file of changed flow ids>`, read the served CSVs back "
                           f"against R2's parquets, then `tools/derive_csv_bulk.py --source "
                           f"{sid} --clear-owed-only`; the bulk tool alone writes nothing at "
                           f"this grain")
            elif e.get("csv_grain") == "table" or (
                    not e.get("csv_grain") and sid in (_resolver_prefix_grain() or ())):
                # A source the RESOLVER serves by prefix gets this text even with no declaration
                # (defence in depth: tests/test_flow_grain_remedy_hazard.py ratchets the declaration for
                # every _FLOW_GRAIN member, and an undeclared one must still never read the bulk campaign;
                # bfs, 2026-11-11: 582 table ids over 483,667 store keys).
                # TABLE grain (registry `csv_grain: table`, dst): one catalogue id serves every store key
                # under its table prefix inside a shared file. The bulk campaign writes one object per STORE
                # key (R498), so it must never be named here. The debt is first CHECKED, because this source
                # books it on a pass that merged nothing (2026-10-18: 2,264 of 2,264 served CSVs were
                # byte-identical to the store): byte-compare the served CSVs against a derive from R2's
                # parquets; re-derive only the ids that differ, at table grain; re-check that R2's
                # LastModified for the store has not moved since the compare; then clear.
                _remedy = (f"this source is TABLE-grain (one catalogue id = every store key under one table "
                           f"prefix): first byte-compare the served CSVs against a derive from R2's parquets; "
                           f"re-derive only the ids that differ with `python -m core.derive_csv --bucket "
                           f"econ-data --source {sid} --only <file of those ids>`; re-check that R2's "
                           f"LastModified under clean_full/{sid}/ has not moved since the compare; then "
                           f"`tools/derive_csv_bulk.py --source {sid} --clear-owed-only`. A bulk campaign "
                           f"writes one object per store key here and is refused")
            elif e.get("csv_bulk") == "qualify_with_shard" and " keys=" in str(owe.get("note") or ""):
                # AN UNMAPPED-KEYS ROW of a csv_bulk source (fed_board, PR-1's carried condition; AR-461 F3/F4):
                # orchestrate._note_unmapped_debt wrote it, so it names STORE keys '<REL>:<key>' the pass could
                # not map, not a cut cursor set. The cap-hit remedy below would clear it unpaid. Its payers, on
                # evidence: the campaign's zero-error stamp, which clears it only when every listed key was
                # streamed (derived, or counted uncatalogued: such a key has no served CSV); or a desktop derive
                # of the listed keys' ids, then the clear with --after-desktop-derive (tools/derive_csv_bulk.py
                # refuses this row without it).
                _note = str(owe.get("note") or "")
                _remedy = (f"the note lists changed STORE keys ('<REL>:<key>') that could not be mapped to "
                           f"catalogue ids: either run the {sid} campaign below from the checkout (steps (1)-(3) "
                           f"of the cursor-cap remedy, ECONDL_ROOT unset), whose zero-error stamp clears this row "
                           f"only if every listed key was streamed; or derive the catalogued ids '{sid}:<REL>:<key>' "
                           f"of the listed keys from a proven copy of R2's release parquets with `python -m "
                           f"core.derive_csv --bucket econ-data --source {sid} --only <file of those ids>`, read "
                           f"them back, then `tools/derive_csv_bulk.py --source {sid} --clear-owed-only "
                           f"--after-desktop-derive`. Note: {_note.split(' keys=', 1)[0][:240]}; keys: "
                           f"{_note.split(' keys=', 1)[1][:300]}")
            elif e.get("csv_bulk") == "qualify_with_shard":
                # fed_board (registry `csv_bulk: qualify_with_shard`, DESIGN_v2 §6). AHEAD of the csv_misses
                # branch on purpose: should fed_board also declare csv_misses, ilostat's text (indicator
                # stems, derive_ilostat_indicators.py) must never be its remedy - the wrong tool and the
                # wrong unit (AR-458 D2, the R152 class). This row is the cursor-cap backstop: the cut keys
                # are not recorded, so the payer is a campaign over EVERY key of every release, which the
                # bulk tool streams. THE STEPS ARE THE REVIEWED Z1 HEAL'S (AR-456), each for a reason in the
                # tool as it is (PR-1 review F1): the tool's mirror preflight reads the CHECKOUT's mirror,
                # not ECONDL_ROOT, so the mirror is synced first and the copy is PROVEN R2's by md5/ETag (no
                # reviewed tool GETs a store parquet into a new folder); it reads the registry under
                # ECONDL_ROOT unless AQUEDUCT_REGISTRY points at the checkout's; its --verify resolver reads
                # ECONDL_DATA; and in a new folder its end-of-run clear cannot see the logs/ lock and stamp,
                # so it prints "NOT clearing" - the row is cleared afterwards from the checkout.
                _remedy = (f"(1) sync the checkout's {sid} mirror with tools/footer_diff.py + "
                           f"tools/mirror_sync.py --apply until the diff shows 0 behind and 0 R2-only; "
                           f"(2) copy every release into a NEW folder <f>/data/clean_full/{sid}/ and prove "
                           f"each copy is R2's object (size + md5/ETag: the ETag from `tools/r2_object_census.py "
                           f"head`, compared by core.derive_csv._compare_one's rule), and copy the catalogue to the path "
                           f"core.catalog_path.under(<f>) names; (3) with ECONDL_ROOT=<f>, AQUEDUCT_REGISTRY=<checkout>/"
                           f"updater/registry.yaml and ECONDL_DATA=<f>/data/clean_full run "
                           f"`tools/derive_csv_bulk.py --source {sid} --qualify-with-shard "
                           f"--only-catalogued --bucket econ-data` (never --allow-stale-mirror; it prints "
                           f"'NOT clearing' there, which is expected); (4) read the served CSVs back; "
                           f"(5) then, from the checkout with ECONDL_ROOT unset, `tools/derive_csv_bulk.py "
                           f"--source {sid} --clear-owed-only --proof <f>/logs/csv_complete_{sid}.json`")
            elif e.get("csv_ids") == "shard_qualified":
                # fhfa (registry `csv_ids: shard_qualified`): served WIDE, so tools/derive_csv_bulk.py skips every
                # file and exits 2 - naming it would be a payer that cannot pay (R1844). AHEAD of the csv_misses
                # branch: ilostat's text names indicator stems and its own tool. The row is either the
                # cursor-cap fallback (the diff did not complete: every id may be stale) or an unmapped-keys row
                # (' keys=': '<cube>:<key>' store keys whose ids are 'fhfa:<cube>:<key>').
                _note = str(owe.get("note") or "")
                _remedy = (f"the bulk tool cannot derive this WIDE source (it exits 2): copy the store's "
                           f"parquets from R2 into a NEW folder (md5 == ETag), set ECONDL_DATA to it, "
                           f"byte-compare the served CSVs against a derive from that copy, re-derive the ids "
                           f"that differ ({'the listed keys as ' + repr(sid + ':<cube>:<key>') if ' keys=' in _note else 'any of the catalogue'}) "
                           f"with `python -m core.derive_csv --bucket econ-data --source {sid} --only <file of "
                           f"those ids>`, read them back against R2's parquets, then `tools/derive_csv_bulk.py "
                           f"--source {sid} --clear-owed-only --after-desktop-derive`. Note: {_note[:240]}")
            elif e.get("csv_misses") == "desktop_owed":
                # A csv_misses SOURCE (ilostat, R1148): the bulk tool cannot pay this debt - for ilostat
                # it would PUT 'ilostat:ilostat:...' objects across ~391M store rows and clear the row
                # without paying it (R1137). The note names the changed keys; derive their ids.
                _note = str(owe.get("note") or "")
                _n = _note.split(" keys=", 1)[0]
                _remedy = (f"the note lists changed STORE keys (for ilostat: indicator stems), not catalogue "
                           f"ids: re-derive them on the desktop with the source's own tool (ilostat: "
                           f"`tools/derive_ilostat_indicators.py --only <stems>`; that tool builds only "
                           f"'<src>:<stem>[#part]' ids, so for a changed '<flow>_A' stem also derive its "
                           f"3-colon legacy ids: `python -m core.derive_csv --source {sid} --only <file of "
                           f"those ids>`), read them back against "
                           f"R2's parquets, then `tools/derive_csv_bulk.py --source {sid} --clear-owed-only "
                           f"--after-desktop-derive`; a bulk campaign cannot pay it and is refused. "
                           f"Note: {_n[:240]}; keys: {_note.split(' keys=', 1)[1][:300] if ' keys=' in _note else '?'}")
            elif sid == "eia":
                # Table ids over series_id files: the bulk tool writes none of them, and derive_eia_tables without
                # --rewrite skips every CSV that exists.
                _remedy = (f"sync the eia parquets from R2, then run `tools/derive_eia_tables.py --bucket econ-data "
                           f"--rewrite`: it writes every CSV again and clears this row only when all were written")
            elif sid == "bea":
                # The bulk tool refuses it: only the resolver leaves out the cells that BEA shows with a mark.
                _remedy = (f"run `python -m core.derive_csv --bucket econ-data --source {sid} --only all`, then "
                           f"`tools/derive_csv_bulk.py --source {sid} --clear-owed-only`. It derives series by series, "
                           f"for days, and a {sid} pass that changes a store file in that time takes its proof away: let "
                           f"no {sid} pass run beside it")
            elif sid == "noaa":
                # NCEI renamed the Canadian stations CA0 -> CAN: the bulk tool writes a renamed store
                # key under its CATALOGUED CA0 id, never as an uncatalogued CAN object, and refuses
                # the stamp while any catalogued CA0 id it streamed was left unwritten (AR-282).
                _remedy = (f"run tools/derive_csv_bulk.py --source {sid} --only-catalogued; renamed "
                           f"Canadian keys (CAN0...) are written under their catalogued CA0 ids, and "
                           f"its zero-error campaign stamp clears this row only when none was skipped")
            else:
                _remedy = (f"run tools/derive_csv_bulk.py --source {sid}; its zero-error "
                           f"campaign stamp clears this row")
            if "--clear-owed-only" in _remedy:
                _remedy += (f". The clear asks for the proof file of a run that wrote EVERY catalogued CSV of {sid} and "
                            f"began after this row was booked. A list of some ids makes none; a whole campaign of that "
                            f"tool, or `python -m core.derive_csv --bucket econ-data --source {sid} --only all`, does (an "
                            f"object that the store already holds is compared, not sent)")
            attention = [
                f"full re-derive OWED since {str(owe.get('noted_utc') or '?')[:10]} "
                f"(store vintage {owe.get('vintage') or '?'}): served CSVs predate the "
                f"store — {_remedy}"] + list(attention)
            if health in ("OK", "ROTATING"):
                health = "ATTENTION"
        # A debt for a part that the publisher ended is carried by a dated claim, by exact id, and only when the
        # derive found no rows for it: any other reason for the same id is still a debt.
        _ended_claims = ended_csv_ids(e, now)
        _ended = [{"series_id": r["series_id"], "checked": _ended_claims[r["series_id"]]}
                  for r in dowed.get(sid, [])
                  if r["series_id"] in _ended_claims and "zero rows matched" in str(r["reason"])]
        _dl = [r for r in dowed.get(sid, []) if r["series_id"] not in {c["series_id"] for c in _ended}]
        if _dl:
            # PREPENDED for the same reason as the owed note: it changes the verdict.
            _ex = ", ".join(str(r["series_id"]) for r in _dl[:3])
            # THE STORED REASON, not a fixed one (review R1137): a debt is booked for several
            # reasons now (too large, budget-deferred flow, a csv_misses source's missed or failed
            # id, a csv-fence trip), and "too large for the cloud path" sent readers after the
            # wrong cause. Each distinct reason's first clause is shown, with its count.
            # GROUPED BY THE REASON'S FIXED PREFIX (R1144): a reason carries its own id's cause in
            # brackets, so 30 debts made 30 distinct "reasons" and a 969-character line. The prefix
            # (before ';' or ' (') groups them; one sample cause is shown per group.
            _why: dict = {}
            for r in _dl:
                _full = str(r["reason"] or "reason not recorded")
                _k = _full.split(";")[0].split(" (")[0].strip()
                _c = _full[len(_full.split(" (")[0]):].strip() if " (" in _full.split(";")[0] else ""
                _n, _sample = _why.get(_k, (0, _c))
                _why[_k] = (_n + 1, _sample or _c)
            _whys = "; ".join(f"{n} {k}" + (f" e.g. {s[:90]}" if s else "")
                              for k, (n, s) in sorted(_why.items(), key=lambda x: -x[1][0])[:3])
            # THE SAFE PROCEDURE, not the bare derive (review AR-327): run as printed before, the derive
            # read this checkout's parquet mirror, which can be BEHIND R2 (eurostat MIGR_ASYUMWITM: mirror
            # 26,472,276 rows vs R2 26,590,932, 2026-10-16), and published that older vintage. So: a fresh
            # copy of R2's parquet, pinned with ECONDL_DATA. core.derive_csv --only now also refuses any id
            # whose file is not R2's object, byte for byte.
            attention = [
                f"{len(_dl)} CSV(s) OWED to the desktop derive ({_whys}; e.g. {_ex}): "
                f"copy each id's parquet from R2 into a NEW folder, set ECONDL_DATA to it, derive with "
                f"`python -m core.derive_csv --bucket econ-data --source {sid} --only <ids>` (it refuses "
                f"a file that is not R2's), read each back against R2's parquet, then "
                f"`tools/clear_csv_desktop_owed.py --source {sid} --apply`"
                + (f". {sid} repays owed ids FIRST at the next republish of each id's release (registry "
                   f"csv_owed_repay), so before T0 all {len(_dl)} wait for that; an id whose served CSV is "
                   f"already current is cleared on proof by `tools/clear_fed_board_z1_retries.py --table "
                   f"csv_desktop_owed --copy <proven copy of R2's <REL>.parquet> --ids <file> --out <new tsv>`"
                   if e.get("csv_owed_repay") == "fresh" and e.get("csv_bulk") == "qualify_with_shard" else "")
                # fhfa (csv_ids: shard_qualified): its own payer line, never fed_board's Z1 tool (AR-477 C1).
                + (f". {sid} repays owed ids FIRST at the next rebuild that CHANGES each id's cube (registry "
                   f"csv_owed_repay; a rebuild that changes nothing pays nothing, and a no_change week runs no "
                   f"CSV phase), so an annual cube's debt waits for the desktop derive above"
                   if e.get("csv_owed_repay") == "fresh" and e.get("csv_ids") == "shard_qualified" else "")
            ] + list(attention)
            if health in ("OK", "ROTATING"):
                health = "ATTENTION"
        # CATALOGUED WITHOUT DATA: a person must decide. Said for every source, live or not, and for every status.
        ndh = next((h for u in units if (h := no_data_hold_of(u.get("last_error"), now))), None)
        if ndh:
            attention = [ndh["text"]] + list(attention)
            if health in ("OK", "ROTATING"):
                health = "ATTENTION"
        if giant_skip_held(e):
            # HELD, never green (see giant_skip_held): the reason PREPENDED like the owed notes because it
            # changes the verdict; a worse verdict (RED-*) stands.
            _age = "never" if succ_age is None else f"{succ_age:.0f}d ago"
            # after T0 no cloud writer clamps -Only; the latest day is in the daily mail (send_digest.exception_verdicts)
            _route = ("its latest day and the reason are in the giant units section of the daily mail" if cutover.is_cut_over()
                      else "no current route can finish a turn (-Only is clamped and hard-stopped like the nightly pass)")
            attention = [
                f"GIANT SKIP (registry desktop_lane: skip): the scheduled desktop pass does not attempt {sid}, "
                f"so its store does not refresh (last success {_age}); {_route}. Exit: "
                f"{e.get('desktop_lane_exit') or 'NOT DECLARED'}"] + list(attention)
            if health in ("OK", "ROTATING"):
                health = "ATTENTION"
        # KEY FORM HOLD: a person must decide. Said for every source, live or not (the gate skips one that is not live, and
        # its status alone reads "partial" without a reason).
        kfh = next((h for u in units if u.get("status") in ATTENTION_STATUSES
                    and (h := key_form_hold_of(u.get("last_error"), now))), None)
        if kfh:
            attention = [kfh["text"]] + list(attention)
            if health in ("OK", "ROTATING"):
                health = "ATTENTION"
        # CSV-RETRY BACKLOG (see CSV_RETRY_BACKLOG_DAYS): LAST of the holds, so `backlog_hold` is True only when this
        # signal ALONE moved the verdict off OK/ROTATING; gate_failures skips exactly those rows. PREPENDED only when
        # it changes the verdict (then it is the reason and must survive the [:10] cut); APPENDED when the verdict is
        # already ATTENTION or RED, so the remedy of the hold that set it stays attention[0] (review F1: fed_board's
        # cap-hit remedy). A worse verdict (RED-*) or another hold stands, and gates as before.
        backlog, backlog_hold, rotating_before = csv_retry_backlog_of(retry_q.get(sid), now), False, False
        if backlog:
            if health in ("OK", "ROTATING"):
                # the verdict this row had WITHOUT the backlog: the digest keeps a ROTATING source in its calm list
                # (send_digest.gate_rotating; owner's order 2026-10-11; review AR-285 F4)
                rotating_before = health == "ROTATING"
                health = "ATTENTION"
                backlog_hold = True
                attention = [backlog["text"]] + list(attention)
            else:
                attention = list(attention) + [backlog["text"]]
        # A CRASH OF THE CSV RETRY DRAIN is shown from the first day; the backlog above speaks only after 7 days. Shown,
        # NOT gated, like the backlog. Never in the digest's calm list, so `rotating_before` is taken back.
        crash_hold = False
        if sid in crashed:
            rotating_before = False
            if health in ("OK", "ROTATING") or backlog_hold:
                health, crash_hold = "ATTENTION", True
                attention = [csv_drain_crash_text(crashed[sid], retry_q)] + list(attention)
            else:                             # second: the reason of the verdict stays first, and [:10] keeps this
                attention = [*attention[:1], csv_drain_crash_text(crashed[sid], retry_q), *attention[1:]]
        if refused_dates.get(sid):               # a note, not a verdict: the data is right, its two dates are old
            attention = list(attention) + ["CATALOGUE DATES: " + coverage_dates.refused_text(refused_dates[sid])]
        if other_counts.get(sid):                # a note, not a verdict
            attention = list(attention) + ["ROW COUNTS: " + other_counts[sid]]

        # PAUSED ON PURPOSE (2026-12-24): nothing runs this source, so its ages can only grow; RED-SLA for months
        # would say "broken" about a decision. Its own verdict, never OK and never red, with the reason FIRST and the
        # verdict it would have had second, so neither the pause nor an older problem is hidden. LAST of the holds.
        _pause = paused_reason(e)
        if _pause:
            attention = [f"paused on purpose (registry paused): {_pause}"] + (
                [f"without the pause this row reads {health}"] if health not in ("OK", "ROTATING") else []
            ) + list(attention)
            health = "PAUSED"

        rows.append({
            "source": sid, "strategy": e.get("strategy"), "cadence": cadence,
            # rollout perimeter flag (registry `live: true`) — the --fail-past-2x-sla
            # CI gate judges ONLY live-tier sources (§5.3)
            "live": bool(e.get("live", False)),
            # WHERE this source is supposed to run. The gate reads ONE state store, so a
            # source that runs somewhere else can only ever look unrun here (see
            # gate_failures).
            "run_location": e.get("run_location") or "cloud",
            "health": health,
            "last_success_age_d": round(succ_age, 1) if succ_age is not None else None,
            # Age of the RUN this verdict came from — see the comment where it is computed.
            "last_attempt_age_d": round(attempt_age, 1) if attempt_age is not None else None,
            "newest_obs": newest_obs,
            # The furthest period the store holds, projections included. Distinct from
            # newest_obs on purpose: one answers "how current is this", the other "how far
            # does it reach". Equal for the ~70% of units that publish no forward data.
            "frontier_obs": frontier,
            "newest_obs_age_d": round(obs_age, 1) if obs_age is not None else None,
            # The age the DATA CLOCK judged (data_clock_age): business days (weekends and any declared holidays
            # left out) for a daily DATA clock, calendar days for every_day and for every other clock - and the
            # declared calendar it applied, if any.
            "data_clock_age_d": round(eff_obs_age, 2) if eff_obs_age is not None else None,
            "business_calendar": bcal,
            # Surfaced so an OK that depends on an upstream claim is never silent —
            # a reader can see WHICH claim is holding the source green, and when it
            # was last checked.
            "upstream_verified": (e.get("upstream_verified") or None),
            # Booked CSV debts that a live csv_ended claim covers. csv_ended_lines prints them in this module's
            # output and in both bodies of the daily mail, so an excused id is never silent.
            "csv_ended": _ended,
            "n_series_tracked": len(cursors),
            "n_discontinued": len(discontinued),
            "discontinued_series": discontinued[:10],
            "attention": attention[:10],
            "no_data_hold": ndh,                 # {"since", "age_days", "text"} or None
            "key_form_hold": kfh,                # {"since", "age_days", "text"} or None
            # {"ids", "oldest_days" (None = a row has no stamp), "unstamped"} past CSV_RETRY_BACKLOG_DAYS, else None
            "csv_retry_backlog": ({k: backlog[k] for k in ("ids", "oldest_days", "unstamped")}
                                  if backlog else None),
            # True when the backlog alone holds this row at ATTENTION: gate_failures does not count it (yet)
            "csv_retry_backlog_hold": backlog_hold,
            # True when that hold moved a ROTATING row: the digest still lists its rows as in progress (normal)
            "rotating_before_backlog": rotating_before,
            # {"reason", "first_utc", "last_utc", "crashes", "quiet"} of a crash that is still shown, else None. The
            # hold: this and the backlog alone keep the row at ATTENTION, so gate_failures does not count it
            "csv_drain_crash": ({k: crashed[sid][k] for k in ("reason", "first_utc", "last_utc", "crashes", "quiet")}
                                if sid in crashed else None),
            "csv_drain_crash_hold": crash_hold,
            # STUCK-RUN ALARM lines of this source ([] = none; None = the runs history could not be read). Shown only:
            # `health` above is computed without it (phase 1).
            "repeat_failure": (stuck_by.get(sid, []) if stuck_by is not None else None),
        })

    # An owed row whose source has LEFT the registry must not vanish with it — the loop
    # above iterates registry entries only, so without this a de-registration silently
    # buries an un-repaid debt (the reviewer's finding; send_digest lists orphan state
    # rows for the same reason). `live: False` keeps the CI gate out of it — an
    # unregistered source is not a rollout commitment — but the row is in the table,
    # the summary and health.json where a reader will meet it.
    for sid in sorted(set(owed) - set(reg)):
        owe = owed[sid]
        rows.append({
            "source": sid, "strategy": None, "cadence": "unknown", "live": False,
            "run_location": "unknown", "health": "ATTENTION",
            "last_success_age_d": None, "last_attempt_age_d": None,
            "newest_obs": None, "frontier_obs": None, "newest_obs_age_d": None,
            "data_clock_age_d": None, "business_calendar": None,
            "upstream_verified": None, "n_series_tracked": 0, "n_discontinued": 0,
            "discontinued_series": [],
            "attention": [
                f"full re-derive OWED since {str(owe.get('noted_utc') or '?')[:10]} but "
                f"{sid} is NOT in registry.yaml — the debt survives de-registration; "
                f"either re-derive and clear it, or clear it deliberately with the "
                f"retirement"],
        })

    # The drain after the unit loop crashed outside any one source: a row of its own. (A source that has left the
    # registry has no drain any more, so its old crash is not shown.)
    if CSV_DRAIN_ALL in crashed:
        rows.append({
            "source": CSV_DRAIN_ALL, "strategy": None, "cadence": "unknown", "live": False,
            "run_location": "unknown", "health": "ATTENTION",
            "last_success_age_d": None, "last_attempt_age_d": None,
            "newest_obs": None, "frontier_obs": None, "newest_obs_age_d": None,
            "data_clock_age_d": None, "business_calendar": None,
            "upstream_verified": None, "n_series_tracked": 0, "n_discontinued": 0,
            "discontinued_series": [],
            "attention": [csv_drain_crash_text(crashed[CSV_DRAIN_ALL], retry_q)], "csv_drain_crash_hold": True,
        })

    # ARE THE VALUES REAL? (updater/value_check.py, run just before this in the daily job.) A source whose changed
    # files have rows without values, lost values, or nothing new for longer than its publisher's rhythm is
    # RED-VALUE. "Nobody looked" is reported apart and fails the cloud gate: it is not a good answer.
    try:
        from .value_check import apply_to_health                         # noqa: PLC0415
        value_note = apply_to_health(rows, config.STATE_DIR, now)
    except Exception as _ve:                                             # noqa: BLE001
        value_note = f"VALUE CHECK: DID NOT RUN ({type(_ve).__name__})."

    order = {"RED-SLA": 0, "RED-VALUE": 0, "RED-DATA": 1, "RED-UNRUN": 2, "ATTENTION": 3, "PENDING": 4,
             "PAUSED": 5, "ROTATING": 6, "OK": 7}
    rows.sort(key=lambda r: (order.get(r["health"], 9), r["source"]))
    summary = {}
    for r in rows:
        summary[r["health"]] = summary.get(r["health"], 0) + 1
    try:
        from .published_values import value_lines                        # noqa: PLC0415
        values = value_lines(store.db, now)
    except Exception as e:                                               # noqa: BLE001 - said, never an empty section
        values = [f"  published values: could not be read ({type(e).__name__})"]
    try:
        from .release_calendar import calendar_lines                     # noqa: PLC0415
        values += calendar_lines(store.db, now)
    except Exception as e:                                               # noqa: BLE001 - said, never an empty section
        values.append(f"  release calendars: could not be read ({type(e).__name__})")
    try:
        from .ask_again import ask_again_lines                           # noqa: PLC0415
        values += ask_again_lines(store.db, now)
    except Exception as e:                                               # noqa: BLE001 - said, never an empty section
        values.append(f"  quiet units: could not be read ({type(e).__name__})")
    return {"generated_utc": now.isoformat(timespec="seconds"),
            # stored numbers that became empty, and series without a published number: shown, no verdict changes
            "value_lines": values,
            "sla_tolerance_periods": SLA_TOLERANCE, "summary": summary, "sources": rows,
            "repeat_failures": stuck_summary, "value_check": value_note}


def gate_failures(report: dict) -> list[str]:
    """The --fail-past-2x-sla CI gate (UPDATER_BUILD_PLAN.md §5.3): live-tier
    sources in a failing state. RED-SLA / RED-DATA = past 2x SLA (job or data);
    RED-UNRUN / ATTENTION = failed or never-ran while live; PENDING = live with
    no adapter (mirrors the orchestrator's run-failure rule). Sources outside
    the rollout perimeter (`live: true` in registry.yaml) never fail the gate —
    they surface in the table but the rollout is judged only on what we have
    actually committed to keep fresh.

    A GATE MUST NOT JUDGE WHAT IT CANNOT SEE. There is one state store per location,
    and 6 live sources declare `run_location: local` (bea, cepii_gravity, comtrade,
    noaa, ons_uk, wid). The cloud never runs them, so their rows in the cloud state
    are absent or frozen by construction and the CI gate red-flagged them EVERY day
    no matter how healthy they actually were — noaa sat in the failure list purely
    for this. That is how a gate stops being read: on 2026-08-02 it had been failing
    for three days straight while not assessing anything at all (R244), and nobody
    looked, because it was always red anyway.

    So the CLOUD gate declines to judge sources that run elsewhere. The narrowing is
    one-directional on purpose: a LOCAL invocation still judges everything, because a
    human running this by hand wants the full picture and a rule that hides rows from
    them would be the same mistake in a new place. Only the automated cloud gate — the
    one whose crying wolf is what stops getting read — is narrowed.

    This is deliberately NOT silence: main() prints every source it declined to judge
    under a heading saying so, because "we cannot see this from here" is a different
    statement from "this is fine", and only one of them is true."""
    bad = ("RED-SLA", "RED-VALUE", "RED-DATA", "RED-UNRUN", "ATTENTION", "PENDING")
    # NOT YET A GATE: a row held at ATTENTION by the CSV-RETRY BACKLOG alone (csv_retry_backlog_hold) is shown in
    # the table, the summary, health.json and the digest, but does not fail this gate (CSV_RETRY_BACKLOG_DAYS). The same
    # for a crash of the csv retry drain (csv_drain_crash_hold).
    return [f"{r['health']:<10} {r['source']}" for r in report["sources"]
            if r.get("live") and r["health"] in bad and _judged_here(r)
            and not r.get("csv_retry_backlog_hold") and not r.get("csv_drain_crash_hold")]


def _crash_line(row: dict) -> str:
    """The line of the drain crash. For a paused source it is not the first one."""
    return next(t for t in row["attention"] if t.startswith("CSV RETRY DRAIN: last crash"))


def _judged_here(row: dict) -> bool:
    """False only when the CLOUD gate meets a source that runs somewhere else."""
    if execution_location() != "cloud":
        return True                      # local invocation judges everything
    return (row.get("run_location") or "cloud") == "cloud"


def execution_location() -> str:
    """Where this process runs: 'cloud' under the r2 backend (that IS the CI runner's
    configuration, AQUEDUCT_BACKEND=r2), 'local' otherwise. Used to decide which
    sources this gate is entitled to judge."""
    return "cloud" if getattr(config, "BACKEND", None) == "r2" else "local"


def unjudged_live(report: dict) -> list[str]:
    """Live sources this gate deliberately did NOT judge because they run elsewhere.
    Printed, never swallowed — see gate_failures."""
    return [f"{r['health']:<10} {r['source']:<18} runs={r.get('run_location') or 'cloud'}"
            for r in report["sources"]
            if r.get("live") and not _judged_here(r)]


# A route is DOWN once nothing on it has succeeded in this many days. Deliberately generous:
# the claim is "that machine has stopped reporting entirely", not "one source is late".
ROUTE_SILENCE_DAYS = 3.0


def route_silence(report: dict) -> "list[str]":
    """Routes that have delivered NO successful run at all lately.

    WHY THIS EXISTS. gate_failures correctly refuses to judge sources that run elsewhere —
    a gate must not pronounce on runs it cannot see. But "not judged here" plus "not judged
    anywhere else" adds up to NOT JUDGED. The workstation route is the ONLY update path for
    the cloud-infeasible sources (tools/_list_local_sources.py), `eia` among them on a DAILY cadence, and if that machine
    stops nothing in CI says so.

    WHAT THIS DOES AND DOES NOT CATCH — stated plainly, because I first wrote it believing it
    would have caught the 2026-08-02 outage and it would NOT. That day the guard loop died at
    15:16 and the local heavy pass went ~7h past due, but bis, bls, cepii_gravity and faostat
    still carried successes from the day before, so no three-day threshold could have fired.
    A short outage on a route whose pass runs every ~20h is INVISIBLE here by construction,
    and the instrument for it is the guard's own heartbeat on that machine, not this.

    What this catches is the sustained case: the machine is off, or wedged, for days, and the
    whole route stops delivering. That is the genuinely dangerous version — a 10-hour gap
    costs one deferred pass, a 10-day gap silently rots 6.7M series — and it was equally
    invisible before.

    THE CLAIM IS DIFFERENT FROM THE ONE gate_failures DECLINES TO MAKE, which is what makes it
    legitimate from the cloud. We cannot tell whether `noaa` is healthy. We CAN tell that the
    shared state store holds no successful local run in three days: a statement about the
    ROUTE, about whether that machine reports at all, not about any source on it.

    Two guards against crying wolf, since a gate that fires wrongly is one nobody reads:
      * every source on the route must be silent — one fresh success clears it, because a
        single stalled source is a SOURCE problem, judged where it runs;
      * the route must have succeeded at some point. A route where nothing has EVER succeeded
        is unconfigured, not silent, and would otherwise be permanently red from day one.
    """
    # AFTER T0 THERE IS ONE ROUTE: this machine runs every source and gate_failures judges each one by name, so no
    # route is left that "runs elsewhere". (An entry without run_location reads as the cloud's, which no longer runs.)
    if execution_location() == "local" and cutover.is_cut_over():
        return []
    now = datetime.now(timezone.utc)
    routes: dict = {}
    for r in report["sources"]:
        if not r.get("live"):
            continue
        loc = r.get("run_location") or "cloud"
        if loc == execution_location():
            continue                       # this gate judges its own route source-by-source
        routes.setdefault(loc, []).append(r)

    out = []
    for loc, rows in sorted(routes.items()):
        ages = [r.get("last_success_age_d") for r in rows]
        fresh = [a for a in ages if a is not None and a <= ROUTE_SILENCE_DAYS]
        if fresh:
            continue                       # something on that route reported recently
        seen = [a for a in ages if a is not None]
        if not seen:
            continue                       # never configured, not gone silent — see above
        newest = f"{min(seen):.1f}d ago"
        # SAY WHETHER THE MACHINE IS RUNNING. "Not one has succeeded" is true and, on its own,
        # misleading: a multi-unit source is permanently `partial` by design and partial never
        # sets last_success, so a route can be attempting every night and still read as
        # silent. Distinguishing the two costs one line and no new data — and getting it
        # wrong sent a whole investigation down the wrong path, which started from this
        # sentence and concluded the machine had stopped (R625/R629).
        attempts = [r.get("last_attempt_age_d") for r in rows]
        recent_attempts = [a for a in attempts if a is not None and a <= ROUTE_SILENCE_DAYS]
        if recent_attempts:
            colour = (f"{len(recent_attempts)} of them WERE ATTEMPTED within "
                      f"{ROUTE_SILENCE_DAYS:.0f}d (newest attempt {min(recent_attempts):.1f}d "
                      f"ago), so the route is running and those sources are not reaching a "
                      f"state that sets last_success — a different diagnosis from a stopped "
                      f"machine, and one this gate cannot resolve from here.")
        else:
            colour = ("NONE of them was even attempted in that window, so the route itself "
                      "has stopped reporting: check the machine's guard loop and its "
                      "heartbeat.")
        out.append(
            f"ROUTE '{loc}' SILENT — {len(rows)} live source(s) run there and NOT ONE has "
            f"succeeded within {ROUTE_SILENCE_DAYS:.0f}d (newest success: {newest}). "
            f"{colour}")
    return out


_KNOWN_ARGS = {"--json", "--red", "--fail-past-2x-sla", "--stuck", "--read-only"}


def stuck_cli(now=None) -> list:
    """`python -m updater.health --stuck`: the digest's section, by hand. Reads config.STATE_DB over a READ-ONLY
    connection and writes nothing (no health.json, no migration). Every failure is a line, never a traceback."""
    now = now or datetime.now(timezone.utc)
    try:
        res = repeat_failures(read_runs_readonly(config.STATE_DB), registry.load().get("sources", []),
                              discontinued_ids_or_none(), load_stuck_acks_doc(), now, gated=gated_ids_or_none())
    except Exception as e:                                                   # noqa: BLE001
        return stuck_unreadable_lines(e)
    return stuck_section_lines(res, now)


def main():
    import os
    # Refuse unknown flags LOUDLY. This module used to ignore unrecognized
    # arguments, which made `--fail-past-2x-sla` in updater-daily.yml a silent
    # exit-0 no-op — the exact silent-pass §5.3 exists to prevent. Never again.
    unknown = [a for a in sys.argv[1:] if a not in _KNOWN_ARGS]
    if unknown:
        print(f"updater.health: unknown argument(s) {unknown}; "
              f"known: {sorted(_KNOWN_ARGS)}", file=sys.stderr)
        sys.exit(2)
    if "--stuck" in sys.argv:
        for line in stuck_cli():
            print(line)
        return
    # --read-only (tools/selfhost/run_daily_gate.ps1): state.db is opened mode=ro, so the gate neither needs the writer
    # lock nor waits for a pass that holds it. health.json, this module's own file, is still written.
    report = assess(StateStore.read_only()) if "--read-only" in sys.argv else assess()
    config.ensure_dirs()
    out = os.path.join(config.STATE_DIR, "health.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if "--json" in sys.argv:
        print(json.dumps(report["summary"]))
        print(f"wrote {out}")
        return

    if report.get("value_lines"):
        print("published values and release calendars (information; no verdict changes):")
        for line in report["value_lines"]:
            print(line)
    red_only = "--red" in sys.argv
    bad = ("RED-SLA", "RED-VALUE", "RED-DATA", "RED-UNRUN", "ATTENTION")
    print(f"=== Aqueduct health  {report['generated_utc']}  ===")
    print("summary:", json.dumps(report["summary"]))
    print(f"{'HEALTH':<13} {'SOURCE':<18} {'CAD':<9} {'succ_age':>8} {'ran':>6} {'obs_age':>8}  newest_obs  notes")
    for r in report["sources"]:
        if red_only and r["health"] not in bad:
            continue
        note = ""
        _rf = [x for x in (r.get("repeat_failure") or []) if x["list"] == "stuck"]
        stuck_mark = f"STUCKx{max(x['runs'] for x in _rf)} " if _rf else ""
        if r.get("business_calendar") and r.get("data_clock_age_d") is not None:
            # obs_age is calendar days; say which calendar the verdict used, and the age it judged: business
            # days (bd), or calendar days (cd) under a calendar that publishes on weekends (every_day)
            _unit = "cd" if weekends_open(r["business_calendar"]) else "bd"
            stuck_mark += f"bcal={r['business_calendar']}:{r['data_clock_age_d']:.1f}{_unit} "
        if r["attention"]:
            note = "attn=" + ",".join(r["attention"])
        elif r["n_discontinued"]:
            note = f"{r['n_discontinued']} discontinued series (info)"
        sa = "" if r["last_success_age_d"] is None else f"{r['last_success_age_d']:.0f}d"
        oa = "" if r["newest_obs_age_d"] is None else f"{r['newest_obs_age_d']:.0f}d"
        ra = "" if r.get("last_attempt_age_d") is None else f"{r['last_attempt_age_d']:.0f}d"
        print(f"{r['health']:<13} {r['source']:<18} {r['cadence'][:8]:<9} {sa:>8} {ra:>6} {oa:>8}  "
              f"{str(r['newest_obs'] or '-'):<11} {stuck_mark}{note}")

    for line in csv_ended_lines(report["sources"]):      # with --red and in the gate step too
        print(line)

    if "--red" in sys.argv:
        n = sum(report["summary"].get(k, 0) for k in bad)
        sys.exit(1 if n else 0)

    if "--fail-past-2x-sla" in sys.argv:
        here = execution_location()
        # Print what this gate is NOT entitled to judge BEFORE its verdict, so the
        # verdict is never mistaken for a statement about those sources.
        skipped = unjudged_live(report)
        if skipped:
            print(f"\nNOT JUDGED HERE ({len(skipped)} live source(s) run elsewhere; this "
                  f"gate runs '{here}' and reads only the '{here}' state store).")
            print("  Their health below is what THIS store shows, which for a source that "
                  "runs elsewhere is stale or absent by construction —")
            print("  it is not evidence about them. They must be judged where they run.")
            for line in skipped:
                print(f"  {line}")
        # ...but "we cannot judge those sources" must not become "we have nothing to say about
        # that machine". A route that has gone completely silent is a fact THIS gate can
        # establish from the shared state, and it is the failure that hid a ten-hour
        # workstation outage on 2026-08-02 (see route_silence).
        silent = route_silence(report)
        for line in silent:
            print(f"\n{line}")
        drain = [r for r in report["sources"] if r.get("csv_drain_crash_hold")]
        if drain:
            print(f"\nCSV RETRY DRAIN, A CRASH ({len(drain)} row(s) held at ATTENTION; shown, NOT gated):")
            for r in drain:
                print(f"  {r['source']:<36} {_crash_line(r)}")
        fails = gate_failures(report)
        ndh = [r for r in report["sources"] if r.get("no_data_hold")]
        if ndh:
            print(f"\nCATALOGUED WITHOUT DATA ({len(ndh)} source(s), live or not: ATTENTION until a person decides):")
            for r in ndh:
                print(f"  {r['source']:<36} {r['no_data_hold']['text']}")
        if report.get("value_check"):
            print(f"\n{report['value_check']}")
            from core import cutover                                 # noqa: PLC0415
            if here == "cloud" or cutover.is_cut_over():             # after the move there is no cloud run
                fails.append("NO-VALUES-VERDICT  the value check (line above)")
        held = [r for r in report["sources"] if r.get("csv_retry_backlog_hold")]
        if held:
            print(f"\nCSV-RETRY BACKLOG ({len(held)} source(s) held at ATTENTION by it alone; shown, NOT gated yet):")
            for r in held:
                print(f"  {r['source']:<36} {(r.get('attention') or ['?'])[0]}")
        kfh = [r for r in report["sources"] if r.get("key_form_hold")]
        if kfh:
            print(f"\nKEY FORM HOLD ({len(kfh)} source(s), live or not: ATTENTION until a person decides):")
            for r in kfh:
                print(f"  {r['source']:<36} {r['key_form_hold']['text']}")
        if fails:
            print(f"\nHEALTH GATE FAILED: {len(fails)} live-tier source(s) "
                  f"unhealthy (§5.3 — red run, GH notification):")
            for line in fails:
                print(f"  {line}")
        elif silent:
            print(f"\nHEALTH GATE FAILED: no '{here}' source is past its SLA, but "
                  f"{len(silent)} route(s) have stopped reporting entirely (above).")
        else:
            print(f"\nhealth gate OK: no live-tier '{here}' source past its SLA, "
                  f"and every other route is still reporting")
        sys.exit(1 if (fails or silent) else 0)


if __name__ == "__main__":
    main()
