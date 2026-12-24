"""The orchestrator: due-check -> change-detect -> dispatch -> record state.

Drives every registry unit through its strategy, honoring leases (no double-runs),
the Transient/Definitive failure contract, and the first-pass protection (never
touch the 3 in-flight backfill jobs or their data). A unit is marked `ok` only
after its strategy reports a successful atomic publish.

Honesty additions per UPDATER_BUILD_PLAN.md §1.3/§5:
- the registry is validated against the MEASURED `config.EXPECTED_SOURCE_COUNT`
  (see updater/REGISTRY_RECONCILIATION.md) — a shrunken/bloated registry refuses
  to run rather than silently managing the wrong universe;
- a source with no runnable adapter gets an explicit PENDING line, and if the
  source is in the live tier (`live: true` in registry.yaml — a data flag, never
  a Python source list) the whole run FAILS: no silent skips inside the rollout
  perimeter (§5.3);
- contract step 5 (§5.7): after a successful merge the changed series' CSVs are
  re-derived in the same run; a CSV failure never crashes or rolls back the data
  publish — the run is demoted to `partial` and the series ids are recorded in
  the `csv_retry_queue` state table.
"""
from __future__ import annotations
import math
import os
import sys
import time

from . import answers
from . import ask_again
from . import blob as _store_files
from . import config
from . import merge
from . import pass_plan
from . import registry
from . import release_calendar
from . import unrecorded
from .state import CSV_DRAIN_ALL, StateStore, now_utc
from .strategies import get as get_strategy
from .strategies.base import DATE_TAIL, NO_STAMP, PROBE_NOTE, stamp_token
from .strategies.fetchers import get as get_fetcher
from .strategies.fetchers import implemented as fetcher_implemented
from .strategies.fetchers._common import CURSOR_CAP, begin_cursor_report, cursors_dropped, sane_since
from .error_text import no_request_query
from . import revisions
from .merge import begin_change_report, change_report
from .errors import TransientError, DefinitiveError
from core import coverage_dates
from core.csv_limit import FETCH_FIELD_LIMIT as _FETCH_FIELD_LIMIT
from core.csv_limit import field_size_limit as _csv_field_size_limit

# The csv field-size limit every fetcher's probe and fetch runs under. Until 2026-11-25 six modules set
# csv.field_size_limit() when IMPORTED, so in one updater process every fetcher that ran after the
# abs or bis fetcher was imported (both import their ingester at module level, and _has_adapter()
# imports each unit's fetcher as the run reaches it) parsed under this value - but only by import
# order, and the statcan fetcher's lazy import of jobs/ingest_statcan.py set it back to 1 << 24 for
# every fetcher after it. Scoping it around detect_change() and run() keeps that ability for every
# fetcher and makes it deterministic, without changing any other reader in the process
# (core/csv_limit.py). jobs/ingest_statcan.py keeps its own 16 MiB refusal inside this scope
# (_capped_rows). The CSV derive and the leftover drain run OUTSIDE it, at the default 131072: the served
# CSV cells they read are obs_date and value, far below that.
FETCH_CSV_FIELD_LIMIT = _FETCH_FIELD_LIMIT    # min(sys.maxsize, 2_147_483_647)

# In-flight first-pass backfills — NEVER touched by updates. These are the
# clean_full/<dir> names the running jobs write to (cbs_nl and gus_dbw; the relay-era
# ISTAT re-pull that once sat here went with the relay). We match on BOTH
# source_id and the unit's output directory so a registry source that maps onto
# one of these dirs can never slip through (the source_id alone was brittle).
# wid was pinned here on 2026-07-29 while its 2.47M-CSV derive ran — a CI re-fetch
# would have republished wid.parquet underneath it and left every remaining CSV derived
# from a superseded copy (the fao_oa failure: files present, dates identical, values
# stale). REMOVED the same day, once the derive completed and was verified
# (catalog 2,465,197 == R2 CSVs 2,465,197, missing 0).
#
# Leaving it pinned would have been its own bug, and a quiet one: wid is now the
# library's largest SERVED source, and a protected source is never attempted, so it
# would sit live and frozen forever while the health gate reported RED-UNRUN and
# nothing looked broken. A protection that outlives the operation it protects becomes
# the outage.
FIRSTPASS_DIRS = {"cbs_nl", "gus_dbw"}

# A unit whose recent runs all finish inside this is "cheap" and rides the fast lane.
FAST_LANE_SECONDS = 120.0


# The single cheap/expensive split proved insufficient on 2026-08-18: the expensive band
# had grown to 118 sources / ~4,471 min of MAX-estimated work rotating through ~217 min of
# post-cheap budget — a 20+ day rotation — so five DAILY sources (boc, defillama,
# fed_board, gleif, riksbank) went 12 days unattempted and RED-SLA'd run 32170878196.
# Inside one flat band a 3.5-min daily waited behind oecd's 6.8 hours. The ladder keeps
# the original guarantee (cheap first) and adds graded rotation: the 120-600s rung
# (~173 min total) still drains most days, and a mega-giant can never queue ahead of a
# mid-cost source no matter how stale it gets.
BAND_LADDER_SECONDS = (600.0, 3600.0)   # rungs above fast_lane_seconds


def order_units(units, costs, staleness_key, fast_lane_seconds=FAST_LANE_SECONDS):
    """Run order: COST-BAND LADDER first, staleness within the band.

    Module-level and pure so the scheduling rule can be tested directly. A test that
    re-implements the ordering proves only that the test agrees with itself — the property
    being asserted is about what the RUN does, so the run and the test must call the same
    function (R249: match the tool to the claim).

    `costs` maps source_id -> estimated seconds; a source ABSENT from it has never run and
    sorts into the cheap band, so it keeps absolute priority for its first turn.
    """
    def band(unit):
        # registry `desktop_lane: last` (review AR-467): after EVERY band, so the unit is admitted only once
        # every other unit of the pass has run or been judged. Staleness still orders within it.
        if _giant_lane_last(unit):
            return len(BAND_LADDER_SECONDS) + 2
        est = costs.get(unit.source_id)
        if est is None or est < fast_lane_seconds:
            return 0
        for i, ceiling in enumerate(BAND_LADDER_SECONDS):
            if est < ceiling:
                return i + 1
        return len(BAND_LADDER_SECONDS) + 1
    return sorted(units, key=lambda u: (band(u), staleness_key(u)))


CADENCE_DAYS = {"daily": 1.0, "weekly": 7.0, "monthly": 30.0,
                "quarterly": 91.0, "annual": 365.0}


def overdue_key(last_utc, cadence, now_utc):
    """Ascending sort key: most CADENCE-OVERDUE first; never-run first of all.

    Absolute age was the second half of the 2026-08-18 starvation: a 10-day-stale ANNUAL
    fao source (weeks from due) outranked a 5-day-stale DAILY boc (5x past cadence) inside
    the same band. Normalizing age by cadence makes the rotation serve the source most in
    violation of its own promise. Unknown cadence counts as monthly — the registry default.
    """
    if not last_utc:
        return float("-inf")
    try:
        from datetime import datetime
        age_days = (datetime.fromisoformat(str(now_utc)) -
                    datetime.fromisoformat(str(last_utc))).total_seconds() / 86400.0
    except (ValueError, TypeError):
        return float("-inf")   # unparseable = treat as never-run, give it a turn
    days = CADENCE_DAYS.get(str(cadence or "").strip().lower(), 30.0)
    return -(age_days / days)


def order_cadence(unit):
    """The cadence run_once's order key passes to overdue_key for `unit` - the ONE place that choice is made.

    tools/measure_ci_lag.py replays the production order through this same function: the replay passed
    `u.cadence` while run_once read `unit.config`, so it modelled an order production never ran (review AR-421).
    registry.to_units puts the cadence on Unit.cadence, never in config, so today this returns None for every
    registry unit and the order is by age alone (overdue_key's monthly default). Changing that is a policy
    decision (draft PR #218), made here and replayed before it ships."""
    return (unit.config or {}).get("cadence")


def last_turn_utc(state_row, last_kill_utc):
    """When this unit last HAD A TURN, for ordering: the later of its state stamp and its last kill.

    A HARD-STOPPED ATTEMPT IS STILL A TURN (2026-09-17). The staleness clock read
    `last_success_utc or last_attempt_utc` from unit_state, and a unit killed by the desktop pass's
    wall clock writes neither - the process dies before finalize - so its clock never moved. A
    giant that cannot finish inside one pass therefore sorted MORE overdue after every kill and
    led its band forever: unctad_tradefoodcatbyproc was killed on 2026-09-02, 09-14, 09-15 and
    09-17 with its key still reading its 2026-08-17 attempt, while statcan, census, eia, oecd and
    five other giants queued behind it and were never admitted. The kill IS recorded, as a
    `killed_external` row in `runs` (tools/record_killed_unit.py), and that row is the attempt.

    ORDERING ONLY. Nothing here stamps unit_state, admits or refuses a unit, or reads a duration:
    is_due's partial-retry clock and health.py still read last_attempt_utc exactly as before, so
    this cannot re-open R639 (a kill rule that stamps and runs away) or R684 (an admission change)
    and does not trust a censored kill duration (R625).

    AN ATTEMPT IS A TURN TOO (2026-11-06, plan item B2). The state stamp is the LATER of
    `last_success_utc` and `last_attempt_utc`. It used to be `last_success_utc`, falling back to
    `last_attempt_utc`, so a unit whose passes end `partial` (which never stamps last_success, R231)
    kept its OLD success as its key and led its band on every pass: istat (success 2026-07-14,
    partial ever since) and bea (success 2026-09-16) took 7,469 s + 5,496 s of the 223-min desktop
    pass of 2026-11-05, while census (no success, attempted 2026-10-27) was BUDGET SKIP in every pass
    after it. Review AR-421's 60-day replay of main's real order (2026-08-29..10-28) measured the
    trade: istat held the first long turn in 32 of 45 passes under the old stamp and 3 of 46 under
    this one; 6 local units never finished under the old stamp, 2 under this one. The kill still
    takes over only while it is the latest of the stamps. Every input can only make a unit's OWN key
    later; that is all "never earlier" means. Relative to other units the order can move either way:
    a unit whose key did not move sorts AHEAD of units whose keys moved back (census ahead of istat).
    An attempt dated in the FUTURE is ignored here, exactly as a future kill is below.

    Unparseable values are ignored in favour of the other, so a malformed kill row can never make a
    unit look MORE overdue than its state says; if neither parses, the state value is returned
    unchanged for overdue_key to judge. An offset-less stamp is read as UTC - every writer here uses
    UTC - because comparing a naive datetime with an aware one RAISES, and one hand-written row
    would otherwise abort the whole pass (review of PR #37).
    """
    from datetime import datetime, timezone

    def _parse(v):
        d = datetime.fromisoformat(str(v))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)

    def _ok(v):
        try:
            return _parse(v)
        except (ValueError, TypeError):
            return None

    _succ = (state_row or {}).get("last_success_utc")
    _att = (state_row or {}).get("last_attempt_utc")
    last = _succ or _att
    if _succ and _att:
        _sd, _ad = _ok(_succ), _ok(_att)
        # the later of the two; an unreadable one yields to a readable one; both unreadable: as before. A future
        # attempt is not a turn that happened, and taken at face value it would bury the unit (the kill rule below).
        if _ad is not None and (_sd is None or _ad > _sd) and _ad <= datetime.now(timezone.utc):
            last = _att
    if not last_kill_utc:
        return last
    try:
        k = _parse(last_kill_utc)
    except (ValueError, TypeError):
        return last
    # A kill dated in the FUTURE cannot be a turn that happened; taken at face value it would bury the unit (a 2099
    # row gave key +880). Ignore it rather than trust it (review of PR #37).
    if k > datetime.now(timezone.utc):
        return last
    if not last:
        return last_kill_utc
    try:
        s = _parse(last)
    except (ValueError, TypeError):
        return last_kill_utc
    return last_kill_utc if k > s else last


def _protected(unit) -> bool:
    """Protected in-flight backfill. Announced, never silent — see below."""
    if unit.source_id in FIRSTPASS_DIRS:
        return True
    for p in (unit.out_paths or []):
        if os.path.basename(str(p).rstrip("/\\")) in FIRSTPASS_DIRS:
            return True
    return False


def _giant_lane_skip(unit, sources, scheduled) -> bool:
    """Is this a `desktop_lane: skip` unit in a SCHEDULED pass? Then it is skipped, announced, never silent.

    A MITIGATION, not the fix (R683 rule 3), and it partly reverses the R1838 reserve-decay design for the
    units it names: the decay re-admits a giant ~7 days after a kill, at the head of a pass, where it is
    killed again - about one lost pass per giant every 1-2 weeks. The flag stops that for the units MEASURED
    as unable to finish (review AR-467): unctad_tradefoodprocbycat and unctad_tradefoodcatbyproc run
    make(ds, source)'s windowless whole-release update with no Deadline, and their kills (10-03, 10-11, 11-06)
    wrote no spill chunk, so each turn is a lost pass with zero progress. unctad_biotrademerch was `desktop_lane:
    last` from 2026-11-10 and is `skip` since 2026-11-30: no turn ever finished (killed again 2026-11-29 at the
    hard stop after 527.8 min) and the publisher's release is still the one its store holds (its registry entry
    has the evidence). Each flagged entry carries desktop_lane_exit (owner + exit condition; registry.validate refuses it absent).

    THE SCHEDULED PASS IS NAMED BY THE CALLER, not inferred from --source: run_local_heavy.ps1 passes every
    routed source as --source on its nightly pass too, so "an explicit --source" cannot tell that pass from
    a manual one. The ps1 adds --scheduled when it was not given -Only; a run with no --source at all is
    scheduled by definition. So the unit still runs on `run_local_heavy.ps1 -Only <sid>` and on a bare
    `python -m updater.run --source <sid>`."""
    if (unit.config or {}).get("desktop_lane") != "skip":
        return False
    return bool(scheduled) or not sources


def _release_orphan_leases(store) -> list:
    """Drop the leases of updater processes that are gone, and return their keys. ONLY for a desktop pass after T0: this
    process holds the machine's one writer lock then, so no other updater can be running, and a lease of another one
    (`orch-<pid>`) belongs to a process that was stopped or cut. Without this a unit that was open at a power cut stays
    LOCKED for its whole TTL (2 h to 48 h), also for the new process that T0 plan B39 starts a few minutes later."""
    gone = [x["key"] for x in store.held_leases() if str(x["owner"]).startswith("orch-") and x["owner"] != OWNER]
    for key in gone:
        store.release_lease(key)
        print(f"[orchestrator] released the lease of {key}: its process is gone (this one holds the writer lock)", flush=True)
    return gone


def _giant_lane_last(unit) -> bool:
    """A `desktop_lane: last` unit: order_units sorts it after every other unit (see order_units)."""
    return (getattr(unit, "config", None) or {}).get("desktop_lane") == "last"


# Per-process owner token so leases are genuinely exclusive across runners.
OWNER = f"orch-{os.getpid()}"

# Lease TTL scaled to how long a unit may legitimately run, so a slow large/giant
# pull can't have its lease expire mid-run and let a second runner in.
_TTL_BY_COST = {"fast": 7200, "medium": 7200, "large": 43200, "giant": 172800}


def _repr_of(e) -> str:
    """repr(e) for an error record - or the class name when the exception's own __repr__ raises. Review
    AR-265b: `repr(e)` stood unguarded in the change probe's and the fetch's catch-all branches of run_once,
    so such an exception left the loop from inside the handler whose job is that the loop goes on. Those two
    use this. NOT covered (review AR-271): run_once has two more `except Exception` handlers - the
    fetcher-import check and the lock bookkeeping print - that still write a bare repr."""
    try:
        return no_request_query(repr(e))
    except Exception:  # noqa: BLE001 - the record is still written; a KeyboardInterrupt or SystemExit passes through
        return f"<{type(e).__name__}: its repr raised>"


def _with_probe_note(note, strat):
    """The runs-row note of a FULL pass of a probe strategy, with the pre-run probe token appended as a
    non-failure segment: "probe note: <token>" ("none" when the probe could not tell).

    SHADOW EVIDENCE (2026-11-19). The probe strategies may store a probe only for a fetcher admitted by
    STAMP_PROBE (strategies/base.py), and admission needs evidence that every pass which added or revised
    rows coincided with a moved token (R1154). This note is that evidence, one per full pass, on the runs row
    only (never unit_state.last_error). health strips it before any gate, alarm or digest reads a note
    (base.NON_FAILURE_NOTES, health.read_runs). Other strategies (no probe: no `_cur`) get the note
    unchanged."""
    if not hasattr(strat, "_cur"):
        return note
    cur = getattr(strat, "_cur", None)
    tok = "none" if cur is None else str(cur).replace("; ", ";")[:120]
    return "; ".join(x for x in (note, f"{PROBE_NOTE} {tok}") if x)


def _clip_err(msg, limit: int = 1400) -> str:
    """Bound an error string WITHOUT silently defeating the offender list inside it.

    Errors were stored as `str(e)[:300]`. That cap is right in spirit — an unbounded error
    goes into state.db, which is pulled and pushed on EVERY run — but 300 chars is below the
    length of the messages the fetchers deliberately build. finalize() names the sub-units
    that failed precisely so a finding is actionable without a bisect (see Tally.structural_ids),
    and the cap was cutting that list off mid-token:

        hagstofa: 7/1096 sub-unit(s) returned 200 but parsed 0 rows ... [kosningar/.../KOS03190.px,
        kosningar/.../KOS03190a.px, manntal/2011/1manntalfjolsk/CEN01560.px, manntal/2011/1manntalf

    Four of seven offenders, the fourth unusable. The prefix alone is ~135 characters, so any
    source whose unit ids are paths loses most of its list. The naming fix and the truncation
    were each reasonable alone and cancelled each other out.

    Two changes: a limit that fits a real offender list, and truncation that ANNOUNCES itself
    and lands on a separator, so a reader can tell "these are the 4 that failed" from "these
    are 4 of 7 and the rest were cut". A silent clip reads as completeness.
    """
    s = str(msg)
    if len(s) <= limit:
        return s
    cut = s[:limit]
    i = cut.rfind(", ")
    if i > limit * 0.5:          # end on a whole element when one is close enough
        cut = cut[:i]
    return f"{cut} …[truncated, {len(s) - len(cut)} more chars]"


def _ttl(unit) -> int:
    return _TTL_BY_COST.get((unit.config or {}).get("refresh_cost"), 7200)


# HARD PER-SOURCE WALL CLOCK. AQUEDUCT_UNIT_TIMEOUT_MIN, 0 disables.
#
# The whole-run budget is checked BETWEEN units, so it cannot bound a unit that never returns.
# Measured 2026-07-31: ssb ran 2h31m inside one update() and took GitHub's 300-minute ceiling
# with it - the run was killed, "RUN BUDGET" never printed, and the graceful stop (finish what
# we started, push state, name what we skipped) never happened. Per-source Deadlines fix the
# fetchers that cooperate; only 18 of 107 live cloud sources have one, and a fetcher making a
# single blocking call (imf _direct's one ing.pull) has nothing to check a Deadline between.
#
# SIGALRM, not a thread. Injecting an exception across threads needs ctypes and cannot
# interrupt a blocking C call; SIGALRM is the standard tool and lands in the main thread as a
# normal Python exception, so the existing `except Exception` records it transient and the run
# CONTINUES to the next source. Interrupting is safe for data because merge_and_write publishes
# through write_table_atomic - a half-written store is not reachable.
#
# POSIX only. signal.setitimer does not exist on Windows, where this is a no-op by design: the
# ceiling being defended is GitHub's, and the workstation job runs with a 2,880-minute budget
# and no hard kill. Never silently: _unit_timeout says which platform it is on the first call.
_TIMEOUT_WARNED = False


class UnitTimeout(Exception):
    """One source exceeded its hard wall clock. Deliberately an Exception, not BaseException:
    it must be caught by the unit handler and demote THAT source, never abort the run."""


# SET BY THE ALARM ITSELF, BEFORE IT RAISES (2026-09-14). A native library can swallow the
# exception the handler raises and hand back its own: DuckDB, interrupted mid-query by the
# SIGALRM handler, reports RuntimeError('Query interrupted') instead of UnitTimeout (measured in
# the eurostat bounded-merge review). Code that must not book the hard limit as an ordinary
# failure - _giant's per-flow handlers - reads this flag instead of trusting the exception type.
# Reset whenever a unit's alarm is armed or disarmed.
UNIT_TIMEOUT_FIRED = False

# SET BY A FETCHER THAT STOPS AT THE LIMIT AND RETURNS ITS WORK. _giant.run_giant catches the limit
# for a caller that reports its changed flows, ends its sweep and returns `partial` with the flows it
# had merged, so their CSVs are derived in the same pass. The unit then ends without a UnitTimeout,
# and __exit__ below would say the raise was swallowed. With this flag it says what happened.
# Reset whenever a unit's alarm is armed or disarmed.
UNIT_TIMEOUT_ANSWERED = False

# DEFERRED DELIVERY (review R1262). SIGALRM is process-wide: when the main thread blocks it, the kernel hands it to
# another thread, CPython's C handler still trips the eval breaker, and the Python handler runs on the main thread at
# its next check - INSIDE concurrent.futures.wait's lock-taking __enter__ as before; the process then hangs at exit
# (measured in WSL). So derive does not mask the signal: while its main thread is inside one wait slice it sets
# _DEFER_ALARM, the handler only RECORDS the trip in _ALARM_PENDING, and derive raises it the moment wait() returns
# (within one 1 s slice). Both are reset whenever a unit's alarm is armed or disarmed.
_DEFER_ALARM = False
_ALARM_PENDING = None


def _deliver_alarm(key: str, minutes: float) -> None:
    """The SIGALRM handler's body: flag the timeout, then raise it - or, inside a deferred window, hold it."""
    global UNIT_TIMEOUT_FIRED, _ALARM_PENDING
    UNIT_TIMEOUT_FIRED = True                # before raising: see the flag's note above
    if _HOOK_BUSY or _in_fence_hook() or isinstance(sys.exc_info()[1], UnitTimeout):
        # A UnitTimeout is ALREADY propagating (raised by an earlier delivery, or by a flag poller such as
        # dst._fence_check): a second one would only cut its cleanup short - a _giant checkpoint, a rotation save,
        # derive's derive_partial bookkeeping (review R1301, measured). Hold this one - and re-arm: one that is
        # really propagating leaves the unit and __exit__ disarms the timer; one that an `except Exception` then
        # swallows is delivered on the next fire (review AR-174 r2, the held-then-swallowed case).
        #
        # _HOOK_BUSY / _in_fence_hook() (2026-10-02): this delivery landed INSIDE the unraisable hook that
        # re-armed it. A raise there has nowhere to go: inside the hook's print, or inside _rearm's own
        # `except Exception` right after setitimer, it was caught and lost with no second re-arm; anywhere else
        # in the hook CPython drops it ("Exception ignored in sys.unraisablehook"). It needs only a stall longer
        # than _REFIRE_S at one of those points - a slow print, a slow thread start - and a whole-suite run on a
        # busy machine showed the loss once (review AR-205 reproduced both routes on the old code). So it is
        # held, and re-armed, until the hook has returned. The frame check covers the hook's first instructions
        # and any frame below the hook on THIS stack (its print, _rearm, a forwarded previous hook); only the
        # flag reaches across threads.
        if _ARMED_DEADLINE is not None:
            _ARMED_DEADLINE._rearm()
        return
    exc = UnitTimeout(f"{key} exceeded its {minutes:.0f}-minute hard limit and was "
                      f"interrupted; existing data untouched, recorded as transient_fail (due again "
                      f"at the next run unless its last success is younger than its cadence)")
    if _DEFER_ALARM:
        _ALARM_PENDING = exc
        return
    raise exc


def _unit_timeout_min() -> float:
    try:
        return float(os.environ.get("AQUEDUCT_UNIT_TIMEOUT_MIN", "45"))
    except ValueError:
        return 45.0


_DECLARED_RESERVE_CAP_MIN = 90.0   # a declared reserve never exceeds the default worst case (2 x 45 min)
WINDOW_STOP_WARN_STREAK = 5   # consecutive no-progress window stops before the pass prints a WARNING


def _window_stop_no_progress(unit, res) -> bool:
    """Is this Result a window stop made before ANY durable progress, by a unit that declares window_stop?

    Only a `partial` whose fetcher says window_stop == "none" qualifies, and anything the orchestrator would
    act on overrides the flag (fail toward recording): series cursors, a non-empty changed set, merged rows,
    or a full-rederive flag. `obs` is NOT evidence - most fetchers put the store's total there."""
    if (unit.config or {}).get("window_stop") is not True:
        return False
    if getattr(res, "window_stop", None) != "none" or res.status != "partial":
        return False
    if res.series_cursors or getattr(res, "changed_keys", None) or getattr(res, "cursor_cap_hit", None):
        return False
    mr = getattr(res, "merged_rows", None)
    return not (isinstance(mr, int) and mr > 0)


WINDOW_STOP_WARN_MINUTES = 90.0  # ... or their summed minutes (one full window): a cut slice can spend it all


def _window_stop_streak(store, unit) -> tuple:
    """(count, minutes) of this unit's `window_stopped` runs since its last other runs row
    (StateStore.window_stop_streak). (0, 0.0) when it cannot be read - visibility only, never a decision."""
    try:
        return store.window_stop_streak(unit.source_id, unit.unit_id)
    except Exception:                                              # noqa: BLE001 - visibility only
        return 0, 0.0


def declared_last_turn_utc(state_row, last_kill_utc, last_window_stop_utc):
    """When a WINDOW-STOPPABLE unit (registry window_stop: true) last had a turn, for ORDERING only: the latest
    of last_turn_utc's answer, its last_attempt_utc and its newest `window_stopped` run.

    last_turn_utc keyed on last_success when one existed, so a unit with an old success whose passes window-stop
    (partial, progress or not) never moved its key and led its band for ever - review AR-415's wedge: such a
    unit was admitted in 5 of 5 short passes while a wid-like unit and a never-success unit got none. Since
    2026-11-06 (B2) last_turn_utc already takes the later of success and attempt for EVERY unit; what this
    function still adds is the newest `window_stopped` run, which only a declared unit writes. Every
    window stop moves this key: a progressing stop stamps last_attempt (partial), and a no-progress stop
    writes the window_stopped row. So the declared units rotate. It is never EARLIER than last_turn_utc (it
    only adds stamps to a max), so it can only move a unit BACK in the order, never ahead of an undeclared
    unit it would have followed. is_due and health never read it. Unparseable stamps are ignored."""
    from datetime import datetime, timezone
    base = last_turn_utc(state_row, last_kill_utc)

    def _p(s):
        if not s:
            return None
        try:
            d = datetime.fromisoformat(str(s))
        except (ValueError, TypeError):
            return None
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    best, best_d = base, _p(base)
    for cand in ((state_row or {}).get("last_attempt_utc"), last_window_stop_utc):
        d = _p(cand)
        if d is not None and (best_d is None or d > best_d):
            best, best_d = cand, d
    return best


def _window_stop_reserve(unit):
    """The start gate's reserve for a WINDOW-STOPPABLE unit: (minutes, None), or (None, why) when the unit
    declares window_stop but its reserve cannot be read, or (None, None) when it does not declare it.

    THE DECLARATION is the registry key `window_stop: true` (validated boolean, carried in unit.config by
    registry.to_units), and it is honoured only together with the fetcher's own
    window_admission_reserve_min(). A declared unit's fetcher reads _RUN_DEADLINE_TS and stops at the run
    ceiling on its own, keeping its work for a later pass; so the question the gate asks of it is not "can
    it FINISH?" (the 90-min worst case, or 3 x its estimate) but "is there time for it to STOP CLEANLY AND
    HAND OVER?" - its margin floor plus the merge or assembly reserve it keeps before the ceiling, which only
    the fetcher knows. With less than that it could only stop at once (or, on a replay-only unctad pass,
    assemble past the ceiling), so its own figure is the reserve, exactly.

    FAILS CLOSED: a declared unit whose fetcher will not import, lacks the function, raises, or returns
    anything but a finite number >= 0 keeps today's reserve (the larger one) and the gate says why. An
    undeclared unit never imports anything here, so its admission is untouched. The set of declared sources
    and the fetchers exposing the function are pinned to each other by tests/test_admit_window_stoppable.py.
    """
    if (unit.config or {}).get("window_stop") is not True:
        return None, None
    import math
    try:
        from .strategies import fetchers as _fetchers
        fn = getattr(_fetchers.get(unit.source_id), "window_admission_reserve_min", None)
        if not callable(fn):
            return None, "declares window_stop but its fetcher has no window_admission_reserve_min()"
        v = fn()
    except Exception as e:                                         # noqa: BLE001 - fail closed, say why
        return None, f"window_admission_reserve_min() failed: {e!r}"
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
        return None, f"window_admission_reserve_min() returned {v!r}, not a finite number >= 0"
    return float(v), None


def order_last_turn(unit, state_row, last_kill_utc, last_window_stop_utc):
    """The stamp run_once's order key sorts `unit` by - the ONE place the declared/undeclared choice is made.

    A unit that declares window_stop (registry `window_stop: true`) sorts by declared_last_turn_utc, every other
    unit by last_turn_utc. tools/measure_ci_lag.py's starvation replay calls this same function, so the replay
    cannot order a declared unit by a key production does not use (review of PR #215: the replay kept
    last_turn_utc for every unit). Moved out of run_once's _staleness unchanged."""
    if (unit.config or {}).get("window_stop") is True:
        # Declared window-stoppable units ROTATE: every window stop moves the key back (review AR-415 C).
        return declared_last_turn_utc(state_row, last_kill_utc, last_window_stop_utc)
    return last_turn_utc(state_row, last_kill_utc)


def hard_timeout_available() -> bool:
    """Can the per-unit SIGALRM cut a unit on this platform? False on Windows (no signal.setitimer): the
    workstation pass. One function, so a test pins the platform it models instead of inheriting the machine's."""
    import signal as _sig
    return hasattr(_sig, "setitimer")


# The workstation reserve's EXTRA over the normal reserve falls linearly to 0 over this many days since the unit's last
# turn (review AR-450 round 2, R1838): without it a unit whose newest real run is longer than every pass is never
# admitted again (unctad_tradefoodprocbycat: 224.3 min against a longest recent pass of 223), and each kill raises the
# figure. 60 days: after two months of waiting a unit reserves exactly what main reserves, so it is admitted by the
# first pass that gives it the normal reserve. CHOSEN from AR-450's replay sweep of 7, 14, 21, 30 and 60 days (PR #241):
# fewest hard stops of the decays; the owner picks between this and the band-head rule (PR #241 head).
RESERVE_DECAY_DAYS = 60.0


def age_days(stamp, now_utc_iso) -> float | None:
    """Days from `stamp` to `now_utc_iso` (both ISO; offset-less read as UTC), or None when either is unreadable."""
    from datetime import datetime, timezone

    def _p(v):
        d = datetime.fromisoformat(str(v))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    if not stamp:
        return None
    try:
        return max(0.0, (_p(now_utc_iso) - _p(stamp)).total_seconds() / 86400.0)
    except (ValueError, TypeError):
        return None


def admission_reserve(unit, est_s, unit_timeout_min=None, last_real_s=None, hard_timeout=None, waited_days=None):
    """The start gate's reserve for `unit`: (need_min, basis, declared_min, why_not_declared).

    est_s is the unit's run_cost_estimate (None = never run). unit_timeout_min defaults to _unit_timeout_min();
    tools/measure_ci_lag.py's replay passes its own (the 45-min default). declared_min / why_not_declared are
    _window_stop_reserve's answer, returned so run_once can print what it printed before. Moved out of
    run_once's unit loop unchanged, so the replay reserves exactly what production reserves (review of PR #215:
    the replay kept the old 90-min rule for the declared units).

    NO HARD TIMEOUT, NO STOP (2026-11-06). The 2 x timeout cap assumes the per-unit SIGALRM can cut a unit at
    unit_timeout_min. Where it cannot (hard_timeout False: Windows has no setitimer, so the workstation pass), a
    unit that does NOT declare window_stop runs until it ends or the ps1 hard stop kills it, and a kill loses the
    rest of the pass. So such a unit also reserves its LATEST REAL RUN (last_real_s: StateStore.last_real_duration,
    the newest ok/no_change/partial/killed_external duration - not the MAX of five, which kept eia's one 70,234 s
    outlier and locked it out, R1709). A kill row is censored, so for a killed unit this is a LOWER bound and it
    rises with each kill. Measured with review AR-450's replay (tools/measure_ci_lag.py replay61, schedule
    until-2026-11-04, 60 d, 'today' MinH 20 D3 8 W off x1), together with the last_turn_utc rotation and four more
    unctad window_stop declarations: hard stops 8 -> 3 and owed minutes at the end 1,650.8 -> 1,144.9 against main.
    AR-450's simpler pass simulation still shows more hard stops than main (PR #241 body); hard_timeout None reads
    the platform (signal.setitimer); True (POSIX, the cloud) leaves every reserve exactly as before. A declared
    unit keeps its declared figure. last_real_s None (never run) keeps the never-run worst case."""
    if hard_timeout is None:
        hard_timeout = hard_timeout_available()
    need, basis, ws_min, ws_bad = _admission_reserve_base(unit, est_s, unit_timeout_min)
    if (not hard_timeout and ws_min is None and last_real_s is not None and need > 0
            and last_real_s / 60.0 > need):
        # DECAY (AR-450 round 2): the extra falls to 0 over RESERVE_DECAY_DAYS since the unit's last turn. An UNKNOWN
        # wait (None: no readable turn stamp) takes the normal reserve - main's - so an unreadable stamp can never
        # bring the lock-out back.
        factor = 0.0 if waited_days is None else max(0.0, 1.0 - waited_days / RESERVE_DECAY_DAYS)
        decayed = need + (last_real_s / 60.0 - need) * factor
        if decayed > need:
            return (decayed,
                    "its latest real run: no hard timeout on this platform and no window_stop, so it cannot be cut "
                    f"(falling to the normal reserve over {RESERVE_DECAY_DAYS:g} days of waiting)",
                    ws_min, ws_bad)
    return need, basis, ws_min, ws_bad


def _admission_reserve_base(unit, est_s, unit_timeout_min=None):
    """admission_reserve's rule before 2026-11-06, unchanged (see admission_reserve)."""
    _worst_min = 2 * (_unit_timeout_min() if unit_timeout_min is None else unit_timeout_min)
    # WINDOW-STOPPABLE units (registry window_stop: true) reserve what THEY need to stop cleanly and hand
    # over, declared by their fetcher (_window_stop_reserve). Every other unit takes the branches below,
    # unchanged, and so does a declared unit whose reserve cannot be read (fail closed, announced).
    _ws_min, _ws_bad = _window_stop_reserve(unit)
    _basis = "worst case, not an estimate"
    if _ws_min is not None:
        # The declared figure WINS whenever the unit timeout is enabled - even a short one: with
        # AQUEDUCT_UNIT_TIMEOUT_MIN=10 the worst case is 20, and min(20, 75) would admit nonplastics below
        # its own 60-min assembly reserve (review AR-415). It is capped at the DEFAULT worst case (2 x 45 =
        # 90), so an env override cannot make a declared unit harder to admit than an undeclared giant on
        # default settings. A DISABLED timeout (<= 0, or nan) keeps reserving 0 for every unit, exactly as
        # before. It also takes precedence over the never-run worst case (est None): what a unit needs to
        # stop does not depend on a cost on record.
        _need_min = min(_DECLARED_RESERVE_CAP_MIN, _ws_min) if _worst_min > 0 else 0.0
        _basis = ("declared by its window-stopping fetcher: margin floor + hand-over reserve, "
                  "not a worst case")
    elif est_s is None:
        # Never run, so no cost on record and no basis for a smaller reserve.
        _need_min = _worst_min
    else:
        # Room for 1.5x this unit's MEASURED cost in each of its two windows. The old
        # rule reserved the fleet worst case (2 x 45 = 90 min) against every unit, so
        # the effective scheduling horizon was 200 of the 290 budgeted minutes and boc
        # - measured at 14.6 min - was refused a turn with 89 minutes still on the
        # clock. It went RED-SLA at 4 days on a DAILY cadence for that reason alone,
        # alongside dst and riksbank, and those three failed the health gate on five
        # consecutive runs. A reserve is meant to bound THIS unit's overrun; sizing it
        # by the slowest unit in the fleet is what starved the cheap ones.
        _need_min = min(_worst_min, max(2 * 1.5 * (est_s / 60.0), 10.0))
    return _need_min, _basis, _ws_min, _ws_bad


def start_gate_refuses(now_ts, need_min, run_deadline, single_source=False) -> bool:
    """run_once's start gate: True when a unit that may still need `need_min` minutes from the CLOCK reading
    `now_ts` could run past the run DEADLINE `run_deadline` (epoch seconds; None = no ceiling). A single-source
    dispatch is never refused (a manual proof must run the source under test). Moved out of run_once's unit loop
    unchanged, so tools/measure_ci_lag.py's replay compares the same instants the same way."""
    return (run_deadline is not None
            and now_ts + need_min * 60.0 > run_deadline
            and not single_source)


# The RUN ceiling, as an absolute wall-clock timestamp, shared by every phase.
# Run 31466202723 (and the two 250-min kills before it) proved the phases'
# INDIVIDUAL bounds do not compose: the start-gate stopped new units at 240 min,
# but a unit started at minute 207 could still run 2x45 (probe+update SIGALRMs)
# plus a 45-min derive — the sum crossed every step timeout and GitHub killed the
# job mid-unit, turning a working-as-designed partial pass into a red run three
# days straight. The gate now REFUSES to start a unit whose worst case would
# cross this ceiling, and every derive call is capped by the time remaining.
_RUN_DEADLINE_TS: float | None = None


# PAST THE CEILING (_remaining_run_min() == 0.0) each of run_once's three alarms still ARMS (on POSIX, unless the
# timeout is deliberately disabled), at this many minutes: 0 is what
# _unit_deadline reads as "do not arm", which is how both R1144's CSV fence and R1245's unit windows went unbounded.
_PAST_CEILING_MIN = 1.0


# A UNIT'S OWN TURN END (2026-11-24, phase B review B1 of the istat window_stop PRs; Result.turn_end_ts). A fetcher
# with its own per-turn cap (istat's AQUEDUCT_ISTAT_TURN_MAX_MIN) ends update() at the cap, but the turn went on:
# run_once's CSV phase after it - the fresh derive at min(AQUEDUCT_DERIVE_BUDGET_MIN 45, time left to the RUN
# ceiling), then the unit's csv retry drain at another min(45, ...) - read only the run ceiling. Measured on E:
# (logs/local_heavy_updater_20261024-214510.log, 20261025-220113.log): two 45-min budgets after istat's fetch, even
# after a turn that walked one flow. Set from the Result just before that unit's CSV phase and cleared in the
# unit's `finally`, it makes _remaining_run_min() the time to the EARLIER of the two ends, so every reader in the
# phase is bounded by the turn: _capped_derive_budget (fresh derive, owed repay, retry drain), _csv_fence_min (the
# phase's fence, the drain's fence). Outside a unit's CSV phase it is None and nothing changes. The derive budget is
# soft (derive_and_put stops at the next id), so the turn can overrun its end by the id in flight.
_UNIT_TURN_END_TS: float | None = None


def _begin_unit_turn_end(res) -> "float | None":
    """run_once, just before a unit's CSV phase: take the unit's own turn end from its Result (None, or a value that
    is not a finite number, means none). A helper, so run_once declares no `global` but _RUN_DEADLINE_TS
    (tests/test_run_ceiling.py pins that)."""
    global _UNIT_TURN_END_TS
    ts = getattr(res, "turn_end_ts", None)
    try:
        ts = None if ts is None else float(ts)
    except (TypeError, ValueError):
        ts = None
    if ts is not None and not math.isfinite(ts):
        ts = None
    _UNIT_TURN_END_TS = ts
    return ts


def _end_unit_turn_end() -> None:
    """run_once, in the unit's `finally`: the turn end belongs to that unit's CSV phase only."""
    global _UNIT_TURN_END_TS
    _UNIT_TURN_END_TS = None


def _remaining_run_min() -> float | None:
    """Minutes to the run ceiling - or, inside a unit's CSV phase whose fetcher gave its own turn end, to the earlier
    of the two (_UNIT_TURN_END_TS). None when neither is set."""
    ends = [t for t in (_RUN_DEADLINE_TS, _UNIT_TURN_END_TS) if t is not None]
    if not ends:
        return None
    return max(0.0, (min(ends) - time.time()) / 60.0)


def _unit_window_min() -> float:
    """One unit's SIGALRM window, CLAMPED by what is left of the run ceiling.

    The derive call has been capped by the remainder since run 31466202723; the unit's own
    two windows never were, and that asymmetry is what forced the start-gate to reserve a
    flat worst case against every unit (see the gate). Clamping here makes the reserve a
    per-unit question instead of a fleet-wide one.

    The arithmetic is what makes the gate safe: with each window capped at half the
    remainder, probe + update <= R/2 + (R - probe)/2 <= R, so a unit that starts inside the
    budget CANNOT outlive it however badly it overruns its estimate. That is strictly
    stronger than the old rule, under which a unit starting with exactly 90 min left could
    consume exactly 90.

    PAST THE CEILING the remainder is 0.0, and a 0.0 window is what _unit_deadline reads as "do not arm" - so a
    unit reaching its update phase after a probe that outlived its own alarm (UnitTimeout is an Exception, and a
    fetcher's broad `except` can swallow it) ran with NO alarm at all (review R1245, the class of R1144's fence).
    It gets the same 1-minute floor as the CSV fence (or the configured timeout, if shorter). A deliberately
    disabled timeout (<= 0, or unparsable as nan) stays disabled.

    WHAT AN ALARM CAN BOUND: SIGALRM interrupts the MAIN thread, only on POSIX (Windows has no setitimer).
    derive_and_put is fence-aware (R1246): it lets the UnitTimeout through, waits in 1 s slices so the main thread
    can take it, and on a trip cancels its queue and stops WITHOUT waiting for running workers - a worker already
    inside a PUT finishes in the background and its id is not booked as derived. A FETCHER's own thread pool is
    not covered: a fetcher that waits on its workers in one long blocking call still holds its phase.
    """
    t = _unit_timeout_min()
    rem = _remaining_run_min()
    if rem is None:
        return t
    if not t > 0:
        return 0.0                                   # disabled deliberately (<= 0, or nan) - as before
    if rem <= 0.0:
        return min(t, _PAST_CEILING_MIN)             # never longer than the configured timeout (R1246)
    return min(t, rem / 2.0)


def _csv_fence_min() -> float:
    """The hard SIGALRM fence around one unit's whole CSV phase, in minutes.

    None from _remaining_run_min means NO run ceiling is set (AQUEDUCT_RUN_BUDGET_MIN <= 0, or a
    caller outside run_once): the remainder is unknown, so the fence is the 60-minute cap. A
    remainder of 0.0 means the ceiling has already PASSED (_remaining_run_min clamps a negative
    remainder to 0.0): there is no budget left, so the fence is the _PAST_CEILING_MIN floor and gets
    no grace. Otherwise the remainder plus 2 minutes of grace (derive_and_put's soft budget, capped
    by the same remainder in _capped_derive_budget, runs out first), capped at 60 - always above
    the floor, since rem > 0 there. (So the fence steps from 1 to ~2 minutes as the remainder
    leaves 0.0; both are bounded, and 0.0 only means the ceiling has already passed.)

    `(_remaining_run_min() or 60.0)` read 0.0 as falsy, so a unit reaching its CSV phase past
    the ceiling got the full 60-minute fence - more than the 15 minutes between updater-daily's
    290-minute run budget and its 305-minute step timeout, and a kill there loses the state push
    and the digest, which this fence exists to prevent (review R1144, "Outside this branch").

    WHAT IT CAN BOUND - see _unit_window_min and the comment at the fence in run_once: the id-mapping
    walk and derive_and_put (fence-aware since R1246's follow-up: a trip ends it within ~1 s); a PUT
    already running on a worker thread is not killed and finishes in the background, unbooked.
    """
    rem = _remaining_run_min()
    if rem is None:
        return 60.0
    if rem <= 0.0:
        return _PAST_CEILING_MIN
    return min(60.0, rem + 2.0)


def _capped_derive_budget() -> dict:
    """kwargs for derive_and_put: budget capped by the run ceiling's remainder.

    Note the clamp floor: derive.py treats budget_min=0 as 'disabled' (unbounded,
    for deliberate backfills) — passing a raw 0 remainder would UNBOUND the derive
    at exactly the moment it must not run at all. 0.05 min defers everything
    immediately instead, which is the intended behaviour at the ceiling.
    """
    rem = _remaining_run_min()
    if rem is None:
        return {}
    try:
        env_b = float(os.environ.get("AQUEDUCT_DERIVE_BUDGET_MIN", "45") or 45)
    except ValueError:
        env_b = 45.0
    cap = min(env_b, rem) if env_b > 0 else rem
    return {"budget_min": max(0.05, cap)}


# A LOST RAISE IS DELIVERED AGAIN (2026-09-29, review of PR #98, AR-169). The timer is ONE-SHOT, and when SIGALRM
# lands while CPython runs a weakref callback, a gc callback or a __del__, the handler's raise cannot propagate:
# CPython prints "Exception ignored in ..." through sys.unraisablehook and carries on. UNIT_TIMEOUT_FIRED stayed True
# and the unit ran on with no fence. So while a unit is armed, a hook takes exactly that case - an unraisable
# UnitTimeout - and re-arms the timer for _REFIRE_S, so the handler runs again in ordinary code (or, inside derive's
# wait slice, is held in _ALARM_PENDING as before). Every other unraisable goes to the previous hook unchanged. A
# periodic re-fire was not used: it fires on every interval whatever happened. The one-shot re-arm CAN still land in
# the cleanup of a UnitTimeout raised meanwhile by a flag poller (dst._fence_check) - so _deliver_alarm holds any
# delivery while a UnitTimeout is already in flight (review R1301).
#
# WHAT THIS DOES NOT COVER: a swallow that never reaches sys.unraisablehook - `except Exception` in a library or in a
# __del__ body, C code that clears the error. For those the flag stays set, flag pollers still react, and __exit__
# says out loud that the limit fired when the unit ends without a UnitTimeout.
_REFIRE_S = 0.05
# The deadline whose timer and SIGALRM handler are live right now, or None. A re-arm is only ever made through it:
# a timer armed with SIGALRM at its default action kills the process (rc 14, measured in review R1301).
_ARMED_DEADLINE = None
# True while the unraisable hook below is taking over a swallowed UnitTimeout, from its first statement to its
# finally. _deliver_alarm holds (and re-arms) any delivery that lands in that time: see its note. The hook admits
# ANY unraisable UnitTimeout (derive also raises them on worker threads), so the flag alone is not the whole
# guard: _in_fence_hook() asks THIS stack (review AR-205). Reset whenever a unit's alarm is armed or disarmed.
_HOOK_BUSY = False


def _in_fence_hook() -> bool:
    """True when this delivery runs inside the fence's unraisable hook on THIS thread's stack - also at the
    hook's first instructions, before _HOOK_BUSY is set (review AR-205, window W1)."""
    code = _unit_deadline._unraisable.__code__
    f = sys._getframe(1)
    while f is not None:
        if f.f_code is code:
            return True
        f = f.f_back
    return False


class _unit_deadline:
    """Context manager arming SIGALRM for one unit; a no-op where unavailable."""

    def __init__(self, key: str, minutes: float):
        self.key, self.minutes = key, minutes
        self.armed = False
        self._prev_hook = None

    def _rearm(self):
        """Fire the handler again in _REFIRE_S - only while THIS deadline's timer and handler are live."""
        if not self.armed or _ARMED_DEADLINE is not self:
            return
        try:
            import signal
            signal.setitimer(signal.ITIMER_REAL, _REFIRE_S)
        except Exception:                                    # noqa: BLE001 - never raise out of a handler/hook
            pass

    def _unraisable(self, u):
        global _HOOK_BUSY
        if self.armed and isinstance(getattr(u, "exc_value", None), UnitTimeout):
            _HOOK_BUSY = True                                # a delivery that lands in here is held, not raised
            try:
                self._rearm()                                # RE-ARM FIRST: a failing print must not lose it again
                try:
                    where = type(getattr(u, "object", None)).__name__
                    print(f"[orchestrator] {self.key}: the hard-limit UnitTimeout was swallowed in a {where} "
                          f"(a callback CPython cannot raise out of) - delivering it again", flush=True)
                except Exception:                            # noqa: BLE001
                    pass
            finally:
                _HOOK_BUSY = False
            return
        (self._prev_hook or sys.__unraisablehook__)(u)

    def __enter__(self):
        global _TIMEOUT_WARNED, UNIT_TIMEOUT_FIRED, _DEFER_ALARM, _ALARM_PENDING, _ARMED_DEADLINE, _HOOK_BUSY
        global UNIT_TIMEOUT_ANSWERED
        UNIT_TIMEOUT_FIRED, _DEFER_ALARM, _ALARM_PENDING, _HOOK_BUSY = False, False, None, False
        UNIT_TIMEOUT_ANSWERED = False
        if self.minutes <= 0:
            return self
        try:
            import signal
            if not hasattr(signal, "setitimer"):
                raise AttributeError("setitimer")

            def _fire(signum, frame):
                _deliver_alarm(self.key, self.minutes)

            self._prev = signal.signal(signal.SIGALRM, _fire)
            signal.setitimer(signal.ITIMER_REAL, self.minutes * 60.0)
            self._prev_hook = sys.unraisablehook              # installed only once the timer is armed (R1301)
            sys.unraisablehook = self._unraisable
            self.armed = True
            _ARMED_DEADLINE = self
            if not _TIMEOUT_WARNED:
                # Once per run, so the log PROVES the guard is active rather than asserting
                # it. This path cannot be exercised on the Windows workstation (no setitimer),
                # so the first CI run is its first real test and must say so out loud.
                print(f"[orchestrator] per-unit hard timeout ARMED at "
                      f"{self.minutes:.0f} min (SIGALRM)", flush=True)
                _TIMEOUT_WARNED = True
        except (ImportError, AttributeError, ValueError):
            if not _TIMEOUT_WARNED:
                print("[orchestrator] per-unit hard timeout UNAVAILABLE on this platform "
                      "(no signal.setitimer); relying on per-source Deadlines only", flush=True)
                _TIMEOUT_WARNED = True
        return self

    def __exit__(self, *exc):
        global UNIT_TIMEOUT_FIRED, _DEFER_ALARM, _ALARM_PENDING, _ARMED_DEADLINE, _HOOK_BUSY
        global UNIT_TIMEOUT_ANSWERED
        if _ARMED_DEADLINE is self:
            _ARMED_DEADLINE = None                           # first: nothing may re-arm through a closing deadline
        if self.armed:
            try:
                import signal
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, self._prev)
            except Exception:                                # noqa: BLE001
                pass
            if sys.unraisablehook == self._unraisable:        # never clobber a hook someone else installed since
                sys.unraisablehook = self._prev_hook
            self.armed = False                               # a hook left chained under another one goes inert
        if UNIT_TIMEOUT_FIRED and exc[0] is None and UNIT_TIMEOUT_ANSWERED:
            # the limit fired, the fetcher caught it, ended its sweep and returned what it had done (_giant.run_giant
            # for a caller that reports its changed flows): nothing was swallowed, and the unit did not run on
            print(f"[orchestrator] {self.key}: hard limit FIRED at {self.minutes:.0f} minutes; the unit then stopped "
                  f"its sweep and returned the work it had done", flush=True)
        elif UNIT_TIMEOUT_FIRED and not (exc[0] is not None and issubclass(exc[0], UnitTimeout)):
            # the limit fired and the unit ended some OTHER way - normally, or with another exception: its UnitTimeout
            # was swallowed and never delivered (R1301: a __del__'s own `except Exception`, then a RuntimeError)
            how = "normally" if exc[0] is None else f"with {exc[0].__name__}"
            print(f"[orchestrator] {self.key}: hard limit FIRED but the unit ended {how}, without its UnitTimeout "
                  f"(the raise was swallowed); it ran past its {self.minutes:.0f}-minute limit", flush=True)
        # Cleared after the timer is disarmed and on every exit path, so the flag can never
        # outlive this unit (DeepSeek advisory review F5, 2026-09-15). An alarm delivered inside
        # the disarm window itself is swallowed by the except above and is not attributed.
        UNIT_TIMEOUT_FIRED, _DEFER_ALARM, _ALARM_PENDING, _HOOK_BUSY = False, False, None, False
        UNIT_TIMEOUT_ANSWERED = False
        return False


def _has_adapter(unit) -> bool:
    """True if this unit's strategy is runnable now (strategy registered, and for
    extend_by_date the per-source fetcher exists). Lets Phase-3 roll out incrementally."""
    try:
        get_strategy(unit.strategy)
    except KeyError:
        return False
    if unit.strategy in ("extend_by_date", "overwrite_if_changed", "sdmx_delta",
                         "manual_vintage", "bulk_snapshot_if_changed"):
        return fetcher_implemented(unit.source_id)
    return True


# ---- THE DATA-CLOCK RE-CHECK: who may have one (2026-11-25; design monthly_recheck_20261124/DESIGN.md 4.3-4.4) ----
#
# base.clock_recheck_due says WHEN (the regular check would come after the gate's data clock; inside the lead and
# the cap; spaced from the last attempt). recheck_verdict says WHO, for phase 1 (the design's rules 1-6; checked
# here cheapest first, after the date test): a unit is covered only when
#   1. its scheduling cadence AND its lateness cadence are monthly (data_cadence absent or monthly);
#   2. its run cost (StateStore.run_cost_estimate, MAX of the last 5 runs) is known and at most the first band rung,
#      RECHECK_MAX_COST_S (BAND_LADDER_SECONDS[0], 600 s);
#   3. none of its last RECHECK_HISTORY_RUNS runs rows (newest by id) is `partial` or `killed_external`: a
#      partial-prone unit would trade quiet green days for ATTENTION days. transient_fail, `locked` and
#      `window_stopped` rows do not hold it;
#   4. no LIVE structured upstream_verified claim covers its newest obs (the branch where the gate reads OK; an
#      EXPIRED claim does not hold it - health.upstream_claim_covers);
#   5. its source has exactly one unit, so the source's newest obs is the unit's;
#   6. it does not declare window_stop (review round 4, R4-C4: a window-stopped non-turn writes no unit state, so
#      the spacing from last_attempt would never engage; census, istat and imf_imts_direct declare it and are held
#      by cost too).
# A unit whose date test holds but that fails one of these prints `RE-CHECK HELD <unit> - <reason>`; one whose date
# test does not hold prints nothing (each pass would otherwise print a HELD line per monthly unit). A missing
# registry entry, success or newest obs means not covered, silently. On 2026-11-17's state copy this covers
# exactly imf_commodity, nasa_giss and epu.
RECHECK_CADENCE = "monthly"
RECHECK_MAX_COST_S = BAND_LADDER_SECONDS[0]
RECHECK_HISTORY_RUNS = 5
RECHECK_HOLD_STATUSES = ("partial", "killed_external")
_UNSET = object()


def recent_run_statuses(db, source_id, unit_id, n=RECHECK_HISTORY_RUNS) -> list:
    """The statuses of this unit's newest `n` runs rows, newest first: by id DESC, the order run_cost_estimate's
    window reads. `db` is a sqlite connection (StateStore.db, or the replay book's own runs table)."""
    return [r[0] for r in db.execute(
        "SELECT status FROM runs WHERE source_id=? AND unit_id=? ORDER BY id DESC LIMIT ?",
        (source_id, unit_id, int(n)))]


def recheck_verdict(unit, us, entry, n_units, cost_s, statuses_of, newest_obs_of, now) -> tuple:
    """(due, held, fire, regular) of the data-clock re-check for a unit `Strategy.is_due` has called not due.

    ONE predicate for run_once (_unit_due) and the starvation replay (tools/measure_ci_lag.py UnitBook.is_due), so
    the two cannot decide differently. Pure apart from its two readers, called only when needed:
    statuses_of() -> recent_run_statuses, newest_obs_of() -> health.newest_observed (or the book's copy of it).
    The DATE TEST comes first (the gate's own D and n), so a unit whose regular check comes before its clock is
    decided without reading its history. held: why a unit whose date test holds gets no re-check, else None.
    fire / regular: the data clock and the regular check, when both stamps were readable."""
    from . import health                                     # lazy: health imports nothing from orchestrate
    from .strategies import base as _base
    ls = (us or {}).get("last_success_utc")
    if entry is None or unit.cadence != RECHECK_CADENCE or not ls:
        return False, None, None, None
    n = newest_obs_of()
    if not n:
        return False, None, None, None
    data_days = health.data_clock_days(entry)
    cadence_days = _base.CADENCE_DAYS[RECHECK_CADENCE]
    times = _base.clock_recheck_times(ls, n, data_days, cadence_days)
    if times is None:
        return False, None, None, None
    fire, regular = times
    if not _base.clock_recheck_due(ls, (us or {}).get("last_attempt_utc"), n, data_days, cadence_days, now):
        return False, None, fire, regular
    lat = entry.get("data_cadence") or entry.get("cadence", "monthly")
    if lat != RECHECK_CADENCE:
        held = f"scope: its lateness clock is {lat}, not {RECHECK_CADENCE} (phase 1)"
    elif n_units != 1:
        held = f"units: its source has {n_units} units, so the source's newest obs is not the unit's"
    elif (unit.config or {}).get("window_stop") is True:
        held = "window_stop: a window-stopped non-turn writes no unit state (phase 1)"
    elif cost_s is None:
        held = "cost unknown: no runs row on record"
    elif cost_s > RECHECK_MAX_COST_S:
        held = f"cost {cost_s:.1f} s > {RECHECK_MAX_COST_S:.0f} s (run_cost_estimate)"
    else:
        bad = [s for s in statuses_of() if s in RECHECK_HOLD_STATUSES]
        if bad:
            held = f"history: {bad[0]} in its last {RECHECK_HISTORY_RUNS} runs"
        elif health.upstream_claim_covers(entry, n, now):
            held = "upstream_verified: a live claim covers its newest obs"
        else:
            held = None
    return held is None, held, fire, regular


class DueVerdict:
    """_unit_due's answer: truthy when the unit is due. by_rule: due by the data-clock re-check alone. held: why a
    re-check whose date test holds was not taken. fire / regular: the data clock and the regular check, when known."""
    __slots__ = ("due", "by_rule", "held", "fire", "regular")

    def __init__(self, due, by_rule=False, held=None, fire=None, regular=None):
        self.due, self.by_rule, self.held, self.fire, self.regular = bool(due), by_rule, held, fire, regular

    def __bool__(self):
        return self.due


def _parse_now(stamp) -> "datetime":
    """now_utc()'s ISO string (state.py) as an aware datetime: the one instant both halves of _unit_due read."""
    from datetime import datetime, timezone
    d = datetime.fromisoformat(str(stamp))
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _utc_label(d) -> str:
    from datetime import timezone
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def _registry_entry(source_id):
    """The 3-argument fallback only: one registry.load() (not cached; run_once passes its own by-id map)."""
    for e in (registry.load() or {}).get("sources") or []:
        if isinstance(e, dict) and e.get("source_id") == source_id:
            return e
    return None


def _keep_release_note(unit, store, entry, v, now) -> None:
    """The verdict for the report and the mail, in its own try: a state file that is locked for a moment must not make a
    due release "not due" (review B5)."""
    if release_calendar.is_daily(entry):
        return
    try:
        release_calendar.note(store.db, unit.source_id, v, now)
    except Exception as e:  # noqa: BLE001
        print(f"[orchestrator] !! {unit.key} - release calendar: the note for the mail was not kept ({type(e).__name__})",
              flush=True)


def _tell_release(unit, us, store, entry, now, dry) -> None:
    """Before a pass: tell the fetcher from when on the newest release counts as out, whatever made the unit due."""
    try:
        v = release_calendar.verdict(entry, us or {}, now, store.db)
        if v is None or release_calendar.is_daily(entry):
            return
        if v["released"]:
            unit.config["release_ready_utc"] = (v["released"] + release_calendar.GRACE).isoformat()
        if not dry:
            _keep_release_note(unit, store, entry, v, now)
    except Exception as e:  # noqa: BLE001 - never the end of the run
        print(f"[orchestrator] !! {unit.key} - release calendar: error {type(e).__name__} before the pass", flush=True)


def _release_due(unit, us, store, entry, now, announce, dry) -> bool:
    """Is a release of the publisher's own calendar out that this unit has not read (updater/release_calendar.py)? Asked only
    when the unit's own rule says no. announce: say it, and (not in a dry run) keep it for the mail. An error is said and
    means "no": this too must never end the run."""
    try:
        v = release_calendar.verdict(entry, us, now, store.db)
        if v is None:
            return False
        if announce:
            if v["problem"]:
                print(f"[orchestrator] !! {unit.key} - the release calendar cannot be used: {v['problem']}; the regular "
                      f"schedule decides", flush=True)
            elif v["due"]:
                print(f"[orchestrator] RELEASE {unit.key} - \"{v['release']}\" of {_utc_label(v['released'])}: due by the "
                      f"publisher's calendar", flush=True)
            if not dry:
                _keep_release_note(unit, store, entry, v, now)
        return v["due"]
    except Exception as e:  # noqa: BLE001 - a second reason for "due"; without it the regular schedule decides
        if announce:
            print(f"[orchestrator] !! {unit.key} - release calendar: error {type(e).__name__}; the regular schedule "
                  f"decides", flush=True)
        return False


def _unit_due(strat, unit, us, store, entry=_UNSET, costs=None, now=None, announce=False, dry=False) -> DueVerdict:
    """Is `unit` due? `strat.is_due` - exactly as before - or, only when that says no, a release of the publisher's
    calendar that is not read yet (_release_due; only for an entry with release_calendar), or the data-clock re-check.

    `now` is read ONCE (orchestrate.now_utc, the function the replay harness pins) and the same instant goes to
    both halves. run_once passes entry=, costs= and now= (its by-id registry map, its pass-start cost estimate);
    the fallbacks (one registry.load(), store.run_cost_estimate(), now_utc()) serve the 3-argument label form.

    THE RE-CHECK CAN NEVER END THE RUN (review round 4, R4-C1). It reads the registry, the store and health on a
    line run_once does not guard, so any exception in it is caught here: the answer falls back to `strat.is_due`'s,
    and the pass says so (`RE-CHECK HELD <unit> - error <Type>`). announce: print the RE-CHECK / HELD line (the
    loop's due check); the label computes the same answer silently."""
    if now is None:
        now = _parse_now(now_utc())
    if strat.is_due(unit, us, now=now):
        return DueVerdict(True)
    try:
        if not (us or {}).get("last_success_utc"):
            return DueVerdict(False)
        if unit.cadence != RECHECK_CADENCE and "release_calendar" not in ((entry if entry is not _UNSET else None) or {}):
            return DueVerdict(False)
        if entry is _UNSET:
            entry = _registry_entry(unit.source_id)
        if entry is None:
            return DueVerdict(False)
        if _release_due(unit, us, store, entry, now, announce, dry):
            return DueVerdict(True)
        if costs is None:
            costs = store.run_cost_estimate()
        due, held, fire, regular = recheck_verdict(
            unit, us, entry, len(registry.to_units(entry)), costs.get(unit.source_id),
            lambda: recent_run_statuses(store.db, unit.source_id, unit.unit_id),
            lambda: _health_newest_observed(store, unit.source_id, entry, now), now)
    except Exception as e:  # noqa: BLE001 - the re-check adds passes; it must never take the run down
        held = f"error {type(e).__name__}"
        if announce:
            print(f"[orchestrator] RE-CHECK HELD {unit.key} - {held}; the regular schedule decides", flush=True)
        return DueVerdict(False, held=held)
    if announce and due:
        print(f"[orchestrator] RE-CHECK {unit.key} - data clock {_utc_label(fire)}, regular check "
              f"{_utc_label(regular)}: due by the data-clock re-check", flush=True)
    elif announce and held:
        print(f"[orchestrator] RE-CHECK HELD {unit.key} - {held}", flush=True)
    return DueVerdict(due, by_rule=due, held=held, fire=fire, regular=regular)


# At most this many units may be started by the release check in one pass. On the first passes after a unit is
# admitted its stored vintage is the placeholder, so every admitted unit reads as moved; without a cap 19 FAO files
# (fao_qcl's merge alone took 906 s) would take the daily pass from the sources that are due.
RELEASE_CHECK_MAX_PER_PASS = 3


def _release_check(strat, unit, us, store, now, started: int, dry: bool) -> bool:
    """Is this NOT DUE annual unit due after all, because its publisher released? (strategies/base.py RELEASE_CHECK)

    It never ends the run: every error is caught, printed, and the regular schedule decides. "same" stamps
    last_attempt_utc and nothing else: that is the time we last looked. It is no success (last_success_utc stays, so
    the regular annual pass still downloads) and no runs row (no work was done). "unknown" stamps nothing: we did not
    see the publisher's release, so a later pass looks again. A unit without a proved copy is not looked at at all."""
    if unit.source_id in ask_again.NEEDS_COPY:
        return False
    try:
        with _unit_deadline(unit.key + " (release check)", _unit_window_min()):
            verdict, text = strat.release_check(unit, us, now)
        if verdict == "off":
            return False
        if verdict == "same" and not dry:
            store.upsert_unit(unit.source_id, unit.unit_id, last_attempt_utc=now_utc())
        _note_question(unit, store, now, text if verdict == "unknown" else None, dry)
    except Exception as e:  # noqa: BLE001 - it adds passes; it must never take the run down (UnitTimeout included)
        _note_question(unit, store, now, f"error {type(e).__name__}", dry)
        print(f"[orchestrator] RELEASE CHECK {unit.key} - error {type(e).__name__}; the regular schedule decides",
              flush=True)
        return False
    if verdict == "moved" and started >= RELEASE_CHECK_MAX_PER_PASS:
        print(f"[orchestrator] RELEASE CHECK {unit.key} - {ascii(text)}; held: {started} such fetches in this pass "
              f"already", flush=True)
        return False
    print(f"[orchestrator] RELEASE CHECK {unit.key} - {verdict}: {ascii(text)}", flush=True)
    return verdict == "moved"


def _quiet_today(unit, store, asks, book, day, settings, reg_by_id, costs, now) -> bool:
    """May the big pass open this unit although it is not due? Only when the ask-again rule chose it, or its fetcher has the
    cheap question; never when it is due (then a pass has it by the schedule), and never when a pass of today opened it.

    The state has the time of the last try for each unit. A run that was killed can be missing there, so a source with ONE unit
    is also looked up in the book; with more units the book, which knows sources only, would hold back the others."""
    try:
        us = store.get_unit(unit.source_id, unit.unit_id)
        entry = reg_by_id.get(unit.source_id)
        if pass_plan.tried_today(us, day, settings) or (
                book.opened_today(unit.source_id) and (not entry or len(registry.to_units(entry)) == 1)):
            return False
        return unit.key in asks or (_has_question(unit) and not _unit_due(
            get_strategy(unit.strategy), unit, us, store, entry=entry, costs=costs, now=now))
    except Exception as e:  # noqa: BLE001 - one unit's error (a fetcher that cannot be imported) is not the pass's
        print(f"[orchestrator] QUIET UNITS {unit.key} - error {type(e).__name__}; the regular schedule decides", flush=True)
        return False


def _paused(entry) -> bool:
    """Is the source taken off every run (registry `paused`)? Not the same as `live`: the workstation's units run without it."""
    from .health import paused_reason                        # lazy: no import cycle (health imports no orchestrate)
    return paused_reason(entry or {}) is not None


def _note_question(unit, store, now, problem, dry) -> None:
    """A publisher that never answers the cheap question is named in the mail (ask_again.note_question)."""
    if dry:
        return
    try:
        ask_again.note_question(store.db, unit.source_id, unit.unit_id, problem, now)
    except Exception as e:  # noqa: BLE001 - a note for the mail must never take the run down
        print(f"[orchestrator] RELEASE CHECK {unit.key} - its note was not kept ({type(e).__name__})", flush=True)


def _ask_again_plan(units, store, reg_by_id, costs, now, force, dry, current=None, before=()) -> dict:
    """{unit key: why it is quiet} of the NOT DUE units that this pass asks again (updater/ask_again.py).

    Computed ONCE, before the loop: the choice needs all candidates, to take the longest wait first. `units`: the units
    this pass may run; `current`: every unit that is not paused, also those of another pass (default: `units`); `before`: the
    sources that an earlier process of the same pass asked, which count in the limits. A unit that
    _unit_due calls due is none of ours. It never ends the run and never holds a unit:
    on an error the plan is empty, the log says so, and the regular schedule decides."""
    if force:
        return {}
    try:
        seen, looks, asked = [], [], set()
        for unit in units:
            us = store.get_unit(unit.source_id, unit.unit_id)
            if unit.cadence not in ask_again.WAIT_DAYS or not (us or {}).get("last_success_utc"):
                continue
            seen.append((unit.source_id, unit.unit_id))
            entry = reg_by_id.get(unit.source_id)
            try:
                if _unit_due(get_strategy(unit.strategy), unit, us, store, entry=entry, costs=costs, now=now):
                    continue
                cost, question = costs.get(unit.source_id), _has_question(unit)
                if question:
                    asked.add((unit.source_id, unit.unit_id))
                a = ask_again.look(unit, us, entry, len(registry.to_units(entry)) if entry else 1, cost,
                                   recent_run_statuses(store.db, unit.source_id, unit.unit_id, ask_again.HISTORY_RUNS),
                                   _health_newest_observed(store, unit.source_id, entry or {}, now),
                                   question, now)
            except Exception as e:  # noqa: BLE001 - one unit's error is not the others' (a fetcher that cannot be imported)
                print(f"[orchestrator] ASK AGAIN {unit.key} - error {type(e).__name__}; the regular schedule decides",
                      flush=True)
                continue
            if a is not None:
                looks.append((unit, us.get("last_attempt_utc") or us["last_success_utc"], cost or 0.0, a))
        chosen = ask_again.choose([(u.key, last, cost, a) for u, last, cost, a in looks],
                                  [costs.get(s) or 0.0 for s in before])
        if not dry:
            ask_again.keep(store.db, seen, [((u.source_id, u.unit_id), a) for u, _l, _c, a in looks], now,
                           {(u.source_id, u.unit_id) for u in (units if current is None else current)}, asked)
        n = {v: sum(a["verdict"] == v for _u, _l, _c, a in looks) for v in ("ask", "wait", "held")}
        print(f"[orchestrator] QUIET UNITS: {n['ask']} to ask again, {len(chosen)} of them in this pass; {n['wait']} asked "
              f"a short time ago; {n['held']} held (the reasons are in the health report)", flush=True)
        return {u.key: a["reason"] for u, _l, _c, a in looks if u.key in chosen}
    except Exception as e:  # noqa: BLE001 - it adds passes; it must never take the run down
        print(f"[orchestrator] QUIET UNITS: error {type(e).__name__}; the regular schedule decides", flush=True)
        return {}


def _has_question(unit) -> bool:
    """Is its fetcher asked the cheap question of the release check? Not while the unit waits for a copy (ask_again.NEEDS_COPY)."""
    from .strategies.base import RELEASE_CHECK_DAYS, checks_releases
    return (unit.source_id not in ask_again.NEEDS_COPY and unit.cadence in RELEASE_CHECK_DAYS
            and checks_releases(get_fetcher(unit.source_id)))


def _health_newest_observed(store, source_id, entry, now):
    from . import health                                     # lazy: no import cycle (health imports no orchestrate)
    return health.newest_observed(store, source_id, entry, now)


def _budget_skip_due_label(unit, store, force, entry=_UNSET, costs=None, now=None) -> str:
    """PRINT ONLY: would this budget-skipped unit have been due? For the BUDGET SKIP line, nothing else.

    The budget gate runs BEFORE the due check, so a skip line used to name units that were not due at all -
    21 lines printed against 15 units due on the 2026-10-28 13:45Z desktop pass - and a reader counting skip
    lines as "work that lost its turn" over-counted by six (starvation plan B3, ledger R1708). The label asks
    the SAME question the due check below would ask (`_unit_due` on the stored unit state - Strategy.is_due or
    the data-clock re-check - or `force`), and is computed only for a unit the gate has already skipped. It
    decides nothing: the skip, its position in the loop and every list it feeds are unchanged, which is why the
    due check was NOT moved ahead of the gate (that would reorder it before `_has_adapter` and change what a
    skipped unit records). run_once passes entry=, costs= and now= (now_utc()'s ISO string, parsed here inside
    the try); the 3-argument form reads its own.

    It must never be able to break the loop it annotates, so any failure prints as `due unknown (...)`.
    """
    if force:
        return "due (--force)"
    try:
        if isinstance(now, str):
            now = _parse_now(now)
        us = store.get_unit(unit.source_id, unit.unit_id)
        return "due" if _unit_due(get_strategy(unit.strategy), unit, us, store, entry=entry, costs=costs,
                                  now=now) else "not due"
    except Exception as e:  # noqa: BLE001 - a label, never a decision
        return f"due unknown ({type(e).__name__})"


def _is_live(unit) -> bool:
    """Live tier = the rollout perimeter, carried as `live: true` on the registry
    entry (one source of truth in DATA — a hardcoded Python source list would be
    the whack-a-mole pattern reborn, §1.3)."""
    return bool((unit.config or {}).get("live"))


def _here() -> str:
    """Where this process is running: "cloud" on a GitHub runner, else "local".

    Overridable with AQUEDUCT_RUN_LOCATION for a workstation run that should behave as if it
    were CI (or the reverse) without editing the registry.
    """
    override = os.environ.get("AQUEDUCT_RUN_LOCATION", "").strip().lower()
    if override in ("cloud", "local"):
        return override
    return "cloud" if os.environ.get("GITHUB_ACTIONS", "").strip() else "local"


def _wrong_location(unit) -> bool:
    """True when this source is not permitted to execute HERE.

    Sources whose merge peak exceeds a 16 GB runner carry `run_location: local`. Until this
    check existed the label was inert: nothing in the updater or the workflow read it. Of the
    13 that carry it, 12 were kept out of CI only incidentally, by `live: false`; the one that
    was live went straight through. That is what killed the 2026-07-31 08:30 UTC run - `ons_uk`
    climbed from 2.3 GB to 15.8 GB with 151 MB left and the runner was destroyed at 104
    minutes, taking with it the state, freshness and D1 syncs of every source that had already
    succeeded. `always()` cannot rescue those steps: there is no machine left to run them on.

    "any" (the default) runs anywhere. A source is skipped only where it is known not to fit.
    """
    want = (unit.config or {}).get("run_location") or "any"
    return want != "any" and want != _here()


def _resolve_blob():
    """Blob handle for CSV PUTs when the caller didn't inject one — updater.blob
    owns backend selection (AQUEDUCT_BACKEND=local|r2, from_env())."""
    from . import blob as blob_mod  # lazy: only needed when a merge changed series
    return blob_mod.from_env()


def _record_for_catalog_sync(ids) -> None:
    """Append derived series ids for the post-run D1 catalog sync.

    Append-only and best-effort: this is a discoverability improvement, and it must
    never be able to sink a run that already published data correctly (§5 — a CSV
    problem never undoes a good parquet publish). The consumer
    (core/sync_catalog_d1.py) dedupes and truncates the file.
    """
    if not ids:
        return
    try:
        from . import config
        os.makedirs(config.STATE_DIR, exist_ok=True)
        with open(os.path.join(config.STATE_DIR, "pending_catalog_sync.txt"),
                  "a", encoding="utf-8") as fh:
            fh.write("".join(f"{s}\n" for s in ids))
    except Exception as e:  # noqa: BLE001 — never sink a good publish over this
        print(f"[orchestrator] WARNING: could not record {len(ids)} id(s) for the "
              f"D1 catalog sync ({e!r}); they stay hosted but undiscoverable until "
              f"the next `sync_catalog_d1.py --source <id>` reconcile", flush=True)


def _should_derive_csvs(status: str, changed_keys=None) -> bool:
    """Does a run of this status have merged rows whose CSVs must be re-derived?

    A named predicate rather than an inline comparison so the rule is testable directly —
    the version of this that lived inline as `status == "ok"` silently froze live downloads
    for every chronically-partial source and nothing could assert against it.

    `ok`      — the clean case.
    `partial` — SOME sub-units merged and `res.series_cursors` names exactly those series.
                Excluding it assumed a source eventually returns ok; sources that never do
                (worldbank_esg: 4 partials out of 4 runs ever) never re-derived at all.
    `no_change` — nothing merged, nothing to derive.
    `transient_fail` — nothing to derive, EXCEPT when the result carries a non-empty changed
                set (`changed_keys`). _giant.run_giant returns exactly that when the hard limit
                ends a sweep that had already merged changed flows: the status stays the one a
                raised limit gets (so the unit is due again at the next run, base.Strategy.is_due),
                and the CSVs of those flows are derived in this pass, while their files are on
                this machine. It returns the same for a CAPPED pass that left fresh changes
                beyond its flow cap and merged at least one changed flow itself. A plain
                transient_fail, with no changed set, derives nothing.
    """
    if status in ("ok", "partial"):
        return True
    return status == "transient_fail" and isinstance(changed_keys, dict) and bool(changed_keys)


_REG_ENTRIES: "dict | None" = None


def _catalog_scope(source_id: str) -> str:
    """Registry `catalog_scope` for one source: 'subset' declares that the catalogue
    is a DELIBERATE curated slice of a much larger store (eia: 268,502 of ~3.8M), so
    changed store keys outside it are expected residue, not a coherence failure.
    Default 'full'. Read with the R276 accessor — a top-level .get(id) on the loaded
    registry answers None for every source in existence."""
    global _REG_ENTRIES
    if _REG_ENTRIES is None:
        try:
            from . import registry as _reg
            _REG_ENTRIES = {e["source_id"]: e
                            for e in _reg.load().get("sources", [])}
        except Exception:                            # noqa: BLE001 — never sink a run
            _REG_ENTRIES = {}
    return str((_REG_ENTRIES.get(source_id) or {}).get("catalog_scope", "full"))


def _classify_zero_mapped(source_id: str, scope: str, n_ids: "int | None",
                          sample_hits: "int | None", sample_n: int,
                          n_unmapped: int, cap_saturated: bool = False,
                          ) -> "tuple[str, bool]":
    """(note, demote) when the mapper matched ZERO changed keys.

    Pure — the tested core. The demote default is deliberate (R359): zero-mapped-
    with-rows fingerprints a key-form mismatch. The ONE exception is a declared
    `catalog_scope: subset` source whose sampled changed keys are PROVEN unserved:
    0 hits under the exact form AND every dot-prefix (table-grain resolvers serve a
    catalogued PREFIX of the leaf — R497), from a NON-truncated changed-set (a
    cap-saturated cursor set proves nothing about what else changed — R497). Then
    nothing served changed and the run must not sit `partial` forever (R231/R244).
    Any sampled hit voids the exception — the mapper missed a served id."""
    if n_ids is None:
        why = "catalog id count unavailable"
    elif n_ids == 0:
        why = ("the catalog this run read has NO rows for it — not catalogued, "
               "purged, or the coherence catalog is stale")
    else:
        # NAMES BOTH CAUSES, because this function can only see the CHANGED keys and the two
        # are indistinguishable from here. norgesbank 2026-09-03 read "none matched — grain/
        # key-form mismatch" while 35,135 of its 35,727 store keys matched a catalogue row
        # exactly; the 592 that did not are all MONEY_MARKET and simply uncatalogued, and the 9
        # changed keys all fell inside them. The old wording sent the reader after a key-form
        # bug that does not exist. The demotion is unchanged (R359).
        why = (f"the catalog this run read has {n_ids:,} rows for it but none of the CHANGED "
               f"keys matched — either a grain/key-form mismatch, or these particular series "
               f"are uncatalogued while the rest map fine; compare the store's full key set "
               f"against the catalogue to tell them apart")
        if scope == "subset" and sample_hits is not None and sample_n > 0:
            if cap_saturated:
                why += (f"; catalog_scope=subset exception REFUSED: the changed-set "
                        f"is cursor-cap-saturated ({n_unmapped}) — truncated evidence "
                        f"cannot prove nothing served changed")
            elif sample_hits == 0:
                note = (f"csv coverage note: {n_unmapped} changed keys are outside "
                        f"{source_id}'s curated catalogue subset (catalog_scope: "
                        f"subset, 0 of {sample_n} sampled keys catalogued at any "
                        f"prefix) — nothing served changed, served ids coherent")
                assert note.startswith("csv coverage note:")  # the caller's green gate
                return note, False
            else:
                why += (f"; catalog_scope=subset exception REFUSED: {sample_hits} of "
                        f"{sample_n} sampled changed keys ARE served (exact or "
                        f"prefix) — the mapper missed served ids")
    note = (f"csv coherence unmet: {n_unmapped} changed series_keys "
            f"have no catalog mapping for {source_id}: {why} (§5.7)")
    assert not note.startswith("csv coverage note:")  # demote ⇔ prefix, kept in lockstep
    return note, True


# THE STORE-KEY FORM OF A MERGE-MEASURED CHANGED KEY, per source, for the zero-mapped branch (AR-472).
# A source listed here reports its changed set at catalogue grain, so a key of this form that maps to
# nothing is a table with no catalogue row (coverage, AR-380), not a sign that served CSVs went stale.
# OPT-IN on purpose: a generic "same shape as the catalogue" rule would also pass a case or grain
# mismatch (eurostat's store codes are UPPERCASE, its catalogue codes lowercase), which is exactly the
# defect the demote exists to catch (R359, R244). A key of any other form still demotes.
#   stat_slovenia  'SI:<table id>' - fetchers/stat_slovenia.py _table_key; catalogue 'stat_slovenia:SI:<id>'
_CHANGED_KEY_FORM = {
    "stat_slovenia": r"SI:[^:\s]+",
}


def _uncatalogued_by_form(source_id: str, unmapped) -> bool:
    """True only when the source declares a key form, EVERY unmapped key has that form, and no key has
    a catalogue TWIN. Compared case-insensitively against the source's catalogue ids (one PK-range read,
    never LIKE - R492), a key has a twin when
      * a catalogue id equals it or extends it (catalogued 'SI:X.PX', key 'SI:X' or 'SI:x'), or
      * a catalogue id is a prefix of it at a '.' boundary (catalogued 'SI:X', key 'SI:X.PX' or
        'SI:X.px'). This covers a trailing '.px' in any case: the fetcher strips only lowercase '.px',
        and SURS lists 57 ids with '.PX' (AR-472 round 2, R1878).
    A twin is the R359 key drift on a CATALOGUED table, so it demotes. The mapper's case- and
    punctuation-insensitive tier (_norm_id) cannot rule this out: it compares the WHOLE alphanumeric
    string, so it never bridges a suffix. Fails closed: anything unreadable answers False (demote)."""
    import bisect as _bi                                                 # noqa: PLC0415
    import re as _re                                                     # noqa: PLC0415
    form = _CHANGED_KEY_FORM.get(source_id)
    keys = [k for k in (unmapped or [])]
    if form is None or not keys:
        return False
    if not all(isinstance(k, str) and _re.fullmatch(form, k) for k in keys):
        return False
    try:
        with _catalogue_ro() as _c:
            low = sorted(r[0].lower() for r in _c.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                (source_id + ":", source_id + ";")))
        lowset = set(low)
        for k in keys:
            cand = f"{source_id}:{k}".lower()
            i = _bi.bisect_left(low, cand)
            if i < len(low) and low[i].startswith(cand):                 # equal to, or extended by, an id
                return False
            if any(cand[:m.start()] in lowset for m in _re.finditer(r"\.", cand)):
                return False                                             # an id is a prefix at a '.'
    except Exception:                                                    # noqa: BLE001 - fail closed
        return False
    return True


def _csv_grain(source_id: str) -> str:
    """The registry's `csv_grain` for a source: its declared value ('flow' or 'table'), else 'series'.
    Every caller here compares `== "flow"` only, so a `table` source derives exactly as a `series` one
    (tests/test_flow_grain_remedy_hazard.py pins it). Cached: the registry is one YAML load and this is
    asked once per unit."""
    cache = _csv_grain.__dict__.setdefault("_cache", {})
    if not cache:
        try:
            for e in registry.load().get("sources", []):
                cache[e.get("source_id")] = e.get("csv_grain") or "series"
        except Exception:                                   # noqa: BLE001
            return "series"
        cache.setdefault("__loaded__", "1")
    return cache.get(source_id, "series")


def _csv_derive_workers(source_id: str):
    """The registry's `csv_derive_workers` for a source (an int), or None when it declares none.

    fed_board declares 24 (DESIGN_v2 §1b): its quarterly Z1 republish is PUT-bound at 8 workers on
    botocore's 10-connection pool (17.0 ids/s measured PUT-heavy). derive_and_put then runs that many
    threads and widens an R2 store's pool to workers + 8. None = the keyword is NOT passed, so every
    other source's call keeps the exact signature it had (the flow_grain rule: stubs without **kwargs
    keep working). An unreadable registry declares nothing for THIS call (today's behaviour) and is
    not cached, so the next call reads it again (PR-1 review round 3, F1: a cached {} ran fed_board at
    8 workers for the rest of the process after one transient error).

    THE FENCE IS NOT SWALLOWED (PR-1 review F2; the derive._merge_served_sources rule, 2026-09-28): this
    is read inside the CSV phase's fence, so a UnitTimeout landing in the registry read - directly, or
    disguised as another library's error after UNIT_TIMEOUT_FIRED - propagates, and nothing is cached:
    a half-built cache would have run fed_board at 8 workers for the rest of the process. The map is
    built locally and assigned only once complete.

    The fence is orchestrate's OWN (UnitTimeout, UNIT_TIMEOUT_FIRED): nothing is imported from
    updater.derive here, because tests replace that module with a stub and an ImportError here would
    be booked as "csv_derive crashed" (PR-1 review round 2, B1)."""
    cache = getattr(_csv_derive_workers, "_cache", None)
    if cache is None:
        built = {}
        try:
            for e in registry.load().get("sources", []):
                w = e.get("csv_derive_workers")
                if isinstance(w, int) and not isinstance(w, bool) and w > 0:
                    built[e.get("source_id")] = w
        except UnitTimeout:
            raise
        except Exception as e:                              # noqa: BLE001
            if UNIT_TIMEOUT_FIRED:
                raise UnitTimeout(f"the fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e
            return None
        _csv_derive_workers._cache = cache = built
    return cache.get(source_id)


def _derive_width_kw(source_id: str) -> dict:
    """{'workers': N} for a source that declares csv_derive_workers, else {} (the keyword is not passed)."""
    w = _csv_derive_workers(source_id)
    return {"workers": w} if w else {}


def _served_by_lane(source_id: str) -> bool:
    """True when the registry says a continuous job of the source's own serves its CSVs
    (`served_by: lane` - statcan, jobs/statcan_lane.py). The CSV phase and the retry drain then
    leave it alone: they were a second writer on the same objects (statcan lane design review,
    finding 3). Cached like _csv_grain. On an unreadable registry this answers False - and the
    lane's reporter returns changed_keys {} and queues no retries, so the phase has nothing to do
    for it either way."""
    cache = _served_by_lane.__dict__.setdefault("_cache", {})
    if not cache:
        try:
            for e in registry.load().get("sources", []):
                cache[e.get("source_id")] = e.get("served_by") == "lane"
        except Exception:                                   # noqa: BLE001
            return False
        cache.setdefault("__loaded__", False)
    return bool(cache.get(source_id, False))


def _csv_desktop_excluded(source_id: str) -> set:
    """Catalogue ids the registry declares UNSERVED BY DECISION (`csv_desktop_exclude`): they
    must never become a desktop debt, because no derive will ever pay it (the clear tool would
    answer 'no served object' forever). eurostat:migr_asyrescra (213,650,346 rows, 404 by the
    NUMBERS.md decision) is the member today. Cached like _csv_grain."""
    cache = _csv_desktop_excluded.__dict__.setdefault("_cache", {})
    if not cache:
        try:
            for e in registry.load().get("sources", []):
                cache[e.get("source_id")] = set(str(x) for x in (e.get("csv_desktop_exclude") or []))
        except Exception:                                   # noqa: BLE001
            return set()
        cache.setdefault("__loaded__", set())
    return cache.get(source_id, set())


_DESKTOP_OWED_TOO_LARGE = "too large for the cloud derive; desktop: core.derive_csv --only, read back, clear"
_DESKTOP_OWED_BUDGET = ("budget-deferred flow-grain id; the store file is absent on later runners (r2), "
                        "so a retry can never succeed there; desktop: core.derive_csv --only, read back, clear")


_DESKTOP_OWED_MISSED = ("budget-deferred id of a csv_misses: desktop_owed source; its change signal has "
                        "already advanced, so no later run names it again; desktop: core.derive_csv --only, "
                        "read back, clear")
_DESKTOP_OWED_FAILED = ("derive failed for an id of a csv_misses: desktop_owed source, whose change signal has "
                        "already advanced")
_DESKTOP_OWED_FENCE = ("csv fence tripped before this changed id was derived, on a csv_misses: desktop_owed "
                       "source whose change signal has already advanced; desktop: core.derive_csv --only, "
                       "read back, clear")


_UNMAPPED_KEYS_MARK = " keys="

# THE NO-HOME SIGNAL (review AR-477 r5 F1). When the unmapped-keys record itself cannot be written, its callers
# (zero-mapped, fence trip, crash re-map) return no ids, so nothing in csv_failed or csv_deferred shows that the
# changed keys are in no home. _note_unmapped_debt adds the source here instead; run_once clears it before a
# unit's csv phase and reads it after, and then withholds the build receipt. A set, not a match on note text.
_UNHOMED_SOURCES: set = set()
# Shared with send_digest.kind_of (R142's marker rule): a note segment that starts with it is a real failure.
# It lives in the stdlib-only updater/notes.py so the digest can read it without importing this module.
from .notes import STORE_UNREADABLE_NOTE, UNHOMED_NOTE  # noqa: E402


def _record_build_receipt(store, unit, res, status: str, *, dry: bool, unhomed: bool) -> bool:
    """Record the fetcher's Result.build_receipt for this unit, or not. True when recorded.

    BUILD RECEIPT (review AR-477 F4): every CSV booking of the pass is written before this, in this state.db, so
    the receipt reaches a later run only with them. A partial records it too: its bookings were kept, and refusing
    it made fhfa rebuild every due pass after one failed CSV. A pass that raised (run_once's except branches)
    records none. A pass that left a changed id or key with no health-read home (`unhomed`, review AR-477 r4/r5
    F1) records none, so a later pass falls back. Only an ok or partial status records one, and never a dry run.
    A function so each rule can be tested alone (review AR-477 r6: run_once's dry run never reaches here)."""
    receipt = getattr(res, "build_receipt", None)
    if not receipt:
        return False
    if unhomed:
        print(f"[orchestrator] {unit.key}: build receipt NOT recorded - a changed id or key got no "
              f"health-read home (its booking or its unmapped-keys record failed, or the csv step "
              f"was lost or stopped at the time fence or before the mapping), so a later pass "
              f"books the full debt or reports it again", flush=True)
        return False
    if dry or status not in ("ok", "partial"):
        return False
    store.note_build_receipt(unit.source_id, unit.unit_id, receipt)
    return True


def _csv_step_lost(source_id: str, tripped: bool, failed, deferred, note) -> bool:
    """True when this pass leaves changed series whose CSV nobody pays later, so its build receipt must not be recorded
    and the fetcher reports them again (fetchers/_csv_pending.py).

    * A `csv_misses: desktop_owed` source books each id, and _unhomed tells when that failed.
    * A csv phase that its fence ended books nothing for the others.
    * Failed and deferred ids are in csv_retry_queue. That pays only where the store files stay: a later cloud runner
      does not have the file.
    * A crash before the ids were known queues nothing.

    NOT seen here: a pass in which no changed key has a catalogue id. Its note demotes the pass, but the receipt is
    recorded, so for a source without `desktop_owed` the parts are settled and nobody owes those keys (as before
    the receipt existed). To hold the receipt back would report the same unmapped keys in each pass."""
    if _csv_misses(source_id) == "desktop_owed":
        return False
    if tripped:
        return True
    if failed or deferred:
        return _here() == "cloud"
    return str(note or "").startswith("csv_derive crashed")


def _note_unmapped_debt(store, source_id: str, keys, why: str) -> bool:
    """The durable record for changed keys that could not be MAPPED to catalogue ids (R1148, R1149):
    one full_rederive_owed row whose note carries EVERY key, MERGED with the keys an earlier crash left
    (a second crash used to replace the first's keys; the note held only 20 of up to ~864 stems). The
    keys are STORE keys (ilostat: indicator stems), not catalogue ids. True when recorded."""
    import json as _json                                                # noqa: PLC0415
    if store is None:
        _UNHOMED_SOURCES.add(source_id)
        return False
    try:
        old = next((r for r in store.full_rederives_owed() if r["source_id"] == source_id), None)
        have: set = set()
        if old and _UNMAPPED_KEYS_MARK in str(old.get("note") or ""):
            try:
                have = set(_json.loads(str(old["note"]).split(_UNMAPPED_KEYS_MARK, 1)[1]))
            except ValueError:
                have = set()
        allk = sorted(have | {str(k) for k in keys if k is not None})
        store.note_full_rederive_owed(
            source_id, note=(f"{why}; {len(allk)} changed STORE key(s) not mapped to catalogue ids "
                             f"(re-derive them on the desktop){_UNMAPPED_KEYS_MARK}{_json.dumps(allk)}"))
        return True
    except Exception as e:                                           # noqa: BLE001 - loud, never fatal
        print(f"[orchestrator] {source_id}: could not record the unmapped keys ({type(e).__name__}: "
              f"{str(e)[:100]})", flush=True)
        _UNHOMED_SOURCES.add(source_id)
        return False


def _recorded(ok: bool) -> str:
    """What a note says about the unmapped-keys record: only what was actually written (R1157 F5 - the
    fence note said "recorded" when the write had failed and nothing was kept)."""
    return ("recorded as unmapped keys" if ok
            else "NOT recorded: the state write failed, so these keys have no home - re-run the pass")


def _book_owed_items(store, source_id: str, items) -> bool:
    """Book [(series_id, rows, reason)] in csv_desktop_owed in ONE statement batch - all or none
    (R1144). False, loudly, when there is no store or the write fails; the caller then keeps its
    fallback (the retry queue), so an id is never neither booked nor queued."""
    if not items:
        return True
    if store is None:
        print(f"[orchestrator] {source_id}: {len(items):,} id(s) could not be booked as desktop debts - "
              f"no state store", flush=True)
        return False
    try:
        store.note_csv_desktop_owed(source_id, items)
    except Exception as e:                                   # noqa: BLE001 - loud, caller falls back
        # ROLL BACK (R1148): executemany has no rollback of its own, so the rows before the failing
        # one stayed pending and the fallback's next commit saved them - 4 ids booked AND queued.
        try:
            store.db.rollback()
        except Exception:                                    # noqa: BLE001
            pass
        print(f"[orchestrator] {source_id}: booking {len(items):,} desktop debt(s) FAILED "
              f"({type(e).__name__}: {str(e)[:100]}) - kept in the retry queue", flush=True)
        return False
    print(f"[orchestrator] {source_id}: {len(items):,} id(s) booked in csv_desktop_owed "
          f"(e.g. {[i[0] for i in items[:3]]})", flush=True)
    return True


def _drain_residue_to_debts(store, source_id: str, out: dict, refailed: set) -> set:
    """The csv retry drain, for a `csv_misses: desktop_owed` source (R1144): every id that did not
    derive (refailed or budget-deferred) moves to csv_desktop_owed in ONE call - its rows can never
    drain on r2 and health never reads the queue. Returns the ids that must STAY queued: none when
    the booking succeeded, the refailed ones when it did not."""
    dead = sorted(set(refailed) | set(str(s) for s in (out.get("deferred_ids") or [])))
    if dead and _book_owed_items(store, source_id, [
            (s, None, _DESKTOP_OWED_FAILED + " (csv retry queue residue)") for s in dead]):
        return set()
    return set(refailed)


def _book_fence_trip(unit, res, store, fence_min: float, already_put=None):
    """A csv-fence trip on a `csv_misses: desktop_owed` source: book each mapped changed id as a
    desktop debt and return the note that replaces the default fence note ("re-derived only by a
    later pass that reports it changed" - here no later pass need report it: the change signal has
    already advanced). None for any other source (the caller keeps its note).

    already_put: the ids derive_and_put PUT (or proved current) before the trip - the trip's
    `derive_partial["put_ids"]` (DESIGN_v2 D3(b), AR-458 r1 D3(b)). They are current, so they are NOT
    booked; B3 clears their old rows (run_once's handler). A trip before derive_and_put carries none,
    so nothing is subtracted. Residual (AR-458 r2 (h)): a PUT that finishes after the trip, or whose
    future was not yet consumed, is still booked although current - overstated, never hidden.

    PER ID, NOT full_rederive_owed (review R1137): health's remedy for a full re-derive is
    tools/derive_csv_bulk.py, which for ilostat would PUT 'ilostat:ilostat:...' objects across
    390,875,664 store rows and clear the debt without paying it (R882's class). A mapping or booking
    failure is a FAILURE segment, never a quiet note.

    RETURNS (note, ids_to_queue) - or None for another source. Every changed id ends in exactly one home
    (R1149 F2/F3): booked; else, when the booking fails, QUEUED; else, when nothing could be mapped, the
    durable unmapped-keys record (_note_unmapped_debt)."""
    if _csv_misses(unit.source_id) != "desktop_owed":
        return None
    ck = getattr(res, "changed_keys", None)
    changed = sorted(k for k in (ck if ck is not None else (res.series_cursors or {})) if k is not None)
    try:
        ids, _unm = _map_changed(unit.source_id, changed, merge_measured=ck is not None)
    except Exception as e:                                   # noqa: BLE001 - the mapper itself failed
        ok = _note_unmapped_debt(store, unit.source_id, changed,
                                 f"csv fence tripped and the changed keys could not be mapped ({type(e).__name__})")
        return (f"{_CSV_FENCE_MARK} {fence_min:.0f}-min fence and its {len(changed)} changed key(s) "
                f"could NOT be mapped ({type(e).__name__}: {str(e)[:100]}) - {_recorded(ok)}"), []
    if changed and not ids:
        # A non-empty changed set that maps to NOTHING is a mapping failure (R1144 RV-C), not "nothing to
        # book": it demotes, and the keys are recorded.
        ok = _note_unmapped_debt(store, unit.source_id, changed, "csv fence tripped and 0 changed keys mapped")
        return (f"{_CSV_FENCE_MARK} {fence_min:.0f}-min fence and its {len(changed)} changed key(s) "
                f"mapped to 0 catalogue ids - {_recorded(ok)}"), []
    _put = {str(s) for s in (already_put or [])}
    if _put:
        _n0 = len(ids)
        ids = [s for s in ids if str(s) not in _put]
        print(f"[orchestrator] {unit.key}: fence trip - {_n0 - len(ids):,} of {_n0:,} mapped changed id(s) were "
              f"derived before it and are not booked", flush=True)
    if not _book_owed_items(store, unit.source_id, [(s, None, _DESKTOP_OWED_FENCE) for s in ids]):
        return (f"{_CSV_FENCE_MARK} {fence_min:.0f}-min fence and its {len(ids)} changed id(s) "
                f"could NOT be booked as desktop debts - queued for retry instead"), list(ids)
    return (f"csv coverage note: {_CSV_FENCE_MARK} {fence_min:.0f}-min fence, {len(ids)} changed "
            f"id(s) booked as desktop debts (csv_desktop_owed), none re-derive on their own"), []


def _csv_misses(source_id: str) -> str:
    """The registry's optional `csv_misses` for a source ('desktop_owed' or '' by default).

    THE ONE CHOKE POINT of every csv_misses route (fence, zero-mapped, deferred, failed, crash, drain), and
    therefore where the run-time HOLD of `csv_misses_from` applies (DESIGN_v2 §7): while the hold is on it
    answers '' - routing OFF, today's behaviour exactly. See _csv_misses_hold_note."""
    global _REG_ENTRIES
    if _REG_ENTRIES is None:
        _catalog_scope(source_id)                            # loads _REG_ENTRIES
    e = (_REG_ENTRIES or {}).get(source_id) or {}
    v = str(e.get("csv_misses") or "")
    if v and "csv_misses_from" in e and _csv_misses_hold_note(source_id):
        return ""
    return v


# THE PR-2 HOLD (DESIGN_v2 §7; review AR-458 r2 (b)). A source that declares `csv_misses_from: '<ISO date>'`
# keeps csv_misses routing OFF while csv_retry_queue holds ANY row of that source enqueued before that date.
# fed_board's 29,975 legacy Z1 rows (2026-09-23) must not migrate into csv_desktop_owed before the Z1 heal and
# tools/clear_fed_board_z1_retries.py have dealt with them (AR-455 D5: a current id moved there would be debt
# no tool could clear). Decided ONCE per run, in run_once, from the state that run pulled
# (StateStore.csv_retry_count_before: one count per declaring source, NULL stamps counted), and cached here
# for that run only; run_once resets it at its start and its end.
# FAIL CLOSED, every edge (AR-458 r2 (b)1-2, AR-461 F2): an unreadable queue, a call outside the run's
# decision (a cache miss: a test, a tool, a caller before run_once), and a `csv_misses_from` that is not a
# quoted ISO date or full UTC stamp (a bare YAML date loads as datetime.date) each HOLD - loudly. ONLY a
# source that DECLARES csv_misses_from is ever held: ilostat shares _csv_misses and is untouched.
# NOT covered by the hold, by design (AR-458 r2 (b)3): health.py and tools/derive_csv_bulk.py read the raw
# registry key. That is safe only because health's csv_bulk branch comes before its csv_misses branch, and
# because derive_csv_bulk's csv_bulk exemption needs both --qualify-with-shard and --only-catalogued.
_CSV_MISSES_HOLD: "dict | None" = None
_CSV_MISSES_HOLD_MISS_SEEN: set = set()


def _misses_from_utc(v) -> "str | None":
    """registry.csv_misses_from_utc: the validator and the hold parse the value with ONE function."""
    try:
        return registry.csv_misses_from_utc(v)
    except Exception:                                        # noqa: BLE001 - cannot parse = HOLD
        return None


def _csv_misses_holds(store) -> dict:
    """{source_id: hold note} for every registry source that declares `csv_misses_from`; '' = released.
    Never raises: anything it cannot decide is a HOLD. One count per declaring source
    (StateStore.csv_retry_count_before, which counts a NULL stamp as legacy - AR-461 F2b)."""
    global _REG_ENTRIES
    if _REG_ENTRIES is None:
        _catalog_scope("")                                   # loads _REG_ENTRIES
    declaring = {sid: e for sid, e in (_REG_ENTRIES or {}).items() if isinstance(e, dict) and "csv_misses_from" in e}
    out: dict = {}
    for sid, e in declaring.items():
        frm = _misses_from_utc(e.get("csv_misses_from"))
        if frm is None:
            out[sid] = (f"csv coverage note: csv_misses HELD for {sid} - its csv_misses_from "
                        f"{e.get('csv_misses_from')!r} is not a quoted ISO date or UTC stamp")
            continue
        try:
            n, lo = store.csv_retry_count_before(sid, frm)
        except Exception as ex:                              # noqa: BLE001 - fail CLOSED, loudly
            out[sid] = (f"csv coverage note: csv_misses HELD for {sid} - the csv retry queue could not be read "
                        f"({type(ex).__name__}), so legacy rows cannot be ruled out")
            continue
        out[sid] = (f"csv coverage note: csv_misses HELD for {sid} - {n:,} csv retry queue row(s) enqueued "
                    f"before csv_misses_from {frm} remain (oldest {lo}) - run the Z1 heal and "
                    f"tools/clear_fed_board_z1_retries.py") if n else ""
    return out


def _begin_csv_misses_hold(store) -> dict:
    """run_once's start: RESET the run-scoped hold decision, then decide it afresh from `store` (AR-461 F2c: a
    second run_once in one process never inherits the last run's "released"). A helper, so run_once itself
    declares no `global` but _RUN_DEADLINE_TS (tests/test_run_ceiling.py pins that)."""
    global _CSV_MISSES_HOLD
    _CSV_MISSES_HOLD = None
    _CSV_MISSES_HOLD = _csv_misses_holds(store)
    return _CSV_MISSES_HOLD


def _end_csv_misses_hold() -> None:
    """run_once's end: the decision ends with the run, so a later caller outside run_once HOLDS (fail closed)."""
    global _CSV_MISSES_HOLD
    _CSV_MISSES_HOLD = None


def _declares_misses_from(source_id: str) -> bool:
    """True when the registry entry of `source_id` declares `csv_misses_from` (the hold applies to it only)."""
    global _REG_ENTRIES
    if _REG_ENTRIES is None:
        _catalog_scope(source_id)                            # loads _REG_ENTRIES
    return "csv_misses_from" in ((_REG_ENTRIES or {}).get(source_id) or {})


def _csv_misses_hold_note(source_id: str) -> str:
    """The hold note for a source declaring `csv_misses_from` ('' = released, routing ON). A source with no
    run-scoped decision (outside run_once) HOLDS: a default of 'released' would fail open."""
    hold = _CSV_MISSES_HOLD
    if hold is None or source_id not in hold:
        if source_id not in _CSV_MISSES_HOLD_MISS_SEEN:
            _CSV_MISSES_HOLD_MISS_SEEN.add(source_id)
            print(f"[orchestrator] {source_id}: csv_misses HELD - no run-scoped hold decision for this call "
                  f"(outside run_once), so routing stays OFF", flush=True)
        return (f"csv coverage note: csv_misses HELD for {source_id} - no run-scoped hold decision "
                f"(outside run_once)")
    return str(hold.get(source_id) or "")


def _csv_owed_repay(source_id: str) -> str:
    """The registry's optional `csv_owed_repay` ('fresh' or '')."""
    global _REG_ENTRIES
    if _REG_ENTRIES is None:
        _catalog_scope(source_id)                            # loads _REG_ENTRIES
    return str(((_REG_ENTRIES or {}).get(source_id) or {}).get("csv_owed_repay") or "")


def _owed_repay_on(source_id: str) -> bool:
    """Owed-first repay (§2) and the B3 payer (§3) run only for a `csv_owed_repay: fresh` source whose
    csv_misses routing is ON - while the hold is on, neither runs (today's behaviour exactly)."""
    return _csv_owed_repay(source_id) == "fresh" and _csv_misses(source_id) == "desktop_owed"


def _owed_repay_ids(source_id: str, changed, store) -> list:
    """OWED FIRST (DESIGN_v2 §2): the source's csv_desktop_owed ids this pass can pay, in series_id order.

    PAYABLE: before T0 only an id whose shard (fed_board: its release, `<src>:<REL>:<key>`) this pass
    republished - the changed keys are `<REL>:<key>`, so the republished set is their first segments. On a
    runner a release file exists only in a pass that wrote it, and that file IS R2's object; an owed id of
    another release would fail there and re-book every run. After T0 (core.cutover) the local store is
    authoritative, so every owed id is payable.
    A FAILED READ SKIPS THE REPAY, loudly (AR-458 r2 (e)): it never raises into the crash path, which would
    book every mapped id on every pass."""
    if not _owed_repay_on(source_id):
        return []
    if store is None:
        print(f"[orchestrator] {source_id}: owed-first repay SKIPPED - no state store to read csv_desktop_owed "
              f"from; this pass derives only its own changed ids", flush=True)
        return []
    try:
        owed = [str(r["series_id"]) for r in store.csv_desktop_owed(source_id)]
    except UnitTimeout:
        raise
    except Exception as e:                                   # noqa: BLE001 - loud, never fatal
        if UNIT_TIMEOUT_FIRED:
            raise UnitTimeout(f"the fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e
        print(f"[orchestrator] {source_id}: owed-first repay SKIPPED - csv_desktop_owed could not be read "
              f"({type(e).__name__}: {str(e)[:100]}); the owed ids stay owed and this pass derives only its "
              f"own changed ids", flush=True)
        return []
    if not owed:
        return []
    cut = _after_t0()
    if cut:
        pay = list(owed)
    else:
        shards = {str(k).split(":", 1)[0] for k in (changed or []) if k is not None and ":" in str(k)}
        pre = source_id + ":"
        pay = [s for s in owed if s.startswith(pre) and s[len(pre):].split(":", 1)[0] in shards]
    print(f"[orchestrator] {source_id}: owed-first repay - {len(pay):,} of {len(owed):,} owed id(s) payable "
          f"this pass ({'after T0: all' if cut else 'their release was republished'}); "
          f"they are derived before this pass's own changed ids", flush=True)
    return pay


def _after_t0() -> bool:
    """core.cutover.is_cut_over(), for the owed-first payable rule and B3's store check. An ERROR here counts
    as BEFORE T0 (AR-461 F8): the payable set is then the narrower one, and B3 then asks for an R2 store."""
    try:
        from core import cutover                             # noqa: PLC0415
        return bool(cutover.is_cut_over())
    except Exception:                                        # noqa: BLE001
        return False


def _served_store(blob) -> bool:
    """True when `blob` is the store users are served from (AR-461 F6): an R2Blob before T0 (derive_and_put's
    wider _put_store sibling is an R2Blob on the same bucket), a SelfhostBlob after T0. A LocalBlob
    (AQUEDUCT_BACKEND unset or 'local') or any other store is NOT: a PUT there proves nothing served."""
    try:
        from . import blob as _bm                            # noqa: PLC0415
    except Exception:                                        # noqa: BLE001
        return False
    if _after_t0():
        return isinstance(blob, _bm.SelfhostBlob)
    return isinstance(blob, _bm.R2Blob) and bool(getattr(blob, "write", True))


def _pay_owed_by_put(store, source_id: str, put_ids, blob) -> int:
    """B3, THE AUTOMATIC PAYER (DESIGN_v2 §3): clear csv_desktop_owed AND csv_retry_queue rows for exactly
    `put_ids` - the ids derive_and_put uploaded or proved already identical (csvmd5 / single-part ETag,
    core.r2_util). Called after derive_and_put in the fresh phase, on the crash path and on the csv-fence trip
    path, NEVER in the retry drain (AR-455 F4: a drain on a mirror behind R2 must not clear a debt). Only for
    a `csv_owed_repay: fresh` source with routing ON, and only when `blob` - the store the derive PUT to - is
    the SERVED store (_served_store, AR-461 F6). Returns the owed rows cleared; a failure is loud and clears
    nothing it did not finish (the rows stay: overstated, never hidden)."""
    put = sorted({str(s) for s in (put_ids or [])})
    if not put or store is None or not _owed_repay_on(source_id):
        return 0
    if not _served_store(blob):
        print(f"[orchestrator] {source_id}: B3 NOT clearing the debts of {len(put):,} derived id(s) - the derive "
              f"wrote to {type(blob).__name__}, which is not the served store; their rows stand", flush=True)
        return 0
    try:
        owed = {str(r["series_id"]) for r in store.csv_desktop_owed(source_id)}
        queued = {str(r["series_id"]) for r in store.csv_retries(source_id)}
        o = [s for s in put if s in owed]
        q = [s for s in put if s in queued]
        if o:
            store.clear_csv_desktop_owed(o)
        if q:
            store.clear_csv_retries(q)
    except UnitTimeout:
        raise
    except Exception as e:                                   # noqa: BLE001 - loud, never fatal
        if UNIT_TIMEOUT_FIRED:
            raise UnitTimeout(f"the fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e
        print(f"[orchestrator] {source_id}: B3 could not clear the debts of {len(put):,} derived id(s) "
              f"({type(e).__name__}: {str(e)[:100]}) - their rows stand (overstated, never hidden)", flush=True)
        return 0
    if o or q:
        print(f"[orchestrator] {source_id}: B3 cleared {len(o):,} csv_desktop_owed and {len(q):,} csv_retry_queue "
              f"row(s) of ids this pass derived (uploaded or already current)", flush=True)
    return len(o)


def _repay_note(n_pay: int, n_paid: int, n_failed: int, n_deferred: int) -> str:
    """The non-demoting note of an owed-first repay (no '; ' inside: health reads notes by segment)."""
    return (f"csv coverage note: owed-first repay - {n_pay:,} payable owed id(s) derived first, {n_paid:,} "
            f"cleared, {n_failed:,} failed again and {n_deferred:,} not reached, those stay owed")


def _repay_owed_alone(unit, blob, store, changed, note):
    """An EARLY EXIT of _derive_changed_csvs (nothing of this pass's own changed set reaches derive_and_put)
    still repays the payable owed ids (AR-458 r2 (e): the repay sat after the early returns, so a pass with
    no mapped id never repaid). Returns the caller's 4-tuple: `note` alone when there is nothing to repay
    (every other source, byte for byte), else `note` joined with the repay's coverage note.
    Old residue never demotes the run (the retry drain's R359 rule): an owed id that fails again is re-booked
    with its new reason, and one not reached stays owed as it was. The fence propagates."""
    pay = _owed_repay_ids(unit.source_id, changed, store)
    if not pay:
        return [], note, [], {}
    try:
        from . import derive                                 # noqa: PLC0415
        if blob is None:
            blob = _resolve_blob()
        out = derive.derive_and_put(pay, blob, **_derive_width_kw(unit.source_id),
                                    **_capped_derive_budget()) or {}
    except UnitTimeout:
        raise
    except Exception as e:                                   # noqa: BLE001 - the owed rows stay as they were
        if UNIT_TIMEOUT_FIRED:
            raise UnitTimeout(f"the fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e
        rn = (f"csv coverage note: owed-first repay of {len(pay):,} owed id(s) crashed "
              f"({type(e).__name__}: {str(e)[:80]}) and they stay owed")
        print(f"[orchestrator] {unit.key}: {rn}", flush=True)
        return [], (f"{note}; {rn}" if note else rn), [], {}
    paid = _pay_owed_by_put(store, unit.source_id, out.get("put_ids"), blob)
    _put = {str(s) for s in (out.get("put_ids") or [])}
    _def = [str(s) for s in (out.get("deferred_ids") or [])]
    _fr = out.get("failed_reasons") or {}
    _failed = [str(s) for s in (out.get("failed") or []) if str(s) not in set(_def)]
    if _failed:
        _book_owed_items(store, unit.source_id, [
            (s, None, f"{_DESKTOP_OWED_FAILED} ({str(_fr.get(s, '?'))[:120]})") for s in _failed])
    _record_for_catalog_sync([s for s in pay if s in _put])
    rn = _repay_note(len(pay), paid, len(_failed), len(_def))
    print(f"[orchestrator] {unit.key}: {rn}", flush=True)
    return [], (f"{note}; {rn}" if note else rn), [], {}


def _book_csv_desktop_owed(store, source_id: str, large: dict, reason: str = _DESKTOP_OWED_TOO_LARGE) -> None:
    """Persist flow-grain ids the cloud derive could not take (too large, or budget-deferred:
    on the r2 backend the merged parquet exists only on the runner that wrote it, so a later
    retry raises ResolveError forever) as a DEBT with a per-id home — csv_desktop_owed — so
    health surfaces them and the desktop derive can pay them. Never csv_retry_queue. Ids the
    registry declares unserved by decision are skipped and named. Loud when it cannot book."""
    if not large:
        return
    excluded = _csv_desktop_excluded(source_id)
    skipped = sorted(s for s in large if s in excluded)
    if skipped:
        print(f"[orchestrator] {source_id}: {len(skipped)} id(s) NOT booked as desktop debt — "
              f"registry `csv_desktop_exclude` says unserved by decision: {skipped[:5]}", flush=True)
        large = {s: n for s, n in large.items() if s not in excluded}
        if not large:
            return
    if store is None:
        print(f"[orchestrator] {source_id}: {len(large):,} flow(s) owed to the desktop derive "
              f"and NO state store to book them in — NOT BOOKED: {sorted(large)[:5]}", flush=True)
        return
    store.note_csv_desktop_owed(source_id, [(sid, n, reason) for sid, n in sorted(large.items())])
    print(f"[orchestrator] {source_id}: {len(large):,} flow(s) booked in csv_desktop_owed "
          f"({reason.split(';')[0]}; e.g. {sorted(large)[:3]}); served CSVs for these stay at "
          f"the previous vintage until the desktop derive pays the debt", flush=True)


def _tell_catalogue(store, source_id: str) -> None:
    """Have updater/catalogue_marks.py write what csv_no_numbers says, and the catalogue does not say yet, into the
    catalogue rows (core/no_values.py: the mark and no dates, or no mark and the dates of the CSV when a number came back),
    and queue these rows for the catalogue sync. A failure is loud and loses nothing: the rows stay `told`=0, health shows their count, and the next
    derive of the source tries again. The same while config.NO_VALUES_MARKS is False: nothing is written into the catalogue.
    LIMIT: on a cloud run the catalogue is a snapshot that is not saved back. The sync of the same run sends the marked row,
    and each later pass that finds the id without a number books it again, so the mark is written again."""
    from . import catalogue_marks                                    # noqa: PLC0415
    rows = store.csv_no_numbers(source_id, untold=True)
    if not rows:
        return
    if config.NO_VALUES_MARKS is not True:
        print(f"[orchestrator] {source_id}: {len(rows):,} catalogue row(s) wait for a no_values mark: "
              f"NO_VALUES_MARKS is off in updater/config.py", flush=True)
        return
    try:
        got = catalogue_marks.write_marks(_catalogue_file(), rows)
    except UnitTimeout:
        raise
    except Exception as e:                                           # noqa: BLE001 - loud, never fatal
        if UNIT_TIMEOUT_FIRED:
            raise UnitTimeout(f"the fence, arriving as {type(e).__name__}: {str(e)[:80]}") from e
        print(f"[orchestrator] {source_id}: the no_values mark of {len(rows):,} catalogue row(s) could NOT be written "
              f"({type(e).__name__}: {str(e)[:120]}) - tried again at the next derive", flush=True)
        return
    # an id without a catalogue row has no page that needs the mark; unreadable metadata stays owed, by name
    done = got["changed"] + got["same"] + got["absent"]
    _record_for_catalog_sync(got["changed"] + got["same"])
    store.told_csv_no_numbers(done)
    print(f"[orchestrator] {source_id}: no_values mark - {len(got['changed']):,} catalogue row(s) changed, "
          f"{len(got['same']):,} right already, {len(got['absent']):,} without a row"
          + (f", {len(got['unreadable']):,} NOT WRITTEN, metadata is not a JSON object: {got['unreadable'][:3]}"
             if got["unreadable"] else ""), flush=True)


def _book_no_numbers(store, source_id: str, out: dict, blob) -> None:
    """After a derive, for a source whose CSVs leave marked cells out (econdl._resolve._EMPTY_VALUES_NOT_IN_CSV):
    an id without a number goes to csv_no_numbers - never to csv_desktop_owed, a debt that nobody could pay - and its
    catalogue row gets the mark; an id whose CSV with numbers was PUT loses the mark. The mark is taken away only when
    the CSV went to the SERVED store: else the API would serve an older file. `out` is derive_and_put's answer or, after
    a fence trip, its derive_partial."""
    from econdl._resolve import _EMPTY_VALUES_NOT_IN_CSV             # noqa: PLC0415
    if source_id not in _EMPTY_VALUES_NOT_IN_CSV:
        return
    none = {str(s): v for s, v in (out.get("no_numbers") or {}).items()}
    if store is None:
        if none:
            print(f"[orchestrator] {source_id}: {len(none):,} id(s) without a published number and NO state store - NOT "
                  f"BOOKED: {sorted(none)[:5]}", flush=True)
        return
    if none:
        from core import coverage_dates                              # noqa: PLC0415
        store.note_csv_no_numbers(source_id, [(s, v["word"], v["periods"], None, None) for s, v in sorted(none.items())])
        coverage_dates.forget(none)
        store.clear_csv_desktop_owed(none)                           # an older debt of the id cannot be paid
        print(f"[orchestrator] {source_id}: {len(none):,} id(s) without a published number booked in csv_no_numbers "
              f"(no CSV written, nothing owed; e.g. {sorted(none)[:3]})", flush=True)
    put = sorted({str(s) for s in (out.get("put_ids") or [])})
    if put and _served_store(blob):
        known = {r["series_id"] for r in store.csv_no_numbers(source_id)}
        try:
            from core import no_values                               # noqa: PLC0415
            with _catalogue_ro() as con:
                back = set(no_values.marked(con, put))
        except UnitTimeout:
            raise
        except Exception as e:                                       # noqa: BLE001
            # CANNOT TELL: every id of this derive is booked as "has a number", and the writer below looks at each row
            print(f"[orchestrator] {source_id}: the catalogue marks could not be read ({type(e).__name__}: {str(e)[:100]})",
                  flush=True)
            back = set(put)
        back |= known & set(put)
        if back:
            spans = out.get("csv_spans") or {}
            store.note_csv_no_numbers(source_id, [(s, "", None, *(spans.get(s) or (None, None))) for s in sorted(back)])
    _tell_catalogue(store, source_id)


def _derive_changed_csvs(unit, res, blob, store=None):
    """Contract step 5 — CSV/parquet coherence (§5.7): re-derive the CSV of every
    series whose parquet changed this run.

    Returns (failed_series_ids, error_note, deferred_series_ids, failed_reasons).
    `failed_reasons` maps series_id -> its OWN failure reason (2026-08-16: the queue
    used to store one summary string per id, so cso's 22 census series sat queued 10
    days with the real exception unrecorded). `deferred` are ids the
    derive BUDGET never reached: they are unfinished work, so the caller queues them for
    retry exactly like failures — but they are not breakage, so they must NOT demote the
    run. Conflating the two demoted insee_bdm every run over "csv_derive failed
    43354/77501", which was the 45-minute budget doing its job (ledger R372, and the same
    disease R359 named: a check that reports its own policy as a fault).

    The changed set is `res.changed_keys` when the fetcher provides it — the
    MERGE-MEASURED set from merge_and_write(report_changed_keys=True), which sees
    both directions the cursor reading misses: an idempotent boundary re-fetch is
    NOT a change (ecb's changed==attempted 25/25), and a same-period revision IS
    one even though no max advances (the worldbank_esg disease). An EMPTY
    changed_keys dict is honoured as "nothing changed". Un-migrated fetchers
    (changed_keys None) fall back to exactly the old reading:
    `res.series_cursors.keys()` — the per-series freshness the fetcher measured
    from rows it actually merged (never inferred from schedules).
    ANY failure here (derive module missing, catalog unreadable, PUT exhausted its
    retries) must never crash or roll back the already-published parquet: the
    caller demotes the run to `partial` and queues the ids in csv_retry_queue.

    OWED FIRST (registry `csv_owed_repay: fresh`, fed_board; DESIGN_v2 §2): the payable csv_desktop_owed
    ids go to derive_and_put BEFORE this pass's own changed ids, so a budget never defers the same tail
    twice, and B3 (_pay_owed_by_put) clears every id the derive PUT or proved current. EVERY exit repays,
    the early ones through _repay_owed_alone (AR-458 r2 (e)). For every other source both are no-ops."""
    migrated = getattr(res, "changed_keys", None) is not None
    if migrated:
        # The merge report's contract ADMITS a None key (null series_key — AR-029's
        # standing note), and sorted(None, str) is a TypeError that would escape to the
        # outer except and book the unit transient_fail AFTER a successful publish with
        # every state write skipped — the gleif 2-tuple disease, wired into the channel
        # for any future migrant whose store holds a null key (the pilot's cannot).
        # Consume the API's whole documented domain: drop the None key LOUDLY — a null
        # series_key has no catalogue id and no CSV, so there is nothing to derive.
        if None in res.changed_keys:
            print(f"[orchestrator] {unit.key}: changed_keys contains a null series_key "
                  f"— no catalogue id or CSV can exist for it; dropped from the derive "
                  f"set (the store row itself is published)", flush=True)
        changed = sorted(k for k in res.changed_keys if k is not None)
        if not changed:
            # MERGE-MEASURED EMPTY changed set: every fetched row deduplicated away
            # identical (the idempotent boundary re-fetch). Nothing served can have
            # gone stale, so coherence is MET — this must NOT fall through to the
            # no-cursors branches below, which would book the §5.7 note and (since
            # 2026-08-31) a full_rederive_owed row for a fetcher that reported
            # honestly.
            #
            # THIS RETURN IS CORRECT, BUT NOT FOR THE REASON THAT USED TO BE WRITTEN HERE.
            # The old comment justified it with "res.obs > 0 here is expected: obs counts rows
            # MERGED". `obs` does NOT count rows merged. `finalize(tally, total_rows, ...)`
            # (_common.py:299) sets `obs=total_rows` on all three return paths, and about 120
            # of ~123 call sites pass the store's total row count. Two committed runbooks show
            # it plainly: docs/runbook/bea.md:41 records obs 251,203 beside "+258,223 new
            # rows", and bcb.md:41-42 has consecutive obs differing by 237 beside "+308 new
            # rows". What actually makes this return safe is that `changed_keys == {}` is a
            # MERGE-MEASURED, value-comparing statement (merge.py:404-407, `_same_vals`): it
            # says nothing served changed, independently of any row count.
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, None)
            return _f, _n, _d, _r
    else:
        changed = sorted((res.series_cursors or {}).keys())
    if not changed:
        # NOTHING MERGED, PROVEN BY THE FETCHER. Not inferred: `merged_rows` is set only where
        # a fetcher can state it, and None (almost everywhere) falls through to the checks
        # below exactly as before. If no row was merged then no served CSV can have gone
        # stale, so coherence is MET and there is no debt to book.
        #
        # This must NOT be derived from `res.obs` (the store's total) or from `tally.added`
        # (two conventions in production, and blind to a same-period revision that replaces a
        # value without changing the row count). Both were tried; see base.py's Result.
        # getattr, not res.merged_rows: this function is driven by duck-typed stand-ins in the
        # tests and by any Result-shaped object a fetcher hands back, exactly as the
        # `changed_keys` read above does. A bare attribute access here raises AttributeError
        # inside the orchestrator's outer `except`, which books the unit transient_fail AFTER a
        # successful publish with every state write skipped - the gleif 2-tuple disease this
        # same function already carries two scars from.
        if getattr(res, "merged_rows", None) == 0:
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, None)
            return _f, _n, _d, _r
        # ASK ABOUT THE STORE THIS RUN WROTE, NOT THE SOURCE ID. Two registry entries have
        # out_dir != source_id and both are the sec_edgar collision (R275), so keying on the id
        # answered the wrong product in both directions: `sec_edgar` booked a debt every
        # merging tick against a corpus it does not write, and `sec_edgar_xbrl` — which DOES
        # write the 17,467-series served corpus — was exempt from §5.7 entirely. Measured
        # across all 278 entries, this substitution changes exactly those two units and leaves
        # every other source, gleif included, byte-identical. See `_store_dir_name`.
        if res.obs and _catalog_series_count(_store_dir_name(unit) or unit.source_id) == 0:
            # VACUOUS COHERENCE. A source whose store backs ZERO catalogued series has no
            # per-series CSVs, so there is nothing that can go stale and §5.7 is satisfied
            # rather than violated. gleif is the case: a REFERENCE TABLE (LEI golden copy) with
            # no series_key/obs_date at all, whose module docstring says plainly that
            # cursors "would be meaningless, not missing" and asks the sweep not to
            # "fix" it. Without this it merged 3,391,691 obs and demoted to `partial`
            # EVERY run — and because partial never sets last_success_utc, it could
            # never report success and sat permanently in the health gate's attention
            # list, crowding out real failures.
            #
            # This is deliberately a MEASURED fact, not a fetcher-declared opt-out: a
            # source cannot exempt itself by asserting anything, it only passes when the
            # catalogue provably holds nothing to re-derive. Any source with catalogued
            # series still gets the full check below.
            #
            # THE THIRD ELEMENT IS LOAD-BEARING. This returned a 2-TUPLE until 2026-08-07: when
            # the deferred/failed split (30fa9ed7) widened this function's contract to
            # (failed, note, deferred) it updated the two returns below and missed this one.
            # The caller unpacks three, so every run reaching here raised ValueError — swallowed
            # by the outer `except Exception`, which records `transient_fail`. Worse, EVERY
            # success-path state write lives downstream of the call site, so none of them ran:
            # gleif merged 3,395,736 rows, published them to the store, and had the run booked
            # as a FAILURE with its vintage un-bumped, so it re-fetched in full every time.
            # Measured: of the sources that have merged obs, 11 report no cursors, and gleif is
            # the only one whose catalogue is genuinely empty — so it alone reached this line.
            # R380 widened the reach by admitting `partial` runs here too.
            # (The FOURTH element is as load-bearing as the third was.)
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, None)
            return _f, _n, _d, _r
        if res.obs and not (isinstance(getattr(res, "merged_rows", None), int)
                            and getattr(res, "merged_rows", None) > 0) \
                and _no_store_write_proven(unit, store):
            # NOTHING WAS WRITTEN, MEASURED ON THE STORE (see _no_store_write_proven): no store parquet
            # changed since this unit's last accounted turn ended, so no served CSV can have gone stale and
            # no debt is booked; a debt an earlier pass booked stays until it is paid. Any write since that
            # turn - this pass's, or one a failed or unrecorded turn left - still books below.
            print(f"[orchestrator] {unit.key}: no series_cursors, and no store parquet changed since its "
                  f"last accounted turn (store check) - no CSV can be stale, no re-derive debt booked",
                  flush=True)
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, None)
            return _f, _n, _d, _r
        if res.obs:
            # Coherence is UNMET, not merely unlogged: parquet changed but the
            # changed series are unknown, so their CSVs go stale. The caller
            # demotes the run to `partial` (nothing to queue — ids unknown);
            # the un-bumped vintage forces a re-fetch until the fetcher
            # reports cursors. An `ok` here would be a silent §5.7 violation.
            # "merged {res.obs} obs" WAS A FALSE SENTENCE and this is the one string a human
            # reads as a merge count: it goes to the operator log, into the note persisted on
            # `full_rederive_owed`, and through `unit_state.last_error` into Ahmed's digest
            # email. `res.obs` is the STORE'S TOTAL ROW COUNT - `finalize`'s own parameter is
            # named `total_rows` - so idb was reported as "merged 15,066,444 obs" on runs that
            # merged NOTHING, the same figure every time, because idb.py:191-193 substitutes
            # the store total when `published == 0`. The count of rows merged this run is not
            # reported by most fetchers at all, and saying so is more useful than inventing it.
            print(f"[orchestrator] WARNING {unit.key}: store holds {res.obs} rows and the "
                  f"fetcher reported no series_cursors (merged-row count not reported) — "
                  f"cannot re-derive CSVs for unknown series; the fetcher must report "
                  f"per-series cursors to satisfy CSV/parquet coherence (§5.7)", flush=True)
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, (
                _NO_CURSORS_NOTE + f"; store holds {res.obs} rows, merged-row count "
                f"not reported — CSVs not re-derived (§5.7)"))
            return _f, _n, _d, _r
        _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, None)
        return _f, _n, _d, _r
    ids: list = []   # pre-bound: the except below queues ONLY mapped catalog ids
    out = None       # pre-bound: a crash AFTER derive_and_put returned subtracts its put_ids (DESIGN_v2 §3)
    try:
        # `changed` holds STORE series_keys; the derive/resolver layer needs
        # CATALOG series_ids. The key→id mapping is source-specific (e.g.
        # frankfurter stores 'EURARS' but catalogs 'frankfurter:EUR:ARS'), so:
        #   1. exact hit: '<source>:<key>' exists in the catalog → derive it;
        #   2. any unmapped keys → for small sources (≤ _DERIVE_ALL_CAP catalog
        #      ids) re-derive ALL of the source's ids — coherence guaranteed at
        #      trivial cost; larger sources demote to partial with the gap named
        #      (never a silent §5.7 violation).
        # A MERGE-MEASURED changed set never expands to derive-all (review AR-380): it names every key
        # whose served value moved, so an unmapped key in it is a table with no catalogue row, not a
        # sign that something served went stale. Expanding re-derived the WHOLE source on any backend
        # but r2 - for hagstofa that published exactly the two-scheme tables its fetcher holds back.
        ids, unmapped = _map_changed(unit.source_id, changed, merge_measured=migrated)
        if unit.source_id == "oecd" and unmapped:
            # A SERVED FLOW THE oecd TIER MISSED MUST DEMOTE, NOT READ GREEN (AR-404 O1). oecd declares
            # `catalog_scope: subset`, whose safety sample tests only '<source>:<key>' and dot-prefix forms -
            # a flow stem never shares a prefix with 'oecd:<IND>:<geo>', so that sample is blind here, and
            # an unmapped key next to mapped ones only ever yields a coverage note. The second instrument
            # is independent of _oecd_index: the flow each catalogued row's own metadata names. Unreadable
            # metadata counts as served (fail closed).
            _meta = None
            try:
                with _catalogue_ro() as _c:
                    _meta = _oecd_metadata_flows(_c)
            except Exception:                               # noqa: BLE001 - a check must never raise
                _meta = None
            missed = sorted(str(k) for k in unmapped if _meta is None or str(k) in _meta)
            if missed:
                note = (f"csv coherence unmet: {len(missed)} changed oecd flow(s) are SERVED by the "
                        f"catalogue's own metadata but mapped to no catalogue id (oecd tier missed them, "
                        f"or the metadata could not be read): {missed[:5]}")
                print(f"[orchestrator] {unit.key}: {note}", flush=True)
                # DURABLE, as the no-cursors branch is: the fetcher's owed marks are cleared once it
                # returns, so the note alone would vanish on the next quiet pass.
                if store is not None:
                    store.note_full_rederive_owed(unit.source_id, vintage=str(res.new_vintage or ""),
                                                  note=note[:200])
                _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, note)
                return _f, _n, _d, _r
        if not ids:
            # NAME THE CAUSE YOU MEASURED, NOT THE ONE THAT SOUNDS RIGHT. This note used to
            # end "and the source exceeds the derive-all cap" unconditionally — the same
            # hardcoded-cause defect already fixed in the sibling branch below (R152), but
            # here it was worse than unverified: under the r2 backend `_catalog_ids_for`
            # returns before the cap is ever consulted, so the note named a condition the
            # code CANNOT have evaluated. On 2026-08-02 it was the note on 28 of 54 partial
            # sources, and it sent every reader — the digest email and me — after a cap that
            # was irrelevant. The real cause was that R2's coherence catalog held 4,605,291
            # of 10,853,209 series: noaa had 10 rows there against 3,135,873 locally, so of
            # course nothing mapped.
            #
            # Zero mapped ids has exactly two causes and they need opposite fixes, so the
            # note distinguishes them by MEASURING the catalogue rather than guessing:
            # no rows at all (not catalogued / purged / the reference is stale) versus rows
            # present but none matched (a grain or key-form mismatch).
            n_ids = None
            sample_hits = None
            sample_n = 0
            scope = _catalog_scope(unit.source_id)
            try:
                with _catalogue_ro() as _c:
                    # PK RANGE, not `source_id=?`. `series` has one index — the series_id
                    # primary key — so the column form full-scans an 11.9 GB file. Measured
                    # 2026-08-30: ecb 7.37 s warm (389 s cold) vs 0.0002 s, same answer.
                    # This site is on the ZERO-MAPPED path, so it fires for exactly the
                    # sources already in trouble (abs, ember, ilostat, ecb) on EVERY run,
                    # inside the same csv fence they are blowing. Equivalence verified
                    # directly over the whole catalogue: 13,486,342 rows, 0 where the
                    # source_id column disagrees with the series_id prefix.
                    n_ids = _c.execute(
                        "SELECT COUNT(*) FROM series WHERE series_id >= ? AND series_id < ?",
                        (unit.source_id + ":", unit.source_id + ";")).fetchone()[0]
                    # DECLARED SUBSET (registry `catalog_scope: subset`, e.g. eia: the
                    # store holds ~3.8M grid/scenario series, the catalogue a curated
                    # 268,502): a bulk merge touching only uncatalogued families maps to
                    # zero, and that is COVERAGE, not a coherence failure. Two guards
                    # from the R497 review, both refusing toward the demote:
                    #   * the sample is PREFIX-AWARE — table-grain resolvers serve a
                    #     catalogued prefix of the leaf key (eia: dot-prefix), so
                    #     "uncatalogued exact form" is NOT "unserved"; any catalogued
                    #     dot-prefix of a sampled key voids the exception (the mapper
                    #     missed a served id — the R359 class this branch must catch);
                    #   * a cap-saturated cursor set (>= CURSOR_CAP) is an INCOMPLETE
                    #     changed-set and can prove nothing about what else changed —
                    #     the exception is never granted from truncated evidence.
                    if scope == "subset" and n_ids:
                        sample = list(unmapped)[:500]
                        sample_n = len(sample)
                        sample_hits = 0
                        for k in sample:
                            segs = str(k).split(".")
                            forms = [f"{unit.source_id}:{k}"] + [
                                f"{unit.source_id}:" + ".".join(segs[:d])
                                for d in range(len(segs) - 1, 0, -1)]
                            # PART AND LEGACY IDS TOO (R1144): a sample that tests only exact and
                            # dotted forms cannot see 'src:<k>#<part>' (1,470 ilostat ids) or
                            # ilostat's legacy 'ilostat:<flow>:<c1>:<geo>', so a mapper that missed
                            # them all read green under subset. PK ranges, never LIKE (R492).
                            _legacy = []
                            if unit.source_id == "ilostat" and str(k).endswith("_A"):
                                _legacy = [r[0] for r in _c.execute(
                                    "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ? "
                                    "LIMIT 50", (f"ilostat:{str(k)[:-2]}:", f"ilostat:{str(k)[:-2]};"))]
                            if any(_c.execute(
                                    "SELECT 1 FROM series WHERE series_id=?",
                                    (f,)).fetchone() for f in forms) or _c.execute(
                                    "SELECT 1 FROM series WHERE series_id >= ? AND series_id < ? LIMIT 1",
                                    (f"{unit.source_id}:{k}#", f"{unit.source_id}:{k}$")).fetchone() \
                                    or any(i.count(":") == 3 for i in _legacy):
                                sample_hits += 1
            except Exception:                       # noqa: BLE001 — a note must never raise
                n_ids = None
            from .strategies.fetchers._common import CURSOR_CAP as _CCAP
            # cap_saturated exists for TRUNCATED cursor sets (>= CURSOR_CAP means the
            # changed-set was cut and proves nothing about the tail — R497). A MIGRATED
            # changed_keys set is NEVER truncated: the merge reports completely under
            # the cap it is given, and a
            # merge that cannot report is never silently left out - _giant.run_giant
            # marks such a flow changed (over-reporting), and other fetchers return
            # None, so this path does not run. Without this predicate, a complete
            # merge-measured set of >=50k uncatalogued keys (statcan unions 28-32k
            # vectors per changed cube) tripped the refusal on a factually false
            # "truncated evidence" note and demoted a healthy subset-scope run —
            # the WU-5 reviewer drove it end-to-end (CASE D).
            # A fetcher that SAYS its changed-set evidence is truncated (Result.cursor_cap_hit) is
            # saturated too, whatever the count: abs's over-cap fallback reports bare cursor keys
            # that cannot map, and a sample of them would 'prove' nothing served changed (AR-132).
            note, demote = _classify_zero_mapped(
                unit.source_id, scope, n_ids, sample_hits, sample_n, len(unmapped),
                cap_saturated=((not migrated) and len(unmapped) >= _CCAP)
                or bool(getattr(res, "cursor_cap_hit", None)))   # (not the pinned booking read)
            if demote and migrated and n_ids and _uncatalogued_by_form(unit.source_id, unmapped):
                # AR-380 / AR-472: an unmapped key in a MERGE-MEASURED changed set is coverage, also when
                # it is the ONLY kind of key in the set. Opt-in per source (_CHANGED_KEY_FORM), so a source
                # whose key form has not been declared keeps the demote this branch exists for (R359).
                note = (f"csv coverage note: {len(unmapped)} changed table(s) have no catalogue row for "
                        f"{unit.source_id} (merge-measured, every key of the declared form, no catalogue "
                        f"id at or under any of them) - nothing served changed")
                demote = False
            if not demote:
                print(f"[orchestrator] {unit.source_id}: {note}", flush=True)
            elif _csv_misses(unit.source_id) == "desktop_owed":
                # A ZERO-MAPPED PASS MUST LEAVE A RECORD (R1157 Z1): its change signal has advanced, so the
                # note alone vanished on the next quiet run - ilostat's passes of 09-01, 09-07 and 09-16
                # carried exactly this note and nothing kept their changed keys.
                ok = _note_unmapped_debt(store, unit.source_id, sorted(str(k) for k in unmapped),
                                         "0 changed keys mapped to catalogue ids")
                note = f"{note} - {_recorded(ok)}"
            _f, _n, _d, _r = _repay_owed_alone(unit, blob, store, changed, _with_ecb_unread(unit, note))
            return _f, _n, _d, _r
        # OWED FIRST (DESIGN_v2 §2): the payable owed ids, then this pass's own; dict.fromkeys keeps the order
        # and drops an id that is both. A budget then defers this pass's tail, never last pass's again.
        repay = _owed_repay_ids(unit.source_id, changed, store)
        _repay_only = set(repay) - set(ids)
        _fresh_ids = list(ids)
        ids = list(dict.fromkeys(list(repay) + list(ids)))
        from . import derive  # lazy: lands with the derive work-package; missing => partial
        _flow = _csv_grain(unit.source_id) == "flow"
        # The keyword is passed ONLY for a flow-grain source. Every series-grain call keeps the
        # exact signature it had, so the stubs in eleven existing test files (lambdas without
        # **kwargs) and any other caller-side double keep working; CI caught the alternative in
        # three minutes (run 34166306918: 7 orchestrator tests failing on the new keyword).
        # The same rule for `workers` (registry csv_derive_workers): passed only when declared.
        if blob is None:
            blob = _resolve_blob()            # ONE store for the derive and B3's served-store check
        out = derive.derive_and_put(ids, blob,
                                    **({"flow_grain": True} if _flow else {}),
                                    **_derive_width_kw(unit.source_id),
                                    **_capped_derive_budget()) or {}
        # B3, FIRST (DESIGN_v2 §3): every id this derive PUT or proved already current pays its owed and
        # queued rows now, before anything below can fail - so a later crash never re-books a current id.
        _paid = _pay_owed_by_put(store, unit.source_id, out.get("put_ids"), blob)
        # SPLIT budget-deferral from breakage. derive.py puts unreached ids in BOTH
        # `failed` (so the caller queues them for retry) and `deferred_ids`; its own log
        # already subtracts them ("failed {len(failed) - deferred}"), the orchestrator did
        # not, and every large source therefore reported its budget as a fault and demoted.
        deferred_ids = [str(s) for s in (out.get("deferred_ids") or [])]
        _deferred_set = set(deferred_ids)
        _def_all = list(deferred_ids)
        failed = [str(s) for s in (out.get("failed") or [])
                  if str(s) not in _deferred_set]
        # AN OWED ID REPAID HERE THAT FAILS AGAIN IS OLD RESIDUE (the retry drain's R359 rule): re-booked with
        # its new reason below, never queued and never demoting. Only this pass's own failures demote.
        _repay_failed = [s for s in failed if s in _repay_only]
        failed = [s for s in failed if s not in _repay_only]
        # THIRD OUTCOME (flow grain): too large for the cloud path. Booked as a per-id debt,
        # never counted as failed, never queued for retry, never recorded as derived.
        large = {str(k): int(v) for k, v in (out.get("deferred_large") or {}).items()}
        _book_csv_desktop_owed(store, unit.source_id, large)
        # NO NUMBER IN ANY PERIOD: no CSV was written (a header without a row reads as a fault). Booked in a table of its
        # own with a mark in the catalogue row, never queued (a retry gives the same answer), never a demotion.
        no_numbers = dict(out.get("no_numbers") or {})
        _book_no_numbers(store, unit.source_id, out, blob)
        # BUDGET-DEFERRED FLOW-GRAIN IDS GO THE SAME WAY (final-diff review, condition 2). On the
        # r2 backend the parquet a flow was merged into exists only on the runner that wrote it
        # (blob.write_table_atomic keeps a local copy), so a retry on a later runner raises
        # ResolveError every run, attempts climb without bound, and health reads none of it —
        # the served CSV stays at the old vintage with no ATTENTION line. Booking them as a
        # desktop debt makes the staleness visible and payable; nothing is enqueued.
        budget_owed: list = []
        if _flow and deferred_ids:
            _book_csv_desktop_owed(store, unit.source_id, {s: None for s in deferred_ids},
                                   reason=_DESKTOP_OWED_BUDGET)
            budget_owed, deferred_ids = list(deferred_ids), []
        elif deferred_ids and _csv_misses(unit.source_id) == "desktop_owed":
            # A SERIES-GRAIN source that opts in (registry `csv_misses: desktop_owed`, review R1131):
            # its change signal is a fetcher sidecar that has already advanced, so a budget-deferred
            # id would never be named again - and csv_retry_queue cannot drain on r2 (the file is not
            # on a later runner) and health never reads it. Book it as a visible, payable debt.
            # ALL OR NONE, WITH A HOME EITHER WAY (DESIGN_v2 D3(c), AR-458 r1 D3(c)): _book_owed_items books
            # every id in one batch or none, and when it returns False deferred_ids is KEPT, so the caller
            # enqueues them. The old _book_csv_desktop_owed call had no fallback: with no store it printed
            # NOT BOOKED and the ids were in no home. Ids the registry declares unserved by decision
            # (`csv_desktop_exclude`) are left out exactly as that helper left them out.
            _excl = _csv_desktop_excluded(unit.source_id)
            _bk = [s for s in deferred_ids if s not in _excl]
            if len(_bk) != len(deferred_ids):
                print(f"[orchestrator] {unit.source_id}: {len(deferred_ids) - len(_bk)} id(s) NOT booked as desktop "
                      f"debt — registry `csv_desktop_exclude` says unserved by decision", flush=True)
            if _book_owed_items(store, unit.source_id, [(s, None, _DESKTOP_OWED_MISSED) for s in _bk]):
                budget_owed, deferred_ids = list(_bk), []
        # FAILED IDS OF A csv_misses SOURCE ARE DEBTS TOO (review R1137). Queued for retry, 180 part ids
        # failed twice while their sidecar stamps had advanced: on the second run the unit read
        # no_change and nothing named them, and the queue cannot drain on r2 nor does health read it.
        # Booked with their OWN reason; they still demote this run (the note below names them).
        failed_owed: set = set()
        if (failed or _repay_failed) and _csv_misses(unit.source_id) == "desktop_owed":
            # ONE call (R1144): an error on the 5th write used to leave 4 booked AND queued, 32 queued
            # only. Now all are booked, or none are and all stay queued. (A repaid owed id that failed
            # again keeps its old owed row when this booking fails: it is never queued.)
            _fr = out.get("failed_reasons") or {}
            if _book_owed_items(store, unit.source_id, [
                    (_s, None, f"{_DESKTOP_OWED_FAILED} ({str(_fr.get(_s, '?'))[:120]})")
                    for _s in failed + _repay_failed]):
                failed_owed = set(failed)
        # A derived CSV is HOSTED but not yet DISCOVERABLE: nothing in the daily
        # pipeline pushed catalog rows to D1 (sync_state_d1 syncs freshness only,
        # by design), so a new series reached R2 and never appeared in /v1/catalog.
        # That silently stranded 31,259 series -- boe alone showed 21 of 30,674 in
        # the serving catalog while its fetcher had been live for weeks. Record what
        # we derived; the post-run catalog sync step upserts exactly these rows.
        _record_for_catalog_sync([s for s in ids if s not in set(failed) and s not in set(_repay_failed)
                                  and s not in large and s not in no_numbers])
        # Name the failures, bounded. "failed 7/24" alone costs a bisect to act on,
        # which is why such notes sit unfixed for weeks (same reason Tally now carries
        # structural_ids). The count stays authoritative; the elision is explicit.
        note = None
        if failed:
            shown = ", ".join(failed[:5])
            more = f", +{len(failed) - 5} more" if len(failed) > 5 else ""
            note = f"csv_derive failed {len(failed)}/{len(_fresh_ids)} series [{shown}{more}]"
        elif deferred_ids:
            # Budget spent, nothing broken. Disclosed on the unit and queued for retry,
            # but NOT a demotion: a source that is merely large would otherwise be
            # permanently `partial`, which is how gates stop being read (R244/R359).
            note = (f"csv coverage note: derive budget spent — {len(deferred_ids)} of "
                    f"{len(ids)} id(s) deferred to csv_retry_queue, none failed")
        elif large or budget_owed:
            # Too large for the runner and/or not reached inside the budget, nothing broken: a
            # disclosed, non-demoting note; the durable record is the csv_desktop_owed row
            # health holds at ATTENTION.
            note = (f"csv coverage note: {len(large)} of {len(ids)} flow(s) too large for the "
                    f"cloud derive and {len(budget_owed)} not reached inside the derive budget — "
                    f"owed to the desktop (csv_desktop_owed), none failed")
        if not note and unmapped:
            # STATE ONLY WHAT WAS CHECKED. This used to append "(over derive-all cap)"
            # unconditionally — a hardcoded cause, never tested. riksbank emitted
            # "28 changed keys unmapped for riksbank (over derive-all cap)" while holding
            # 117 catalogue rows against a 5,000 cap, so the reason was impossible; the
            # note sent every reader (and the digest email) after the wrong explanation,
            # me included. A diagnostic that names its own cause without verifying it is
            # a plausible lie with a long half-life (ledger R152).
            n_ids = None
            try:
                with _catalogue_ro() as _c:
                    # PK RANGE, not `source_id=?`. `series` has one index — the series_id
                    # primary key — so the column form full-scans an 11.9 GB file. Measured
                    # 2026-08-30: ecb 7.37 s warm (389 s cold) vs 0.0002 s, same answer.
                    # This site is on the ZERO-MAPPED path, so it fires for exactly the
                    # sources already in trouble (abs, ember, ilostat, ecb) on EVERY run,
                    # inside the same csv fence they are blowing. Equivalence verified
                    # directly over the whole catalogue: 13,486,342 rows, 0 where the
                    # source_id column disagrees with the series_id prefix.
                    n_ids = _c.execute(
                        "SELECT COUNT(*) FROM series WHERE series_id >= ? AND series_id < ?",
                        (unit.source_id + ":", unit.source_id + ";")).fetchone()[0]
            except Exception:                       # noqa: BLE001 — a note must never raise
                n_ids = None
            if n_ids is None:
                why = "catalog id count unavailable"
            elif n_ids > _DERIVE_ALL_CAP:
                why = (f"source has {n_ids:,} catalog ids, over the "
                       f"{_DERIVE_ALL_CAP:,} derive-all cap")
            else:
                why = (f"source has {n_ids:,} catalog ids, UNDER the "
                       f"{_DERIVE_ALL_CAP:,} cap — cause is NOT the cap")
            # COVERAGE, NOT COHERENCE (2026-08-05). §5.7's claim is that SERVED CSVs
            # track the store. Reaching here means every changed key that HAS a catalog
            # row was mapped and derived without failure; the residue provably has no
            # catalog row to go stale (measured above, all three mapping rules tried).
            # The old "coherence partial" demotion punished partial catalogue coverage
            # HARDER than zero coverage (a source with 0 catalogued series passes
            # trivially at line ~300) and kept statfin/snb/unesco_*/who_sdg permanently
            # partial — never green, never vintage-bumped, gate red every day, which is
            # how gates stop being read (R244). Zero-mapped-with-rows (the key-form
            # mismatch class, defillama pre-fix) still demotes above; derive failures
            # and missing cursors still demote. The tail stays visible: this note is
            # persisted on the unit and printed here.
            note = (f"csv coverage note: {len(unmapped)} changed keys have no catalog "
                    f"row for {unit.source_id} ({why}) — served ids coherent")
            print(f"[orchestrator] {unit.source_id}: {note}", flush=True)
        _kept = out.get("served_dates_kept") or {}
        if _kept:
            # registry csv_merge_served (ecb, R1136): the upload kept served dates this runner's
            # store files do not hold. Disclosed, not a demotion, and JOINED to any other note - an
            # ecb pass always has unmapped keys, so "only when there is no other note" never showed it
            # (R1142). No "; " inside a note (health reads notes segment by segment).
            _kn = (f"csv coverage note: {sum(_kept.values()):,} served date(s) in {len(_kept):,} "
                   f"id(s) kept by the served-CSV merge, this machine's store files do not hold them")
            note = f"{note}; {_kn}" if note else _kn
        if repay:
            # The owed-first repay, disclosed and NON-demoting (AR-461 F5): its failures are old residue.
            _rn = _repay_note(len(repay), _paid, len(_repay_failed), len([s for s in _def_all if s in set(repay)]))
            print(f"[orchestrator] {unit.key}: {_rn}", flush=True)
            note = f"{note}; {_rn}" if note else _rn
        # A csv_misses source's failures were booked as desktop debts above: NOT also queued (R1137).
        # The note still names them, so the run demotes.
        return ([s for s in failed if s not in failed_owed], _with_ecb_unread(unit, note), deferred_ids,
                dict(out.get("failed_reasons") or {}))
    except UnitTimeout:
        # THE FENCE'S OWN CONTROL SIGNAL — re-raise by name (R353). The csv fence at the
        # call site wraps this function in SIGALRM and carries a designed handler: abandon
        # the phase as a NON-demoting coverage note, cursors recorded, next run re-derives.
        # This broad except below used to catch the UnitTimeout FIRST, so that handler was
        # dead code for any timeout landing inside this try: instead the entire mapped
        # changed set was enqueued as "csv_derive crashed: UnitTimeout(...)" and the run
        # demoted — which is precisely how abs parked 100,000 queue rows (two 50k
        # CURSOR_CAP batches, 2026-08-18..24) and ilostat 50,000 in one day, every row
        # attempts=1 with the identical error string. Under the r2 backend those rows can
        # never drain (a retried id derives only when its file is on the runner), so the
        # bug's residue is permanent until purged.
        raise
    except Exception as e:  # noqa: BLE001 — CSV failure must NEVER sink the data publish
        # Queue only MAPPED CATALOG ids — never `changed`, which holds raw STORE keys.
        # This branch used to return `changed` verbatim; the caller fed it into
        # csv_retry_queue, and ember accumulated 161,843 colon-free store keys
        # ('01 Apr 2025 (Tue)|Daily (2 years)|Hard coal') that every later drain
        # re-failed on `series_id.split(":", 1)` — 20,000 ValueErrors and ~1h wasted
        # per run, forever, with the queue never draining (run 32816867502). A crash
        # before mapping queues nothing: the run still demotes to `partial` on the
        # note, the vintage stays un-bumped, and the next run re-derives the same
        # changed set — nothing is lost by an empty queue here.
        _crash = (f"csv_derive crashed: " + repr(e))[:200]
        _q = [s for s in ids
              if isinstance(s, str) and s.startswith(unit.source_id + ":")]
        _mapped = bool(_q)
        # A CRASH AFTER derive_and_put RETURNED (DESIGN_v2 §3 crash row; AR-461 F2d): the ids it PUT or proved
        # current are not booked and not queued, in EVERY branch - queued, the UPSERT would give a current id
        # a fresh stamp, which under the csv_misses_from hold reads as "not legacy". B3 pays their old rows.
        _put = {str(s) for s in ((out or {}).get("put_ids") or [])}
        if _put:
            _pay_owed_by_put(store, unit.source_id, _put, blob)
            _q = [s for s in _q if s not in _put]
        if _csv_misses(unit.source_id) == "desktop_owed":
            # A csv_misses SOURCE'S CRASH IS A DEBT, NOT QUEUE ROWS (R1144): 182 mapped ids went to the
            # queue, and on the next no_change run nothing named them. Its change signal has already
            # advanced, so "the next run re-derives the same changed set" is false here too: a crash
            # BEFORE mapping maps the changed set now. Booked in one call; the queue only if that fails.
            _ids = list(_q)
            if not _ids and not _mapped:     # mapped ids that were all PUT leave nothing to book or re-map
                try:
                    _ids = [s for s in _map_changed(unit.source_id, changed, merge_measured=migrated)[0]
                            if isinstance(s, str) and s.startswith(unit.source_id + ":")]
                except Exception as _me:                     # noqa: BLE001
                    # NOTHING TO BOOK OR QUEUE BY ID (R1148 A3): the mapper failed twice. Leave the one
                    # durable record health reads, carrying the changed keys, so a quiet next run
                    # cannot erase it. Its remedy for a csv_misses source is the desktop, not the bulk
                    # tool (health.py; R1137).
                    _ok = _note_unmapped_debt(store, unit.source_id, changed,
                                              f"csv_derive crashed and the changed keys could not be mapped "
                                              f"({type(_me).__name__})")
                    return [], (f"csv_derive crashed and its {len(changed)} changed key(s) could not be "
                                f"mapped - {_recorded(_ok)}: " + repr(e))[:300], [], {}
                if not _ids and changed:
                    # THE RE-MAP RETURNED NOTHING (R1157 Z2): the same zero-mapped case as the normal path,
                    # and the same record, or the keys are gone after the next quiet run.
                    _ok = _note_unmapped_debt(store, unit.source_id, changed,
                                              "csv_derive crashed and 0 changed keys mapped to catalogue ids")
                    return [], (f"csv_derive crashed and its {len(changed)} changed key(s) mapped to 0 "
                                f"catalogue ids - {_recorded(_ok)}: " + repr(e))[:300], [], {}
            if _ids and _book_owed_items(store, unit.source_id,
                                         [(s, None, f"{_DESKTOP_OWED_FAILED} ({_crash[:120]})") for s in _ids]):
                return [], (f"csv_derive crashed ({len(_ids)} of {len(changed)} changed series booked "
                            f"as desktop debts): " + repr(e))[:300], [], {}
            if _ids and not _q:
                # the booking failed: QUEUE the ids just mapped (R1148 A4 - the fallback returned the
                # empty pre-crash list, so they were in neither home)
                _q = _ids
        if not _mapped:
            # NO ID FOR ANY CHANGED KEY: nothing can be queued. A fetcher with a build receipt reports the keys again only
            # while that receipt is not on record.
            _UNHOMED_SOURCES.add(unit.source_id)
        return _q, (f"csv_derive crashed ({len(_q)} of {len(changed)} changed series "
                    f"queued): " + repr(e))[:300], [], {s: _crash for s in _q}


# Shared between the §5.7 no-cursors branch (which returns it in the note) and the caller
# (which writes the persistent debt row on seeing it). A shared constant, not a re-typed
# string, so the two sides cannot drift (R142's marker rule).
_NO_CURSORS_NOTE = "csv coherence unmet: fetcher reported no series_cursors"


# ---- WAS THE STORE WRITTEN SINCE THE LAST ACCOUNTED TURN? (2026-11-11, the false-debt fix) ----------------
# The no-cursors branch of _derive_changed_csvs booked `full_rederive_owed` on any pass whose fetcher reported
# neither cursors nor merged_rows, with `res.obs` - the STORE TOTAL - as its only evidence. Passes that merged
# NOTHING booked debts that nothing pays: bfs 2026-10-20 (a 9.3 s pass stopped by a catalogue HTTP 429), nyfed
# 2026-10-21 (8/8 sub-units transient), dst 2026-10-18 (the dst item in the skill's 50-queue: 2,264/2,264 served
# CSVs byte-identical to the store). A served CSV is derived from store parquet only.
#
# THE QUESTION IS NOT "DID THIS PASS WRITE?" (review R1865). A turn that wrote parquet and then never reached
# the derive phase - a raise, the hard time limit, an external kill that wrote no runs row, a CI pass whose state
# push lost (its runs row is gone, its R2 writes stand) - leaves writes nobody accounted for, and a fetcher that
# checkpoints (dst saves its manifest per chunk) writes nothing on the next pass. So the skip asks whether ANY
# store parquet changed after the END of this unit's newest ACCOUNTED turn: a runs row that only run_once's main
# path writes, after its derive phase (status ok or partial with obs > 0 - _record, the failure path, logs
# obs 0, and so do the locked, window_stopped and killed_external rows). Every write before that row's end was
# derived or booked by that turn; every write after it, by anything, books the debt.
#
# NOT no_change (review R1868). finalize returns no_change with obs = the store total whenever nothing was
# counted as added or revised, while merge_and_write rewrites the file regardless, and a no_change turn never
# reaches the derive phase (_should_derive_csvs). dst counts merges as max(0, n - before) and never as revised,
# so a dst turn that rewrites same-period revisions reads no_change; as a floor it would hide its own rewrite.
#
# MEASURED ON THE STORE THE READER SEES: under r2 the R2 listing's LastModified (publish_file's re-PUT of old
# local files shows there too). Without r2 the local store's mtimes are trusted ONLY for a unit whose registry
# run_location is "local" (the workstation route, which writes its store through the local path primitives):
# a cloud-route unit's writes land in R2, which a local-backend pass cannot see, so such a pass books (review
# R1868, the mixed-backend case). runs.ts_utc is the turn's END on the writer's clock; a writer clock behind
# the store's only makes that turn's own writes look later, which books (the safe side). Any doubt books.
#
# NOT A TURN WHOSE CSV PHASE TRIPPED ITS FENCE (review AR-474, R1877). That turn merged parquet, its csv phase was
# abandoned (UnitTimeout inside _derive_changed_csvs, so the no-cursors debt was never booked), and run_once
# still logs a main-path row with obs > 0. As a floor it would hide its own merge for good, where the code before
# this change booked it on the next quiet pass. Its note always carries _CSV_FENCE_MARK (every fence note is
# built from the constant), so the floor query skips it and the earlier accounted turn decides.
#
# NOT A TURN WHOSE NOTE CARRIES UNHOMED_NOTE (review AR-477 r8). run_once demotes such a turn to partial and logs
# it with obs > 0, but a changed id or key of that turn got no home (its booking failed), so its writes were NOT
# all derived or booked - the very property that makes a turn a floor. Today only a receipt-carrying result (fhfa)
# is tagged; a future source with no cursors and that note would otherwise have its debt treated as accounted too
# early. Matched by the one shared constant from updater/notes.py, as the digest matches it.
_ACCOUNTED_STATUSES = ("ok", "partial")
_CSV_FENCE_MARK = "csv phase exceeded its"   # the opening of every csv-fence note; the floor query skips it


def _out_dirs(unit) -> list:
    """The store directories this unit writes: each out_path, or its parent for a file-grain out_path."""
    dirs = []
    for p in (getattr(unit, "out_paths", None) or []):
        p = str(p)
        d = os.path.dirname(p) if p.endswith(".parquet") else p
        if d and d not in dirs:
            dirs.append(d)
    return dirs


def _accounted_until(store, unit) -> "float | None":
    """Epoch END of this unit's newest accounted turn (see above), or None when there is none or it cannot be
    read."""
    if store is None:
        return None
    try:
        row = store.db.execute(
            "SELECT ts_utc FROM runs WHERE source_id=? AND unit_id=? AND status IN "
            f"({','.join('?' * len(_ACCOUNTED_STATUSES))}) AND COALESCE(obs, 0) > 0 "
            "AND instr(COALESCE(note, ''), ?) = 0 AND instr(COALESCE(note, ''), ?) = 0 "
            "ORDER BY ts_utc DESC, id DESC LIMIT 1",
            (unit.source_id, unit.unit_id, *_ACCOUNTED_STATUSES, _CSV_FENCE_MARK, UNHOMED_NOTE)).fetchone()
        if not row or not row[0]:
            return None
        from datetime import datetime as _dt                            # noqa: PLC0415
        ts = _dt.fromisoformat(str(row[0]))
        if ts.tzinfo is None:
            return None
        return ts.timestamp()
    except Exception:                                                   # noqa: BLE001 - unknown books the debt
        return None


def _store_blob_r2():
    """The R2Blob the store path primitives write through when AQUEDUCT_BACKEND=r2, else None (a function, so a
    test can stand a fake listing in)."""
    from . import blob as _b                                            # noqa: PLC0415
    return _b._r2_routed()


def _store_key(path) -> str:
    from . import blob as _b                                            # noqa: PLC0415
    return _b._path_to_key(path)


def _parquet_written_after(unit, floor) -> "bool | None":
    """True when a `*.parquet` under the unit's out dirs (recursive) was modified after `floor` (epoch) in the
    store the backend reads; False when none was; None when it cannot be told (no out dirs, a listing, walk or
    stat error). Callers treat None as written."""
    dirs = _out_dirs(unit)
    if not dirs or floor is None:
        return None
    try:
        r2 = _store_blob_r2()
        if r2 is not None:
            for d in dirs:
                prefix = _store_key(d).rstrip("/") + "/"
                for key, modified in r2.list_modified(prefix):
                    if str(key).endswith(".parquet") and modified.timestamp() > floor:
                        return True
            return False
        if ((getattr(unit, "config", None) or {}).get("run_location") or "cloud") != "local":
            return None           # a cloud-route store lives in R2, invisible to this local walk: book
        errors = []
        for d in dirs:
            if not os.path.isdir(d):
                continue          # nothing was ever written here, so nothing since the floor
            for root, _dirs, files in os.walk(d, onerror=errors.append):
                for f in files:
                    if f.endswith(".parquet") and os.path.getmtime(os.path.join(root, f)) > floor:
                        return True
        return None if errors else False
    except Exception:                                                   # noqa: BLE001 - unknown books the debt
        return None


def _no_store_write_proven(unit, store) -> bool:
    """The ONE predicate that lets the no-cursors branch skip its debt: no store parquet under this unit's out
    dirs changed after the end of its newest accounted turn. Every doubt answers False (book the debt)."""
    floor = _accounted_until(store, unit)
    if floor is None:
        return False
    return _parquet_written_after(unit, floor) is False


_DERIVE_ALL_CAP = 5000

# Max queued csv-retry ids attempted per source per run (the drain at the csv step).
# Bounded so a large parked backlog (insee_bdm: 43,354) cannot monopolise the derive
# budget that fresh changes need; the rest stays queued for later runs.
_CSV_RETRY_CAP = 20_000


# Sources whose store a separate rebuild job owns while it runs: source_id -> updater/writer_lock name.
_REGION_LOCKS = {"usda": "usda_writer", "eia": "eia_writer"}


_DRAIN_UNRECORDED: dict = {}      # {source: reason} of the crashes that the state did not take; run_once empties it


def _note_drain_crash(store, source_id: str, e) -> None:
    """Record a crash of the csv retry drain: health shows it at ATTENTION and the mail names it from the first day.
    A record that cannot be written is printed and tried again at the end of the pass (_record_drain_crashes_again).
    CSV_DRAIN_ALL gets the type of the exception only: that drain handles the ids of all sources, and its message could
    name one that the mail must not name. The message is in the log of the pass."""
    why = type(e).__name__ + ("" if source_id == CSV_DRAIN_ALL else f": {e}")
    try:
        store.note_csv_drain_crash(source_id, why)
        _DRAIN_UNRECORDED.pop(source_id, None)
    except UnitTimeout:
        _DRAIN_UNRECORDED[source_id] = why
        raise
    except Exception as e2:                                      # noqa: BLE001
        _DRAIN_UNRECORDED[source_id] = why
        print(f"[orchestrator] csv retry drain: the crash of {source_id} could NOT be recorded ({ascii(e2)[:200]}) - "
              f"tried again at the end of the pass", flush=True)


def _record_drain_crashes_again(store) -> list:
    """At the end of the pass, with a new connection: the old one can be closed or broken. Returns the sources whose
    crash is still not on record. After T0 run_once then ends with an error, which is the line of the mail."""
    left = dict(_DRAIN_UNRECORDED)
    _DRAIN_UNRECORDED.clear()
    if not left:
        return []
    try:
        again = type(store)(store.path)
        try:
            for sid, why in sorted(left.items()):
                again.note_csv_drain_crash(sid, why)
        finally:
            again.close()
    except Exception as e:                                       # noqa: BLE001 - said here and by the caller
        print(f"[orchestrator] csv retry drain: the crash of {', '.join(sorted(left))} is NOT ON RECORD "
              f"({ascii(e)[:200]}) - health does not show it", flush=True)
        return sorted(left)
    print(f"[orchestrator] csv retry drain: the crash of {', '.join(sorted(left))} is recorded now, with a new "
          f"connection", flush=True)
    return []


def _drain_ended(store, source_id: str) -> None:
    """A drain ran to its end: the record of an earlier crash goes away. The end means that the queue was empty, or that
    every id the drain took was tried. A drain that its time or its fence stopped, or that held ids back, is not an end
    (_drain_quiet). A drain that was skipped is neither."""
    _DRAIN_UNRECORDED.pop(source_id, None)
    try:
        store.clear_csv_drain_crash(source_id)
    except UnitTimeout:
        raise
    except Exception as e:                                       # noqa: BLE001
        print(f"[orchestrator] csv retry drain: the crash record of {source_id} could not be cleared "
              f"({ascii(e)[:200]})", flush=True)


def _forget_crashes_of_empty_queues(store, candidates, queued: dict) -> None:
    """The leftover drain takes only sources with queued ids. A queue that a tool emptied is an end too."""
    try:
        crashed = [r["source_id"] for r in store.csv_drain_crashes()]
    except UnitTimeout:
        raise
    except Exception as e:                                       # noqa: BLE001
        print(f"[orchestrator] csv retry drain: the crash records could not be read ({ascii(e)[:200]})", flush=True)
        return
    for s in crashed:
        if not queued if s == CSV_DRAIN_ALL else s in candidates and s not in queued:
            _drain_ended(store, s)


_DRAIN_COUNTED: set = set()       # sources whose drain _drain_quiet counted in this pass; run_once empties it


def _drain_quiet(store, source_id: str) -> None:
    """A drain tried ids and had no crash, but did not get to its end. Counted once for each source in a pass: the units
    of a source and the rounds of the leftover drain are one drain here."""
    if source_id in _DRAIN_COUNTED:
        return
    _DRAIN_COUNTED.add(source_id)
    try:
        store.note_csv_drain_quiet(source_id)
    except UnitTimeout:
        raise
    except Exception as e:                                       # noqa: BLE001
        print(f"[orchestrator] csv retry drain: the crash record of {source_id} could not be updated "
              f"({ascii(e)[:200]})", flush=True)

# Sources whose FETCHER renders every served CSV itself, in one batch (updater/usda_csv_batch.py). Neither drain may
# take their queued ids: per id usda runs ~0.094 ids/s, and it stores gzip over objects that are plain (R1206,
# R2299). A queued id of theirs is a table that the batch still owes: _settle_csv_batch books it and clears it.
_BATCH_SERVED = frozenset({"usda"})


def _batch_rows(unit, store) -> dict:
    """{id: its whole csv_retry_queue row} of a source in _BATCH_SERVED, read BEFORE its fetcher starts."""
    return ({r["series_id"]: r for r in store.csv_retries(unit.source_id)} if unit.source_id in _BATCH_SERVED else {})


def _settle_csv_batch(unit, res, store, before: dict) -> None:
    """Book what a fetcher's own CSV batch stored and what it still owes (Result.csv_batch), per id. A stored id leaves
    csv_retry_queue only when its row is the same as in `before` (_batch_rows): a row that was booked, or booked again,
    while the batch ran stands (its time alone does not say it: a second booking may keep the first time, only `attempts`
    moves). An owed id gets a row; a row that is there keeps its age."""
    b = getattr(res, "csv_batch", None)
    if not b:
        return
    rows = {r["series_id"]: r for r in store.csv_retries(unit.source_id)}
    clear = [s for s in b["written"] if s in rows and rows[s] == before.get(s)]
    new = {s: why for s, why in b["owed"].items() if s not in rows}
    stray = sorted(set(rows) - set(b["written"]) - set(b["owed"]))
    if stray:                                       # no drain can pay them: said, for a person
        print(f"[orchestrator] {unit.key}: {len(stray):,} queued id(s) were not seen in this dump and stand "
              f"(first: {stray[0]})", flush=True)
    if new:
        store.enqueue_csv_retry(unit.source_id, list(new), new)
    if clear:
        store.clear_csv_retries(clear)
    print(f"[orchestrator] {unit.key}: csv batch: {len(b['written']):,} table(s) stored, {len(b['owed']):,} owed; "
          f"queue {len(rows):,} -> {len(rows) - len(clear) + len(new):,}", flush=True)


def _drain_csv_retry_queue(unit, blob, store, deadline_ts=None, id_gate=None, skip=None, cap=None) -> dict:
    """Drain the csv retry queue for one unit, bounded per run (the rules are at the call site in run_once).
    A function so its fence trip can be RUN against a StateStore in a test (review R1254 item 1).

    deadline_ts: the epoch time this drain must end by (the leftover drain after the unit loop passes the end of
    the pass budget). The derive budget is what is left of it AFTER id_gate ran, so the gate's own time is charged
    (review AR-413 F2); nothing is derived when less than 0.01 min is left. None = _capped_derive_budget(), as the
    in-loop drain always had.
    id_gate: ids -> (ids to derive, {id: why not}); an id it holds back is not attempted and stays queued with its
    attempts unchanged (the leftover drain's mirror check, _r2_mirror_gate).
    WITH BOTH a gate and a deadline (the leftover drain under r2) the ids are checked and derived IN CHUNKS of
    _gate_chunk() (_drain_gated_chunks): the check's cost follows what the slice can derive, not the 20,000-id cap
    (review AR-285 F3: wid's check of 20,000 ids took ~7.7 min before a derive of a few hundred).
    skip: ids already TRIED in this pass (the leftover drain's later rounds): left out, so no id is attempted, or its
    refailure counted, twice in one pass.
    cap: the ids this call may take from the queue head; None = _CSV_RETRY_CAP. The leftover drain passes what is
    left of the source's PER-PASS cap after its earlier turns, so its rounds never take more than _CSV_RETRY_CAP
    ids of one source in one pass (tests/test_drain_retry_on_no_change.py::test_the_per_pass_cap_holds).
    Returns {queued, attempted, cleared, still_queued, held_back, tried, untried} for the caller's line: `tried` the
    ids the derive actually reached, `untried` the ids of this call it did not reach and did not hold back;
    `cleared_ids` the ids this in-loop call took off the queue (run_once must not queue them again: _without_drained;
    the chunked leftover drain does not report them, nothing queues after it)."""
    _summary = {"queued": 0, "attempted": 0, "cleared": 0, "still_queued": 0, "held_back": 0, "tried": [],
                "untried": 0, "cleared_ids": []}
    # A STORE REGION UNDER REBUILD IS NOT DERIVED FROM (usda, 2026-11-19). jobs/ingest_usda.py holds the
    # `usda_writer` lock while it rebuilds and swaps cubes; a drain in ANOTHER process would derive CSVs from the
    # cube about to be replaced and clear their queued ids. Skipped, the ids stay queued for the next pass. The
    # fresh csv phase needs no check: it follows the fetcher's own ingest in THIS process, after the lock is freed.
    if unit.source_id in _REGION_LOCKS:
        from . import writer_lock                                                  # noqa: PLC0415
        _held = writer_lock.owner(_REGION_LOCKS[unit.source_id])
        if _held is None and unit.source_id == "eia":
            # TAKEN, not only looked at: tools/derive_eia_tables.py could start during the drain, and one of the two
            # would write older rows over the other. usda's own ingest takes its lock in this process, so not here.
            try:
                writer_lock.hold(_REGION_LOCKS["eia"], "the csv retry drain")
            except (SystemExit, OSError) as e:
                _held = writer_lock.owner(_REGION_LOCKS["eia"]) or {"pid": None, "what": str(e)[:200]}
        if _held is not None and _held.get("pid") != os.getpid():
            print(f"[orchestrator] csv retry drain skipped for {unit.source_id}: "
                  f"{writer_lock.lock_path(_REGION_LOCKS[unit.source_id])} is held by pid {_held.get('pid')} "
                  f"({_held.get('what') or _held.get('unverified') or 'unnamed'}) - its ids stay queued"
                  + (" [LOCK OWNER UNJUDGEABLE - failing closed; check the pid and the lock file]"
                     if _held.get("unverified") else ""), flush=True)
            # Carried in the summary, not only printed, so a caller / digest can count lock-skipped drains (a
            # fail-closed lock that never clears would otherwise starve the queue silently - follow-up in #303).
            _summary["region_locked"] = {"lock": _REGION_LOCKS[unit.source_id], "pid": _held.get("pid"),
                                         "what": _held.get("what"), "unverified": _held.get("unverified")}
            return _summary
    if unit.source_id in _BATCH_SERVED:
        _n = store.csv_retry_sources().get(unit.source_id, (0, None))[0]
        if _n:
            print(f"[orchestrator] {unit.source_id}: csv retry queue {_n:,} -> none attempted, its CSVs are rendered "
                  f"in one batch by the fetcher, which goes on with them in its next pass", flush=True)
        _summary["queued"] = _summary["still_queued"] = _n
        return _summary
    _retry_rows = store.csv_retries(unit.source_id)
    # Purge rows that are not catalog ids BEFORE spending budget on them —
    # raw store keys (the old crash path's residue) fail every attempt by
    # construction and would otherwise sit in the queue forever, eating the
    # whole _CSV_RETRY_CAP each run (ember: 20,000 ValueErrors/run).
    _retry_rows, _junk_ids = _split_retry_rows(unit.source_id, _retry_rows)
    if _junk_ids:
        store.clear_csv_retries(_junk_ids)
        print(f"[orchestrator] {unit.source_id}: purged {len(_junk_ids):,} "
              f"malformed csv-retry id(s) — raw store keys (no "
              f"'{unit.source_id}:' prefix) queued by the old crash path; "
              f"they can never resolve", flush=True)
    if skip:
        _retry_rows = [r for r in _retry_rows if r["series_id"] not in skip]
    _summary["queued"] = len(_retry_rows)
    if _retry_rows and _declares_misses_from(unit.source_id):
        _held = _csv_misses_hold_note(unit.source_id)
        if _held:
            # DESIGN_v2 §7: while held the drain routes exactly as today - refailures stay queued with
            # attempts bumped, nothing moves to csv_desktop_owed - and says why.
            print(f"[orchestrator] {unit.source_id}: {_held} - the retry drain keeps today's routing",
                  flush=True)
    _cap = _CSV_RETRY_CAP if cap is None else max(0, min(int(cap), _CSV_RETRY_CAP))
    if _retry_rows and _cap == 0:
        print(f"[orchestrator] {unit.source_id}: csv retry queue {len(_retry_rows):,} -> none attempted, the per-pass "
              f"cap of {_CSV_RETRY_CAP:,} id(s) is spent - all still queued", flush=True)
        _summary["still_queued"] = len(_retry_rows)
        return _summary
    if _retry_rows:
        _retry_ids = [r["series_id"] for r in _retry_rows][:_cap]
        if id_gate is not None and deadline_ts is not None:
            return _drain_gated_chunks(unit, blob, store, _retry_rows, _retry_ids, deadline_ts, id_gate, _summary)
        if id_gate is not None:
            _retry_ids, _held = id_gate(_retry_ids)
            _summary["held_back"] = len(_held)
            if not _retry_ids:
                print(f"[orchestrator] {unit.source_id}: csv retry queue {len(_retry_rows):,} -> none attempted, "
                      f"{len(_held):,} held back (see the lines above), all still queued", flush=True)
                _summary["still_queued"] = len(_retry_rows)
                return _summary
        if deadline_ts is None:
            _budget = _capped_derive_budget()
        else:
            _left = (deadline_ts - time.time()) / 60.0      # AFTER the gate: its HEADs and hashes are charged
            if _left < 0.01:
                print(f"[orchestrator] {unit.source_id}: csv retry queue {len(_retry_rows):,} -> none attempted, the "
                      f"drain's time was spent before the derive (mirror check) - all still queued", flush=True)
                _summary["still_queued"] = len(_retry_rows)
                return _summary
            _budget = {"budget_min": _left}
        _cleared, _refailed, _stop, _reached = _drain_derive_and_book(unit, blob, store, _retry_ids, _budget)
        # ONE FIGURE for the printed line and the summary: the ids that failed again (or the budget never reached),
        # the ids the gate held back, AND the ids past this call's cap, never attempted. The line used to print only
        # the first: eia's read "still queued 0" with 26,717 ids left beyond the 20,000 cap.
        _over_cap = max(0, len(_retry_rows) - _cap)
        _still = len(_refailed) + _summary["held_back"] + _over_cap
        print(f"[orchestrator] {unit.source_id}: csv retry queue "
              f"{len(_retry_rows):,} -> attempted {len(_retry_ids):,}, "
              f"cleared {len(_cleared):,}, still queued {_still:,}"
              + (f", held back {_summary['held_back']:,}" if _summary["held_back"] else "")
              + (f", {_over_cap:,} not attempted (past the cap of {_cap:,})" if _over_cap else ""),
              flush=True)
        _summary.update(attempted=len(_retry_ids), cleared=len(_cleared),
                        still_queued=_still,
                        tried=list(_reached),
                        cleared_ids=[str(s) for s in _cleared],
                        untried=max(0, len(_retry_rows) - len(_reached) - _summary["held_back"]))
        if _stop or _summary["held_back"]:
            if _reached:
                _drain_quiet(store, unit.source_id)
            return _summary
    _drain_ended(store, unit.source_id)
    return _summary


def _without_drained(ids, summary) -> list:
    """`ids` minus the ids this pass's in-loop drain already took off the queue (`cleared_ids` of its summary).

    WHY (2026-12-23, run 51341499501). run_once drains the queue AFTER the fresh derive, and queues that derive's
    budget-deferred ids AFTER the drain. A queued id that the fresh derive also deferred was therefore derived by the
    drain, cleared, and queued again a moment later: insee_bdm held 31,856 ids, "cleared 20,000", and ended the pass
    at 38,436 - its whole deferred set. The drain reads the store this pass has just merged, so what it derived is
    current; queueing it again books a debt that does not exist.
    An id the drain moved to csv_desktop_owed is in `cleared_ids` too: it has its home there. A drain that did not run
    (a fence trip in the fresh phase) reports nothing, and one that stopped early reports only what it booked, so
    every other id is queued as before."""
    drained = set((summary or {}).get("cleared_ids") or []) if isinstance(summary, dict) else set()
    return [s for s in ids if str(s) not in drained] if drained else list(ids)


def _drain_derive_and_book(unit, blob, store, _retry_ids, _budget) -> tuple:
    """Derive `_retry_ids` (queued ids of `unit`'s source) under `_budget` and book the outcome: the body of
    _drain_csv_retry_queue moved out unchanged, so the chunked leftover drain (_drain_gated_chunks) books every
    chunk by the same rules (fence trip, too-large -> csv_desktop_owed, csv_misses and flow-grain debts, cleared,
    attempts). Returns (cleared ids, ids still queued, stop, reached ids) - stop: the derive's budget or fence ended
    it, so a chunk loop must not start another chunk; reached: the ids the derive TRIED (not the ones its budget or
    fence never reached)."""
    _fence_tripped = False
    from . import derive as _derive_mod
    # ITS OWN HARD FENCE (R1246 finding 4). derive_and_put now lets the fence through and
    # stops at once (1 s wait slices, queue cancelled, running PUTs left to finish unbooked),
    # and hands back what it DID on the exception. On a trip: every id it PUT is cleared
    # like any success; every other id counts as not derived - a plain id stays queued, a
    # flow-grain id moves to the desktop debt (that path's rule below). An id a background
    # worker finishes after the trip stays queued (or owed) and is derived again: never booked as
    # derived here. The process cannot exit before that worker's PUT returns (review R1254 item 3).
    try:
        with _unit_deadline(unit.key + " (csv retry drain)", _csv_fence_min()):
            _out = _derive_mod.derive_and_put(
                _retry_ids, blob if blob is not None else _resolve_blob(),
                **({"flow_grain": True} if _csv_grain(unit.source_id) == "flow" else {}),
                **_derive_width_kw(unit.source_id),
                **_budget) or {}
        # TRIED and failed again - not the ids the budget never reached (derive lists those in `failed` too)
        _tried_failed = set(str(s) for s in (_out.get("failed") or [])) - set(
            str(s) for s in (_out.get("deferred_ids") or []))
        _reasons = dict(_out.get("failed_reasons") or {})
        _unreached = set(str(s) for s in (_out.get("deferred_ids") or []))
        _reached = [s for s in _retry_ids if str(s) not in _unreached]
    except UnitTimeout as _trip:
        _fence_tripped = True
        _part = getattr(_trip, "derive_partial", None) or {}
        _done = set(str(s) for s in (_part.get("put_ids") or []))
        _big = {str(k): v for k, v in (_part.get("deferred_large") or {}).items()}
        # a too-large id keeps its own booking (reason and row count): listed as not derived too, the
        # flow rule below re-booked it "budget-deferred" with rows None (review R1254 item 5)
        _none = dict(_part.get("no_numbers") or {})
        _out = {"failed": [s for s in _retry_ids if str(s) not in _done and str(s) not in _big and str(s) not in _none],
                "deferred_large": _big, "no_numbers": _none, "csv_spans": dict(_part.get("csv_spans") or {})}
        _tried_failed = set(str(s) for s in (_part.get("failed") or []))
        _reasons = dict(_part.get("failed_reasons") or {})
        _reached = [s for s in _retry_ids if str(s) in _done or str(s) in _tried_failed or str(s) in _big or str(s) in _none]
        print(f"[orchestrator] {unit.key}: csv retry drain exceeded its fence - {len(_done):,} "
              f"id(s) derived and cleared, {len(_out['failed']):,} kept as not derived",
              flush=True)
    _refailed = set(str(s) for s in (_out.get("failed") or []))
    # A queued id that turns out too large for the runner leaves the retry
    # queue (it can never succeed there) and moves to csv_desktop_owed.
    _large_q = {str(k): int(v) for k, v in
                (_out.get("deferred_large") or {}).items()}
    _book_csv_desktop_owed(store, unit.source_id, _large_q)
    _none_q = set(str(s) for s in (_out.get("no_numbers") or {}))      # leaves the queue as a too-large id does
    _book_no_numbers(store, unit.source_id, _out if not _fence_tripped else {**_out, "put_ids": sorted(_done)},
                     blob if blob is not None else _resolve_blob())
    if _csv_misses(unit.source_id) == "desktop_owed":
        # (ilostat's R1144, ported into the drain when it moved out of run_once): every id that did not
        # derive - refailed, budget-deferred, or not reached before a fence trip - goes to csv_desktop_owed
        _refailed = _drain_residue_to_debts(store, unit.source_id, _out, _refailed)
    elif _csv_grain(unit.source_id) == "flow":
        # FLOW-GRAIN IDS DO NOT BELONG IN THIS QUEUE AT ALL (condition 2): a
        # legacy or refailed row can never succeed on a later runner. Move every
        # one that did not derive to the desktop debt and drop it from the queue.
        _dead = sorted(set(_refailed) | set(str(s) for s in (_out.get("deferred_ids") or [])))
        if _dead:
            _book_csv_desktop_owed(store, unit.source_id, {s: None for s in _dead},
                                   reason=_DESKTOP_OWED_BUDGET)
            _refailed = set()
    _cleared = [s for s in _retry_ids if s not in _refailed]
    if _cleared:
        store.clear_csv_retries(_cleared)
        _record_for_catalog_sync([s for s in _cleared if s not in _large_q and s not in _none_q
                                  and s not in set(str(x) for x in (_out.get("failed") or []))])
    # AN ATTEMPT IS COUNTED (review AR-413 O5). A refailure used to stay queued with attempts unchanged, so the
    # counter read 2 after 20 refailing fed_board drains, and csv_retries could not put a permanently failing
    # head behind ids never tried. Only ids that were TRIED, failed again and STAY queued are counted.
    _bump = sorted(s for s in _refailed if s in _tried_failed)
    if _bump:
        store.note_csv_retry_refailed({s: _reasons.get(s) for s in _bump})
    _stop = bool(_out.get("deferred_ids")) or _fence_tripped
    return _cleared, _refailed, _stop, _reached


def _gate_chunk() -> int:
    """Ids per mirror-check + derive chunk of the leftover drain under r2: AQUEDUCT_RETRY_GATE_CHUNK, default 500
    (wid derives ~28 ids/min, so a 15-min share is ~400 ids). A non-positive or unreadable value falls back to 500."""
    try:
        c = int(os.environ.get("AQUEDUCT_RETRY_GATE_CHUNK", "") or 500)
    except ValueError:
        c = 500
    return c if c > 0 else 500


def _drain_gated_chunks(unit, blob, store, rows, cand, deadline_ts, id_gate, summary) -> dict:
    """_drain_csv_retry_queue with a gate AND a deadline: check `cand` (the capped queue head) a chunk at a time and
    derive each chunk's kept ids before checking the next, until the deadline, the derive's own budget or fence, or
    the end of `cand`. An id the check holds back stays queued, attempts unchanged, and the next chunk is checked:
    a held head does not stop the slice (the R1842 fixed-head class). Same summary keys as the caller."""
    sid = unit.source_id
    chunk = _gate_chunk()
    attempted = cleared = held = held_checked = 0
    reached: list = []
    i = 0
    while i < len(cand):
        if time.time() >= deadline_ts:
            break
        part = cand[i:i + chunk]
        i += len(part)
        keep, why = id_gate(part)
        held += len(why)
        # an id the check did not reach before the deadline is not "held back" for the next round: it is untried
        held_checked += sum(1 for v in why.values() if not str(v).startswith("not checked"))
        if not keep:
            continue
        left = (deadline_ts - time.time()) / 60.0          # AFTER this chunk's check: its HEADs and hashes are charged
        if left < 0.01:
            i -= len(keep)                                  # checked, kept, never derived: not "reached"
            break
        _c, _r, stop, _reached = _drain_derive_and_book(unit, blob, store, keep, {"budget_min": left})
        attempted += len(keep)
        cleared += len(_c)
        reached += list(_reached)
        if stop:
            break
    summary["held_back"] = held
    if attempted == 0:
        print(f"[orchestrator] {sid}: csv retry queue {len(rows):,} -> none attempted, {held:,} held back (see the "
              f"lines above), all still queued"
              + ("; the drain's time was spent before the derive (mirror check)" if time.time() >= deadline_ts
                 else ""), flush=True)
        summary["still_queued"] = len(rows)
        return summary
    print(f"[orchestrator] {sid}: csv retry queue {len(rows):,} -> attempted {attempted:,}, cleared {cleared:,}, "
          f"still queued {len(rows) - cleared:,}" + (f", held back {held:,}" if held else "")
          + f" (checked and derived in chunks of {chunk:,}: {min(i, len(cand)):,} of {len(cand):,} reached)",
          flush=True)
    summary.update(attempted=attempted, cleared=cleared, still_queued=len(rows) - cleared, tried=reached,
                   untried=max(0, len(rows) - len(reached) - held_checked))
    if i >= len(cand) and not stop and not held:
        _drain_ended(store, sid)
    elif reached:
        _drain_quiet(store, sid)
    return summary


# THE LEFTOVER DRAIN (review AR-413, decisions D1-D6 of 2026-10-31). The in-loop drain runs only inside the CSV
# phase of a pass that ran update() and merged (ok/partial, or a transient_fail with a changed set). A source whose
# probe matched (no_change), that was NOT DUE or that was BUDGET SKIPPED (G1) parks its ids until it next runs
# update() on a changed upstream: months for a
# quarterly or annual publisher, while the resumable fetchers hand over every key on their first pass and the
# desktop defers most of them to the queue. So AFTER the unit loop, in the pass's LEFTOVER time only, those
# sources' queues are drained under ONE budget for the whole pass, in a ROTATED order (below):
#   * the budget is the run ceiling's remainder minus _DRAIN_MARGIN_MIN (the push-state headroom stays), capped at
#     _drain_max_min() (AQUEDUCT_RETRY_DRAIN_MAX_MIN, default 120; review AR-413 F1), and the cap alone when no
#     ceiling is set; nothing starts below _DRAIN_FLOOR_MIN;
#   * each source's drain is the same _drain_csv_retry_queue (cap, fence, flow-grain and desktop_owed rules), with
#     ITS OWN deadline: min(the pass deadline, its start + AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN, default 15). The
#     same deadline bounds its mirror check (_r2_mirror_gate), which under r2 runs a chunk at a time between derives
#     (_drain_gated_chunks, review AR-285 F3). The drain is WORK-CONSERVING (AR-285 F1): time a round leaves goes, in
#     further rounds, to the sources that still hold ids (_drain_leftover_retries), so one never-emptying source
#     still uses the whole budget when it is alone;
#   * THE ORDER ROTATES (2026-11-17). It was oldest-enqueued first with the whole pass budget to the first source.
#     A source whose queue never empties (usda 68,983 ids, wid 39,230 on the state copy of 2026-11-14) kept the
#     oldest stamp, went first on every pass and took the whole budget, so later sources (imf_imts_direct, three
#     unctad sources) were not reached in 13 passes. Now the candidates go in RING order: the ring is every
#     source with queued ids that THIS pass could drain (drain_ring: this pass's route, lanes out), sorted by id,
#     its pointer moves by one each UTC day (rotate_drain_order: ring[day %
#     n]), and the source the pointer stands on goes first whenever it is a candidate. No state records when a
#     source was last drained, so the day is the rotation's clock. Oldest-first was the order of #212 (AR-413), not a decision
#     with a reason against rotating: no rule in AR-413's record or the ledger depends on it;
#   * it holds the source's unit leases for its own budget plus the margin; a lease held by another run skips the
#     source with a printed line (no `locked` run row);
#   * NOTHING is written to unit_state, source_state or runs: the no_change / NOT DUE records stay exactly as the
#     loop wrote them (imf_imts_direct settles its handed mark on last_error), and the drain's time is on its own
#     `>>> <unit> (csv retry drain)` / `<<< <unit> took Ns` lines, never in a unit's dur_s;
#   * not on a cloud runner: under r2 a runner holds only the files its own pass wrote, and a no_change, NOT DUE
#     or BUDGET SKIPPED pass wrote none, so every id would fail (and a flow-grain or desktop_owed queue would move wholesale to
#     csv_desktop_owed);
#   * under AQUEDUCT_BACKEND=r2 (the desktop before T0) an id is derived only when every local store file it reads
#     is R2's object (_r2_mirror_gate): a mirror behind R2 would regress a served CSV (R383/R548);
#   * an error in one source's drain is printed and the next source is drained; only KeyboardInterrupt and
#     SystemExit leave.
_DRAIN_MARGIN_MIN = 15.0
_DRAIN_FLOOR_MIN = 1.0
_DRAIN_PER_SOURCE_MIN = 15.0
_DRAIN_MAX_DEFAULT_MIN = 120.0    # the whole pass's leftover-drain cap (_drain_max_min); was the derive budget, 45


def _drain_per_source_min() -> float:
    """One source's share of the leftover drain: AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN, default 15. A non-positive or
    unreadable value falls back to 15, never to "the whole pass budget" (that is the starvation this bounds)."""
    try:
        p = float(os.environ.get("AQUEDUCT_RETRY_DRAIN_PER_SOURCE_MIN", "") or _DRAIN_PER_SOURCE_MIN)
    except ValueError:
        p = _DRAIN_PER_SOURCE_MIN
    return p if p > 0 else _DRAIN_PER_SOURCE_MIN


def leftover_source_min(left_min: float, per_source_min: float) -> float:
    """Minutes one source of the leftover drain may use: min(what is left of the pass budget, its own share). The
    replay (tools/measure_ci_lag.py) sizes each source with this same rule."""
    return max(0.0, min(left_min, per_source_min))


def drain_ring(queued: dict, route=None, lane=()) -> list:
    """The rotation's ring: the sources with queued ids ({source_id: (n, oldest)} of csv_retry_sources) that THIS
    pass could drain - in `route` (run_once's units that passed the location, PROTECTED and GIANT SKIP filters;
    None = no filter) and not served by a lane - sorted by id.

    NOT the whole queue (review AR-285 F2): on the 2026-11-14 copy 13 of the 20 queued sources were cloud-routed,
    which the leftover drain never runs; each of their ring days handed the head to the local source that follows
    them alphabetically (unctad_criticalmineralstradebypart first on 8 of 20 days, wid in the top 3 on 5 of 20)."""
    r = None if route is None else set(route)
    return sorted(s for s, v in (queued or {}).items()
                  if (v or (0, None))[0] > 0 and (r is None or s in r) and s not in set(lane or ()))


def _drain_rotation_day() -> int:
    """The UTC day number (days since the epoch) of now: the leftover drain's rotation clock."""
    return int(time.time() // 86400)


def rotate_drain_order(order, day: int, ring=None) -> list:
    """`order` (drain_order's candidates) put in RING order from the day's pointer.

    `ring` is every source with queued ids (csv_retry_sources' keys), sorted by id; the pointer is ring[day % len]
    and each candidate sorts by its distance after the pointer. A STABLE ring, not the candidate list: this pass's
    candidates (no_change / NOT DUE / BUDGET SKIPPED) change from pass to pass and the oldest-enqueued order moves as
    queues drain, so a rotation of the candidate list itself gave no bound (review of this change, F3: 20 sources,
    3 reached per pass, 80% daily membership -> median worst gap 43 days). With the ring, a source is reached on
    the day the pointer stands on it whenever it is a candidate that day, whatever the others do; the ring changes
    only when a source's queue empties or a new source queues. No ring (or a candidate not in it): the ring is the
    sorted candidates. The replay calls it with its own pass time and ring."""
    order = list(order)
    if not order:
        return order
    r = sorted(set(ring or ()) | set(order))
    pos = {s: i for i, s in enumerate(r)}
    k = int(day) % len(r)
    return sorted(order, key=lambda s: ((pos[s] - k) % len(r), s))


def _drain_margin_min() -> float:
    try:
        m = float(os.environ.get("AQUEDUCT_RETRY_DRAIN_MARGIN_MIN", "") or _DRAIN_MARGIN_MIN)
    except ValueError:
        m = _DRAIN_MARGIN_MIN
    return max(0.0, m)


def _drain_max_min() -> float:
    """The CAP on the whole pass's leftover drain: AQUEDUCT_RETRY_DRAIN_MAX_MIN, default _DRAIN_MAX_DEFAULT_MIN
    (120). A non-positive or unreadable value falls back to 120, never to "unbounded".

    WHY 120, NOT THE DERIVE BUDGET (45) IT WAS. The cap exists for AR-413 F1: with AQUEDUCT_RUN_BUDGET_MIN=2880
    (run_local_heavy.ps1's default, unclamped under -SkipCiCheck or after T0) "remainder minus margin" alone gave
    one drain 2,865 min. Any FINITE cap closes that; 45 was borrowed from the derive budget, not sized. On a
    clamped scheduled pass the remainder minus the margin binds first whenever it is below the cap, so the cap only
    decides how much of a long leftover window is used: at 45, a pass with ~80 min left used 45. At 120 the
    unclamped worst case is 120 min of drain (each source's turn still at most its per-source share, its lease TTL
    that share plus the margin), not ~47 h."""
    try:
        c = float(os.environ.get("AQUEDUCT_RETRY_DRAIN_MAX_MIN", "") or _DRAIN_MAX_DEFAULT_MIN)
    except ValueError:
        c = _DRAIN_MAX_DEFAULT_MIN
    return c if c > 0 else _DRAIN_MAX_DEFAULT_MIN


def _leftover_drain_min() -> float:
    """Minutes the leftover drain may use, for the whole pass: min(the run ceiling's remainder minus the margin,
    _drain_max_min()); with no ceiling (AQUEDUCT_RUN_BUDGET_MIN <= 0) the cap. Never negative.

    CAPPED (review AR-413 F1): run_local_heavy.ps1 sets AQUEDUCT_RUN_BUDGET_MIN=2880, so "remainder minus margin"
    alone gave one source's drain 2,865 minutes - a pass that sat in drains for up to ~47 h holding its locks.

    THE TRADE-OFF OF THE 120 DEFAULT (it was 45). The budget is 2,880 again whenever run_local_heavy.ps1 skips its
    clamp (after T0, or -SkipCiCheck): there the cap ALONE bounds the drain, so such a pass may now sit up to 120 min
    in drains after the unit loop, holding the run lock, instead of 45. That stays finite and is the whole of F1's
    fix: 120, not 2,865. Each source's turn is still at most its share (_drain_per_source_min, 15), so no unit
    lease is held past share + margin. On a clamped pass the remainder minus the margin binds whenever it is
    below 120, and the margin and the runner's push allowance and hard stop are untouched."""
    cap = _drain_max_min()
    rem = _remaining_run_min()
    return leftover_drain_budget_min(rem, _drain_margin_min() if rem is not None else 0.0, cap)


def leftover_drain_budget_min(rem_min, margin_min, cap_min) -> float:
    """_leftover_drain_min's arithmetic on its three inputs (the run ceiling's remainder, None = no ceiling; the
    margin; the cap), so tools/measure_ci_lag.py's replay sizes the drain with the same rule. Unchanged."""
    if rem_min is None:
        return cap_min
    return max(0.0, min(rem_min - margin_min, cap_min))


def drain_candidates(drain_ok: dict, drain_block) -> dict:
    """run_once's leftover-drain candidates: {source_id: [units]} of _drain_ok, minus every source with a unit in
    _drain_block ((source_id, key) pairs: a unit that ran its update, was locked, failed its probe or answered an
    undeterminable one). Moved out of run_once unchanged; the replay calls it."""
    _blocked = {s for s, _k in drain_block}
    return {s: us_ for s, us_ in drain_ok.items() if s not in _blocked}


def drain_order(candidates, queued: dict, lane=()) -> tuple:
    """(have, order) of _drain_leftover_retries: `have` = the candidates with queued ids ({source_id: (n, oldest
    enqueued)} from StateStore.csv_retry_sources), `order` = those not served by a lane, oldest-enqueued first.
    Moved out unchanged; the replay calls it."""
    have = {s: queued[s] for s in candidates if (queued.get(s) or (0, None))[0] > 0}
    order = [s for _lo, s in sorted(((lo or ""), s) for s, (_n, lo) in have.items() if s not in lane)]
    return have, order


class _HeadOnlyS3:
    """An R2 client for the drain's mirror check that can HEAD and nothing else. _compare_one GETs a WHOLE object
    when its multipart layout is unknown (_r2_object_md5); in a drain that could be an 18 GB file (review AR-413
    F2). Refused here, _r2_object_md5 answers None and the file reads "unproven", so its ids are held back."""

    def __init__(self, s3):
        self._s3 = s3

    def head_object(self, **kw):
        return self._s3.head_object(**kw)

    def get_object(self, **kw):
        raise RuntimeError("the csv retry drain's mirror check never reads a whole object")


def _r2_mirror_gate(source_id: str, deadline_ts: "float | None" = None, cache: "dict | None" = None):
    """The leftover drain's mirror check, or None where none is needed (backend local/selfhost, or after T0).

    Under AQUEDUCT_BACKEND=r2 the derive READS this machine's mirror and WRITES the served CSV, and a no_change,
    NOT DUE or BUDGET SKIPPED pass wrote no store file, so the mirror can be behind R2 (R383, R548: the eurostat MIGR_ASYUMWITM case).
    Every local file an id reads (core.derive_csv._read_set) is compared with R2's object of the same key by
    core.derive_csv._compare_one - the --only gate's comparison, md5 or the multipart ETag (_local_digests) and a
    HEAD - once per file per drain. An id with any file not "equal" is held back: not attempted, still queued,
    attempts unchanged, and the file is named. An id that does not resolve here passes: derive fails it and its
    attempt is counted. No R2 client: everything is held back (fail closed).
    BOUNDED (review AR-413 F2): the check stops at `deadline_ts` and holds back every id it did not reach; and it
    never GETs an object (_HeadOnlyS3), so a file in an unknown multipart layout reads "unproven" and is held back.
    One file's md5 is not interrupted once started."""
    from core import cutover                                         # noqa: PLC0415
    b = (os.environ.get("AQUEDUCT_BACKEND", "local") or "local").strip().lower()
    if b != "r2" or cutover.is_cut_over():
        return None
    # KEPT ACROSS CALLS (review AR-285 F3): the chunked drain calls the gate once per chunk, and `cache` (one dict
    # per source per pass, from _drain_leftover_retries) carries each file's verdict across that source's turns, so a
    # file is compared once per pass, not once per chunk or turn. A file is named once per gate.
    seen = cache if cache is not None else {}
    named: set = set()

    def gate(ids):
        from core import derive_csv as _dc, r2_util                   # noqa: PLC0415
        from econdl import _resolve                                  # noqa: PLC0415
        from .blob import R2_BUCKET                                  # noqa: PLC0415
        data_root = os.path.abspath(_resolve.default_data_root())
        try:
            s3 = _HeadOnlyS3(r2_util.client())
        except Exception as e:                                       # noqa: BLE001 - fail closed, loudly
            print(f"[orchestrator] {source_id}: csv retry drain HOLDS BACK all {len(ids):,} id(s): no R2 client to "
                  f"compare the mirror with ({type(e).__name__}: {str(e)[:80]})", flush=True)
            return [], {s: "no R2 client" for s in ids}
        keep, held, named_now = [], {}, set()
        for i, sid in enumerate(ids):
            if deadline_ts is not None and time.time() >= deadline_ts:
                rest = ids[i:]
                held.update({s: "not checked: the drain's time ran out in the mirror check" for s in rest})
                print(f"[orchestrator] {source_id}: the drain's time ran out in the mirror check - {len(rest):,} "
                      f"id(s) not checked, held back and still queued", flush=True)
                break
            try:
                files = _dc._read_set(sid, _resolve.resolve(sid), data_root)
            except Exception:                                        # noqa: BLE001 - derive fails it, counted
                keep.append(sid)
                continue
            bad = None
            for f in files:
                c = seen.get(f)
                if c is None:
                    c = seen[f] = _dc._compare_one(s3, R2_BUCKET, f, data_root)
                if c["verdict"] != "equal":
                    bad = (f, c)
                    break
            if bad is None:
                keep.append(sid)
                continue
            f, c = bad
            held[sid] = f"{c['verdict']}: {f}"
            named_now.add(f)
            if f not in named:
                named.add(f)
                print(f"[orchestrator] {source_id}: csv retry drain HOLDS BACK the ids reading a file that is not "
                      f"R2's object ({c['verdict']}): {c['local']} | R2 {c['r2']}", flush=True)
        if held:
            print(f"[orchestrator] {source_id}: {len(held):,} of {len(ids):,} id(s) held back by the mirror check "
                  f"({len(named_now):,} file(s)); they stay queued until the mirror is level with R2", flush=True)
        return keep, held
    return gate


def _drain_leftover_retries(candidates: dict, blob, store, route=None) -> list:
    """Drain the retry queues of `candidates` ({source_id: [units]}: sources whose every unit this pass was an
    earned no_change, NOT DUE or BUDGET SKIPPED) in the pass's leftover time. Rules: the block comment above.
    `route`: the sources this pass could drain (run_once's _drain_route), for the rotation ring; None = the whole
    queue. Returns [(source_id, summary or None)], one entry per TURN (a source can have several, one per round)."""
    done: list = []
    if not candidates:
        return done
    queued = store.csv_retry_sources()
    have = drain_order(candidates, queued)[0]
    _forget_crashes_of_empty_queues(store, candidates, queued)
    if not have:
        # SAID, not silent (review AR-413 P9): a pass with quiet sources and nothing parked is a fact a reader of
        # the log needs, or "no drain line" cannot be told from "the drain never ran".
        print(f"[orchestrator] csv retry drain after the unit loop: 0 candidates with queued ids "
              f"({len(candidates)} no_change/NOT DUE/BUDGET SKIPPED source(s) checked)", flush=True)
        return done
    if _here() == "cloud":
        print(f"[orchestrator] csv retry drain after the unit loop: NOT on a cloud runner - "
              f"{sum(n for n, _ in have.values()):,} parked id(s) of {len(have)} no_change/NOT DUE/BUDGET SKIPPED source(s) not "
              f"drained on this pass (a runner holds only the files its own pass wrote)", flush=True)
        return done
    lane = sorted(s for s in have if _served_by_lane(s) or s in _BATCH_SERVED)
    if lane:
        print(f"[orchestrator] csv retry drain: served by a lane or a batch of their own, never drained here: "
              f"{', '.join(lane)}", flush=True)
    day = _drain_rotation_day()
    # the candidates (lanes left out) in RING order from the UTC day's pointer (the block comment above); the ring is
    # the sources THIS pass could drain (review AR-285 F2)
    order = rotate_drain_order(drain_order(candidates, queued, lane)[1], day, drain_ring(queued, route, lane))
    if not order:
        return done
    budget = _leftover_drain_min()
    margin = _drain_margin_min()
    per_source = _drain_per_source_min()
    if budget < _DRAIN_FLOOR_MIN:
        print(f"[orchestrator] csv retry drain after the unit loop: no leftover time ({budget:.1f} min after the "
              f"{margin:.0f}-min margin) - {len(order)} source(s) with parked ids not drained: "
              f"{', '.join(order[:12])}{' ...' if len(order) > 12 else ''}", flush=True)
        return done
    deadline = time.time() + budget * 60.0
    print(f"[orchestrator] csv retry drain after the unit loop: {len(order)} no_change/NOT DUE/BUDGET SKIPPED source(s) with "
          f"parked ids, {budget:.1f} min of leftover time ({margin:.0f}-min margin kept), at most "
          f"{per_source:g} min per source, in rotation order from {order[0]} (UTC day {day}): "
          f"{', '.join(order[:12])}{' ...' if len(order) > 12 else ''}", flush=True)
    # WORK-CONSERVING ROUNDS (review AR-285 F1). Round 1 gives each source, in rotation order, its own share. Time
    # the round did not use goes to the sources that still hold ids, round after round, each again at most its
    # share, until the pass budget is spent. One pass over the order with no second round left most of the budget
    # idle: wid alone used 15 of 45 min, where the old whole-budget rule used 45 (probe_idle.py). A source goes into
    # the next round only when its turn tried ids and left ids queued that it did not reach; a later turn leaves out
    # every id an earlier turn of this pass tried (skip), so a source whose ids all fail fast, or that the mirror
    # check holds back, is not run again, and no refailure is counted twice in one pass.
    caches: dict = {}                                       # one mirror-check cache per source for the whole pass
    tried: dict = {}                                        # ids each source's turns TRIED this pass (never twice)
    pending, rnd = list(order), 1
    while pending:
        again = []
        for i, sid in enumerate(pending):
            left = (deadline - time.time()) / 60.0
            if left < _DRAIN_FLOOR_MIN:
                if rnd == 1:
                    print(f"[orchestrator] csv retry drain: leftover time spent - {len(pending) - i} source(s) not "
                          f"drained this pass: {', '.join(pending[i:i + 12])}"
                          f"{' ...' if len(pending) - i > 12 else ''}", flush=True)
                again = []
                break
            summ, err, ran_out, ran = _leftover_turn(candidates[sid], sid, blob, store, deadline, budget, margin,
                                                      per_source, caches, tried)
            if not ran:
                continue
            done.append((sid, summ))
            s_ = summ if isinstance(summ, dict) else {}
            # ANOTHER ROUND only for a source whose turn tried ids and left ids it did not reach (not ids it refailed
            # or held back): it never re-tries an id in the same pass, so a refailure is counted once per pass
            # and only while its PER-PASS cap is not spent (_CSV_RETRY_CAP ids of one source per pass, all rounds)
            if (err is None and s_.get("attempted", 0) > 0 and s_.get("untried", s_.get("still_queued", 0)) > 0
                    and len(tried.get(sid, ())) < _CSV_RETRY_CAP):
                again.append(sid)
        if not again or rnd >= _DRAIN_MAX_ROUNDS:
            break
        rnd += 1
        left = (deadline - time.time()) / 60.0
        if left < _DRAIN_FLOOR_MIN:
            break
        print(f"[orchestrator] csv retry drain round {rnd}: {left:.1f} min left go to {len(again)} source(s) that "
              f"still hold ids: {', '.join(again[:12])}{' ...' if len(again) > 12 else ''}", flush=True)
        pending = again
    if done:                                                # at least one source had its turn
        _drain_ended(store, CSV_DRAIN_ALL)
    return done


_DRAIN_MAX_ROUNDS = 100       # a backstop only: each round needs a turn that tried ids and left some unreached


def _leftover_turn(units, sid, blob, store, deadline, budget, margin, per_source, caches, tried=None) -> tuple:
    """One source's turn of the leftover drain: its leases, its own deadline min(the pass deadline, now + its
    share), the drain and its gate under that deadline, the >>> / <<< lines. Returns (summary or None, the error or
    None, whether the turn ran to its own deadline, whether it ran at all - False when a lease was refused)."""
    left = (deadline - time.time()) / 60.0
    unit = units[0]
    mine = leftover_source_min(min(left, budget), per_source)   # this source's own share of the pass budget
    ttl = int((mine + margin) * 60.0) + 1                      # mine <= _drain_max_min(): the TTL is capped too
    got = []
    for u in units:
        if not store.claim_lease(u.key, owner=OWNER, ttl_s=ttl):
            break
        got.append(u.key)
    if len(got) != len(units):
        for k in got:
            store.release_lease(k, owner=OWNER)
        held = store.lease_holder(units[len(got)].key) if hasattr(store, "lease_holder") else None
        print(f"[orchestrator] csv retry drain skipped for {sid}: {units[len(got)].key} is leased by "
              f"{(held or {}).get('owner', 'another run')} - its ids stay queued", flush=True)
        return None, None, False, False
    print(f"[orchestrator] >>> {unit.key} (csv retry drain)", flush=True)
    t = time.time()
    # ITS OWN DEADLINE, never past the pass's: a source that never empties uses its share and the next one runs
    src_deadline = min(deadline, t + leftover_source_min((deadline - t) / 60.0, per_source) * 60.0)
    summ, err = None, None
    try:
        done_ids = (tried if tried is not None else {}).setdefault(sid, set())
        summ = _drain_csv_retry_queue(unit, blob, store, deadline_ts=src_deadline,
                                      id_gate=_r2_mirror_gate(sid, src_deadline, cache=caches.setdefault(sid, {})),
                                      skip=set(done_ids), cap=_CSV_RETRY_CAP - len(done_ids))
        done_ids.update((summ or {}).get("tried") or [] if isinstance(summ, dict) else [])
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as e:                                   # noqa: BLE001 - one source's drain, never the pass
        err = e
        try:
            print(f"[orchestrator] csv retry drain FAILED for {sid} - {no_request_query(ascii(e))[:300]}; "
                  f"its ids stay queued, the pass goes on", flush=True)
        except Exception:                                        # noqa: BLE001
            pass
        _note_drain_crash(store, sid, e)
    finally:
        for k in got:
            try:
                store.release_lease(k, owner=OWNER)
            except Exception:                                    # noqa: BLE001
                pass
    ran_out = time.time() >= src_deadline - 1.0
    s_ = summ if isinstance(summ, dict) else {}
    tail = ("FAILED" if err is not None else
            f"attempted {s_.get('attempted', 0):,}, cleared {s_.get('cleared', 0):,}, "
            f"still queued {s_.get('still_queued', 0):,}")
    print(f"[orchestrator] <<< {unit.key} took {time.time() - t:,.0f}s (csv retry drain: {tail})", flush=True)
    return summ, err, ran_out, True


def _split_retry_rows(source_id: str, rows: list) -> "tuple[list, list[str]]":
    """Partition csv_retry_queue rows into (retryable_rows, malformed_ids).

    A queue row is retryable only when its series_id is a CATALOG id — always
    `<source>:<native>` by construction (broaden_catalog and every per-family
    cataloguer build ids that way). Raw STORE keys carry no source prefix and can
    never resolve: `_resolve.resolve()` splits on the first ':' and a bare key
    either crashes (ValueError on unpack) or routes to a nonexistent source. The
    old crash path in _derive_changed_csvs queued store keys verbatim, so ember
    parked 161,843 of them and re-failed 20,000 per run without ever draining
    (run 32816867502). The caller PURGES the malformed ids, loudly — retrying
    them is pure cost with a mechanically impossible success."""
    pre = source_id + ":"
    good: list = []
    junk: "list[str]" = []
    for r in rows:
        sid = str(r["series_id"])
        (good.append(r) if sid.startswith(pre) else junk.append(sid))
    return good, junk


# Sources whose flow id is the FIRST ':'-segment of the store key rather than the
# '='-stripped form. unsdg stores BOTH `AG_LND_DGRD:AFG|Sex=FEMALE` and the undimensioned
# `AG_LND_DGRD:AFG` against the single catalog id `unsdg:AG_LND_DGRD`. The '=' rule below
# maps the dimensioned keys and MISSES every undimensioned one — measured 2026-08-07:
# 37,822 of 227,955 keys (16.6%), which is far more than enough to demote the source to
# `partial` on every run however complete its catalogue is. Mirrors `_FLOW_GRAIN` in
# clients/python/econdl/_resolve.py, which SERVES by this same boundary: if the two ever
# disagree, the catalogue advertises ids the coherence mapper cannot resolve.
_FIRST_SEGMENT_FLOW = {"unsdg"}


# TABLE-GRAIN sources: ONE catalog id is a whole TABLE, and the store keys inside it carry
# extra dimensions the id omits. The catalog native id is a fixed SELECTION OF POSITIONS from
# the store key's dot-parts, so neither the exact rule nor `_flow_of`'s `=`-stripping can
# bridge them and EVERY changed key misses. That is the R221/R245 fingerprint — unmapped
# equals the source's own distinct-key count — and because zero-mapped-with-rows still
# demotes (§5.7), the source is `partial` forever, never sets last_success_utc (R231) and its
# served CSVs never re-derive. Measured 2026-08-26 on run 32970841711:
#   imf_mfsma_direct 3,016 unmapped == 3,016 distinct store keys
#   imf_mfsir_direct 3,423 == 3,423     imf_mfsfmp_direct 284 == 284
#
# Each entry MIRRORS that source's resolver in clients/python/econdl/_resolve.py — the code
# that SERVES it. Derive and serve must share ONE key-encoding definition (R192), so
# tests/test_table_grain_mapping.py round-trips every entry through the REAL resolver
# predicate and fails if a position, a part count or a resolver regex moves. Do not add an
# entry from a docstring alone; measure the store first (R269).
#
#   positions  indices into the dot-parts AFTER the flow, in catalog-id order
#   n_parts    exact number of dot-parts required, or None to leave it unpinned
#   tail_flow  the resolver ALSO asserts the last part == the flow (imts's ends_with)
#   nonempty   the resolver's wildcards are `[^.]+`, so a key with an EMPTY part must not map
#
# Reducing more permissively than the resolver matches is not a near-miss: it maps a key the
# resolver would refuse, so the id derives from a predicate that never selects that key and
# the changed series stays stale while `unmapped` reports clean (R380's shape). `tail_flow`
# and `nonempty` exist only to keep this reduction no weaker than the predicate it mirrors.
_TABLE_GRAIN = {
    # _resolve_imf_mfs_tables — starts_with(f"{flow}:{country}.{freq}."); part count varies
    # by flow (measured: 4 for MFS_IR, 5 for MFS_DC), so it stays unpinned.
    "imf_mfsdc_direct":  ((0, 1), None, False, False),
    "imf_mfsma_direct":  ((0, 1), None, False, False),
    "imf_mfsofc_direct": ((0, 1), None, False, False),
    "imf_mfsfmp_direct": ((0, 1), None, False, False),
    "imf_mfsir_direct":  ((0, 1), None, False, False),
    "imf_bopagg_direct": ((0, 1), None, False, False),
    "imf_psbs_direct":   ((0, 1), None, False, False),
    "imf_ctot_direct":   ((0, 1), None, False, False),
    "imf_er_direct":     ((0, 1), None, False, False),
    # _resolve_imf_imts_direct — starts_with(flow:country.) & ends_with(.freq.ind.flow),
    # so the FIFTH part is the flow repeated; `(0,2,3) of 5` alone would not assert that.
    "imf_imts_direct":   ((0, 2, 3), 5, True, False),
    # _resolve_imf_pip_direct / _dip_direct — position-exact regex whose wildcards are
    # `[^.]+`, so an empty part must not map (BOP_AGG shows empty parts exist in this family).
    "imf_pip_direct":    ((3, 4, 5), 7, False, True),
    "imf_dip_direct":    ((1, 3, 4), 5, False, True),
    # _resolve_imf_gsli_direct / _qgfs_direct — same class, wildcards are `[^.]*`.
    "imf_gsli_direct":   ((2, 3), 11, False, False),
    "imf_qgfs_direct":   ((1, 2), 7, False, False),
}


# eia's dot-prefix table grain: dataset -> prefix depth. SOURCE OF TRUTH is
# tools/catalog_eia_tables.py::DEPTH (the measured map the cataloguer used to mint
# the 268,495 table ids); tests/test_catalog_scope_subset.py asserts the two maps
# are EQUAL so they cannot drift apart silently (R349 class). The resolver serves
# a table id with `(series_id == prefix) | starts_with(series_id, prefix + '.')`
# (_resolve_eia), so a changed leaf key belongs to exactly the table id given by
# its dataset's measured depth. R497: before this rule the mapper had no eia path,
# every changed key sat unmapped, and the run demoted forever while 598 served EBA
# CSVs went stale.
_EIA_DEPTH = {
    "AEO.2014": 3, "AEO.2015": 3, "AEO.2016": 3, "AEO.2017": 3, "AEO.2018": 3,
    "AEO.2019": 3, "AEO.2020": 3, "AEO.2021": 3, "AEO.2022": 3, "AEO.2023": 3,
    "AEO.2025": 3, "AEO.2026": 3, "AEO.IEO2": 3,
    "ELEC": 3, "IEO.2017": 3, "IEO.2019": 3, "IEO.2021": 3, "IEO.2023": 3,
    "NUC_STATUS": 3,
    "COAL": 2, "EBA": 2, "EMISS": 2, "INTL": 2, "NG": 2, "PET": 2,
    "PET_IMPORTS": 2, "SEDS": 2, "STEO": 2, "TOTAL": 2,
}


def _eia_table_prefix(key: str) -> "str | None":
    """eia leaf key -> its catalogued table prefix, or None (unknown dataset /
    already at-or-above table grain — the exact-match path owns those)."""
    segs = key.split(".")
    if len(segs) < 2:
        return None
    ds = segs[0]
    if ds in ("AEO", "IEO") and len(segs) >= 3:
        ds = f"{segs[0]}.{segs[1]}"
    depth = _EIA_DEPTH.get(ds)
    if depth is None or len(segs) <= depth:
        return None
    return ".".join(segs[:depth])


# UNCTAD dot-prefix table grain: ONE source of truth, the resolver's own set.
#
# These composite-trade sources store SERIES-grain dotted keys ('1560.P_06.02.586.M0100')
# while their catalogues are minted at a DOT-PREFIX table grain. The resolver serves them
# through clients/python/econdl/_resolve.py::_DOT_TABLE_GRAIN with a depth-agnostic
# predicate: id X serves key k  <=>  k == X  or  k startswith X + "." .
#
# THIS USED TO BE A SECOND, HAND-KEPT LIST - `_UNCTAD_DOT_DEPTH = {source: depth}` - and the
# two drifted: the resolver set grew to 18 while the depth map stayed at 9, so the other nine
# (criticalmineralstradebypart, oceantrade, gstptradematrix, creativegoodsvalue,
# tradeservcatbypartner, nonplasticsubststradebypartner, biotrademerch, tradefoodcatbyproc,
# tradefoodprocbycat) mapped 0% of their changed keys. The 2026-10-05 criticalminerals pass
# merged its whole store and booked "8589597 changed series_keys have no catalog mapping",
# so none of its 16,103 served CSVs re-derived. The only test joining the lists checked ONE
# direction (map members must be in the resolver set), which is why it stayed green.
#
# So the mapper no longer keeps a depth at all. `_dot_table_ids` is the exact INVERSE of the
# resolver predicate: the candidate ids of a key are the key itself and every dot-prefix of
# it, and each one that is catalogued serves it. The depth is whatever the catalogue minted -
# which is exactly what the resolver serves - and a new DOT source needs ONE edit (the
# resolver set). Measured before the change (2026-10-18, DuckDB, catalog.db mode=ro) over the
# FULL distinct store key population of 17 of the 18 members - 95,722,136 keys: 0 keys match
# more than one catalogued prefix, and every match sits at the depth the old map held for the
# nine it covered. The real mapper of origin/main and of this change, run over the full stored
# cursor sets of the 13 members that have cursors, returns identical id and unmapped sets for
# the old nine and 0 -> 100% for criticalminerals, creativegoodsvalue, gstptradematrix and
# oceantrade (~11 s for criticalminerals' 8,589,597 keys, against 860 s through the old tiers).


def _dot_table_members() -> frozenset:
    """The resolver's `_DOT_TABLE_GRAIN`, imported - never retyped (R191/R192), and read on every
    call (not cached), so the mapper can never hold a stale copy of the set.

    An import failure RAISES: a mapper that silently fell back to "no DOT sources" would put
    every one of them back at 0% mapped while the run carried on - the defect this replaces."""
    import core.derive_csv  # noqa: F401,PLC0415 - puts clients/python on sys.path
    from econdl import _resolve as _r                                   # noqa: PLC0415
    return frozenset(_r._DOT_TABLE_GRAIN)


def _dot_table_ids(key: str, natives) -> list:
    """Catalogued natives that serve `key` under the resolver's DOT predicate, shortest first.

    `natives` is the set of catalogued native ids of the source. The candidates are every
    dot-prefix of the key and the key itself (the predicate's equality arm), so an at-grain key
    maps to itself and `0000.1` can never claim `0000.10.x` (prefixes end on a '.' boundary).
    EVERY catalogued candidate is returned, not the first: the resolver serves the key under
    each of them, so each one's CSV is stale when the key changes."""
    out = []
    i = key.find(".")
    while i != -1:
        p = key[:i]
        if p in natives:
            out.append(p)
        i = key.find(".", i + 1)
    if key in natives:
        out.append(key)
    return out


def _table_grain_native(source_id: str, key: str) -> "str | None":
    """Reduce a TABLE-GRAIN store key to its catalog NATIVE id, or None if it cannot be.

    None means "this key is not the shape its resolver serves" and the caller must leave it
    UNMAPPED — never guess. Returning a plausible-but-wrong id is strictly worse than
    reporting the miss, because the miss is visible in the note and the wrong id is not.
    (The UNCTAD DOT sources are not here: `_catalog_ids_for` maps them by `_dot_table_ids`.)
    """
    if source_id == "eia":
        return _eia_table_prefix(key)
    spec = _TABLE_GRAIN.get(source_id)
    if spec is None or ":" not in key:
        return None
    positions, n_parts, tail_flow, nonempty = spec
    flow, rest = key.split(":", 1)
    parts = rest.split(".")
    if n_parts is not None and len(parts) != n_parts:
        return None
    if n_parts is None and len(parts) < max(positions) + 2:
        # Unpinned specs still need a TAIL: the mfs resolver's trailing dot means the
        # catalog id's own parts can never be the whole key (`MFS_MA:AFG.A` is an id, not
        # a series). Without this, a catalog-shaped key would map to itself.
        return None
    if max(positions) >= len(parts):
        return None
    if nonempty and any(p == "" for p in parts):
        return None
    if tail_flow and parts[-1] != flow:
        return None
    return flow + ":" + ".".join(parts[i] for i in positions)


def _flow_of(key: str, source_id: str | None = None) -> str:
    """FLOW-grain id for a series-grain store key.

    The PxWeb store key is `<flow>:<dim>=<value>:<dim>=<value>…`, so the obvious rule is
    "drop the `=`-bearing segments". That rule is WRONG whenever a dimension VALUE contains a
    colon: hagstofa stores NACE codes like `Atvinnugrein=K: 65`, which splits into
    `Atvinnugrein=K` (dropped, has `=`) and ` 65` (KEPT, has none), yielding the corrupt flow
    `…THJ11002.px: 65`. That silently left 658 hagstofa keys unmapped, and an unmapped key
    trips the _DERIVE_ALL_CAP fallback into re-deriving the source's entire catalog.

    Truncating at the table-id segment instead is immune to colons in values: measured on
    every one of those 658 keys, it maps 658/658. Sources whose table ids are not `*.px`
    (e.g. ssb's `SSB:A1Skog`) keep the `=` rule, verified unchanged.

    `source_id` selects the first-segment rule for the sources that need it
    (_FIRST_SEGMENT_FLOW); omitting it preserves the exact PxWeb behaviour.
    """
    if source_id in _FIRST_SEGMENT_FLOW:
        return key.split(":", 1)[0]
    parts = key.split(":")
    for i, p in enumerate(parts):
        if p.endswith(".px"):
            return ":".join(parts[:i + 1])
    return ":".join(p for p in parts if "=" not in p)


def _norm_id(s: str) -> str:
    """Identity of a series id ignoring punctuation and case.

    `frankfurter:EUR:USD` and `frankfurter:EURUSD` are the same series written two
    ways; comparing only the alphanumerics makes them equal without teaching this
    module anything about FX pairs.
    """
    return "".join(ch for ch in s if ch.isalnum()).lower()


def _store_dir_name(unit) -> "str | None":
    """The store DIRECTORY this unit writes, when it differs from the source id — else None.

    WHY THIS EXISTS. `_catalog_series_count` is asked whether anything catalogued could go
    stale. Keyed on the SOURCE ID that question is wrong for both halves of the sec_edgar
    collision (R275), and wrong in OPPOSITE directions:

        source_id=sec_edgar       out_dir=edgar_13f    catalogue(sec_edgar)=yes, (edgar_13f)=no
        source_id=sec_edgar_xbrl  out_dir=sec_edgar    catalogue(sec_edgar_xbrl)=no, (sec_edgar)=yes

    So `sec_edgar` (the relational 13F/insider product, nothing catalogued) booked a
    `full_rederive_owed` debt on every merging tick against the OTHER product's 17,467-series
    corpus, while `sec_edgar_xbrl` — whose store DOES back those 17,467 served CSVs — was
    silently EXEMPT from §5.7 altogether. Probing the store directory instead answers both.

    MEASURED, not assumed: of the 278 registry entries exactly these two have
    `out_dir != source_id`, so this returns None for every other source and the caller's
    behaviour is byte-identical to what it was.

    THIS IS A HEURISTIC THAT APPROXIMATES THE RESOLVER, NOT A RULE ABOUT THE CATALOGUE. The
    authority on which store a catalogued series is derived from is the per-source registry in
    `clients/python/econdl/_resolve.py` (`_RESOLVERS`), whose bodies hard-code their own paths —
    `_resolve_sec_edgar` names `clean_grouped/sec_edgar` and mentions neither edgar directory.
    The catalogue does not key on directory names; it is simply true today that the corpus
    derived from a store is catalogued under that store's name. If that stops holding, fix this
    against `_RESOLVERS` rather than extending a rule that does not exist (R275's closing
    warning: a registry comment saying a source was "split out" is a re-pointing — go check what
    each name now denotes).

    TWO LIMITS, both deliberate and both worth knowing before trusting it:
      * It covers only the DECLARED directory. `registry.py:123-125` puts one path in
        `out_paths`, but `fetchers/sec_edgar_13f.py:339,476` writes edgar_13f AND edgar_insider from
        its own PRODUCTS table, and the registry declares only the first. Both probe 0 today so
        the answer is unaffected, but a fetcher that writes an undeclared store is not fully
        measured here.
      * A file-grain `out_paths` (`registry.flow_unit`, registry.py:128-141, sets
        `<dir>/<file>.parquet`) would have a basename that can never equal a source id and would
        therefore always probe 0 — a blanket exemption. No entry reaches this path today; the
        extension check below refuses it anyway rather than leaving the hole for later.

    `getattr`, not a bare attribute access: this module's derive path is driven by duck-typed
    stand-ins in the tests, and an AttributeError here lands in the orchestrator's outer
    `except`, which books transient_fail AFTER a successful publish with every state write
    skipped — the disease `_derive_changed_csvs` already carries two scars from.
    """
    paths = getattr(unit, "out_paths", None) or [None]
    p = paths[0]
    if not p:
        return None
    name = os.path.basename(os.path.normpath(p))
    if not name or os.path.splitext(name)[1]:
        return None                      # a file, not a store directory — see the second limit
    return name if name != getattr(unit, "source_id", None) else None


def _catalog_series_count(source_id: str) -> int:
    """Does the CATALOGUE hold ANY series for this source? 1 = yes, 0 = none, -1 = unreadable.

    Used only to recognise vacuous CSV coherence: zero catalogued series means no per-series
    CSVs exist, so a cursorless publish cannot make anything stale. The one caller tests
    `== 0` and nothing else, so an exact count was never needed — and computing one was
    ruinously expensive.

    Returns -1 when the catalogue cannot be read. That is deliberately NOT zero: an unreadable
    catalogue must not be mistaken for "nothing to derive" and hand out a free pass to every
    source. -1 fails the `== 0` test, so an unreadable catalogue leaves the strict §5.7 path
    exactly as it was.

    WHY THE QUERY LOOKS LIKE THIS. It was:

        SELECT count(*) FROM series WHERE series_id LIKE 'src:%'

    and sqlite plans that as `SCAN series USING COVERING INDEX` — a FULL SCAN of the catalogue.
    Prefix-LIKE is only index-optimisable when case_sensitive_like is ON, and it is off by
    default, so the pattern cannot use the primary key. At 8.5 GB and 10.8M rows that is a full
    scan PER SOURCE, on a run that touches ~120 of them.

    Measured on the live catalogue 2026-08-03:
        LIKE 'noaa:%'  count   -> SCAN,   116.35 s
        >= 'noaa:' AND < 'noaa;' EXISTS -> SEARCH, 0.0001 s
    A range on the primary key is exact for a prefix (':' + 1 == ';'), uses the index, and
    LIMIT 1 stops at the first hit instead of walking 3.1M entries to count them.

    The name is kept so the caller and its comments still read correctly; the docstring above
    is now the contract.
    """
    try:
        con = _catalogue_ro()
        try:
            row = con.execute(
                "SELECT 1 FROM series WHERE series_id >= ? AND series_id < ? LIMIT 1",
                (f"{source_id}:", f"{source_id};"),
            ).fetchone()
            return 1 if row else 0
        finally:
            con.close()
    except Exception:                                        # noqa: BLE001
        return -1


def _ecb_file_present(source_id, key):
    """True when this run has the store file on the machine, under r2.

    Cheap and local by design: `blob.exists` would be an R2 round trip per key and the point
    is precisely whether the LOCAL scratch mirror holds it, because that is what the deriver
    will open. Any error answers False — refusing to claim is the safe direction, it costs a
    coherence note rather than a derive failure.
    """
    try:
        return os.path.exists(os.path.join(config.source_dir(source_id), f"{key}.parquet"))
    except Exception:                                   # noqa: BLE001 — never raise on a guard
        return False


def _ecb_store_key(key):
    """Split an ecb STORE key into (flow, first-key-segment, extra segments), or None.

    `ECB__EXR__D`          -> ("EXR", "D",  [])
    `ECB__YC__B__G_N_A`    -> ("YC",  "B",  ["G_N_A"])
    anything else          -> None

    WHY THIS SHAPE AND NOT THE ONE I SHIPPED FIRST. The withdrawn version parsed only
    `ECB.DISS__<FLOW>_PUB`, which is 47 of the 540 store keys, and — fatally — not the ones
    that hold the catalogued series. The 540 keys carry FIVE agency prefixes (ECB 353,
    ECB.DISS 93, ESTAT 78, EUROSTAT 8, IMF 8); all 35 catalogued ids live under `ECB__`.

    The catalogue id is `ecb:<FLOW>:<KEY>` and the store file is named for the flow plus the
    KEY'S OWN LEADING SEGMENTS, so `ecb:EXR:D.AUD.EUR.SP00.A` lives in `ECB__EXR__D` and
    `ecb:YC:B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y` in `ECB__YC__B__G_N_A`. That is why the extras
    matter: `ECB__YC__B__G_N_C` and `__G_N_W` exist too and hold NONE of the catalogued ids,
    so a flow+first-segment rule alone would hand them ten ids they do not contain — which is
    exactly the failure mode of the version this replaces.
    """
    if not key or not key.startswith("ECB__"):
        return None
    parts = key.split("__")
    if len(parts) < 3 or not parts[1] or not parts[2]:
        return None
    return parts[1], parts[2], [p for p in parts[3:] if p]


def _ember_index(con) -> dict:
    """{'<file stem>:<native series_key>': [catalogue id]} for every CATALOGUED ember id - the exact
    inverse of econdl._resolve._resolve_ember, built from ITS OWN tables (never retyped: R191/R192).
    An id the resolver cannot parse is left out; it could not be derived anyway."""
    import core.derive_csv  # noqa: F401,PLC0415 - puts clients/python on sys.path
    from econdl import _resolve as _r                                   # noqa: PLC0415
    out: dict = {}
    for (cid,) in con.execute("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                              ("ember:", "ember;")):
        parts = cid.split(":")
        if len(parts) != 4:
            continue
        _, freq, metric, geo = parts
        try:
            cat, sub, var, unit = _r._EMBER_METRICS[freq][metric]
            key = f"{_r._EMBER_FILE[freq][:-len('.parquet')]}:{_r._EMBER_GEO[geo]}|{cat}|{sub}|{var}|{unit}"
        except KeyError:
            continue
        out.setdefault(key, []).append(cid)
    return out


def _oecd_index(con) -> dict:
    """{'<flow file stem>': [catalogue id]} for every CATALOGUED oecd id the resolver can serve - the inverse
    of econdl._resolve._resolve_oecd, built from ITS OWN template table (never retyped: R191/R192).

    oecd's catalogue is a curated set `oecd:<INDICATOR>:<geo>`; the resolver serves each id from ONE flow
    file (`_OECD_TEMPLATES[INDICATOR][0]`). _giant.run_giant(report_changed_flows=True) reports changed
    flows by their catalogue stem, which is that file name without '.parquet'. So a changed flow claims
    every catalogued id served from its file, and a changed flow no catalogued id is served from claims
    nothing. An id whose indicator has no template is left out: the resolver cannot serve it, so it could
    not be derived anyway."""
    import core.derive_csv  # noqa: F401,PLC0415 - puts clients/python on sys.path
    from econdl import _resolve as _r                                   # noqa: PLC0415
    out: dict = {}
    for (cid,) in con.execute("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                              ("oecd:", "oecd;")):
        parts = cid.split(":")
        if len(parts) != 3:
            continue
        tmpl = _r._OECD_TEMPLATES.get(parts[1])
        if tmpl is None or not tmpl[0].endswith(".parquet"):
            continue
        out.setdefault(tmpl[0][:-len(".parquet")], []).append(cid)
    return out


def _oecd_metadata_flows(con) -> "set | None":
    """The flow stems the catalogued oecd rows' OWN metadata names ('dataflow': '<AGENCY>,<ID>[,<VER>]',
    written by connectors/oecd at catalogue time), spelled as fetchers/oecd.fetch_catalog spells a stem
    ('<AGENCY>__<ID>'). Used only by the subset safety sample: it does not read _OECD_TEMPLATES, so a
    flow the oecd tier fails to map still counts as SERVED and the run demotes instead of reading green.
    A row without readable metadata adds nothing. None when the column cannot be read at all: the caller
    then counts every sampled key as served (fail closed - "cannot judge" must not read as "fine")."""
    out: set = set()
    import json  # noqa: PLC0415
    try:
        rows = con.execute("SELECT metadata FROM series WHERE series_id >= ? AND series_id < ?",
                           ("oecd:", "oecd;")).fetchall()
    except Exception:                                    # noqa: BLE001 - no metadata column: no instrument
        return None
    for (md,) in rows:
        try:
            flow = (json.loads(md) or {}).get("dataflow") if md else None
        except (TypeError, ValueError):
            flow = None
        parts = str(flow).split(",") if flow else []
        if len(parts) >= 2 and parts[0] and parts[1]:
            out.add((parts[0] + "__" + parts[1]).replace("/", "_").replace(":", "_"))
    return out



def _with_ecb_unread(unit, note):
    """Put a FAILURE segment for any ecb file the last `_catalog_ids_for` could not read FIRST in the
    note (R1136, R1142). First, because health on main strips everything after '; csv coverage note:',
    so a failure placed after a coverage note would be hidden. On EVERY return of the CSV phase: an
    unreadable mirror alone maps zero ids (the name rule never claims a mirror), so the zero-mapped
    return is exactly where it matters - and under catalog_scope subset it read ROTATING."""
    unread = list(getattr(_catalog_ids_for, "ecb_unreadable", None) or []) \
        if getattr(unit, "source_id", None) == "ecb" else []
    if not unread:
        return note
    seg = (f"ecb containment read failed for {len(unread)} changed file(s) [{', '.join(unread[:3])}] "
           f"- claimed by file name, mirrors not claimed")
    print(f"[orchestrator] {unit.source_id}: {seg}", flush=True)
    return f"{seg}; {note}" if note else seg


def _ecb_catalogued(con) -> dict:
    """{native series_key '<FLOW>.<KEY>': catalogue id} for every catalogued ecb id (35 on
    2026-09-23). PK range, never LIKE (R492). The resolver's own join (econdl `_resolve_ecb`)."""
    out = {}
    for (sid,) in con.execute("SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                              ("ecb:", "ecb;")):
        parts = str(sid).split(":", 2)
        if len(parts) == 3 and parts[1] and parts[2]:
            out[f"{parts[1]}.{parts[2]}"] = sid
    return out


def _ecb_held_ids(key, native):
    """The catalogued ecb ids whose native key the LOCAL store file `<key>.parquet` holds.

    [] when it holds none, None when it cannot be read (the caller falls back to the name rule).
    Reads the local file only, never R2: under r2 that is exactly what the derive will open."""
    if not native:
        return []
    try:
        import pyarrow as _pa                                       # noqa: PLC0415
        import pyarrow.compute as _pc                               # noqa: PLC0415
        import pyarrow.parquet as _pq                               # noqa: PLC0415
        col = _pq.read_table(os.path.join(config.source_dir("ecb"), f"{key}.parquet"),
                             columns=["series_key"]).column("series_key")
        hits = _pc.unique(col.filter(_pc.is_in(col, value_set=_pa.array(sorted(native))))).to_pylist()
    except Exception:                                               # noqa: BLE001
        return None
    return sorted(native[h] for h in hits if h in native)


def _catalogue_file() -> str:
    """The catalogue the orchestrator reads: $ECONDL_CATALOG when it is set, else <config.ROOT>/data/
    catalog.db - as before (t0_ready legacy-catalogue, 2026-11-16). The override is asked of econdl's
    default_db(), which owns it (tests/test_catalog_path.py EXEMPT_FILES): before T0 it returns the override,
    after T0 the build, refusing an override naming any other file. No override = default_db() answers its
    own default; then config.ROOT's file is used, so a test or a run that relocates ROOT is unchanged."""
    import core.derive_csv  # noqa: F401,PLC0415 - puts this checkout's clients/python first on sys.path
    from core import catalog_path                                       # noqa: PLC0415
    from econdl import _catalog as _econdl_catalog                      # noqa: PLC0415
    chosen = _econdl_catalog.default_db()
    if chosen == _econdl_catalog._DEFAULT_DB:
        return catalog_path.under(config.ROOT)
    return chosen


def _catalogue_ro():
    """_catalogue_file() opened READ-ONLY through core.catalog_path.connect_path (after T0: the build only).
    sqlite's own 5 s busy timeout, as the plain opens had; a missing file raises sqlite3.OperationalError,
    as `file:...?mode=ro` did, so every caller's except clause sees the same exception class."""
    import sqlite3                                                       # noqa: PLC0415
    from core import catalog_path                                       # noqa: PLC0415
    path = _catalogue_file()
    try:
        return catalog_path.connect_path(path, write=False, timeout=5.0)
    except FileNotFoundError as e:
        raise sqlite3.OperationalError(f"unable to open database file: {e}") from None


_DERIVE_ALL_FALLBACK = True
"""Read by _catalog_ids_for; False only inside _map_changed for a MERGE-MEASURED set (a module
switch, not a keyword, so the many test doubles of _catalog_ids_for(source, keys) keep working)."""


def _map_changed(source_id: str, changed_keys, merge_measured: bool):
    """_catalog_ids_for for the derive paths. A MERGE-MEASURED changed set (Result.changed_keys) never
    widens to derive-all (review AR-380): it names every key whose served value moved, so an unmapped
    key in it is a table with no catalogue row, not a sign that something served went stale, and the
    mapped ids are exactly what must be derived. Widening re-derived the WHOLE source on any backend but
    r2 (local, and selfhost after T0) - for hagstofa that published exactly the two-scheme tables its
    fetcher holds back from the changed set. A cursor-reported set keeps the old fallback."""
    global _DERIVE_ALL_FALLBACK
    _DERIVE_ALL_FALLBACK = not merge_measured
    try:
        return _catalog_ids_for(source_id, changed_keys)
    finally:
        _DERIVE_ALL_FALLBACK = True


def _catalog_ids_for(source_id: str, changed_keys):
    """Map changed store series_keys to catalog series_ids (see hook comment).
    Returns (ids_to_derive, unmapped_keys). Reads the catalog read-only from
    $ECONDL_CATALOG or <root>/data/catalog.db (_catalogue_ro). The derive-all fallback below runs only while
    _DERIVE_ALL_FALLBACK is True (see _map_changed)."""
    import sqlite3
    # ecb store files this call could not read for containment (review R1136): they were claimed
    # by the NAME rule, which never claims a mirror, so the caller must demote, not stay quiet.
    _catalog_ids_for.ecb_unreadable = []
    con = _catalogue_ro()
    try:
        exact, unmapped = [], []
        seen = set()
        _ecb_native = None                 # ecb: {native key: catalogue id}, loaded on first use
        # ONE-TO-MANY EXPANSIONS (WU-4 of the 2026-08-31 grain sweep): dst subject
        # groups, treasury endpoint tails, wikidata group containment. Each mirrors
        # its RESOLVER/fetcher predicate — dst via the fetcher's own _subj (imported,
        # never retyped: R191/R192 drift), treasury by the catalogue's endpoint-tail
        # first segment, wikidata's 'companies' group claiming the whole 250-id range
        # (the resolver hardcodes companies.parquet). The index is built ONCE per call
        # from the source's PK range (2,264 / 14 / 250 rows — indexed, sub-ms) so the
        # per-key lookup is O(1). Measured (audit_cursor_grain --source, 2026-08-31,
        # post-reorder): dst 376/376 keys mapped, claiming 1,057 ids = 46.7% of the
        # catalogue — bounded by WHICH subject files have cursors yet (376 of ~815
        # subjects; rotation grows it), NOT by the mapper; treasury 14/14 ids from
        # 2/177 keys, wikidata 250/250 from 1/3 (other keys honestly unmapped —
        # catalog_scope: subset carries them).
        _exp = None
        if source_id == "dst":
            from .strategies.fetchers.dst import _subj as _dst_subj
            _exp = {}
            for (cid,) in con.execute(
                    "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                    ("dst:DST:", "dst:DST;")):
                _exp.setdefault(_dst_subj(cid[len("dst:DST:"):]), []).append(cid)
        elif source_id == "treasury":
            _exp = {}
            for (cid,) in con.execute(
                    "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                    ("treasury:", "treasury;")):
                parts = cid.split(":", 2)
                if len(parts) >= 2:
                    _exp.setdefault(parts[1], []).append(cid)
        elif source_id == "wikidata":
            _all = [r[0] for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                ("wikidata:", "wikidata;"))]
            _exp = {"companies": _all} if _all else {}
        _ember = _ember_index(con) if source_id == "ember" else None
        _oecd = _oecd_index(con) if source_id == "oecd" else None
        # UNCTAD DOT table grain: the catalogued natives, ONCE per call from the source's PK range
        # (indexed; 247 .. 32,374 rows for the 18 members), so each key costs set lookups instead
        # of the exact tier's per-key PK seek (8,589,597 seeks for criticalminerals).
        _dot = None
        if source_id in _dot_table_members():
            _pre = source_id + ":"
            _dot = {cid[len(_pre):] for (cid,) in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                (_pre, source_id + ";"))}
        for k in changed_keys:
            if _dot is not None:
                # The resolver predicate, inverted (see _dot_table_ids). No other IN-LOOP tier can
                # map a DOT key: the exact tier is this tier's equality arm, `_flow_of` returns a
                # DOT key unchanged, and no catalogue id of these sources carries a '#' part
                # (measured, all 18). A key left unmapped here is NOT final: it still reaches the
                # post-loop punctuation-insensitive fallback (`_norm_id`) below, exactly as before
                # this tier existed, and only then the unmapped list (review AR-347 finding 5).
                _hit = _dot_table_ids(str(k), _dot)
                if _hit:
                    for nat in _hit:
                        cid = f"{source_id}:{nat}"
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                else:
                    unmapped.append(k)
                continue
            if _ember is not None:
                # ember's changed keys are '<file stem>:<series_key>' (fetchers/ember.py) and its 60
                # ids resolve to ONE native key in ONE of two files - an exact inverse of the
                # resolver, so a key maps here or nowhere. No other tier is tried: they read
                # '<source>:<key>' forms ember never catalogues, and the split-part tier full-scans.
                _hit = _ember.get(k)
                if _hit:
                    for cid in _hit:
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                else:
                    unmapped.append(k)
                continue
            if _oecd is not None:
                # oecd's changed keys are flow stems (_giant.run_giant, report_changed_flows) and its
                # catalogued ids are served from one template file each: the exact inverse of the resolver,
                # so a key maps here or nowhere (the ember shape). No other tier is tried: no oecd id is
                # '<source>:<flow stem>', and the split-part tier full-scans.
                _hit = _oecd.get(k)
                if _hit:
                    for cid in _hit:
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                else:
                    unmapped.append(k)
                continue
            # dst consults its subject index BEFORE the exact tier (the WU-4 review's
            # REQUIRED change): 10 of the 2,264 subject-group names are THEMSELVES
            # catalogued table ids (REGN10-class: subject 'REGN10' groups REGN10A…,
            # while TABLE REGN10 belongs to subject 'REGN' — _subj strips its trailing
            # digits). Exact-first hit those 10 names and (a) claimed the identically
            # named table, whose rows live in a DIFFERENT subject file — 7 wrong
            # claims — and (b) starved the 16 ids those subjects actually group.
            # Index HIT -> claim the group; MISS -> fall through, so a dst key that
            # is not a subject name still reaches the exact tier and the rest.
            # census colon-4 OVERLAY (WU-4.2): an 'eits__<flow>' key claims BOTH its
            # flow id — via the exact tier ('census:eits__advm3') or the '#' split-
            # part tier ('census:eits__m3#no') below, unchanged — AND the series-
            # grain ids catalogued under the UNPREFIXED flow ('census:m3:TCG:NO:sa';
            # measured: exactly 22 colon-4 ids across advm3/m3, 0 other-arity ids in
            # those ranges). ADDITIVE, never a continue: replacing the flow claim
            # would starve the 20 exact-form flow ids. Indexed PK range per key,
            # colon-count filter as belt-and-braces.
            # ilostat LEGACY OVERLAY (review R1131): 80 catalogued ids keep the older per-country form
            # 'ilostat:<flow>:<classif1>:<geo>' and are served from the '<flow>_A' indicator file. The
            # exact tier takes the stem first, so nothing claimed them and no note named them. ADDITIVE,
            # like the census overlay below: a changed '<flow>_A' also claims its 3-colon ids.
            if source_id == "ilostat" and k.endswith("_A"):
                _f = k[:-2]
                for (cid,) in con.execute(
                        "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                        (f"ilostat:{_f}:", f"ilostat:{_f};")):
                    if cid.count(":") == 3 and cid not in seen:
                        seen.add(cid)
                        exact.append(cid)
            if source_id == "census" and k.startswith("eits__"):
                _f = k[6:]
                for (cid,) in con.execute(
                        "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                        (f"census:{_f}:", f"census:{_f};")):
                    if cid.count(":") == 4 and cid not in seen:
                        seen.add(cid)
                        exact.append(cid)
            if source_id == "dst" and _exp is not None and k.startswith("DST:"):
                # k[4:] is the subject VERBATIM — never _subj(k[4:]): the fetcher
                # cursors per subject FILE, and re-applying _subj strips digit-ending
                # subjects ('AKU100'->'AKU'); exactly 24 of 376 real keys broke that
                # way in the first cut. _subj belongs on the CATALOGUE side only.
                _hit = _exp.get(k[4:])
                if _hit:
                    for cid in _hit:
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                    continue
            cand = f"{source_id}:{k}"
            row = con.execute("SELECT 1 FROM series WHERE series_id=?", (cand,)).fetchone()
            if row:
                if cand not in seen:
                    seen.add(cand)
                    exact.append(cand)
                continue
            # FLOW-GRAIN fallback. The PxWeb family is catalogued at TABLE (flow) grain
            # while the store is at SERIES grain: the store key appends one `dim=value`
            # segment per dimension, so `<source>:<key>` can never equal the catalog id.
            #   store   LV:OSP_OD:...:ARA30.px:ContentsCode=...:Apmācības formas=0
            #   catalog stat_latvia:LV:OSP_OD:...:ARA30.px
            # Stripping the `=`-bearing segments recovers the flow id. Measured across all
            # nine PxWeb sources (stat_latvia, stat_estonia, ssb, bfs, dst, statfin,
            # hagstofa, stat_slovenia, scb): exact-match 0%, flow-match 100%. Without this
            # every one of them merged its rows and then demoted to `partial` with
            # "N changed series_keys have no catalog mapping" — stat_latvia's unmapped
            # count (1,952) equalled its catalog row count exactly, which is the tell that
            # the catalog was complete and only the GRAIN differed.
            flow = _flow_of(k, source_id)
            if flow != k:
                fcand = f"{source_id}:{flow}"
                if fcand in seen:
                    continue          # many series collapse onto one flow — derive it once
                if con.execute("SELECT 1 FROM series WHERE series_id=?",
                               (fcand,)).fetchone():
                    seen.add(fcand)
                    exact.append(fcand)
                    continue
            # TABLE-GRAIN reduction. Deliberately placed BEFORE the split-part LIKE below:
            # that query is `LIKE ? ESCAPE '\'`, and ESCAPE defeats sqlite's LIKE
            # optimisation, so it FULL-SCANS the 11.9 GB / 10.8M-row catalogue once per
            # unmapped key. For these sources every key is unmapped today, which is
            # 3,126,127 full scans for imf_pip_direct and is the likely cause of
            # imf_mfsofc_direct blowing its 60-minute csv fence at only 4,704 keys.
            # Reducing first turns those scans into one indexed PK seek per TABLE.
            tg = _table_grain_native(source_id, k)
            if tg is not None:
                tcand = f"{source_id}:{tg}"
                if tcand in seen:
                    continue          # many series collapse onto one table — derive it once
                if con.execute("SELECT 1 FROM series WHERE series_id=?",
                               (tcand,)).fetchone():
                    seen.add(tcand)
                    exact.append(tcand)
                    continue
            if _exp is not None:
                # dst is handled ABOVE the exact tier (see top of loop); treasury and
                # wikidata stay here — their keys cannot collide with catalogue ids
                # (treasury ids are '<tail>:<field>', keys 'vN/accounting/...'), so
                # exact-first is safe for them and the order is pinned by test.
                if source_id == "treasury":
                    _hit = _exp.get(k.rsplit("/", 1)[-1])
                elif source_id == "wikidata":
                    _hit = _exp.get(k)
                else:
                    _hit = None
                if _hit:
                    for cid in _hit:
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                    continue
            # DATAFLOW expansion (ecb). One bulk file holds every series of a flow at a
            # given frequency, so a changed file means each catalogued id inside it may be
            # stale. Same ONE-TO-MANY shape as the split-part block below.
            #
            # THE NAME RULE BELOW IS NOW ONLY THE FALLBACK (R1136). It was checked in one
            # direction: every id a primary file claims is in that file (35 of 35, 0 over-claims).
            # The reverse fails: 27 of the 35 served ids are ALSO held by ECB.DISS mirror files it
            # never claims (R1132), so its "35 of 35 reachable" was true of the primaries only.
            # Containment (first, below) claims by what a file actually holds - exact over all 540
            # R2 files: 8 hold a served id (4 primaries, 4 mirrors). The name rule runs only when a
            # file cannot be read, and that case is a DEMOTING note, because it misses mirrors.
            #
            # PK RANGE on `ecb:<FLOW>:<SEG1>.`, never LIKE ('_' is a wildcard, R492). '/' is
            # the byte after '.', so the range is exactly that dotted prefix.
            #
            # WHAT THIS DOES NOT FIX — CORRECTED, because my first disclosure was wrong in
            # both its numbers and its mechanism, and the truth is BETTER than I said.
            # ecb's changed set is a rotating window over 540 store keys (ecb.py
            # rotate_after) and the four claiming files sit at sorted indices 338, 344, 345,
            # 443. I wrote "windows are 79-315 wide, so a run that stops before 338 maps
            # zero" — which reads as a prefix from index 0. It is not: `rotate_after` WRAPS
            # and the bookmark is saved per file, so consecutive windows tile the ring and
            # STARVATION IS STRUCTURALLY IMPOSSIBLE. Measured over the 25 most recent
            # cursor-bearing runs the windows are 62-344, and a 200,000-run simulation from
            # the live bookmark gives: 59.2% of runs reach at least one claiming file, mean
            # gap 2.5 runs, worst 6-7, guaranteed bound ceil(540/62) = 9 runs. At the real
            # cadence of 1.39 runs/day that is typically under two days and at worst five.
            # ecb still reports `partial` on most ticks regardless, because its own deferral
            # branch returns partial; what changes is that the 35 served CSVs stop going
            # stale on 59.2% of runs.
            # THE r2 INVARIANT THIS BRANCH WOULD OTHERWISE BREAK. The comment further down
            # states what everything downstream relies on: "under r2 we derive exactly the ids
            # we could MAP (their files are, by construction, the ones this run wrote)". For
            # ecb that antecedent is FALSE — `ecb.py` seeds a cursor for every file it VISITS,
            # before fetching, and ten paths there `continue` without writing (including the
            # 400/404 its own comment calls "the normal 'nothing new'"). Evidence: in 25 of 25
            # recent cursor-bearing runs the changed count equals the ATTEMPTED count exactly.
            #
            # So a mapped ecb id can name a file this run never wrote, and under r2 the deriver
            # would then fail with "zero rows matched" — a narrower rerun of exactly what made
            # v1 harmful. It is CONDITIONAL, not guaranteed (a 200 almost always yields rows
            # because `_start_period` is inclusive), which is why it was invisible. The guard
            # is one line: under r2, only claim ids whose file is actually present.
            #
            # CLAIM BY CONTAINMENT, NOT BY NAME (review R1132, 2026-09-23). The name rule above is
            # exact for the PRIMARY files, but 27 of the 35 served ids are also held by ECB.DISS
            # mirror files (MOBILE_EXR, MOBILE_KEY_6, FM_PUB__M, YC_PUB__B) that no name rule
            # claims, and the resolver serves the union of the whole ecb/ directory. The run of
            # 2026-09-23 11:38Z wrote only mirrors and added a day to 23 served series whose CSVs
            # stayed a day behind. So a changed file claims every catalogued id whose native key
            # ('<FLOW>.<KEY>') it actually HOLDS - one series_key column read of a file this run
            # has on the machine. Unreadable -> the name rule, as before.
            if source_id == "ecb" and (config.BACKEND != "r2"
                                       or _ecb_file_present(source_id, k)):
                if _ecb_native is None:
                    _ecb_native = _ecb_catalogued(con)
                held = _ecb_held_ids(k, _ecb_native)
                if held is None:
                    _catalog_ids_for.ecb_unreadable.append(k)
                if held:
                    for cid in held:
                        if cid not in seen:
                            seen.add(cid)
                            exact.append(cid)
                    continue
                parsed = _ecb_store_key(k) if held is None else None
                if parsed:
                    flow, seg1, extras = parsed
                    got = [r[0] for r in con.execute(
                        "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                        (f"{source_id}:{flow}:{seg1}.", f"{source_id}:{flow}:{seg1}/"))]
                    for e in extras:
                        got = [g for g in got if e in g.split(":", 2)[2].split(".")]
                    if got:
                        for cid in got:
                            if cid not in seen:
                                seen.add(cid)
                                exact.append(cid)
                        continue
            # SPLIT-PART expansion (2026-08-05, the census cycle). A table too large for
            # one CSV is catalogued as `<source>:<table>#<part>` rows with NO base id
            # (census: eits__m3#no/#yes, idb__1year#AD..., six composite trade splits) —
            # so a table-grain cursor exact-misses while every part's CSV genuinely goes
            # stale on change. A changed table conservatively re-derives ALL its parts.
            # `#` never appears in a non-split id's tail, and LIKE-wildcards in the key
            # are escaped so a key containing % or _ cannot over-match.
            # A PK RANGE, NOT `LIKE ... ESCAPE`. This is a PREFIX pattern, and ESCAPE defeats
            # sqlite's LIKE optimisation, so the old form full-scanned the 11.9 GB / 13.5M-row
            # catalogue ONCE PER UNMAPPED KEY. The comment on the table-grain block above
            # already named this as the likely cause of a 60-minute csv fence blowing at only
            # 4,704 keys -- and the sources currently blowing it report far more than that:
            #
            #     abs                18 catalogued ids vs 200,000 cursors
            #     ember              60                vs 203,846
            #     unsdg             396                vs 361,806
            #     imf_imts_direct 2,937                vs 472,234
            #
            # so nearly every key reaches here unmapped. Measured 2026-08-30 on a real
            # candidate: LIKE 1.57 s warm, range 0.00 s, IDENTICAL rows -- 6,872x. At 200,000
            # unmapped keys that is ~87 hours of scanning against a 60-minute budget.
            #
            # '#' is 0x23 and '$' is 0x24, adjacent bytes, so `>= cand+'#' AND < cand+'$'` is
            # exactly `cand#...` and nothing else. It also needs no escaping at all: a range
            # compares literals, so the `%`/`_`/backslash dance the LIKE form required (and
            # could get wrong on a key containing a backslash) simply disappears.
            parts = [r[0] for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                (cand + "#", cand + "$"))]
            if parts:
                for p in parts:
                    if p not in seen:
                        seen.add(p)
                        exact.append(p)
                continue
            unmapped.append(k)

        # PUNCTUATION-GRAIN fallback. frankfurter stores the key `EURUSD` while its
        # catalog id is `frankfurter:EUR:USD` — the same identity, differently
        # punctuated, so neither the exact nor the flow rule can bridge it. The cost
        # was not an error: all 46 CSVs existed in R2 and simply stopped being
        # REGENERATED, so `frankfurter:EUR:USD` served data to 2026-07-24 while the
        # store held 2026-07-27, drifting further every day while the source reported
        # only a vague `partial`.
        #
        # Matching on the alphanumerics alone bridges it without special-casing any
        # source. A collision would be far worse than a miss — it would rewrite one
        # series' CSV with another's data — so the index is built once per source and
        # a normalised form claimed by more than one catalog id is DISCARDED rather
        # than guessed.
        if unmapped:
            norm = {}
            # PK RANGE, NOT `source_id=?`. `series` carries ONE index -- the series_id primary
            # key -- so `WHERE source_id=?` is a full scan of an 11.9 GB file. Measured
            # 2026-08-30 on cso: 7.13 s warm (389 s cold on the same table) against 0.00 s for
            # the range, same answer both ways (7,896 == 7,896), a 5,228x difference.
            #
            # This runs on EVERY path that has unmapped keys, inside the 60-minute csv fence
            # that six sources are currently blowing. It is one contributor, not the whole
            # cause, and it is free to remove. Equivalence is not assumed: the audit's gap walk
            # proved every row in `series` lies inside some `<source>:` range, 0 orphans.
            # Never LIKE -- '_' is a wildcard and source ids contain underscores (R492).
            for (cid,) in con.execute(
                    "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                    (source_id + ":", source_id + ";")):
                n = _norm_id(cid)
                norm[n] = None if n in norm else cid      # None marks an ambiguity
            still = []
            for k in unmapped:
                hit = norm.get(_norm_id(f"{source_id}:{k}"))
                if hit and hit not in seen:
                    seen.add(hit)
                    exact.append(hit)
                elif not hit:
                    still.append(k)
            if len(still) != len(unmapped):
                print(f"[orchestrator] {source_id}: mapped "
                      f"{len(unmapped) - len(still)} key(s) to catalog ids by "
                      f"punctuation-insensitive match", flush=True)
            unmapped = still

        if not unmapped:
            return exact, []
        # DERIVE-ALL is only meaningful when the whole store is readable. Under the r2
        # backend it is not: blob.write_table_atomic keeps a local copy purely as a
        # scratch mirror for the same-run derive (blob.py), so $ECONDL_DATA on a runner
        # holds ONLY the files this run wrote. Asking for every id of the source then
        # fails for every flow whose file was not touched — measured on stat_estonia,
        # "csv_derive failed 949/3437", and on dst "1923/1963", each failure reading
        # "zero rows matched in N files". Those are not coverage gaps; they are requests
        # for data that was never on the machine.
        #
        # So under r2 we derive exactly the ids we could MAP and surface the rest as an honest
        # unmapped list. "Their files are the ones this run wrote" is true of the file that
        # CLAIMED an id, NOT of every file that serves it: an ecb id is served from the union
        # of up to 8 files and a runner holds only the ones its pass wrote (R1136). ecb's
        # uploads are therefore merged with the served CSV (registry csv_merge_served,
        # updater/derive.py). Locally, where the full store is present, derive-all still runs
        # and still guarantees coherence for small sources.
        if config.BACKEND == "r2" or not _DERIVE_ALL_FALLBACK:
            return exact, unmapped
        # Same PK-range substitution, same reason: two more full scans of an 11.9 GB file
        # on the derive-all path.
        _lo, _hi = source_id + ":", source_id + ";"
        n_src = con.execute(
            "SELECT COUNT(*) FROM series WHERE series_id >= ? AND series_id < ?",
            (_lo, _hi)).fetchone()[0]
        if 0 < n_src <= _DERIVE_ALL_CAP:
            all_ids = [r[0] for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?",
                (_lo, _hi))]
            return all_ids, []
        return exact, unmapped
    finally:
        con.close()


def _dead_pass(unit) -> bool:
    """Is there a note of a pass of this unit that died (unrecorded.py)? Then it gets a turn although the publisher has
    nothing new. A note that cannot be read waits for the unit's next turn, which reads it again and must succeed."""
    try:
        return unrecorded.read(unit.source_id, unit.unit_id) is not None
    except Exception as e:                               # noqa: BLE001
        print(f"[orchestrator] {unit.key}: the note of an earlier pass cannot be read ({type(e).__name__})", flush=True)
        return False


def _book_dead_pass(unit, store, dead: dict) -> set:
    """The pass before stored new values and ended before their CSVs were made and the unit was recorded. Book what it owes:
    its series in csv_retry_queue, or a full re-derive when they cannot all be named. Returns the ids that it queued,
    or none when a file of them is not here: a CSV made from an older copy would take its id off the queue."""
    src, why, ids = unit.source_id, "the pass before stored new values and ended before their CSVs", set()
    if _catalog_series_count(src) == 0:                  # e.g. sec_edgar_13f: a source without a series has no CSV
        print(f"[orchestrator] {unit.key}: {why}, but the catalogue holds no series of it - nothing is owed", flush=True)
        return set()
    if dead["all_named"]:
        try:
            got, unmapped = _map_changed(src, sorted({k for _f, k in dead["keys"]}), True)
            ids, unmapped = set(got), set(unmapped)
            if unmapped:                                 # some catalogues name the file, alone or before the store key
                stems = {(os.path.basename(f)[:-len(".parquet")], k) for f, k in dead["keys"] if k in unmapped}
                ids |= set(_map_changed(src, sorted({s for s, _k in stems} | {f"{s}:{k}" for s, k in stems}), True)[0])
        except Exception as e:                           # noqa: BLE001 - unknown counts as owed
            print(f"[orchestrator] {unit.key}: the catalogue could not be asked ({type(e).__name__})", flush=True)
            ids = set()
    if ids and len(ids) <= CURSOR_CAP:
        store.enqueue_csv_retry(src, sorted(ids), why)
        what = f"{len(ids):,} CSV(s) queued"
    else:
        files = [os.path.basename(f) for f in dead["files"]]
        store.note_full_rederive_owed(src, note=f"{why}: {', '.join(files[:10])}"
                                                + (f" and {len(files) - 10} more" if len(files) > 10 else ""))
        what, ids = "a full re-derive is owed", set()
    print(f"[orchestrator] {unit.key}: {why} ({len(dead['files']):,} file(s)) - {what}", flush=True)
    if _store_files._r2_routed() is not None:
        try:                                             # the CSV step reads this machine's copy, and a new runner has none
            with _unit_deadline(unit.key + " (files of the pass that ended early)", _csv_fence_min()):
                for f in dead["files"]:
                    if not _fetch_store_file(f):
                        ids = set()
                    _stop_after_the_alarm(f)
        except UnitTimeout:                              # the debt is booked above; the unit's own turn goes on
            print(f"[orchestrator] {unit.key}: the files were not all fetched in time - the CSVs stay queued", flush=True)
            ids = set()
    return ids


def _pay_dead_pass(unit, blob, store, ids: set) -> None:
    """On a cloud runner, after a turn that stored nothing: make the CSVs that _book_dead_pass queued. The drain after the
    loop does not run there, because a runner has only the files of its own pass; these files were fetched for this. Other
    queued ids are not touched. What is not made stays queued, for the unit's next changed pass or the workstation's pass."""
    if not ids or _served_by_lane(unit.source_id):
        return
    try:                                                 # skip: these ids can stand behind more others than one drain takes
        _drain_csv_retry_queue(unit, blob, store,
                               skip={r["series_id"] for r in store.csv_retries(unit.source_id)} - set(ids))
    except Exception as e:                               # noqa: BLE001 - the unit's own turn ended well
        print(f"[orchestrator] {unit.key}: the CSVs of the pass that ended early stay queued ({type(e).__name__}: "
              f"{no_request_query(ascii(e))[:120]})", flush=True)
        _note_drain_crash(store, unit.source_id, e)


def _stop_after_the_alarm(name: str) -> None:
    """The alarm of a limit is raised one time only, and core.derive_csv._compare_one makes a verdict of every error: then
    the rest of the work would have no limit at all."""
    if UNIT_TIMEOUT_FIRED:
        raise UnitTimeout(f"the time limit ended at {name}")


def _fetch_store_file(name: str) -> bool:
    """Bring the store's file to its place on this machine, if another or no copy is there. Is the stored file here now?"""
    from .strategies.fetchers._csv_pending import not_the_stored_file                  # noqa: PLC0415
    path = os.path.join(os.path.dirname(os.path.abspath(config.DATA_ROOT)), *name.split("/"))
    try:
        why = not_the_stored_file(path)
        _stop_after_the_alarm(name)                      # before a download that would have no limit
        if not why:
            return True
        got = _store_files.local_copy(path)
        if got and got[1]:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            os.replace(got[0], path)
        return bool(got)
    except UnitTimeout:
        raise
    except Exception as e:                               # noqa: BLE001
        print(f"[orchestrator] {name} could not be fetched ({type(e).__name__}) - its CSVs stay queued", flush=True)
        return False


def _with_unreadable(err) -> str:
    """The error text of a unit, with the store files that this pass could not read named first."""
    bad, text = _store_files.unreadable_text(), str(err)
    if not bad or text.startswith(STORE_UNREADABLE_NOTE):
        return text
    return f"{bad}; {text}" if text else bad


def _settle_changed_set(unit, res) -> set:
    """Compare what the fetcher REPORTED (series_cursors) with what the merges CHANGED (merge.change_report), before
    the status is judged. Returns the series keys that this function added to series_cursors: they are for the CSV
    step only and are not written as freshness.

    1. No row added but stored values replaced: "no_change" becomes "ok", or the CSV step does not run. If every
       changed series is named, the pass makes exactly the CSVs of those with a catalogue id.
    2. A changed series that the cursors do not hold (cut by the cap, or never reported) and that has a catalogue id
       is added, so its CSV is made in this pass.
    3. A full re-derive is owed if the changed public series cannot all be added: more than CURSOR_CAP of them, the
       catalogue is unreadable, or not all are named and a named one was missing from the report. If keys were
       dropped, also when it cannot be told which they are (not all named, no merge of this process, or the fetcher's
       keys have another form than the store's). A dropped key that was only read again, or that has no catalogue
       id, owes nothing.

    A Result with changed_keys is left alone: its fetcher names its changed set itself. An ok pass without any cursor
    is left to the no-cursors rule. NOT covered: a run that dies between a merge and its CSV step."""
    if getattr(res, "changed_keys", None) is not None or res.status not in ("ok", "partial", "no_change"):
        return set()
    rep, dropped, late = change_report(), cursors_dropped(), set()
    cur = dict(res.series_cursors or {})
    quiet = res.status == "no_change"
    if quiet:
        if not rep["revised_rows"]:
            return set()                                 # nothing was written that a CSV does not hold
        res.status = "ok"
        what = f"{rep['revised_rows']:,} stored value(s) revised without a new row"
        res.error = what + (f"; {res.error}" if res.error else "")
        print(f"[orchestrator] {unit.key}: {what}", flush=True)
    if not cur:
        return set()
    why = None
    changed = rep["revised"] | rep["added"]
    missing = sorted(k for k in changed if k not in cur)
    exact = quiet and rep["all_named"]                   # the cursors only say what was read; the merges say what moved
    ask = sorted(changed) if exact else missing
    mapped, new_ids = [], set()
    if ask:
        try:
            ids, unmapped = _map_changed(unit.source_id, ask, True)
            unmapped = set(unmapped)
            if unit.source_id == "ecb" and getattr(_catalog_ids_for, "ecb_unreadable", None):
                raise OSError("store files that could not be read")
            cur_ids = set(_map_changed(unit.source_id, sorted(k for k in cur if k is not None), True)[0]) \
                if ids or exact else set()
            # A changed key without a catalogue id that the report lacks can be a reported one in another form
            # (a prefix): then the whole report is made, as before.
            if exact and cur_ids and len(ids) <= CURSOR_CAP and all(k in cur for k in unmapped):
                res.changed_keys = {k: cur.get(k) for k in ask if k not in unmapped}
                print(f"[orchestrator] {unit.key}: {len(res.changed_keys):,} revised series have a catalogue id - only "
                      f"their CSVs are made, not those of all {len(cur):,} reported series", flush=True)
                return set()
            mapped = [k for k in missing if k not in unmapped]
            # ids, not keys: at table grain thousands of store keys are one id, often one that a cursor names already
            new_ids = set(ids) - cur_ids
        except Exception as e:                           # noqa: BLE001 - unknown counts as yes
            why = f"the catalogue could not be asked ({type(e).__name__})"
    late = set() if not new_ids else set(mapped if len(new_ids) <= CURSOR_CAP else mapped[:CURSOR_CAP])
    if late:
        res.series_cursors = {**cur, **dict.fromkeys(late)}
        print(f"[orchestrator] {unit.key}: {len(late):,} changed series ({len(new_ids):,} catalogue id(s)) were not in "
              f"the fetcher's report - added to the CSV step", flush=True)
    if len(new_ids) > CURSOR_CAP:
        why = f"{len(new_ids):,} catalogue ids with a change"
    elif why is None and not rep["all_named"]:
        if dropped:
            why = "too many changed series to name"
        elif new_ids:                                    # the report is proven incomplete, and the rest is not known
            why = f"too many changed series to name, and {len(new_ids):,} catalogue id(s) of the named ones were missing"
        else:
            print(f"[orchestrator] {unit.key}: too many changed series to name them all; every named one with a "
                  f"catalogue id is in the fetcher's report, which was not cut - it is used as it is", flush=True)
    elif why is None and dropped:
        if not rep["merges"]:
            why = "no merge was measured"
        elif not mapped and not any(k in cur for k in rep["seen"]):
            why = "the reported keys have another form than the store keys"
    if why:
        res.cursor_cap_hit = True
        print(f"[orchestrator] {unit.key}: changed series are missing from the report ({dropped:,} keys dropped by "
              f"the cap; {why}), so a full re-derive is owed", flush=True)
    return late


@coverage_dates.of_a_pass                    # its end books the dates that are still in memory, and unbinds the store
def run_once(sources=None, strategies=None, cadences=None, force=False, dry=False,
             store=None, blob=None, scheduled=False, desktop_pass=None, pass_day=None):
    """desktop_pass: small, second or big (updater/pass_plan.py) - a pass of the self-hosted computer after T0, with its own
    order, its own due rule for daily sources and its own record. None: the cloud, every run before T0 and a manual run,
    exactly as before. pass_day: the local date the pass started for (default: today)."""
    store = store or StateStore()
    _DRAIN_COUNTED.clear()
    _DRAIN_UNRECORDED.clear()
    coverage_dates.bind(store)               # derive books the dates of what it PUTs in this state
    unrecorded.pass_begins()
    # Validate the registry up front — fail loudly rather than silently run a
    # malformed/incomplete registry (the documented coverage gate). The expected
    # count is the MEASURED number from updater/REGISTRY_RECONCILIATION.md (§5.6).
    _reg = registry.load()
    problems = registry.validate(_reg,
                                 expected_count=config.EXPECTED_SOURCE_COUNT)
    if problems:
        raise SystemExit("registry invalid (fix before running):\n  " + "\n  ".join(problems[:20]))
    # THE REGISTRY BY ID, kept from the load just validated (one load per pass, as health.assess does): the
    # data-clock re-check reads each unit's entry (_unit_due). registry.load() is not cached, so it is not re-read.
    _reg_by_id = {e["source_id"]: e for e in ((_reg or {}).get("sources") or [])
                  if isinstance(e, dict) and e.get("source_id")}
    units = registry.all_units()
    # THE csv_misses_from HOLD, decided ONCE for this run from the state it holds (DESIGN_v2 §7, AR-461 F2c):
    # reset first, so a second run_once in one process never inherits the last run's "released".
    for _hs, _hn in sorted(_begin_csv_misses_hold(store).items()):
        print(f"[orchestrator] {_hs}: " + (_hn or "csv_misses routing ON - no csv retry queue row predates "
                                           "its csv_misses_from"), flush=True)

    # RECONCILE WHAT WAS ASKED FOR AGAINST WHAT EXISTS, before running anything. `--source`
    # is a promise the caller makes to a human ("running updater for 14 source(s)") and the
    # loop below silently drops any name that matches no unit — a typo, a renamed source, or
    # a registry entry that produces no units all look identical to a clean run that simply
    # had less to do. Fail fast and name them: the caller can fix a typo in seconds, whereas
    # a missing source is only noticed weeks later as unexplained staleness.
    if sources:
        have = {u.source_id for u in units}
        unknown = sorted(set(sources) - have)
        if unknown:
            raise SystemExit(
                f"[orchestrator] {len(unknown)} requested source(s) have no unit in the "
                f"registry: {', '.join(unknown)} — check the spelling, or the source's "
                f"registry entry. Refusing to run a partial set silently.")

    # STALEST FIRST, so a slow head of the alphabet cannot starve the tail forever.
    #
    # The loop used to walk `units` in registry order, which is effectively alphabetical, and
    # the whole-run budget then cut the SAME tail off every night. Measured on CI run
    # 30690884454 (2026-08-01): seven sources consumed 3.7 of the 4-hour budget — stat_slovenia
    # 2,700s, unesco_natmon 2,999s, unesco_sdg 2,912s, ssb 2,401s, ecb 2,108s, wikidata 770s,
    # comtrade 408s — and 29 sources were NOT ATTEMPTED. That is not a one-night miss: three of
    # them (imf_fsibsis_direct, imf_fsic_direct, imf_fsicdm_direct) have NO STATE AT ALL, live
    # and due and never once attempted by any run. Their fetchers work — all three return real
    # vintage tokens when called by hand — they simply never got a turn.
    #
    # Ordering by staleness makes starvation self-correcting: a source skipped tonight is the
    # stalest tomorrow, so it goes first. Never-run units sort ahead of everything, which is the
    # only ordering under which a brand-new source is guaranteed a first run.
    #
    # It does NOT reorder anything else — cadence, protection, location and budget checks all
    # still apply per unit, and an explicit --source list is unaffected because it is a filter,
    # not an order.
    # ...BUT STALENESS ALONE STILL STARVES THE CHEAP SOURCES, because it is blind to COST.
    #
    # Measured on the 2026-08-02 06:00 run (CI 30738981790) against the 106 live cloud sources:
    #
    #     68 sources cost < 2 min each   —    24.5 min for ALL of them together
    #     11 sources cost 2-10 min       —    40.7 min
    #     27 sources cost >= 10 min      — 1,031.4 min   (4.3x the whole 240-min budget)
    #
    # Under one staleness order the 27 expensive ones interleave with the rest, so the budget
    # is gone after 20 sources and 76 are NOT ATTEMPTED. Among the skipped: cnb, whose run
    # takes 4.9 SECONDS, and frankfurter at 5.6s. Both are daily FX feeds with a 2-day SLA,
    # both were last refreshed 2026-07-31, and both were RED-SLA in the gate — not because
    # anything about them is broken, but because a 5-second job kept queueing behind a
    # 400-minute one. A source cannot meet a 2-day SLA if its turn comes round every 5 days.
    #
    # So order by COST BAND first, staleness within the band. The cheap band drains in ~25 min
    # (10% of the budget) and refreshes two thirds of the fleet every single night; the
    # expensive band then gets ~215 of the 240 min instead of 240.
    #
    # THE COST TO THE EXPENSIVE SOURCES IS REAL AND SMALL: at ~38 min each they fit ~6 per run
    # today and ~5.6 after this change — they were never all running anyway, and they rotate by
    # staleness exactly as before. What changes is that their rotation no longer runs THROUGH
    # the cheap sources.
    #
    # Never-run units keep absolute priority: unknown cost sorts into the cheap band and ""
    # sorts first within it, so a brand-new source is still guaranteed a first run. That is
    # deliberate — a never-run source has no cost on record precisely because it has never had
    # a turn, and putting it last would be the starvation this whole ordering exists to undo.
    _now = now_utc()
    _kills = store.last_kill_utc()     # {(source_id, unit_id): ts} - one read of `runs` per pass
    try:
        _wstops = store.last_window_stop_utc()   # ordering of declared units only; an older store has none
    except Exception:                                              # noqa: BLE001 - ordering input, never fatal
        _wstops = {}

    def _staleness(unit):
        st = store.get_unit(unit.source_id, unit.unit_id) or {}
        # declared_last_turn_utc for a window_stop unit, last_turn_utc for every other (order_last_turn)
        last = order_last_turn(unit, st, _kills.get((unit.source_id, unit.unit_id)),
                               _wstops.get((unit.source_id, unit.unit_id)))
        # Cadence-normalized: a 5d-stale daily (5x overdue) outranks a 10d-stale
        # annual (0.03x) — absolute age inverted exactly that on 2026-08-18.
        return (overdue_key(last, order_cadence(unit), _now), unit.key)

    _pass_start_iso = _now    # `_now` is reused as an epoch inside the unit loop

    def _waited_days(unit):
        """Days since this unit's last turn, by the SAME stamp the order sorts on (admission_reserve's decay)."""
        st = store.get_unit(unit.source_id, unit.unit_id) or {}
        return age_days(order_last_turn(unit, st, _kills.get((unit.source_id, unit.unit_id)),
                                        _wstops.get((unit.source_id, unit.unit_id))), _pass_start_iso)

    _costs = store.run_cost_estimate()
    # the newest real run per source, for admission_reserve's no-hard-timeout rule (one read of `runs` per pass);
    # unreadable -> {} keeps every reserve as before rather than failing the pass
    try:
        _last_real = store.last_real_duration()
    except Exception:                                              # noqa: BLE001 - admission input, never fatal
        _last_real = {}
    units = order_units(units, _costs, _staleness)

    results = []
    _book = _opens_until = None
    _waits = {}
    _guests = set()                          # sources of the small pass that the big pass may ask; never due in it
    if desktop_pass == "big" and sources and not force:
        _guests = pass_plan.quiet_guests(units, _reg_by_id, ask_again.WAIT_DAYS) - set(sources)
        sources = [*sources, *sorted(_guests)]
    if desktop_pass:
        _pset = pass_plan.load_settings()
        _pstart = _parse_now(_pass_start_iso)
        _pday = pass_day or pass_plan.day_of(_pstart, _pset)
        _opens_until = pass_plan.opens_until(desktop_pass, _pstart, _pday, _pset)
        _waits = {s: t for s, t in pass_plan.waits(desktop_pass, _pday, _pset).items() if not sources or s in sources}
        _release_orphan_leases(store)
        _punits = pass_plan.read_units()
        units = pass_plan.order_for_pass(units, pass_plan.missed_last_time(_punits, desktop_pass, _pday))
        units = sorted(units, key=lambda u: u.source_id in _guests)          # after all that is due
        _here_ids = pass_plan.measured_here(_punits)
        _worst = store.worst_finished_run()
        _book = pass_plan.PassBook(desktop_pass, _pday, pass_plan.daily_ids(_reg_by_id.values()))

        def _pass_due(unit, announce=False):
            if unit.source_id in _guests:
                return DueVerdict(False)
            _us = store.get_unit(unit.source_id, unit.unit_id)
            _reg_due = []                    # the verdict of the regular rule, kept for the NOT DUE line

            def _regular():
                _reg_due.append(_unit_due(get_strategy(unit.strategy), unit, _us, store, entry=_reg_by_id.get(unit.source_id),
                                          costs=_costs, now=_parse_now(now_utc()), announce=announce, dry=dry))
                return _reg_due[0]
            due = pass_plan.due_by_day(unit.source_id, str(unit.cadence or "").strip().lower() == "daily", _us, desktop_pass,
                                       _pday, _pset, _regular)
            return _reg_due[0] if _reg_due and bool(_reg_due[0]) == due else DueVerdict(due)

        def _closed(res):
            # some ways out of a unit print no <<< line (an earned no_change, a failed probe): the watchdog must not take
            # such a unit for the open one
            for _k, _s in _book.results(res):
                print(f"[orchestrator] CLOSED {_k} {_s}", flush=True)

        # what this pass owes, written before the first unit: a pass that is stopped cannot say it afterwards
        _book.due(sorted({u.source_id for u in units
                          if (not sources or u.source_id in sources) and not _protected(u)
                          and not _giant_lane_skip(u, sources, scheduled) and (force or _pass_due(u))}))
    pending_live, pending_other = [], []  # no-adapter sources, split by live tier
    # Rollout perimeter enforced at EXECUTION (learned from CI run 28682266857,
    # SIGTERM'd at 1h47m): `live: true` alone only gated the no-adapter failure
    # mode, so a CI run with no --source filter executed EVERY due source with
    # an adapter — ~70 fetchers + a 6,500-CSV derive marathon on one 14 GB
    # runner. With AQUEDUCT_LIVE_ONLY=1 (set in updater-daily.yml), only
    # live-tier sources EXECUTE; the rest are counted and reported, never run.
    # An explicit --source request still runs a non-live source (manual
    # dispatch is how a source earns its delta proof before joining the tier).
    live_only = os.environ.get("AQUEDUCT_LIVE_ONLY", "").strip() in ("1", "true", "yes")
    not_in_rollout = []

    # Whole-RUN wall-clock budget. Sources run strictly serially, so a few slow
    # upstreams push the job into GitHub's hard 300-minute ceiling — and being killed
    # there is not merely "some sources missed": the run dies BEFORE push-state,
    # before the D1 syncs and before the digest, so every source that DID succeed
    # loses its state write too. One slow source costs the whole night.
    #
    # Stopping early is strictly better than being killed: we finish the units we
    # started, push state, and name what we skipped. Skipped units are untouched —
    # not due-marked, not vintage-advanced — so the next tick picks them up first.
    # Default 240 min leaves ~60 min of headroom under the 300-minute ceiling for
    # the post-run steps.
    try:
        run_budget_min = float(os.environ.get("AQUEDUCT_RUN_BUDGET_MIN", "240"))
    except ValueError:
        run_budget_min = 240.0
    run_deadline = time.time() + run_budget_min * 60.0 if run_budget_min > 0 else None
    global _RUN_DEADLINE_TS
    _RUN_DEADLINE_TS = run_deadline
    budget_skipped = []
    protected_skipped = []
    giant_lane_skipped = []
    wrong_location = []
    not_due = []
    _release_started = 0        # units started by the release check in this pass (RELEASE_CHECK_MAX_PER_PASS)
    # THE LEFTOVER DRAIN'S CANDIDATES (_drain_leftover_retries): units that were NOT DUE, BUDGET SKIPPED (G1), an
    # earned no_change, or a declared unit's window stop before any durable progress (the non-turn: it ran its
    # update but wrote nothing, and its adapter worked, so it needs no _skipped_for_drain check).
    # A source qualifies only if NONE of its units did anything else this pass (ran update, was locked, failed its
    # probe, or answered an undeterminable probe) - those sources are in _drain_block.
    _drain_ok: dict = {}
    _drain_block: set = set()
    # G1: the BUDGET SKIPPED units in _drain_ok. The budget gate runs BEFORE _has_adapter, so one of them can be a
    # unit the loop would have called PENDING (no fetcher) or BROKEN (fetcher fails at import). Their adapter is
    # checked after the loop, only when a drain can follow (not dry), and a unit without a working one blocks its
    # source. Checked there, not in the gate's branch, so the loop's own order (gate, _has_adapter, is_due) and what
    # a skipped unit costs inside the loop stay exactly as before.
    _skipped_for_drain: list = []
    _drain_route: set = set()

    # QUIET UNITS: which NOT DUE units this pass asks again. The filters are the loop's own; none of them prints or keeps.
    # After T0 only the big pass asks them (it also asks for the sources of the small pass): the small pass has an end at 14:00.
    # Its limits are those of the pass, also when it goes on in a second process after turn 2: the book has what the first one asked.
    _ago = dict(_book.rec.get("extra", {})) if _book else {}
    _ask_again = {} if desktop_pass in ("small", "second") else _ask_again_plan(
        [u for u in units if (not sources or u.source_id in sources) and (not strategies or u.strategy in strategies)
         and (not cadences or u.cadence in cadences) and (sources or not live_only or _is_live(u))
         and (sources or not _wrong_location(u)) and not _protected(u) and not _giant_lane_skip(u, sources, scheduled)],
        store, _reg_by_id, _costs, _parse_now(now_utc()), force, dry,
        current=[u for u in units if not _paused(_reg_by_id.get(u.source_id))],
        before=[s for s, why in _ago.items() if why == "asked again"])
    _may_ask = None                          # the units that a pass after T0 may open without being due; None: no such pass
    if desktop_pass:
        _may_ask = set() if desktop_pass != "big" or force else {
            u.key for u in units if u.source_id in sources and _quiet_today(
                u, store, _ask_again, _book, _pday, _pset, _reg_by_id, _costs, _parse_now(now_utc()))} if sources else set()
        _release_started = list(_ago.values()).count("release")

    _held = False
    for unit in pass_plan.in_turn(units, _waits, lambda: _parse_now(now_utc())):
        if _book:
            _closed(results)
        if sources and unit.source_id not in sources:
            continue
        if strategies and unit.strategy not in strategies:
            continue
        if cadences and unit.cadence not in cadences:
            continue
        if live_only and not _is_live(unit) and not sources:
            not_in_rollout.append(unit.source_id)
            continue
        if _wrong_location(unit) and sources and not desktop_pass:
            # The explicit --source override is location-BLIND by design (the workstation
            # job depends on it) — but a manual cloud dispatch of a run_location: local
            # source runs KEYLESS there and writes false structural verdicts (census,
            # 2026-08-06: 45/45 'Missing Key' pages recorded as schema breaks, R362).
            # The override stands; it just cannot be silent any more.
            print(f"[orchestrator] WARNING {unit.key}: explicit --source OVERRIDES "
                  f"run_location={(unit.config or {}).get('run_location')} on "
                  f"{_here()} — a local-routed source's credentials are typically "
                  f"absent here and its verdicts belong to the other lineage", flush=True)
        if _wrong_location(unit) and not sources:
            # Announced and recorded, never silent (R101). An explicit --source still runs it,
            # so the workstation job and a manual proof are both unaffected.
            wrong_location.append(unit.source_id)
            print(f"[orchestrator] WRONG LOCATION {unit.key} — needs "
                  f"run_location={(unit.config or {}).get('run_location')}, running on "
                  f"{_here()}; not attempted this run", flush=True)
            continue
        if _protected(unit):
            # ANNOUNCED, not silent. This was the only `continue` in this loop that
            # printed nothing and recorded nothing, so a protected source produced no
            # state and surfaced downstream as RED-UNRUN ("built but never ran") with
            # nothing anywhere in the log to say why. Chasing exactly that on `wid`
            # cost an hour of auditing leases, adapter checks and due-checks before
            # the real cause turned up somewhere else entirely (R101). A deliberate
            # skip that leaves no trace is indistinguishable from a bug.
            protected_skipped.append(unit.source_id)
            print(f"[orchestrator] PROTECTED {unit.key} — in-flight backfill, not "
                  f"attempted this run (FIRSTPASS_DIRS)", flush=True)
            continue
        if _giant_lane_skip(unit, sources, scheduled):
            # ANNOUNCED where it happens, like PROTECTED: a pass that is hard-stopped never reaches the
            # summary below, and a skip that leaves no trace reads as a bug (R101). Not a drain candidate
            # and no state row, exactly like PROTECTED; health and the digest carry it from the registry.
            giant_lane_skipped.append(unit.source_id)
            print(f"[orchestrator] GIANT SKIP (ATTENTION) {unit.key} — registry desktop_lane: skip; not "
                  f"attempted in a scheduled pass, so its store does NOT refresh. "
                  + ("" if _after_t0() else
                     "No current route can finish it: run_local_heavy.ps1 -Only is clamped to the next CI writer and "
                     "hard-stopped like this pass; only -SkipCiCheck or T0 removes that. ") + f"Exit: "
                  f"{(unit.config or {}).get('desktop_lane_exit') or 'NOT DECLARED'}", flush=True)
            if _after_t0():
                # C2: after T0 the pass is not clamped. That alone does not make a complete walk possible (memory), so
                # this line sends nobody to start one: the exception has a latest day and says what is needed.
                print(f"[orchestrator] WARNING GIANT SKIP {unit.key}: this is AFTER T0 - the desktop pass is no "
                      f"longer clamped to a CI writer. The flag may stand only until the latest day of its exception "
                      f"(configs/desktop_passes.json; the daily mail shows the day).", flush=True)
            continue
        if unit.source_id in _guests and unit.key not in _may_ask:
            continue                                     # the small pass has it; counted in the line QUIET UNITS
        if _opens_until is not None and _parse_now(now_utc()) >= _opens_until:
            # said once: the launcher starts turn 2 next, and the big pass again after it, when a due unit is left
            if not _held and (force or unit.key in _may_ask or _pass_due(unit)):
                print(f"[orchestrator] HELD FOR TURN 2: no new unit from {_opens_until:%H:%M}Z; the big pass goes on after the "
                      f"second turn of the daily sources", flush=True)
                _held = True
            continue
        # THIS PASS'S ROUTE for the leftover drain's rotation ring (review AR-285 F2): only sources this pass
        # could drain. A source routed elsewhere, PROTECTED or GIANT SKIP never gets here.
        if unit.source_id not in _guests:                # the leftover drain of a guest belongs to the small pass
            _drain_route.add(unit.source_id)
        # AFTER the filters, deliberately: checked first it would count units that were
        # never in scope — a two-source dispatch reported "100 source(s) NOT ATTEMPTED".
        # A skip count is only meaningful over units that would otherwise have RUN.
        _est_s = _costs.get(unit.source_id)
        # The reserve: a declared unit's own figure, else min(2 x timeout, 3 x est floored at 10), else the worst
        # case for a never-run unit (admission_reserve, shared with tools/measure_ci_lag.py's replay).
        _need_min, _basis, _ws_min, _ws_bad = admission_reserve(unit, _est_s,
                                                                last_real_s=_last_real.get(unit.source_id),
                                                                waited_days=_waited_days(unit))
        if _ws_bad:
            print(f"[orchestrator] WINDOW STOP {unit.key}: {_ws_bad} - keeping the standard reserve",
                  flush=True)
        _now = time.time()
        # (a desktop pass with one source left is no manual proof: it has an end like every pass)
        if start_gate_refuses(_now, _need_min, run_deadline, bool(sources and len(sources) == 1 and not desktop_pass)):
            # WORST-CASE LOOKAHEAD, not a point check: a unit owns up to TWO
            # per-unit SIGALRM windows (detect_change probe + update), so the
            # question is "could this unit still be running past the ceiling?",
            # not "has the ceiling passed?". worldbank_esg entered minute 207 of
            # a 240 gate and ran 78 min into the 285-min step kill (31466202723).
            # Single-source dispatches are deliberate manual proofs — never cap those,
            # or a proof run would report success having skipped the source under test.
            # SAY IT WHERE IT HAPPENS. The summary this list feeds is printed after the loop,
            # and a hard stop never reaches the end of the loop - so on every budget-killed
            # pass the skips were invisible, and the last ten local passes all ended that way
            # (R625). One line per skip costs nothing and survives a kill.
            budget_skipped.append(unit.source_id)
            if _book and (force or _pass_due(unit)):
                _book.refused(unit.source_id)
            # The numbers printed are the ones that DECIDED: `_now` is the instant the
            # comparison used, not a fresh clock read, and `_need_min` is the RESERVE this
            # gate requires - a worst case, not an estimate of what the unit would take.
            # B3: `due` / `not due` says whether this skip cost the unit a turn it was owed. Label only.
            _label = _budget_skip_due_label(unit, store, force, entry=_reg_by_id.get(unit.source_id),
                                            costs=_costs, now=now_utc())
            if _book:
                _label = "due" if unit.source_id in _book.rec["refused"] else "not due"
            print(f"[orchestrator] BUDGET SKIP {unit.source_id}/{unit.unit_id} "
                  f"({_label}): the gate "
                  f"reserves {_need_min:.0f} min ({_basis}) and "
                  f"{max(0.0, (run_deadline - _now) / 60.0):.0f} min remain in this pass - "
                  f"deferred to the next one", flush=True)
            # G1: a BUDGET SKIPPED unit did nothing this pass, exactly like a NOT DUE one, so its source is a
            # leftover-drain candidate. Without this the giants that hold the largest queues (usda, wid, eia,
            # istat) never drained: the desktop pass of 2026-11-02 01:07Z had 90 min left and budget-skipped
            # every one of them against a 90-min reserve. The reserve bounds an UPDATE's overrun; the drain has
            # its own bound (_leftover_drain_min: the remainder minus the margin, capped), runs after the loop,
            # and writes no unit_state, source_state or runs row - so the unit stays owed its next turn.
            # Its adapter is checked AFTER the loop, before the drain (review AR-413 P3): see _skipped_for_drain.
            if unit.source_id not in _guests:
                _drain_ok.setdefault(unit.source_id, []).append(unit)
                _skipped_for_drain.append(unit)
            continue
        if _ws_min is not None and run_deadline is not None:
            # Printed at the gate, BEFORE the adapter and due checks: it says the budget let the unit
            # through, not that it ran (a NOT DUE line may still follow).
            print(f"[orchestrator] WINDOW STOP {unit.key}: passes the start gate on its declared "
                  f"{_need_min:g}-min reserve ({max(0.0, (run_deadline - _now) / 60.0):.0f} min remain); "
                  f"its fetcher stops at the run ceiling", flush=True)
        try:
            runnable = _has_adapter(unit)
        except Exception as e:  # noqa: BLE001 — adapter module EXISTS but is broken at
            # import (e.g. it wraps a since-deleted legacy script). Neither a silent
            # skip nor a crash-the-world: one broken fetcher must not sink the other
            # ~129 sources' updates. Loud per-source line + stale-marked state, and a
            # run failure if the source is inside the live tier (§5.3).
            print(f"[orchestrator] BROKEN {unit.source_id} — adapter import failed: {_repr_of(e)}",
                  flush=True)
            if not dry:
                _record(store, unit, "transient_fail",
                        err=_clip_err("adapter import broken: " + _repr_of(e)))
            if _is_live(unit):
                pending_live.append(unit.source_id)  # live + unrunnable => run failure
            results.append((unit.key, "broken_adapter"))
            continue
        if not runnable:
            # ANNOUNCED INLINE, not only in the end-of-run summary. This branch claimed to
            # be "never a silent skip" on the strength of a PENDING line printed AFTER the
            # loop — which is no use at all while the run is still going, and no use ever
            # if the run is killed. noaa proved it: the 2026-08-01 workstation pass listed
            # 14 sources, jumped from `NOT DUE istat` straight to `>>> oecd`, and emitted
            # not one character about noaa in either stdout or stderr. I read that silence
            # as "the pass is working on noaa's files" and parked its re-key as blocked for
            # a source the run had never touched (R211).
            #
            # Every other `continue` in this loop prints where the reader is looking. This
            # one now does too; the summary line below still restates it.
            (pending_live if _is_live(unit) else pending_other).append(unit.source_id)
            print(f"[orchestrator] PENDING {unit.key} — no adapter built for "
                  f"strategy={unit.strategy}; not attempted", flush=True)
            continue

        us = store.get_unit(unit.source_id, unit.unit_id)
        strat = get_strategy(unit.strategy)

        # THE DUE CHECK: Strategy.is_due, or - only when that says no - the data-clock re-check (_unit_due; it
        # prints its RE-CHECK / RE-CHECK HELD line and can never raise past its own try). One instant for both.
        if force:
            _due = None
        elif desktop_pass:
            _due = _pass_due(unit, announce=True)
        else:
            _due = _unit_due(strat, unit, us, store, entry=_reg_by_id.get(unit.source_id),
                             costs=_costs, now=_parse_now(now_utc()), announce=True, dry=dry)
        _extra = None                                    # why a unit that is not due is opened all the same
        _asks = not force and not _due and (_may_ask is None or unit.key in _may_ask)
        if _asks and _release_check(strat, unit, us, store, _parse_now(now_utc()), _release_started, dry):
            _release_started += 1
            _extra = "release"
        elif _asks and unit.key in _ask_again:
            _extra = "asked again"
            print(f"[orchestrator] ASK AGAIN {unit.key} - not due by its cadence, but {_ask_again[unit.key]}", flush=True)
        elif not force and not _due:
            # ANNOUNCED, like every other deliberate skip in this loop. This was the last
            # silent `continue` here, and the codebase's own rule (R101) is that a skip
            # leaving no trace is indistinguishable from a bug. It also became load-bearing
            # the moment updater-heavy started failing a job that processed zero units: a
            # not-due source printed NOTHING, so a correct, cadence-respecting skip was
            # indistinguishable in the log from "this source has no fetcher at all", and the
            # guard would have failed the job for doing exactly the right thing. The heavy
            # cron does not pass --force, so that would have fired on the next quiet night.
            not_due.append(unit.source_id)
            if unit.source_id not in _guests:
                _drain_ok.setdefault(unit.source_id, []).append(unit)
            _clock = (f"data clock {_utc_label(_due.fire)}, regular check {_utc_label(_due.regular)}; "
                      if _due.fire is not None and _due.regular is not None else "")
            print(f"[orchestrator] NOT DUE {unit.key} — cadence={unit.cadence}, "
                  f"last_success={(us or {}).get('last_success_utc') or 'never'}; {_clock}"
                  f"skipped (use --force to override)", flush=True)
            continue

        # Announce the unit BEFORE any work. A run that is KILLED (OOM -> SIGKILL,
        # which GitHub renders as "cancelled") prints nothing afterwards, so without
        # this line the log cannot say WHICH source died. Batch 30312217406 burned
        # 49 minutes, peaked at 15,654 MB of a 16 GB runner, and named no culprit:
        # every source in the dispatch appeared exactly once, on the input line.
        # The orchestrator only ever printed on skips and at the end, so a long
        # single-source run was indistinguishable from a hung one.
        if _book:
            _book.opened(unit.source_id, _extra)
            _is_here = (unit.config or {}).get("run_location") == "local" or unit.source_id in _here_ids
            # read by the launcher's watchdog (tools/desktop_pass_plan.ps1, Update-PassWatch)
            print(f"[orchestrator] STEP LIMIT {unit.key} "
                  f"{pass_plan.step_limit_min(_worst.get(unit.source_id), _is_here, _pset):.0f}", flush=True)
        print(f"[orchestrator] >>> {unit.key} (strategy={unit.strategy}, "
              f"cadence={unit.cadence})", flush=True)
        _tell_release(unit, us, store, _reg_by_id.get(unit.source_id), _parse_now(now_utc()), dry)
        _drain_block.add((unit.source_id, unit.key))      # lifted below only by an earned no_change
        t_unit = time.time()

        try:
            # THE DEADLINE COVERS THE PROBE TOO — this call sat OUTSIDE _unit_deadline, 85
            # lines before it, and that hole ate two entire daily runs. A detect_change
            # built as a per-slug HTTP HEAD over thousands of chart URLs entered on 2026-08-07 at
            # 10:02 and again at 23:23 and produced NOTHING until GitHub's 250-minute step
            # cap killed the whole run — 150 and then 212 minutes inside a phase no cap
            # covered. The first fix (cancellable_pool) was real but aimed at
            # strat.run's drain-on-exception; the run that PROVED it insufficient carried
            # that very commit. A probe gets the same ceiling as the fetch: any vintage
            # check that needs longer than the unit timeout is a fetch wearing a probe's
            # name.
            with _unit_deadline(unit.key + " (detect_change)", _unit_window_min()), \
                    _csv_field_size_limit(FETCH_CSV_FIELD_LIMIT):
                vintage = strat.detect_change(unit, us)
        except UnitTimeout as e:
            if not dry:
                _record(store, unit, "transient_fail", err=f"detect:{e}")
            results.append((unit.key, "transient_fail"))
            continue
        except TransientError as e:
            if not dry:  # a dry run reports; it never mutates state (T-3)
                _record(store, unit, "transient_fail", err=f"detect:{e}")
            results.append((unit.key, "transient_fail"))
            continue
        except Exception as e:  # noqa: BLE001 - an unexpected probe error is THIS unit's, never the run's
            # ONE PROBE ERROR MUST NOT END THE RUN. The fetch below has had this branch from the start
            # ("unexpected: treat as transient, surface, retry"); the probe had only the two above, so any other
            # exception left run_once. Measured: from 2026-10-08 UNCTAD answered HTTP 400 "report instance not
            # found" for one report's metadata, requests raised HTTPError inside current_vintage, and four
            # daily runs in a row ended there with exit 1 - the last three on their FIRST unit, so no other
            # cloud source was attempted (runs 37780844667, 37856392728, 37932152673, 37998288087).
            # Same record as the fetch's branch: transient_fail, the error text kept, the unit tried again at
            # the next run. KeyboardInterrupt and SystemExit are not Exceptions and still end the run.
            # RECORD FIRST, THEN SAY IT, AND SAY IT IN ASCII (review AR-265): the workstation job starts the
            # updater with stdout redirected to a file, which Python 3.14 on Windows encodes as cp1252. A
            # repr with a character outside it made this very print raise UnicodeEncodeError inside the
            # handler - the error left run_once after all, and the unit was not recorded.
            if not dry:
                _record(store, unit, "transient_fail", err=_clip_err("detect:UNEXPECTED:" + _repr_of(e)),
                        dur=time.time() - t_unit)
            results.append((unit.key, "error"))
            try:
                print(f"[orchestrator] PROBE ERROR {unit.key} - {no_request_query(ascii(e))}; "
                      f"{'reported only (dry run)' if dry else 'recorded transient_fail'}, the run goes on",
                      flush=True)
            except Exception:                                # noqa: BLE001 - a log line never ends the run
                pass
            continue
        if not force and vintage is None and not _dead_pass(unit):
            # Upstream unchanged. An EARNED no_change — the probe produced a
            # vintage token equal to the stored one (§5.2) — is RECORDED, so
            # checked_at/last_success advance honestly; otherwise a quiet but
            # healthy live source rots into RED-SLA and /v1/last-updates
            # checked_at freezes (T-6). An UNDETERMINABLE probe (e.g.
            # manual_vintage holding an edition, current vintage unknowable)
            # records nothing: we verified nothing, and laundering that into
            # no_change is exactly what §5.2 forbids.
            probe = getattr(strat, "_cur", None)
            stored_vintage = (us or {}).get("upstream_vintage")
            # Never EARNED on finalize's "date-tail" placeholder: equal placeholders prove nothing
            # about upstream (who_hwf/who_rs/who_sdg booked no_change on it for months without a
            # fetch). The probe strategies already read it as None; this is the second line.
            # stamp_token: an admitted fetcher's stamp carries its fetch date (base.STAMP_SEP)
            if (not dry and probe is not None and stored_vintage is not None
                    and probe != DATE_TAIL and probe == stamp_token(stored_vintage)):
                ts = now_utc()
                store.upsert_unit(unit.source_id, unit.unit_id, strategy=unit.strategy,
                                  status="no_change", last_success_utc=ts,
                                  last_attempt_utc=ts)
                store.upsert_source(unit.source_id, strategy=unit.strategy,
                                    cadence=unit.cadence, status="ok",
                                    last_success_utc=ts, last_attempt_utc=ts)
                store.log_run(unit.source_id, unit.unit_id, "no_change", obs=0,
                              note=f"vintage probe matched stored ({str(probe)[:80]})")
                results.append((unit.key, "no_change"))
                _drain_block.discard((unit.source_id, unit.key))
                _drain_ok.setdefault(unit.source_id, []).append(unit)
            continue

        if dry:
            results.append((unit.key, "due"))
            continue

        if not store.claim_lease(unit.key, owner=OWNER, ttl_s=_ttl(unit)):
            # RECORD IT. This branch used to `continue` silently, and that made a two-day
            # outage invisible: eia/_all was held by orch-41604 — a run that had died on
            # 2026-08-05 — with a 64-hour TTL, so every pass since was refused the unit while
            # the guard reported 3/3 jobs alive and healthy. Because nothing was logged and
            # `last_attempt_utc` never moved, eia looked downstream exactly like a source that
            # simply was not due. A daily source went 2+ days stale and no gate could see it.
            #
            # A lease is held by a PROCESS, and processes die; "locked" is therefore a claim
            # about the world that deserves the same evidence trail as a fetch. The run row
            # names the holder and when its lease expires, so `runs` alone answers "why did
            # this source stop?" — which is the question that cost two days here.
            held = store.lease_holder(unit.key) if hasattr(store, "lease_holder") else None
            note = "unit is leased by another run"
            if held:
                note = (f"locked: held by {held.get('owner')} until "
                        f"{held.get('expires_utc')} — if no such run is alive, the lease is "
                        f"ORPHANED and this source is blocked until it expires")
            print(f"[orchestrator] LOCKED {unit.key} — {note}", flush=True)
            try:
                store.log_run(unit.source_id, unit.unit_id, "locked", obs=0, dur_s=0.0,
                              note=note)
            except Exception as e:                                    # noqa: BLE001
                # Never let bookkeeping sink the pass — but say so, because a silent failure
                # here restores exactly the blindness this branch was written to remove.
                print(f"[orchestrator] WARNING: could not log the locked unit ({e!r})",
                      flush=True)
            results.append((unit.key, "locked"))
            continue

        merge.impossible_reset()   # per-unit, so the count below is THIS source's
        _store_files.unreadable_reset()
        t0 = time.time()
        try:
            # sane_since GUARDS THE CURSOR AT THE HAND-OFF, not in each fetcher. The stored
            # frontier is the furthest period the store holds, and for a source carrying
            # forecasts or projections that is decades ahead: abs 2046, un_wpp 2101,
            # bfs 2150. Handing that to a delta fetcher as "only fetch periods after this"
            # selects nothing, for ever, silently - and it is wrong whether the date is a
            # legitimate projection horizon or a corrupt sentinel, because new OBSERVED data
            # lands before it either way.
            #
            # sane_since already existed for exactly this, but only as something each fetcher
            # could remember to call. Measured 2026-07-31: 28 of 93 units carried a future
            # frontier, 12 of their fetchers took `since`, and only 4 guarded it. None is
            # actively frozen today - the other 8 happen not to filter on it - but that is
            # luck, and the next fetcher to start honouring `since` inherits the trap
            # invisibly. Guarding here makes it structurally impossible instead.
            #
            # None means "no usable lower bound", which every fetcher already handles: it is
            # what a first run passes.
            _dead = unrecorded.read(unit.source_id, unit.unit_id)
            _dead_ids = set()
            if _dead:
                _dead_ids = _book_dead_pass(unit, store, _dead)
                unrecorded.booked(_dead)                                 # only now: the debt is in the state
            _queued_before = _batch_rows(unit, store)
            with _unit_deadline(unit.key, _unit_window_min()), _csv_field_size_limit(FETCH_CSV_FIELD_LIMIT):
                begin_cursor_report()
                begin_change_report()
                unrecorded.begin(unit.source_id, unit.unit_id)
                with answers.watch(unit.source_id) as _seen:
                    res = strat.run(unit, since=sane_since((us or {}).get("last_obs_date")))
            if not dry and not _window_stop_no_progress(unit, res):
                _wrote = change_report()
                _seen.judge(unit, res, bool(_wrote["revised_rows"] or _wrote["added"] or res.merged_rows))
            _late = _settle_changed_set(unit, res)
            # NO_STAMP (strategies/base.py): the fetcher asks that THIS pass store no vintage at all (ons_uk's
            # capped rotation still owes datasets). It never reaches the state, nor the owed-rederive rows
            # below that print res.new_vintage; the record stores None, so the next due tick fetches.
            _no_stamp = res.new_vintage == NO_STAMP
            if _no_stamp:
                res.new_vintage = None
            status = res.status
            if _window_stop_no_progress(unit, res):
                # A WINDOW STOP BEFORE ANY DURABLE PROGRESS IS NOT A TURN (review AR-415 B). Recording it as
                # `partial` would stamp last_attempt, so a unit with no success on record (census,
                # nonplastics) would wait min(cadence, 7) days on the partial clock (base.Strategy.is_due)
                # for a turn that did nothing. So NO unit state is written. A `window_stopped` runs row keeps
                # it visible (streak + minutes below) and moves its ORDER key back (declared_last_turn_utc,
                # via StateStore.last_window_stop_utc), so the declared units rotate. run_cost_estimate
                # excludes that status from BOTH its queries (the MAX-over-last-5 and the floor), and
                # last_kill_utc reads only killed_external. The lease is released by `finally`.
                _n0, _m0 = _window_stop_streak(store, unit)
                _streak, _mins = _n0 + 1, _m0 + (time.time() - t0) / 60.0
                print(f"[orchestrator] WINDOW STOP {unit.key}: stopped at the run ceiling before any durable "
                      f"progress - not recorded as a turn (still due; its order key moves back); "
                      f"{_streak} consecutive window_stopped run(s), {_mins:.1f} min, since its last "
                      f"recorded turn" + (f" ({res.error})" if res.error else ""), flush=True)
                if _streak >= WINDOW_STOP_WARN_STREAK or _mins >= WINDOW_STOP_WARN_MINUTES:
                    print(f"[orchestrator] WARNING {unit.key}: {_streak} consecutive window stops with NO "
                          f"progress, {_mins:.1f} min spent - its windows are too short for its next "
                          f"sub-unit (see its stop sentence); a longer window or an operator release is "
                          f"needed", flush=True)
                if not dry:
                    store.log_run(unit.source_id, unit.unit_id, "window_stopped",
                                  dur_s=round(time.time() - t0, 1),
                                  note=_clip_err(f"window stop, no durable progress, all work deferred "
                                                 f"(streak {_streak}): "
                                                 f"{res.error or ''}"))
                results.append((unit.key, "window_stopped"))
                # Nothing touched this unit's store, so the leftover drain may treat it like NOT DUE
                # (_drain_leftover_retries). A window stop usually ends AT the deadline, so that drain's
                # leftover time is then ~0: eligible, not drained (stated residual).
                _drain_block.discard((unit.source_id, unit.key))
                _drain_ok.setdefault(unit.source_id, []).append(unit)
                continue
            ok = status in ("ok", "no_change")
            err_note = res.error
            # Contract step 5 (§5.7): a successful merge re-derives the changed
            # series' CSVs in the same run. A CSV failure demotes the run to
            # `partial` and queues the ids — the parquet publish stands, and the
            # un-bumped vintage below makes the next run re-check + re-derive.
            #
            # `partial` IS INCLUDED, and leaving it out froze live downloads (2026-08-07).
            # The reasoning that excluded it — "re-derive after a clean success, the next
            # run catches up" — assumes a source EVENTUALLY returns ok. Chronically partial
            # sources never do: one flaky sub-unit out of eighty is enough, every run,
            # forever. worldbank_esg has returned `partial` on 4 of the 4 runs it has ever
            # had, so the pipeline never re-derived its CSVs even once: 14 of 40 sampled
            # objects served 2023 values while the store held 2024 — and not merely a
            # missing tail, SH.DYN.MORT:PAK served 58.5 for 2023 where the publisher had
            # revised it to 57.8. Measured the same day: hagstofa 2/25 and stat_slovenia
            # 1/25 objects likewise stale; ~56 live+served sources have never returned ok.
            #
            # A partial's succeeded sub-units DID merge rows, and `res.series_cursors` names
            # exactly those series — which is why the block below already writes their
            # freshness cursors on a partial, on the explicit grounds that "the parquet
            # holding these observations DID publish". Recording a series as fresh while
            # refusing to re-derive the bytes users download is the contradiction this
            # closes. It also makes the csv_retry_queue drain reachable for the sources that
            # actually queue retries (insee_bdm parked 43,354 ids in one run and is
            # chronically partial, so the R361 drain could never fire for it).
            #
            # A plain transient_fail is deliberately NOT included: nothing merged, nothing to derive.
            # The one exception is a transient_fail RESULT that carries a non-empty changed set: a
            # giant sweep the hard limit ended after it had merged changed flows (_giant.run_giant).
            # Its status stays transient_fail below - a CSV failure does not demote it, the vintage
            # does not advance and no success is set - so the unit is due again at the next run.
            # AR-477 r4 F1 / r5 F1: True when a changed id or key of this pass got no health-read home (set below,
            # read by the build receipt). _UNHOMED_SOURCES is this unit's own: cleared here, read after the phase.
            _unhomed = _lost = False
            _UNHOMED_SOURCES.discard(unit.source_id)
            # THE UNIT'S OWN TURN END bounds its CSV phase like the run ceiling (Result.turn_end_ts; cleared in the
            # `finally` below; see _UNIT_TURN_END_TS).
            _begin_unit_turn_end(res)
            if not dry:
                _settle_csv_batch(unit, res, store, _queued_before)
            _csv_step = False
            if _should_derive_csvs(status, getattr(res, "changed_keys", None)) and not dry and not _served_by_lane(unit.source_id):
                _csv_step = True
                # HARD FENCE around the WHOLE csv phase (2026-08-18): abs's
                # post-merge phase ran 115 silent minutes past every soft budget
                # (run 32054925848) until the 285-min step kill destroyed the
                # run's state push, D1 syncs and digest. The soft budget inside
                # derive_and_put only binds when ids complete. SIGALRM binds
                # the MAIN thread, on POSIX: the id-mapping walk, and derive_and_put,
                # which is fence-aware - it lets the alarm through, waits in 1 s slices
                # and on a trip cancels its queue without waiting for running workers
                # (review R1246 and its follow-up). A PUT already running on a worker
                # finishes in the background, unbooked; the process cannot exit before it
                # returns, so a truly wedged PUT moves the wait to the end of the run (review
                # R1254 item 3). For most sources nothing is queued on this trip - queueing the
                # mapped set is how abs parked 100,000 rows (R353) - so, as the note below says, a
                # series' CSV is re-derived only by a later pass that reports it changed (a
                # `partial` unit is due again per base.Strategy.is_due, not always at the next run).
                # A `csv_misses: desktop_owed` source (ilostat) instead books each mapped id as
                # a desktop debt (_book_fence_trip, R1137), queued only if that booking fails. Sized to
                # the run's remaining minutes (+2 grace) capped at
                # 60 — on trip, the phase is abandoned as a budget note (a
                # later pass re-derives what it reports changed; cursors are already recorded) rather than
                # the run being executed at the step ceiling. Past the ceiling
                # the fence is 1 minute, not 60 (see _csv_fence_min).
                _csv_fence = _csv_fence_min()
                try:
                    with _unit_deadline(unit.key + " (csv phase)", _csv_fence):
                        csv_failed, csv_err, csv_deferred, csv_reasons = _derive_changed_csvs(unit, res, blob, store)
                except UnitTimeout as _trip:
                    csv_failed, csv_deferred, csv_reasons = [], [], {}
                    csv_err = (f"csv coverage note: {_CSV_FENCE_MARK} "
                               f"{_csv_fence:.0f}-min fence and was abandoned for this "
                               "run — cursors recorded, nothing queued, and a series' CSV "
                               "is re-derived only by a later pass that reports it changed")
                    _csv_fence_tripped = True
                    print(f"[orchestrator] {unit.key}: {csv_err}", flush=True)
                    # D3(b) (DESIGN_v2 §3): what derive_and_put PUT before the trip rides on it as derive_partial
                    # (derive.py:585). Those ids are current: B3 pays their rows, and they are not booked.
                    _trip_put = {str(s) for s in ((getattr(_trip, "derive_partial", None) or {}).get("put_ids")
                                                  or [])}
                    if getattr(_trip, "derive_partial", None):
                        _book_no_numbers(store, unit.source_id, _trip.derive_partial,
                                         blob if blob is not None else _resolve_blob())
                    if _trip_put and _owed_repay_on(unit.source_id):
                        _pay_owed_by_put(store, unit.source_id, _trip_put,
                                         blob if blob is not None else _resolve_blob())
                    _fence = _book_fence_trip(unit, res, store, _csv_fence, already_put=_trip_put)
                    if _fence is not None:
                        _fence_note, _fence_q = _fence
                        csv_err = _fence_note
                        csv_failed = list(_fence_q)      # booking failed: queued, never in no home (R1149)
                        print(f"[orchestrator] {unit.key}: {csv_err}", flush=True)
                    else:
                        _unhomed = True                  # nothing is booked or queued: no build receipt
                else:
                    _csv_fence_tripped = False
                # THE HOLD IS NEVER SILENT (DESIGN_v2 §7): a source held by csv_misses_from says so on the unit,
                # as a non-demoting coverage note that reaches the digest, until its legacy rows are gone.
                if _declares_misses_from(unit.source_id):
                    _held = _csv_misses_hold_note(unit.source_id)
                    if _held:
                        print(f"[orchestrator] {unit.key}: {_held}", flush=True)
                        csv_err = "; ".join(x for x in (csv_err, _held) if x)
                # DRAIN THE RETRY QUEUE (2026-08-06). derive.py has promised since it
                # gained a wall-clock budget that ids not reached "come back in `failed`
                # ... so they are retried next run instead of lost" — but the queue was
                # WRITE-ONLY: csv_retries()/clear_csv_retries() had zero callers, so
                # every queued id was lost after all (insee_bdm alone parked 43,354 in
                # one outage-recovery run). Retries run AFTER the fresh changes (fresh
                # first — they are the run's purpose), bounded per run; successes are
                # cleared, refailures simply STAY QUEUED — they are deliberately NOT
                # merged into csv_failed, because demoting a run over OLD residue would
                # re-create the permanently-partial disease (R359) through this path.
                # Under the r2 backend a retried id derives only when its file is on
                # this runner (written by this run) — others fast-fail on the local
                # miss and wait for the run that next rewrites their file.
                # NO `and not csv_err` GATE (2026-08-16). It deadlocked the exact
                # population the queue exists for: cso's 22 census series were its
                # source's ONLY mapped changed ids, so every run's fresh derive failed
                # them, set csv_err, and thereby blocked the drain that would retry
                # them — queued 10 days at attempts=1. A fresh-path error says nothing
                # about whether OLD queued ids (often from a different failure) can
                # derive now; the drain is already bounded (_CSV_RETRY_CAP + capped
                # budget) and refailures stay queued without demoting, so attempting
                # it costs little even when the environment really is broken.
                # The drain shares the fence's verdict: if the fresh-path csv
                # phase already blew its time fence, retrying OLD queued ids in
                # the same exhausted window is exactly the overrun being fenced.
                _drained = None
                if not _csv_fence_tripped:
                    try:
                        _drained = _drain_csv_retry_queue(unit, blob, store)
                    except UnitTimeout:
                        raise
                    except Exception as e:                   # noqa: BLE001 - OLD residue never fails the pass (R359)
                        # It used to leave this pass: the unit was recorded transient_fail with the drain's error,
                        # although its data was stored, and this pass's own failed ids were not queued below.
                        _dn = (f"csv coverage note: the csv retry drain crashed ({type(e).__name__}: "
                               f"{no_request_query(e)[:80].replace(';', ',')}) - what it did not clear stays queued")
                        print(f"[orchestrator] {unit.key}: {ascii(_dn)}", flush=True)
                        csv_err = "; ".join(x for x in (csv_err, _dn) if x)
                        _note_drain_crash(store, unit.source_id, e)
                # A `csv_misses: desktop_owed` id still in csv_failed or csv_deferred here is one whose
                # csv_desktop_owed booking FAILED (derive failure, crash, fence trip or budget deferral). It
                # goes only to csv_retry_queue, which cannot drain on r2 and which health reads only as a backlog
                # older than 7 days (CSV-RETRY BACKLOG), not per id. The
                # change signal is already spent, so this pass must NOT record its build receipt (below):
                # a later pass of the unit then falls back and books the full debt (review AR-477 r4 F1).
                # The same holds when the UNMAPPED-KEYS record could not be written (zero-mapped, fence trip
                # or crash re-map): those callers return no ids, so _note_unmapped_debt's own signal is read
                # here - those keys are not even queued (review AR-477 r5 F1).
                if (csv_failed or csv_deferred) and _csv_misses(unit.source_id) == "desktop_owed":
                    _unhomed = True
                _lost = _csv_step_lost(unit.source_id, _csv_fence_tripped, csv_failed, csv_deferred, csv_err)
                if unit.source_id in _UNHOMED_SOURCES:
                    _unhomed = True
                # NOT the ids the drain above has just derived from this same store (_without_drained).
                _still_deferred = _without_drained(csv_deferred, _drained)
                if len(_still_deferred) < len(csv_deferred):
                    print(f"[orchestrator] {unit.source_id}: {len(csv_deferred) - len(_still_deferred):,} of "
                          f"{len(csv_deferred):,} budget-deferred id(s) were derived by this pass's retry drain - "
                          f"not queued again", flush=True)
                if _still_deferred:
                    store.enqueue_csv_retry(unit.source_id, _still_deferred,
                                            "derive budget spent — deferred, not failed")
                if csv_err and csv_err.startswith("csv coverage note:") and not csv_failed:
                    # Coverage, not coherence: every mapped (= served) changed id was
                    # re-derived; the residual keys have no catalog row to go stale.
                    # Keep the note visible on the unit, keep the run GREEN — a
                    # permanently-partial source is how gates stop being read (R244).
                    err_note = "; ".join(x for x in (err_note, csv_err) if x)
                    csv_err = None
                if getattr(res, "cursor_cap_hit", False):
                    # WU-2b: the fetcher itself says its cursor evidence is TRUNCATED
                    # at the cap, so catalogued ids beyond it starve silently (fhfa: a
                    # rebuild changes all ~89,706 catalogued series against the 50,000
                    # cap — 39,706 CSVs never re-derive, with no note and no demote).
                    # Book the durable debt; the wholesale campaign's success stamp
                    # clears it (same lifecycle as the no-cursors branch below).
                    store.note_full_rederive_owed(
                        unit.source_id, vintage=str(res.new_vintage or ""),
                        note=f"cursor cap hit — changed-set evidence truncated "
                             f"({len(res.series_cursors or {}):,} keys reported)")
                if csv_err and csv_err.startswith(_NO_CURSORS_NOTE):
                    # PERSIST THE DEBT (2026-08-31). Until now this branch's demotion was
                    # the only trace, and it EVAPORATED: nothing queued (ids unknown), the
                    # fetcher's vintage sidecar already written, so the next run skipped as
                    # unchanged and reported clean — noaa served 3,138,159 CSVs one
                    # restatement behind exactly this way. The row survives until a
                    # completed wholesale campaign (derive_csv_bulk's success stamp)
                    # clears it; health lists it meanwhile.
                    store.note_full_rederive_owed(
                        unit.source_id, vintage=str(res.new_vintage or ""),
                        note=csv_err[:200])
                if csv_failed or csv_err:
                    # csv_err with no ids = coherence unmet with unknown series
                    # (no cursors reported): still `partial`, nothing queueable.
                    if csv_failed:
                        # Per-id reasons when the derive recorded them; the summary
                        # note only as fallback (it names the batch, not the cause).
                        store.enqueue_csv_retry(unit.source_id, csv_failed,
                                                csv_reasons or csv_err)
                    # NOT for a transient_fail result (a sweep the hard limit ended, see the gate):
                    # it stays transient_fail, so the unit is due again at the next run. `partial`
                    # would make a unit with no recorded success wait min(cadence,
                    # PARTIAL_RETRY_DAYS) days. The ids queue and the note is kept, as for any status.
                    if status != "transient_fail":
                        status = "partial"
                    ok = False
                    err_note = "; ".join(x for x in (err_note, csv_err) if x)
                if _unhomed and getattr(res, "build_receipt", None):
                    # A BUDGET-DEFERRED id whose desktop booking failed does not demote a pass (it is a
                    # coverage note), so the vintage below would advance to this build - and a fetcher that
                    # reads its vintage as confirmation (fhfa._build_confirmed) skips just as it would on a
                    # receipt (review AR-477 r4 F1). For a receipt-carrying result only: the pass is partial,
                    # so neither record names the build and a later pass falls back. Other sources keep
                    # their non-demoting deferral exactly as before.
                    # The segment goes FIRST and carries UNHOMED_NOTE (review AR-477 r5 F3): the digest cuts the
                    # error at 72 characters, and a row whose text starts "csv coverage note ... none failed"
                    # was filed as SUBSET noise. send_digest.kind_of matches UNHOMED_NOTE before SUBSET.
                    if status == "ok":
                        status, ok = "partial", False
                    err_note = "; ".join(x for x in ((
                        f"{UNHOMED_NOTE}: a changed id or key is not booked (the state write failed, or the csv "
                        f"phase stopped at the time fence or before the mapping), "
                        f"so the build is not confirmed and a later pass rebuilds"), err_note) if x)
            # A pass that met a store file it could not read is not ok, whatever its fetcher made of it: a count of 0,
            # or an error that was caught for one table. No vintage and no build receipt, so a later pass comes back.
            if _store_files.unreadable_text():
                err_note = _with_unreadable(err_note or "")
                print(f"[orchestrator] {unit.key}: {ascii(err_note[:300])}", flush=True)
                ok, _lost = False, True
                if status in ("ok", "no_change"):
                    status = "partial"
            # last_obs_date must never regress (a run that wrote only some units can
            # report a lower max than what's already stored).
            old_last = (us or {}).get("last_obs_date")
            new_last = res.last_obs_date or old_last
            if old_last and new_last and str(new_last) < str(old_last):
                new_last = old_last
            store.upsert_unit(
                unit.source_id, unit.unit_id, strategy=unit.strategy,
                # only advance the recorded vintage on a clean success — a partial/failed
                # run must NOT bump it, or the next detect_change would skip a source that
                # never fully fetched (silent staleness on partials).
                upstream_vintage=((None if _no_stamp else (res.new_vintage or vintage)) if ok
                                  else (us or {}).get("upstream_vintage")),
                status=status,
                last_obs_date=new_last,
                obs_count=(res.obs if res.obs else (us or {}).get("obs_count")),
                last_success_utc=(now_utc() if ok else (us or {}).get("last_success_utc")),
                last_attempt_utc=now_utc(), last_error=err_note)
            _record_build_receipt(store, unit, res, status, dry=dry, unhomed=_unhomed or _lost)
            if getattr(res, "withdrawn_numbers", None) and not dry:
                store.note_values_withdrawn(unit.source_id, res.withdrawn_numbers)
            if res.series_cursors:
                # per-series freshness stands even on a csv-partial: the parquet
                # holding these observations DID publish (§5.1 — freshness only
                # from fetched rows, which these are)
                store.put_series_cursors(unit.source_id,
                                         {k: v for k, v in res.series_cursors.items() if k not in _late})
            if ok:
                store.upsert_source(unit.source_id, strategy=unit.strategy, cadence=unit.cadence,
                                    status="ok", last_success_utc=now_utc(), last_attempt_utc=now_utc())
            store.log_run(unit.source_id, unit.unit_id, status, obs=(res.obs or 0),
                          dur_s=round(time.time() - t0, 1), note=_with_probe_note(err_note, strat))
            unrecorded.end(recorded=_csv_step and not (_unhomed or _lost))
            if _dead and status == "no_change":          # it stored nothing, so what the dead pass owes can be made now
                if _here() == "cloud":
                    _pay_dead_pass(unit, blob, store, _dead_ids)
                else:
                    _drain_block.discard((unit.source_id, unit.key))
                    _drain_ok.setdefault(unit.source_id, []).append(unit)
            results.append((unit.key, status))
        except UnitTimeout as e:
            # Its own branch so the log names the cap rather than reporting a generic
            # UNEXPECTED. Transient by design: nothing was corrupted, the source simply did
            # not finish, and it is re-queued.
            print(f"[orchestrator] TIMEOUT {unit.key} — {e}", flush=True)
            _record(store, unit, "transient_fail", err=_clip_err(_with_unreadable(e)), dur=time.time() - t0)
            results.append((unit.key, "timeout"))
        except TransientError as e:
            _record(store, unit, "transient_fail", err=_clip_err(_with_unreadable(e)), dur=time.time() - t0)
            results.append((unit.key, "transient_fail"))
        except DefinitiveError as e:
            _record(store, unit, "partial", err=_clip_err(_with_unreadable(e)), dur=time.time() - t0)
            results.append((unit.key, "partial"))
        except Exception as e:  # noqa: BLE001 — unexpected: treat as transient, surface, retry
            _record(store, unit, "transient_fail", err=_clip_err(_with_unreadable("UNEXPECTED:" + _repr_of(e))),
                    dur=time.time() - t0)
            results.append((unit.key, "error"))
        finally:
            _end_unit_turn_end()                 # the unit's own turn end ends with its turn, however it ended
            unrecorded.end(recorded=False)       # after an error the note stays, for the unit's next turn
            store.release_lease(unit.key, owner=OWNER)
            revisions.record(store, unit, results)       # how many old values changed; for the mail, never raises
            # Per-unit cost, printed even on failure. Peak RSS is what turns "the
            # runner OOMed" into "THIS source needs 15 GB" — the fact that decides
            # whether a source belongs in the shared nightly job or on its own
            # runner (updater-heavy.yml). Without it, every OOM investigation
            # restarts from zero.
            try:
                import resource                              # POSIX (CI runners)
                peak_mb = resource.getrusage(
                    resource.RUSAGE_SELF).ru_maxrss / 1024.0
                mem = f", peak_rss={peak_mb:,.0f}MB"
            except Exception:                                # noqa: BLE001
                mem = ""                                     # Windows: not available
            # IMPOSSIBLE DATES, aggregated per source. merge's guard has always printed one
            # line per affected FILE and returned a count nobody kept, so the evidence existed
            # only as scattered lines in a log nobody diffed — 273,980 rows across six sources
            # sat published at 2999-12-31..9999-12-31 while it printed on every run, and it
            # took a standalone audit to find them (R320). A per-source total sits next to the
            # cost line that IS read, and a number that grows is noticeable in a way a repeated
            # warning is not. Still does not block the publish; that judgement is unchanged.
            imp = merge.impossible_report()
            bad = ""
            if imp.get("rows"):
                worst = imp.get("worst") or ("?", "?")
                bad = (f", IMPOSSIBLE_DATES={imp['rows']:,} row(s) in {imp['files']} file(s)"
                       f" (worst {worst[1]} e.g. {str(worst[0])[:60]})")
            print(f"[orchestrator] <<< {unit.key} took "
                  f"{time.time() - t_unit:,.0f}s{mem}{bad}", flush=True)
            if not dry:
                coverage_dates.flush(store, _catalogue_file, unit.key)   # start_date and end_date of what was PUT
    if not dry:
        if _book:
            _closed(results)                                 # before the drain: the watchdog must see no open unit
        # AFTER the loop, in leftover time only (D1, review AR-413): see _drain_leftover_retries.
        for _u in [] if _held else _skipped_for_drain:       # held: turn 2 waits for the lock, so no drain
            if _u.source_id in {s for s, _k in _drain_block}:
                continue
            try:
                _ok = bool(_has_adapter(_u))
            except Exception:                            # noqa: BLE001 - BROKEN: never drained, never fatal
                _ok = False
            if not _ok:
                _drain_block.add((_u.source_id, _u.key))
                print(f"[orchestrator] csv retry drain: {_u.key} was BUDGET SKIPPED and has no working adapter "
                      f"(PENDING or BROKEN) - {_u.source_id} is not drained this pass", flush=True)
        try:
            if not _held:
                _drain_leftover_retries(drain_candidates(_drain_ok, _drain_block), blob, store, route=_drain_route)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as e:                       # noqa: BLE001 - the drain never ends a pass that ran
            print(f"[orchestrator] csv retry drain after the unit loop FAILED - "
                  f"{no_request_query(ascii(e))[:300]}; nothing it did is recorded on any unit, "
                  f"the queued ids stay queued", flush=True)
            _note_drain_crash(store, CSV_DRAIN_ALL, e)
        coverage_dates.flush(store, _catalogue_file, "csv retry drain")
        print(f"[orchestrator] {unrecorded.summary()}", flush=True)
    if _book:
        _closed(results)
        _book.close(held=_held)
        _left = sorted(set(_book.rec["due"]) - set(_book.rec["attempted"]))
        print(f"[orchestrator] desktop pass {desktop_pass} of {_pday}: {len(_book.rec['due'])} due, "
              f"{len(_book.rec['attempted'])} opened, {len(_left)} not reached: {', '.join(_left)}"
              + "".join(f"; {s} was not due: {w}" for s, w in sorted(_book.rec.get("extra", {}).items())), flush=True)
    if not_due:
        # Restated in the summary so a reader who sees "0 unit(s) processed" can tell a
        # healthy cadence skip from a source that cannot run at all.
        print(f"[orchestrator] NOT DUE this tick ({len(not_due)}): "
              f"{', '.join(sorted(set(not_due)))} — their cadence has not elapsed. This is "
              f"normal; --force overrides it.", flush=True)
    if wrong_location:
        # Same reasoning as PROTECTED below: these WILL show as RED-UNRUN in the health gate,
        # and the reader needs the reason where they read the outcome. Deliberate routing, not
        # a failure - but not invisible either, or "we run everything nightly" quietly stops
        # being true for 13 sources.
        print(f"[orchestrator] WRONG LOCATION, not attempted on {_here()}: "
              f"{', '.join(sorted(set(wrong_location)))} — these carry run_location: local "
              f"because their merge peak exceeds a 16 GB runner. They update from the "
              f"workstation job; expect RED-UNRUN here until that lands.", flush=True)
    if protected_skipped:
        # Restated in the summary as well as inline, because the inline line scrolls
        # past in a long run and the health gate WILL show these as RED-UNRUN. A
        # reader looking at that red needs the reason in the same place they look for
        # the run's outcome, not buried thousands of lines up.
        print(f"[orchestrator] PROTECTED, not attempted this run: "
              f"{', '.join(sorted(set(protected_skipped)))} — in-flight backfill "
              f"(FIRSTPASS_DIRS). Expect RED-UNRUN/stale for these until it clears.",
              flush=True)
    if giant_lane_skipped:
        # Restated for the same reason as PROTECTED. Their stores do NOT refresh on this pass, so health
        # holds each at ATTENTION or worse (health.assess) and the digest lists them under their own label.
        print(f"[orchestrator] GIANT SKIP (ATTENTION), not attempted in this scheduled pass: "
              f"{', '.join(sorted(set(giant_lane_skipped)))} — registry desktop_lane: skip. Their stores "
              f"do not refresh"
              + ("" if _after_t0() else ", and no current route can finish them (-Only is clamped and hard-stopped "
                                        "like this pass)") + f". Expect ATTENTION for these until each flag's exit condition is met.",
              flush=True)
    if budget_skipped:
        # LOUD, and never mistakable for a clean run: a capped run that reported only
        # its successes would read as "everything current" while sources silently
        # aged. These were not attempted at all, so their state is untouched and the
        # next tick takes them first.
        print(f"[orchestrator] RUN BUDGET {run_budget_min:.0f} min SPENT — "
              f"{len(set(budget_skipped))} source(s) NOT ATTEMPTED this run: "
              f"{', '.join(sorted(set(budget_skipped))[:15])}"
              f"{' …' if len(set(budget_skipped)) > 15 else ''}", flush=True)
        print("[orchestrator] this run is INCOMPLETE by design — stopping early beats "
              "being killed at the 300-minute ceiling, which would also lose the state "
              "push, the D1 syncs and the digest for the sources that DID succeed.",
              flush=True)
    if not_in_rollout:
        # Honest disclosure, not a shrug: these sources are DUE-ELIGIBLE but the
        # rollout perimeter (AQUEDUCT_LIVE_ONLY) excludes them until their tier
        # ships with per-source delta proofs (plan §3). Count + names, one line.
        print(f"[orchestrator] rollout perimeter: {len(set(not_in_rollout))} non-live "
              f"source(s) not executed (AQUEDUCT_LIVE_ONLY=1): "
              f"{', '.join(sorted(set(not_in_rollout))[:12])}"
              f"{' …' if len(set(not_in_rollout)) > 12 else ''}", flush=True)
    _no_record = _record_drain_crashes_again(store)
    # Explicit PENDING line per no-adapter source — never an aggregate shrug (§5.3).
    live_set = sorted(set(pending_live))
    for sid in sorted(set(pending_other) | set(live_set)):
        tag = "LIVE-TIER, run fails" if sid in live_set else "not in live tier yet"
        print(f"[orchestrator] PENDING {sid} — no adapter built ({tag})", flush=True)
    if live_set:
        # A live source may never be silently skipped: fail the run loudly. Print
        # this run's per-unit results first (the CLI's summary won't get the chance),
        # so the log still shows what WAS processed before the failure.
        for k, s in results:
            print(f"  {s:16} {k}", flush=True)
        raise SystemExit(
            f"[orchestrator] RUN FAILURE: {len(live_set)} live-tier source(s) have no "
            f"runnable adapter: {', '.join(live_set)} — build the fetcher or remove "
            f"`live: true` from registry.yaml (no silent skips inside the rollout perimeter, §5.3)")
    _end_csv_misses_hold()           # the run's hold decision ends with the run (a later caller HOLDS)
    if _no_record and coverage_dates.active():       # after T0; before it, the log line above
        for k, s in results:                         # the CLI's list won't get the chance
            print(f"  {s:16} {k}", flush=True)
        raise SystemExit(f"[orchestrator] RUN FAILURE: the csv retry drain crashed for {len(_no_record)} source(s) and the "
                         f"state did not take the record, see NOT ON RECORD above")
    return results


def _record(store, unit, status, err=None, dur=0.0):
    store.upsert_unit(unit.source_id, unit.unit_id, strategy=unit.strategy,
                      status=status, last_attempt_utc=now_utc(), last_error=err)
    store.log_run(unit.source_id, unit.unit_id, status, dur_s=round(dur, 1), note=err)
