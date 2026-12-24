"""Shared helpers for S2 fetchers: an HONEST ok/no_change/partial decision.

The dominant oversight finding: fetchers laundered sub-unit failures (a per-endpoint
timeout, a wholesale 404, a 200 with an unparseable/empty body) into no_change/ok, so
the orchestrator stamped last_success and the source looked fresh while actually frozen.

Tally + finalize make the returned status truthful:
  - STRUCTURAL break (a 200 that parsed 0 rows from a non-trivial body)  -> DefinitiveError
  - a large all-empty/404 window (likely a structural break, not a quiet period) -> DefinitiveError
  - a MISSING answer for something of which we hold rows                 -> status='partial', named
        (Tally.missing_unit: a 404, a 403, another bad status or an empty body is never "no data")
  - any TRANSIENT sub-failure                                            -> status='partial'
        (the orchestrator does NOT stamp last_success on 'partial'; a later pass selects the
        unit again, when base.Strategy.is_due says so - not always at the next run)
  - otherwise                                                            -> 'ok' (added>0) / 'no_change'
In every failure case the caller has already left existing data untouched (merge_and_write
only publishes good data), so this is about correct STATUS, never data loss.
"""
from __future__ import annotations
import datetime as _dt
import json
import os
import re
import time

from ...notes import REST_NOTE
from ...notes import NOT_WHOLE_NOTE
from ..base import LIST_NOTE, Result
from ...errors import DefinitiveError, TransientError
from . import _ended_tables, _table_width


class HeldKeys:
    """`prefix in HeldKeys(path, n)`: does the store hold a series whose first `n` parts (split at ":") are this
    prefix? The file is read at the first question only, so a pass without a missing answer never pays for it."""

    def __init__(self, path: str, parts: int):
        self.path, self.parts, self._have = path, parts, None

    def __contains__(self, prefix) -> bool:
        return prefix in self.all()

    def all(self) -> set:
        """Every stored prefix."""
        if self._have is None:
            import pyarrow.compute as pc                                  # noqa: PLC0415
            from ... import blob                                          # noqa: PLC0415
            self._have = set()
            if blob.exists(self.path):
                for b in blob.iter_batches(self.path, columns=["series_key"]):
                    self._have |= {":".join(k.split(":")[:self.parts])
                                   for k in pc.unique(b.column(0)).to_pylist() if k}
        return self._have


def sane_since(stored_max, *, max_future_days=400):
    """Guard a date-tail boundary against CORRUPT far-future obs_dates.

    PxWeb (and some SDMX) time-dimension heuristics can mis-store a sentinel like
    year 9999/6000/2584. If a fetcher then filters `period > stored_max`, it selects
    NOTHING and the series freezes forever. This returns None when stored_max is more
    than max_future_days beyond today (so the caller should fall back to a trailing
    window / full re-pull instead of a delta), else returns stored_max unchanged.
    """
    if stored_max is None:
        return None
    try:
        d = stored_max if isinstance(stored_max, _dt.date) else _dt.date.fromisoformat(str(stored_max)[:10])
    except Exception:
        return None
    if (d - _dt.date.today()).days > max_future_days:
        return None
    return stored_max


def retry_after_seconds(resp, default: int = 10) -> int:
    """Seconds to wait per the server's Retry-After header, or `default` if absent.

    Handles BOTH forms RFC 9110 allows: <delay-seconds> and <http-date>. A backoff that
    ignores this header keeps retrying INSIDE the server's cooldown, which is how you earn
    an escalating block rather than recover from a throttle — ONS publishes that it will
    block for "up to 1 hour" (developer.ons.gov.uk/bots), and statfin's crawl died on a
    429 after exhausting retries that all slept on a guess instead of the stated wait.

    Clamped to [1, 120] so a bogus or hostile value cannot park a run for hours; +1 so we
    resume just after the window rather than exactly on its edge.
    """
    wait = parse_retry_after_s(resp)
    if wait is None:
        wait = default
    return min(max(wait, 1), 120) + 1


# delay-seconds as RFC 9110 writes it (1*DIGIT), ASCII only. `str.isdigit()` is NOT this test: it is
# True for "²" and for other Unicode digits, and int() then raises ValueError on "²" (R1870). int() also
# refuses a string of more than 4,300 digits, so a value of more than RETRY_AFTER_MAX_DIGITS significant
# digits is never handed to int(): it SATURATES to RETRY_AFTER_SATURATED_S. Saturating, not ignoring,
# is the point (AR-473, R1872): "1000000" is a lockout of 11.6 days, and treating it as "no header"
# made hagstofa and ssb retry inside it where they used to stop the pass (the R1634 shape).
_RETRY_AFTER_DELAY = re.compile(r"[0-9]+")
RETRY_AFTER_MAX_DIGITS = 6
RETRY_AFTER_SATURATED_S = 999_999


def parse_retry_after_s(resp):
    """The server's Retry-After in seconds, UNCLAMPED, or None when there is no usable header.

    The one parser for this header (AR-471, R1870): `retry_after_seconds` clamps its answer, and
    hagstofa/ssb compare the raw value with their stop threshold. It NEVER raises, whatever the
    header holds - a ValueError here once escaped the per-request retry loop and could end a pass.

    - absent, empty or whitespace                    -> None
    - ASCII digits ("0", "30", "000060", "0000061")  -> that int, leading zeros ignored
    - ASCII digits worth more than 6 digits ("1000000", 5,000 digits) -> RETRY_AFTER_SATURATED_S,
                                                        without calling int()
    - an HTTP-date (RFC 9110 IMF-fixdate and kin)    -> seconds from now, NEGATIVE for a past date
                                                        (the caller floors it); a naive date is UTC
    - anything else ("²", "-5", "12.5", "+5", "1e3", a non-date) -> None
    """
    try:
        h = getattr(resp, "headers", None) or {}
        raw = str(h.get("Retry-After") or "").strip()
    except Exception:                                        # noqa: BLE001 - a header we cannot read
        return None
    if not raw:
        return None
    if _RETRY_AFTER_DELAY.fullmatch(raw):
        digits = raw.lstrip("0") or "0"                      # all zeros is 0
        if len(digits) > RETRY_AFTER_MAX_DIGITS:
            return RETRY_AFTER_SATURATED_S
        return int(digits)
    try:
        from email.utils import parsedate_to_datetime
        when = parsedate_to_datetime(raw)
        if when.tzinfo is None:
            when = when.replace(tzinfo=_dt.timezone.utc)
        return int((when - _dt.datetime.now(_dt.timezone.utc)).total_seconds())
    except Exception:                                        # noqa: BLE001 - not a date: no usable header
        return None


_CAPPED_RETRY_CLASSES = {}


class _RetryAfterHolder:
    """The minimum `parse_retry_after_s` reads: a `.headers` mapping holding one Retry-After."""
    __slots__ = ("headers",)

    def __init__(self, value):
        self.headers = {"Retry-After": value}


def capped_urllib3_retry(cap_s: int, **kw):
    """A urllib3 `Retry` that reads Retry-After with `parse_retry_after_s` and caps it at `cap_s`.

    A session with `Retry(respect_retry_after_header=True)` and 429/503 in its forcelist sleeps
    INSIDE urllib3, before the caller sees the response, so a cap in the caller's own 429 branch
    never applies. urllib3 also PARSES the header itself, and its parser raises (AR-476, R1880):
    a raw ValueError for a 5,000-digit header (the int() digit limit), which escapes code that
    catches only RequestException, and InvalidHeader for "inf", "-5" or a superscript digit.

    So the returned object is a Retry SUBCLASS whose `parse_retry_after` is the shared strict
    parser. It never raises, saturates a long delay, caps it at `cap_s`, and returns 0 for a
    garbage header or a past date, so urllib3's own exponential backoff applies (sleep_for_retry
    sleeps only for a truthy value). The cap lives in the subclass, not in `retry_after_max`, so it
    is the same on every urllib3 version and there is no fail-open branch. The subclass survives
    Retry.new(), which rebuilds the object with type(self) on every retry."""
    from urllib3.util.retry import Retry                                 # noqa: PLC0415
    cap_s = int(cap_s)
    cls = _CAPPED_RETRY_CLASSES.get(cap_s)
    if cls is None:
        class _CappedRetry(Retry):
            CAP_S = cap_s

            def parse_retry_after(self, retry_after):
                try:
                    ra = parse_retry_after_s(_RetryAfterHolder(retry_after))
                except Exception:                                        # noqa: BLE001 - never raises
                    ra = None
                if ra is None or ra <= 0:
                    return 0
                return min(ra, self.CAP_S)

        _CappedRetry.__name__ = _CappedRetry.__qualname__ = f"CappedRetry{cap_s}"
        cls = _CAPPED_RETRY_CLASSES[cap_s] = _CappedRetry
    kw.pop("respect_retry_after_header", None)
    return cls(respect_retry_after_header=True, **kw)


UNBOOKED_STOP = "the budget stopped this pass"
_BUDGET_STOP = {"seen": False}
"""Did a Deadline of this pass answer "spent"? Set by Deadline.spent(), cleared by a new Tally, read by finalize().
Five fetchers printed that their budget had stopped them and then booked ok or no_change (worldbank_esg 2026-12-16:
19 of 80 indicators left, booked no_change), so the rest waited a whole cadence."""


class Deadline:
    """A wall-clock budget for ONE source, checked between sub-units.

    orchestrate.py runs sources strictly serially, so a single slow upstream stalls every
    source queued behind it and can run the daily job into its 300-minute ceiling. Retry
    budgets make that far worse than it looks: worldbank_esg reuses an ingester whose
    get_json does 6 tries x 120 s timeout plus 1+2+4+8+16+30 s of backoff — about 13
    minutes PER URL, and it walks ~71 indicators, so a flaky day is a ~15 hour source.
    Observed for real: a local run sat on worldbank_esg for 39 minutes at 0.16 GB RSS
    (hung on IO, not memory) and had to be killed.

    This does NOT interrupt an in-flight request — you cannot portably do that mid-call.
    It lets a fetcher stop starting NEW work once the budget is spent and report `partial`,
    exactly like ons_uk's MAX_PER_RUN cap: the unit vintage is not advanced, so nothing is
    silently skipped.

    THE REMAINDER DOES NOT DRAIN BY ITSELF — this docstring used to claim it did, and that
    sentence propagated the bug into abs (R190). Sub-unit lists here are overwhelmingly
    STABLE in order, so a budget over a fixed order re-walks the same PREFIX every run and
    the tail is never fetched at all: a silent outage wearing a reassuring `partial`. A
    budgeted fetcher MUST also either
      (a) skip already-fresh sub-units cheaply via a per-sub-unit sidecar (eia, zillow,
          bis, fed_board — their vintage gate makes every run start somewhere new), or
      (b) rotate its starting point with load_rotation / save_rotation / rotate_after.
    A bound without one of those is a truncation, not a budget.

        dl = Deadline(minutes=20)
        for ind in indicators:
            if dl.spent():
                capped = True
                break
    """

    def __init__(self, minutes: float):
        # GLOBAL OVERRIDE for the workstation (2026-07-30). Every BUDGET_MIN in this package
        # was sized for the SHARED 16 GB CI job, where one source must not consume the whole
        # 240-minute run. The 16 databases routed to run_location: local are the opposite
        # case: a dedicated 382 GB machine processing only them, where a 25-minute cap just
        # defers work for no reason — abs deferred 805 of its 1,222 flows in CI purely
        # because of its budget. One env var rather than editing 17 fetchers.
        #
        # OPT-IN AND LOUD: unset (CI, and any normal run) behaves exactly as before.
        # tools/run_local_heavy.ps1 sets it.
        override = os.environ.get("AQUEDUCT_BUDGET_MIN_OVERRIDE")
        if override:
            try:
                effective = float(override)
            except (TypeError, ValueError):
                pass                                         # a bad value must not un-bound a run
            else:
                # SAY SO. Fetchers print their own module BUDGET_MIN in the deferral message,
                # so with an override in force a run logs "budget of 20 min spent after
                # 3.1 min" — a flat contradiction that sent me hunting a bug that did not
                # exist. The constant stops being the effective budget the moment this is set,
                # so the override announces itself rather than leaving 38 call sites to
                # quietly misreport it.
                if effective != minutes:
                    print(f"[budget] AQUEDUCT_BUDGET_MIN_OVERRIDE={effective:g} min replaces "
                          f"this fetcher's {minutes:g} min — a later 'budget of {minutes:g} "
                          f"min spent' message means {effective:g}", flush=True)
                minutes = effective
        self.budget = minutes * 60.0
        self.budget_min = minutes      # the EFFECTIVE budget, for callers that report it
        self.t0 = time.monotonic()

    def spent(self) -> bool:
        out = (time.monotonic() - self.t0) >= self.budget
        if out:
            _BUDGET_STOP["seen"] = True                      # finalize: such a pass never reads clean by silence
        return out

    def elapsed_min(self) -> float:
        return (time.monotonic() - self.t0) / 60.0


REVISION_LOOKBACK_DAYS = 30


def revision_since(last, unit=None, default_days=REVISION_LOOKBACK_DAYS):
    """The date-tail EDGE-CASE fix: start the fetch a lookback window BEHIND the
    stored frontier, not exactly at it.

    A pure `fetch from last stored obs_date` tail can never see observations a
    provider INSERTS or REVISES at dates <= that frontier (late postings after
    an outage on their side, back-corrections). Refetching a trailing window is
    free-to-cheap for date-tail sources (dedup keep-last absorbs the overlap,
    merge's never-shrink still guards), so every S2 fetcher computes its start
    as revision_since(last) instead of last. Override per source with
    `revision_lookback_days` in the registry entry's config; 0 disables.

    Honest-status nuance: rows inside the window carry no NEW dates, so a run
    that only absorbed revisions still reports `no_change` — the status tracks
    the data frontier, and revised values are corrected in the store either way.

    Returns a datetime.date (never earlier than 1900-01-01), or None if `last`
    is None/unparseable (caller falls back to its first-run origin).
    """
    if last is None:
        return None
    try:
        d = last if isinstance(last, _dt.date) else _dt.date.fromisoformat(str(last)[:10])
    except Exception:
        return None
    days = default_days
    cfg = getattr(unit, "config", None) or {}
    if "revision_lookback_days" in cfg:
        try:
            days = max(0, int(cfg["revision_lookback_days"]))
        except (TypeError, ValueError):
            pass
    return max(d - _dt.timedelta(days=days), _dt.date(1900, 1, 1))


class Tally:
    """Counts the outcome of each sub-unit (endpoint / dataset / series / day) a fetcher attempts."""

    def __init__(self):
        _BUDGET_STOP["seen"] = False                         # a new pass
        self.attempted = 0
        self.added = 0          # total NEW rows merged in
        self.empty = 0          # sub-units that succeeded but had no new data
        self.transient = 0      # sub-units that transient-failed (retried by a later pass)
        self.structural = 0     # sub-units that returned 200 but were unparseable/empty-from-real-body
        self.old_list = False   # publisher_list: this pass works from a kept list, see owed_by_list()
        # WHICH sub-units failed, not just how many. A message that says "1/20 sub-unit(s)
        # returned 200 but parsed 0 rows" names a defect you cannot act on: it takes a
        # bisect to find the one endpoint at fault, so the finding sits unfixed. Callers
        # pass a label (endpoint / file / dataset id); finalize() names the offenders.
        self.structural_ids: list = []
        self.transient_ids: list = []
        # NOT ATTEMPTED this tick — the budget stopped the sweep before reaching them. Kept apart
        # from `transient` because they are not failures (R303).
        self.deferred = 0
        self.deferred_ids: list = []
        # DATASETS OUTSIDE THE TIME-SERIES MODEL — the publisher's DSD declares no SDMX
        # TimeDimension, so the export has no TIME_PERIOD column and can NEVER parse as a
        # series. Not a break: nothing was ever there. Kept apart from `structural` because
        # finalize() RAISES on any structural count — oecd carries 60 such flows (verified
        # 2026-08-30 against the publisher's own DSDs, 18/18 with controls; 0 of the 60 have
        # ever had rows vs 40/40 controls — R523), and counting them as breaks made every
        # oecd run definitive_fail and starved the whole 1,545-flow giant for weeks.
        self.no_time = 0
        self.no_time_ids: list = []
        # SUB-UNITS THAT LEGITIMATELY HELD NOTHING. Counted since the beginning; COLLECTED only
        # since 2026-09-02, because `empty_unit` and `added_unit` both took a `label` argument
        # and discarded it while transient_unit, structural_unit and no_time_unit recorded
        # theirs. Nine modules were already passing one into the void - bea, census, defillama,
        # hagstofa, stat_estonia, unsdg, wid, _imf_direct (imported by 105 fetchers) and
        # _who_base.
        #
        # NOT rendered into Result.error. A first attempt did, and an adversarial review showed
        # why it must not: on the success path orchestrate.py writes that string to
        # unit_state.last_error and runs.note with no _clip_err, and tools/gen_runbook.py cuts
        # it at ~1,152 characters with no ellipsis. This list exists so a caller that wants the
        # names can have them, cheaply and boundedly - not so every quiet tick grows a note.
        self.empty_ids: list = []
        # SUB-UNITS WHOSE MERGE CHANGED SERVED VALUES WITHOUT ADDING A ROW (review R1125). Counted as
        # new rows they would misstate the note; counted as empty they made a revision-only pass
        # read `no_change`, and the orchestrator runs the CSV phase only for ok/partial - so the
        # served CSV kept the old value, and the fetcher's sidecar had already moved on. Only a
        # fetcher holding a merge-measured change report calls revised_unit(); 0 everywhere else.
        self.revised = 0
        self.revised_ids: list = []
        # MISSING at the publisher while we hold rows (missing_unit). Each is ALSO counted in `transient`, so every
        # gate that asks about failures sees it. `ended_ids`: the same, but a person wrote it in _ended_tables.
        self.missing = 0
        self.ended_ids: list = []
        # HELD, AND NOT IN THE PUBLISHER'S LIST (not_listed). Never asked, so never attempted and never a failure.
        self.unlisted_ids: list = []
        # HELD IN ONE SERIES, and the publisher lists more (_table_width.book). Not a failure of this pass.
        self.one_series: list = []
        self.one_value: list = []          # held at one code of a list that has more ("AM/T1 (Region 1 of 443)")
        # A NEW TABLE, TOO LARGE for a pass (_table_width.TooLarge). Not a failure; a load is needed.
        self.too_large: list = []
        # NEW AT THE PUBLISHER AND REFUSED BY IT on 7 days or more (_table_width.Refused). Not a failure any more.
        self.refused_long: list = []
        # "rest note: N units not asked until DATE" (rest_text), set by the cycle. finalize adds it to a partial.
        self.rest = ""
        # One short text about stored rows that this pass could not renew (_faostat). finalize adds it to a good pass.
        self.kept = ""

    def added_unit(self, n: int, label=None):
        self.attempted += 1
        if n and n > 0:
            self.added += n
        else:
            # This branch increments the SAME counter as empty_unit, so its label belongs in the
            # same list. ~70 call sites already pass one; before 2026-09-02 every one was
            # dropped, which would have made `empty_ids` a subset of what `empty` counts.
            self.empty += 1
            if label:
                self.empty_ids.append(str(label))

    def empty_unit(self, label=None):
        self.attempted += 1
        self.empty += 1
        if label:
            self.empty_ids.append(str(label))

    def answered_empty(self, label, stored_rows) -> None:
        """A real answer without a usable value. With stored rows it is a fault, counted like missing_unit; without
        any it is what empty_unit always was: a table that never had a value here."""
        if not stored_rows:
            self.empty_unit(label)
            return
        self.missing += 1
        self.transient_unit(f"{label}: an answer without one usable value, stored rows kept")

    def revised_unit(self, label=None):
        """A sub-unit whose merge REVISED stored values and added no row (see `revised`)."""
        self.attempted += 1
        self.revised += 1
        if label:
            self.revised_ids.append(str(label))

    def transient_unit(self, label=None):
        self.attempted += 1
        self.transient += 1
        if label:
            self.transient_ids.append(str(label))

    def missing_unit(self, source, name, answer, held, refused=False) -> None:
        """The publisher did not give `name`: a 404, a 403, another bad status or an empty body (`answer` says which).

        `held`: do we hold rows of it? No: an empty sub-unit, as before. Yes: it is NOT "no data" - the pass is partial
        and names it, the stored rows stay, and the other sub-units go on. Structural would be wrong: finalize raises on
        it, and one lost table would stop a whole source. Yes, and a person wrote it in _ended_tables: no error; it is
        not counted as attempted; the note of the pass counts it and the log names it.

        `refused`: the publisher still lists it (its metadata came) and refused the data query. That is not an ended
        thing, so _ended_tables does not excuse it."""
        listed = None if refused else _ended_tables.state(source, name)
        if not held:
            self.empty_unit(f"{name}: {answer}, nothing stored")
        elif listed == "ended":
            self.ended_ids.append(str(name))
        else:
            self.missing += 1
            self.transient_unit(f"{name}: {answer}, stored rows kept"
                                + (", its _ended_tables entry is old: look again" if listed else ""))

    def not_listed(self, source, names) -> None:
        """Things of which we hold rows and which the publisher's list no longer has. The fetcher takes its work from
        that list, so it never asks for them, and without this count they stand still in silence. The note of the pass
        gives the number, the log gives the names. What a person wrote in _ended_tables is left out."""
        self.unlisted_ids += sorted(n for n in set(names) if _ended_tables.state(source, n) != "ended")

    def structural_unit(self, label=None):
        self.attempted += 1
        self.structural += 1
        if label:
            self.structural_ids.append(str(label))

    def no_time_unit(self, label=None):
        """Sub-unit whose DSD declares no SDMX TimeDimension — outside the series model.

        Only for sub-units that have NEVER had rows (the caller must check the store first,
        abs.py's predicate): the same body on a flow that previously HAD rows is a genuine
        structural break and belongs in structural_unit(). Attempted counts — we did the
        work — but it is neither a failure nor a break, and finalize() reports it as a
        non-demoting note (R359's precedent: a permanent, explained residue must not redden
        every run, or real reds drown).
        """
        self.attempted += 1
        self.no_time += 1
        if label:
            self.no_time_ids.append(str(label))

    def deferred_unit(self, label=None):
        """Sub-unit the budget stopped us reaching. NOT a failure, and NOT attempted.

        Before this existed, budget deferrals went through transient_unit(), so ecb reported
            "252/540 sub-unit(s) transient-failed; will retry"
        while every named unit read "budget 35 min spent, deferred". Nothing had failed and 252
        units were never touched. Counting them as attempted AND failed makes the real failure
        rate unreadable: 252 of 540 is alarming, 0 of 288 attempted is fine, and the log showed
        the first (R303, measured on abs/ecb/ssb).

        Deliberately does not touch `attempted` — that word has to keep meaning attempted, or the
        denominator lies too. "Transient" says something went wrong and retrying may help;
        "deferred" says nothing went wrong and rotation takes it in a later pass. Both mean come back;
        only one means investigate.
        """
        self.deferred += 1
        if label:
            self.deferred_ids.append(str(label))


def _named(ids, cap: int = 20, char_budget: int = 1200) -> str:
    """Render the offending sub-unit labels for an error message, bounded.

    Bounded because a source with hundreds of sub-units would otherwise push a
    multi-KB blob into unit_state.last_error and the digest email; the count in
    the message stays authoritative, and the elision is stated rather than silent.

    CAP RAISED 6 -> 20 on 2026-08-04. Six was matched to the orchestrator's old
    `str(e)[:300]` store — naming more was pointless when the row would be cut anyway. That
    clip now carries 1400 characters and announces itself (orchestrate._clip_err), so the
    binding constraint moved and the cap can follow it.

    20 is chosen against the sources that actually have this problem rather than as a round
    number: wid names 12 sub-units and hagstofa 7, so both go from a partial list plus
    "+6 more" to the COMPLETE set — which is the difference between a finding you can act on
    and one that still needs a bisect. Twenty path-shaped ids run ~900 characters, comfortably
    inside 1400 with the message prefix; beyond that the orchestrator's clip takes over and
    says so.

    CHARACTER BUDGET ADDED 2026-09-03, because that last sentence stopped being true. The count
    cap was reasoned on labels that were IDS. Labels now carry the REASON too — an exception
    type and message, truncated per call site — which is the point of them, and which takes
    twenty labels from ~900 characters to ~3,200. Measured: 10 failed sub-units render 1,637
    characters, past both the orchestrator's 1,400 clip and gen_runbook's ~1,152 wrap.
    Nothing breaks — last_error and runs.note store it — but a 3,200-character cell in the
    morning email is unreadable, and an unreadable alert is the failure the labels exist to
    prevent.

    BOTH LIMITS APPLY and both elisions are stated. The count still binds first when labels are
    short, so wid's 12 and hagstofa's 7 render complete exactly as they did.
    """
    if not ids:
        return ""
    kept, used = [], 0
    for i in ids[:cap]:
        s = str(i)
        # +2 for the ", " that will join it; always keep at least one, however long it is,
        # because a single truncated label is more use than none.
        if kept and used + len(s) + 2 > char_budget:
            break
        kept.append(s)
        used += len(s) + 2
    omitted = len(ids) - len(kept)
    extra = f", +{omitted} more" if omitted > 0 else ""
    return f" [{', '.join(kept)}{extra}]"


def transient_text(tally, room: int = 1200) -> str:
    """The failure sentence of a partial pass. health.py reads its count and its names."""
    return (f"{tally.transient}/{tally.attempted} sub-unit(s) transient-failed; will retry"
            + _named(tally.transient_ids, char_budget=room))


def finalize(tally: Tally, total_rows, last_obs, *, source, series_cursors=None,
             empty_window_floor=10, merged_rows=None):
    """Turn a Tally into an honest Result (or raise DefinitiveError). See module docstring.

    `total_rows` is what it says: about 120 of ~123 call sites pass the STORE'S TOTAL, so the
    resulting `Result.obs` describes how big the store is, not what this run did. Do not read
    it as a merge count and do not let any message call it one.

    `merged_rows` is the honest answer to "did this run merge anything", and a fetcher passes it
    ONLY where it can prove it. None (the default) means not reported, which is what almost
    every fetcher truthfully is, and behaves exactly as before.
    """
    if tally.structural:
        raise DefinitiveError(
            f"{source}: {tally.structural}/{tally.attempted} sub-unit(s) returned 200 but parsed 0 "
            f"rows from a non-trivial body (schema/structural break); existing data kept"
            + _named(tally.structural_ids))
    if (tally.added == 0 and tally.revised == 0 and tally.empty + tally.missing == tally.attempted
            and tally.attempted > empty_window_floor):
        raise DefinitiveError(
            f"{source}: all {tally.attempted} attempted sub-units returned empty/404 over a large "
            f"window — likely a structural break, not a quiet period; existing data kept"
            + _named(tally.transient_ids))
    unlisted = ""
    if tally.unlisted_ids:
        unlisted = f"; {LIST_NOTE} {len(tally.unlisted_ids)} held, not in the publisher's list"
        print(f"[{source}] held, and not in the publisher's list any more ({len(tally.unlisted_ids)}), not asked: "
              + ", ".join(map(str, tally.unlisted_ids)), flush=True)
    width = _table_width.WIDTHS.get(source)
    left_out = width.left_names() if width else []
    if width and width.rows_of_pass():
        print(f"[{source}] rows of all tables that came in this pass: {width.rows_of_pass():,}", flush=True)
    if tally.one_series or tally.one_value or tally.too_large or tally.refused_long or left_out:
        unlisted += (f"; {LIST_NOTE} {NOT_WHOLE_NOTE}: {len(tally.one_series)} held in one series, "
                     f"{len(tally.too_large)} too large for a pass{_named(tally.too_large, 12, 400)}")
        if tally.one_value:
            unlisted += f", {len(tally.one_value)} held at one value of a list{_named(tally.one_value, 12, 400)}"
        if tally.refused_long:
            unlisted += f", {len(tally.refused_long)} refused by the publisher for days{_named(tally.refused_long, 12, 300)}"
        if left_out:
            unlisted += f", {len(left_out)} with new codes left out{_named(left_out, 12, 400)}"
            print(f"[{source}] new codes left out, a load of the table is needed ({len(left_out)}): " + "; ".join(left_out), flush=True)
    if tally.one_value:
        print(f"[{source}] held at one value of a list, a load of the whole table is needed ({len(tally.one_value)}): "
              + "; ".join(tally.one_value), flush=True)
    if tally.one_series:
        print(f"[{source}] held in one series, a load of the whole table is needed ({len(tally.one_series)}): "
              + ", ".join(tally.one_series), flush=True)
    rest = f"; {tally.rest}" if tally.rest else ""
    room = max(300, 1200 - len(unlisted) - len(rest))     # a run row holds 1,400 signs: the names give way, not the notes
    if tally.transient:
        return Result(status="partial", obs=total_rows, last_obs_date=last_obs,
                      new_vintage="date-tail", series_cursors=series_cursors, merged_rows=merged_rows,
                      error=transient_text(tally, room) + unlisted + rest)
    if tally.deferred:
        # NOTHING FAILED — the budget simply stopped the sweep. Still `partial`, because the tick
        # did not cover everything and must not stamp a full-coverage vintage; the change is that
        # the message no longer calls a deliberate deferral a failure, and the denominator is what
        # was actually attempted (R303).
        # THE SENTENCE IS A CONTRACT: health._DEFERRAL_BASE matches it exactly (anchored) to tell
        # ROTATING from ATTENTION, and tests/test_rotating_class.py pins emitter to matcher. It says
        # only what this pass knows: the deferred units were NOT REACHED. It promises no run (a unit
        # that has never succeeded waits min(cadence, 7) x 0.9 days after a partial, base.Strategy
        # .is_due) and no completion either: whether a later pass reaches them depends on the
        # fetcher resuming past what it covered, and one that re-walks the same sorted prefix never
        # does (R190/R377; AR-328 measured ilostat, R1586). Rows stored before this wording carry
        # "... and taken next tick"; the matcher accepts both.
        return Result(status="partial", obs=total_rows, last_obs_date=last_obs,
                      new_vintage="date-tail", series_cursors=series_cursors, merged_rows=merged_rows,
                      error=(f"{tally.attempted} sub-unit(s) attempted, none failed; "
                             f"{tally.deferred} deferred by budget, not reached in this pass"
                             + _named(tally.deferred_ids, char_budget=room) + unlisted + rest))
    if _BUDGET_STOP["seen"]:
        # The budget stopped this pass, and the fetcher booked nothing as left. That is a fault of the fetcher, so the
        # sentence is not the deferral sentence: health lists it for attention, not as a normal rotation.
        return Result(status="partial", obs=total_rows, last_obs_date=last_obs,
                      new_vintage="date-tail", series_cursors=series_cursors, merged_rows=merged_rows,
                      error=(f"{UNBOOKED_STOP} after {tally.attempted} sub-unit(s), and the fetcher did not "
                             f"say what is left (call tally.deferred_unit)" + unlisted + rest))
    status = "ok" if (tally.added > 0 or tally.revised > 0) else "no_change"
    note = f"+{tally.added} new rows" if tally.added else "no new rows"
    if tally.revised:
        note += f"; {tally.revised} sub-unit(s) revised stored values without adding rows"
    if tally.no_time:
        # NON-DEMOTING by design (R359's precedent: a permanent, explained residue must not
        # redden every run). These sub-units' DSDs declare no SDMX TimeDimension — outside
        # the series model, never had rows, re-probed only when the publisher's vintage
        # changes. Named so the note stays actionable rather than a bare count.
        note += (f"; {tally.no_time} dataset(s) outside the series model — publisher DSD "
                 f"declares no SDMX TimeDimension" + _named(tally.no_time_ids))
    if tally.ended_ids:
        # the number only: the reason of a failed CSV phase is added after this text, and the mail cuts it
        note += f"; {len(tally.ended_ids)} ended by the publisher"
        print(f"[{source}] ended by the publisher (_ended_tables), stored rows kept:"
              f"{_named(tally.ended_ids)}", flush=True)
    if tally.kept:
        note += f"; {tally.kept}"
    note += unlisted
    return Result(status=status, obs=total_rows, last_obs_date=last_obs, new_vintage="date-tail",
                  series_cursors=series_cursors, merged_rows=merged_rows, error=note)


CURSOR_CAP = 50_000
"""Most cursors one fetcher should report in a run — a DISCLOSED bound, never silent.

Why a bound exists at all. orchestrate._catalog_ids_for runs ONE SQLite query per changed key,
and StateStore.put_series_cursors writes one row per cursor into state.db (already ~306 MB,
compressed and pushed to R2 every run). Both are linear in the cursor count, so an unbounded
set is a real outage risk, not an inefficiency.

Why 50k is not arbitrary. Measured on ilostat: 1,947 indicators hold ~30.8 MILLION distinct
store series (388M rows, ~15,800 series per indicator), and its store keys already carry the
`ilostat:` prefix — so `_catalog_ids_for` builds `ilostat:ilostat:…`, nothing maps, and with 80
catalog ids (under _DERIVE_ALL_CAP=5000) the orchestrator re-derives all 80 anyway. Reporting
millions of cursors there would buy exactly nothing and cost millions of queries and rows.
Every other bulk source here is far below the cap: fed_board's largest release has 39,882
series, maddison 338, who_hwf 4,421 — but NOT fhfa, whose annual_tract cube alone holds
63,930 series (union ~89,706 — the stale "~5k" here survived 18x growth, WU-2b), so every
fhfa rebuild saturates the cap; its fetcher discloses that via Result.cursor_cap_hit.

When the cap bites, the caller LOGS the count it dropped. A truncation nobody is told about
reads as "we covered everything".
"""


# WHAT THE CAP DROPPED IN THIS UNIT'S RUN (2026-12-23). The docstring above asks each CALLER to log the drop, and
# bls, faostat, stats_nz and worldbank did not; most of the others only printed it. A cursor is a key that was READ,
# not a key that changed, so a drop alone owes nothing: orchestrate._settle_changed_set compares it with what the
# merges changed, makes the CSVs of the changed public series, and books full_rederive_owed only when it cannot tell.
_CURSORS_DROPPED = {"keys": 0}


def begin_cursor_report() -> None:
    """Start of one unit's run: nothing dropped yet (orchestrate.run_once)."""
    _CURSORS_DROPPED["keys"] = 0


def note_cursors_dropped(n: int) -> None:
    _CURSORS_DROPPED["keys"] += max(0, int(n))


def cursors_dropped() -> int:
    """At least this many changed keys were left out of the report. A key met twice counts twice; a file that was not
    read at all because the report was full counts as one."""
    return _CURSORS_DROPPED["keys"]


def public_keys(source_id: str) -> set:
    """The store keys of a source whose catalogue id is exactly '<source>:<store key>': its ids without the prefix.
    A catalogue that cannot be read RAISES, and so does one without a row of the source: an empty set would read as
    "nothing is public", so no CSV would be made and a debt of an earlier pass would be cleared."""
    from core import catalog_path                                         # noqa: PLC0415 - the one resolver
    from ... import config as _config                                     # noqa: PLC0415
    from ...errors import TransientError                                  # noqa: PLC0415
    lo, hi = source_id + ":", source_id + ";"                             # a PK range, never source_id=? (R492)
    try:
        con = catalog_path.connect_path(catalog_path.under(_config.ROOT), write=False)
        try:
            keys = {r[0][len(lo):] for r in con.execute(
                "SELECT series_id FROM series WHERE series_id >= ? AND series_id < ?", (lo, hi))}
        finally:
            con.close()
    except catalog_path.CutoverRefused:
        raise                                                             # a wrong checkout after T0: not transient
    except Exception as e:                                                # noqa: BLE001
        raise TransientError(f"{source_id}: catalogue unreadable, the public series are unknown: {e!r}") from e
    if not keys:
        raise TransientError(f"{source_id}: the catalogue holds no series of this source, so the public series are "
                             f"unknown; nothing fetched, existing data and debts kept")
    return keys


def _max_by_key(tbl, key_col="series_key", date_col="obs_date") -> "dict[str, str]":
    """{key: max date as an ISO STRING} WITHOUT pyarrow's group_by.

    THE VALUES ARE STRINGS, NOT dates — the final line calls .isoformat() for you. Said in the
    signature and shouted here because EVERY ONE of its callers got it wrong, and the
    failures were not alike:

      boc         called .isoformat() a SECOND time -> `'str' object has no attribute
                  'isoformat'`, taking it to transient_fail. Fixed.
      riksbank    filtered on `isinstance(v, dt.date)`, which no string satisfies, so it returned
                  an EMPTY cursor map every run — no crash, no log line, just permanent `partial`
                  from the §5.7 coherence check. Fixed.
      bcrp        SAME .isoformat() crash, but 120 lines downstream of the call, in the cursor
                  seed and again in last_db. It was still crashing in production SIX HOURS AFTER
                  the first fix landed. Fixed again later.
      scb         worse-shaped: _table_frontiers is annotated dict[str, dt.date] and passed these
                  strings straight through, so `stored_max.isoformat()` raised AND
                  `_parse_date(c) > stored_max` raised TypeError — and that comparison IS the
                  date-tail window deciding what gets fetched. Latent only because scb had not
                  run since before this function existed. Fixed at the source.

    THIS PARAGRAPH PREVIOUSLY CLAIMED "bcrp and scb work only because ISO strings sort and compare
    exactly like dates". That is true where a string meets a string and false the moment one meets
    a real date — which is what both of them do. The claim came from reading each fetcher's CALL
    SITE, where nothing is obviously wrong; both consume the value far downstream. If you add a
    caller, trace where the VALUE ends up, not where the call is.

    Cursors are STORED as ISO strings, so returning strings is correct; the annotation is what was
    missing.

    group_by is not merely slow on a big string column, it is UNSAFE: Arrow indexes string
    data with int32 offsets, and past 2 GiB in one column the aggregate overflows and kills
    the PROCESS (0xC0000005 / SIGABRT), it does not raise. That matters here because the
    caller wraps this in `except Exception` and returns {} - which reads as "cursors are
    best-effort, nothing can go wrong" while actually being incapable of catching the failure
    mode that occurs. An updater run would simply vanish, mid-source, with no traceback.
    That is how a whole night's daily run was lost before merge._dedup was rewritten the same
    way (2026-07-31).

    So: promote to large_string when the column is big enough to be at risk, then sort and
    take the last row per key - the same shape merge.py uses, for the same reason.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    from ... import merge as _merge

    if _merge._needs_large_string(tbl):
        tbl = _merge._promote_large_string(tbl)[0]
    t = _merge._sort(tbl, (key_col, date_col))
    n = t.num_rows
    if n == 0:
        return {}
    keys = t.column(key_col).combine_chunks()
    # last row of each key run == that key's max date, because the sort put dates ascending
    # within a key.
    if n == 1:
        last = pa.array([True])
    else:
        changes = pc.invert(pc.equal(keys.slice(0, n - 1), keys.slice(1, n - 1)))
        last = pa.concat_arrays([changes.cast(pa.bool_()), pa.array([True], pa.bool_())])
    picked = t.filter(last)
    ks = picked.column(key_col).to_pylist()
    ds = picked.column(date_col).to_pylist()
    return {k: d.isoformat() for k, d in zip(ks, ds) if k and d is not None}


def cursors_from_table(tbl, cap: int = CURSOR_CAP, key_col="series_key",
                       date_col="obs_date") -> dict:
    """Cursors for rows a fetcher just merged, without re-reading the published file.

    A bulk fetcher that has the new table in hand should report the series IT changed, not
    every series in the file: over-reporting re-derives CSVs that did not move, and on a
    170-million-observation source that is the difference between a few thousand PUTs and
    millions. Returns {} on failure - a cursor problem must never sink a good publish.
    """
    try:
        if tbl is None or tbl.num_rows == 0:
            return {}
        out = _max_by_key(tbl, key_col, date_col)
        if cap and len(out) > cap:
            print(f"[cursors] {len(out):,} changed series exceeds the {cap:,} cap - "
                  f"reporting the first {cap:,} (sorted)", flush=True)
            note_cursors_dropped(len(out) - cap)
            out = {k: out[k] for k in sorted(out)[:cap]}
        return out
    except Exception:                                        # noqa: BLE001
        return {}


def api_key(name: str) -> str | None:
    """An API key from the environment, falling back to the repo's .env files.

    NOTHING ELSE LOADS .env. Not the orchestrator, not run_local_heavy.ps1, not any module
    here — a fetcher that reads only os.environ therefore cannot see a key that IS present
    on the workstation. bea is the case that exposed it: BEA_API_KEY has been sitting in
    .env while bea refused every run with "BEA_API_KEY is not set, so nothing can be
    fetched", and that was recorded as blocked on Ahmed creating a GitHub secret. The
    secret is genuinely missing; the KEY was not.

    Order is env first so CI (which injects real secrets and has no .env) is unaffected and
    a shell override still wins locally. Never logs or returns anything but the value.
    """
    v = os.environ.get(name)
    if v and v.strip():
        return v.strip()
    from ... import config as _config
    for fname in (".env", ".env.local"):
        p = os.path.join(_config.ROOT, fname)
        if not os.path.exists(p):
            continue
        try:
            with open(p, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if line.startswith(f"{name}="):
                        val = line.split("=", 1)[1].strip().strip('"').strip("'")
                        if val:
                            return val
        except Exception:                                    # noqa: BLE001
            pass
    return None


def cursors_from_parquet(path, key_col="series_key", date_col="obs_date",
                         cap: int = CURSOR_CAP, key_prefix: str = "") -> dict:
    """{series_key: max obs_date ISO} for one published parquet.

    key_prefix is prepended to every key. It exists because the cursor key must satisfy
    ONE contract: `<source>:` + key == the catalog id, since that is exactly what
    orchestrate._catalog_ids_for reconstructs. Sources whose catalog ids carry a
    dataset/release segment (fed_board:CHGDEL:<series>, fhfa:annual_cbsa:<series>) store
    only the bare series in the parquet, so a raw read-back maps to NOTHING — the source
    reports `partial` forever and its published CSVs drift from the parquet while the
    fetch itself looks healthy. Measured 2026-08-02: fed_board 2,004 unmapped keys over
    52,322 real catalog rows, fhfa the same shape. Pass the segment here.

    WHY EVERY BULK FETCHER NEEDS THIS. orchestrate._derive_changed_csvs takes the changed-series
    set from `Result.series_cursors` and nothing else. A fetcher that merges rows and reports no
    cursors is handled deliberately (§5.7): the run is demoted to `partial` and the vintage is
    NOT bumped, so it re-fetches every run forever while its CSVs stay stale. Nothing crashes and
    the parquet is published, which is exactly what makes it easy to miss.

    Bulk snapshot sources have no natural per-series cursor — they replace whole files — so the
    honest changed-set is "every series in the file we just republished", read back from that
    file. One grouped scan of two columns, not a full read.

    Returns {} on any failure: a cursor problem must never sink a good publish. The caller then
    lands in the documented no-cursors path rather than raising.
    """
    try:
        import pyarrow.parquet as pq
        tbl = pq.read_table(path, columns=[key_col, date_col])
        if tbl.num_rows == 0:
            return {}
        out = _max_by_key(tbl, key_col, date_col)
        if cap and len(out) > cap:
            print(f"[cursors] {os.path.basename(path)}: {len(out):,} changed series exceeds the "
                  f"{cap:,} cursor cap — reporting the first {cap:,} (sorted); the orchestrator's "
                  f"derive-all path covers the rest for small catalogs", flush=True)
            note_cursors_dropped(len(out) - cap)
            out = {k: out[k] for k in sorted(out)[:cap]}
        if key_prefix:
            out = {f"{key_prefix}{k}": v for k, v in out.items()}
        return out
    except Exception:                                        # noqa: BLE001
        return {}


def merge_cursors(dst: dict, path, cap: int = CURSOR_CAP, **kw) -> dict:
    """Accumulate one file's cursors into `dst`, respecting `cap` (default CURSOR_CAP) ACROSS FILES.

    `cap` bounds both the cross-file total and the per-file read (cursors_from_parquet's cap). Every
    caller but one keeps the 50,000 default. fed_board passes its own FED_BOARD_CURSOR_CAP: its key
    universe is bounded and measured (54,156 store keys over 18 releases, AR-458 J1), above 50,000, and
    Z1 merges last, so the global cap cut the SAME ~4,156 Z1 keys on every all-release pass (R1844).

    cursors_from_parquet caps a SINGLE file. That is not enough for a multi-file source: zillow
    republishes up to 206 cubes (~543,000 series in union), bis 375 files (LBS alone has 608,570),
    fhfa 9 cubes (~89,700), fed_board 18 releases. Capping each file and then unioning them
    reaches the same unbounded total the cap exists to prevent — the per-file bound is necessary
    and not sufficient.

    Stops adding once dst reaches the cap and returns dst unchanged thereafter. The CALLER logs
    the fact; see the CURSOR_CAP docstring for why silence would be the real bug.
    """
    if len(dst) >= cap:
        note_cursors_dropped(1)                       # a file that was not read: at least one key
        return dst
    got = cursors_from_parquet(path, cap=cap, **kw)
    for k, v in got.items():
        if k not in dst and len(dst) >= cap:
            note_cursors_dropped(1)
            continue
        dst[k] = v
    return dst


def merge_cursor_map(dst: dict, src, cap: int = CURSOR_CAP) -> bool:
    """Fold an IN-MEMORY {series_key: iso_date} map into `dst`, respecting the cap.

    merge_cursors bounds a set read back from a PARQUET. Fetchers that already hold the
    keys in memory — because they parsed the rows this run — had no bounded path, so each
    grew its own unbounded dict: vdem 1,465,759 series among them (measured
    2026-07-30), against a 50,000 cap. None is an OOM on its own, but every cursor
    becomes a state.db row and a _catalog_ids_for query, both linear in the count.

    Returns True if the cap was reached so the caller can DISCLOSE it — a silent bound is
    the defect the CURSOR_CAP docstring warns about. Keys already present keep advancing
    after the cap is hit, so the reported set stays coherent instead of freezing mid-file.
    """
    capped = False
    items = src.items() if isinstance(src, dict) else src
    for k, v in items:
        prev = dst.get(k)
        if prev is None:
            if len(dst) >= cap:
                capped = True
                note_cursors_dropped(1)
                continue
            dst[k] = v
        elif v > prev:
            dst[k] = v
    return capped


ROTATION_FILE = "_rotation.json"


def load_rotation(out_dir, fname: str = ROTATION_FILE) -> str:
    """The sub-unit key the LAST run stopped after, or ''.

    WHY EVERY BUDGETED FETCHER NEEDS THIS (R190). A Deadline or MAX_PER_RUN stops work
    partway; the log then says the remainder drains later. That is only true if the
    next run starts somewhere NEW. Sub-unit lists here are overwhelmingly stable in order —
    blob.list_parquets sorts, module-level CUBES tuples are literals, catalog pulls come
    back in the publisher's order — so a bound over a fixed order re-walks the same PREFIX
    forever and the tail is never fetched at all. That is a silent, self-certifying outage:
    the source reports `partial` with a reassuring reason, indefinitely.

    A per-sub-unit freshness sidecar (eia, zillow, bis, fed_board) solves it a different
    way — done units are skipped cheaply, so every run makes progress. Fetchers WITHOUT
    such a sidecar need this bookmark instead.
    """
    from ... import blob as _blob                             # local: avoid a cycle at import
    raw = _blob.read_bytes(os.path.join(out_dir, fname))
    if not raw:
        return ""
    try:
        return str((json.loads(raw.decode("utf-8")) or {}).get("after") or "")
    except (ValueError, UnicodeDecodeError, AttributeError):
        return ""


def save_rotation(out_dir, key: str, fname: str = ROTATION_FILE) -> None:
    """Record where to resume. Callers save even after a COMPLETE pass, so the bookmark is
    then the last sub-unit in order and the next run wraps to the top through the same code
    path — no branch that could silently stop rotating.

    Swallows failures: a bookmark is an optimisation, and losing it costs one run of
    re-walking a prefix, never data. It must never sink a good publish.
    """
    from ... import blob as _blob
    try:
        _blob.write_bytes_atomic(os.path.join(out_dir, fname),
                                 json.dumps({"after": key}, indent=1).encode("utf-8"))
    except Exception:                                        # noqa: BLE001
        pass


def rotate_after(items: list, bookmark: str, key=None) -> list:
    """`items` re-ordered to start just after `bookmark`, wrapping around.

    Unknown or empty bookmark -> unchanged, so a first run, a renamed sub-unit or a
    corrupt bookmark all degrade to "start at the top" rather than skipping anything.
    """
    if not bookmark or not items:
        return items
    kf = key or (lambda x: x)
    for i, it in enumerate(items):
        if kf(it) == bookmark:
            return items[i + 1:] + items[:i + 1]
    return items


SWEEP_DAYS = 25.2
"""How long a source that owes only known failures leaves its other units alone: the monthly clock of
base.cadence_due (28 days x 0.9). See RotationCycle, "THE REST"."""
YOUNG_REST_DAYS = 7
"""A rest younger than this may end in `ok`: its other units were asked this short a time ago. An ANNUAL source gives
its cycle young_days=0: there no rest ends in `ok` (tests/test_rotation_cycle.py checks it against the registry)."""


def rest_left(since, sweep_days) -> bool:
    """Did the rest that began at `since` (ISO, UTC) not end yet? No `since`, a text that is not a date, a date in
    the future and no `sweep_days` all mean no: then every unit is asked."""
    if not since or not sweep_days:
        return False
    try:
        at = _dt.datetime.fromisoformat(str(since).replace("Z", "+00:00"))
        age = (_dt.datetime.now(_dt.timezone.utc) - at).total_seconds()
    except (ValueError, TypeError):
        return False
    return 0 <= age < sweep_days * 86400


def rest_text(n: int, since, sweep_days) -> str:
    """The rest note (notes.REST_NOTE). `since`: the ISO start of the rest."""
    end = _dt.datetime.fromisoformat(str(since).replace("Z", "+00:00")) + _dt.timedelta(days=sweep_days)
    return f"{REST_NOTE} {n} units not asked until {end.date().isoformat()}"


def _utc_z() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


KEPT_LIST = "_publisher_list.json"


def _is_hard_limit(e) -> bool:
    """The orchestrator's hard limit arrives as an Exception wherever the fetcher is. It is not a failed read or save
    (R1114): the caller raises it again."""
    import sys as _sys
    orch = _sys.modules.get("updater.orchestrate")
    return orch is not None and (getattr(orch, "UNIT_TIMEOUT_FIRED", False) or
                                 isinstance(e, getattr(orch, "UnitTimeout", ())))


def publisher_list(out_dir, ask, tally, source):
    """The publisher's list of tables, asked on EVERY pass: `ask()` returns it, or raises TransientError.

    Three fetchers read a list that lay beside the store and asked the publisher only when there was none. A cloud runner
    has none, so they worked there; on a disk that stays, the first list would be the last one, a new table would never
    be seen, and every pass would read as clean (R1101's class).

    When the request fails, the last list that came is used, so the tables that we hold are still asked. That is booked
    as a failure with the date of the list, so the pass is `partial`. Without a kept list the error stands. The list has
    its own file: `_catalog.json`, which the catalogue tools read for titles, is neither read nor written here."""
    from ... import blob as _blob
    path = os.path.join(out_dir, KEPT_LIST)
    t0 = time.monotonic()
    try:
        raw = _blob.read_bytes(path)
        kept = json.loads(raw.decode("utf-8")) if raw else {"asked": "none", "list": []}     # no list yet is no fault
        at, items = str(kept["asked"]), kept["list"]
        len(items)
    except Exception as e:                                   # noqa: BLE001 - the publisher's answer does not need it
        if _is_hard_limit(e):
            raise
        at, items = f"none ({type(e).__name__})", []
    try:
        got = ask()
    except TransientError as e:
        if not items:
            raise
        tally.old_list = True
        tally.transient_unit(f"the publisher's list did not come ({str(e)[:150]}), the list of {at} is used")
        return items
    print(f"[{source}] the publisher's list has {len(got or [])} entries, read in {time.monotonic() - t0:.0f} s "
          f"(the list of {at} had {len(items)})", flush=True)
    if got:
        try:
            _blob.write_bytes_atomic(path, json.dumps({"asked": _utc_z(), "list": got}).encode("utf-8"))
        except Exception as e:                               # noqa: BLE001
            if _is_hard_limit(e):
                raise
            print(f"[{source}] {KEPT_LIST} was not written ({type(e).__name__}: {e})", flush=True)
    return got


def owed_by_list(units, visited, from_old, quarantined, old_list, resting):
    """(visited, from_old) for the start of a pass. `from_old`: the units visited in passes that had only a kept list.

    ONE RULE FOR EACH CYCLE: a pass with a kept list never closes a cycle and is never `ok`.
    - The list came: the units visited from a kept list are owed again. Without this the pass that got the list back asked
      nothing, closed the cycle and read clean, and the source then waited its cadence with old tables.
    - The list did not come, and every unit was visited: the cycle begins again. Without this nothing at all was asked
      for as long as the list was away. During a rest the units keep resting; the rest has its own end."""
    if not old_list:
        return set(visited) - set(from_old), set()
    if not resting and not set(units) - set(visited) - set(quarantined):
        return set(), set()
    return set(visited), set(from_old) & set(visited)


class RotationCycle:
    """`ok` must mean "every sub-unit was visited since the last ok" - never "the budget stopped
    this pass somewhere" (R303; statfin R1096, 2026-09-23).

    A rotating fetcher that stops on its budget and reports `ok` waits its whole cadence before
    its next pass: statfin reached 28 of 134 subjects per 30-minute pass, so each subject was refreshed
    only every ~5 passes x 25.2 days = ~125 days, against an 84-day monthly data clock. With this,
    a pass that stops before the cycle is complete books every sub-unit NOT YET VISITED THIS CYCLE
    as deferred (-> `partial`); the completing, CLEAN pass resets the cycle and reads ok.

    SCHEDULING, as base.is_due does it (measured on real state rows, review R1103 - do not restate
    this from memory): a `partial` never advances last_success, so
      - a unit that HAS succeeded before is due on every run (twice daily) until the cycle closes;
      - a unit that has NEVER succeeded takes the PARTIAL_RETRY_DAYS path: one pass per ~6.5 days
        (hagstofa ran 09-11 and 09-18, stat_slovenia 09-12 and 09-19). Its FIRST cycle therefore
        takes ~6.5 days per pass; after that first ok it is on the fast branch above.

    THE REST (`sweep_days`, 2026-12-23). A source that is partial is due on every run. When a table that we hold
    is gone at the publisher, its unit fails on every pass, is quarantined, and the cycle closes over it. Without
    a rest a full sweep then started on every run, to find the same missing table again. With `sweep_days`, a close
    over quarantined units leaves the other units visited for that many days: only the owed units are asked. After
    that every unit is owed again.

    THE END OF A REST BY A RECOVERY. When the last lost unit comes back, the pass asked that unit only. An `ok` would
    make the source wait its whole cadence, and for an ANNUAL source that hides a new edition of all other units for
    most of a year. So wake() books the units that rested as deferred: the pass is partial, the rest is over, every
    unit is owed, and the pass that asks them all may read `ok`. Only a rest younger than `young_days` ends in `ok` at
    once. So each other unit was asked at most `young_days` before an `ok`, never `sweep_days` before it. An annual
    source gives 0: a new edition can come out in those days too, and its `ok` waits most of a year.
    Every pass of a rest says so in its note (rest_text), and the mail prints it.

    A FETCHER THAT MERGES ONCE, AT ITS END, must not record a unit before its rows are stored. It calls step(unit,
    tally) before each unit, step(None, tally) after the loop, and settle(tally) after finalize. If the merge or
    finalize raises, nothing is saved and every unit of the pass stays owed.

    A UNIT IS VISITED ONLY WHEN ITS WORK FINISHED WITHOUT FAILURE (review R1103, P2): marked at the
    start, a group whose tables all failed transiently counted as done, the source's next pass closed the
    cycle as `ok`, and the group was never fetched again. Callers pass failed=True for a unit whose
    work raised or booked a transient/structural failure; it stays owed.

    Persisted beside the rotation bookmark (blob-routed, written per unit - R273: a save only at the
    end is what the orchestrator's kill destroys). An unreadable file starts a new cycle: every unit
    is owed again, which costs passes and never skips one. A failed save is printed (R393).

        cycle = RotationCycle(out_dir, units)
        for u in rotate_after(units, load_rotation(out_dir)):
            if cycle.done(u):
                continue                         # visited this cycle: no work owed
            if dl.spent():
                cycle.defer_unvisited(tally, label=lambda u: f"{u} ({n[u]} tables)")
                break
            cycle.begin(u)                       # in flight: a raise or kill counts as a failure
            before = cycle.failures(tally)
            ...work on u...
            cycle.visit(u, failed=cycle.failures(tally) > before)
        cycle.close_if_complete(tally)
    """
    FILE = "_cycle.json"
    # A unit that failed on this many CONSECUTIVE attempts is QUARANTINED: still attempted on every
    # pass (so its failure is tallied, the source reads partial and names it), but it no longer holds
    # the cycle open. Without this, one table that breaks for good was never visited, the cycle never
    # closed, and done() skipped every other unit for ever - review R1111 P6 on stat_slovenia: passes
    # 2 and 3 asked only the failing group while 145 others waited; the same shape as R1109 on bea.
    # Not 1: a single transient failure must not reset a cycle one clean retry would close (AR-119).
    QUARANTINE_AFTER = 2

    def __init__(self, out_dir, units, sweep_days=None, young_days=YOUNG_REST_DAYS, old_list=False):
        from ... import blob as _blob
        self.old_list = old_list                             # Tally.old_list, see owed_by_list()
        self.sweep_days, self.young_days = sweep_days, young_days
        self._open = None                                    # (unit, failures before it), see step()
        self._blob, self.out_dir, self.units = _blob, out_dir, list(units)
        self.path = os.path.join(out_dir, self.FILE)
        prev = {}
        try:
            raw = _blob.read_bytes(self.path)
            prev = json.loads(raw.decode("utf-8")) if raw is not None else {}
        except Exception:                                    # noqa: BLE001
            prev = {}
        self._prev = prev if isinstance(prev, dict) else {}
        since = self._prev.get("resting_since")
        self.resting = rest_left(since, sweep_days)
        if since and not self.resting:
            print(f"[rotation-cycle] {self.path}: the rest is over, every unit is owed again", flush=True)
            self._prev["resting_since"], self._prev["visited"] = None, []       # _save drops a date of None
        got = self._prev.get("visited")
        self.visited = (set(got) if isinstance(got, list) else set()) & set(self.units)
        # when the work of the first unit of this cycle began: everything visited was read at or after it
        self.started = self._prev.get("started_utc") if self.visited else None
        self._begun = None
        fl = self._prev.get("failing")
        self.failing = ({u: int(n) for u, n in fl.items() if u in set(self.units) and isinstance(n, int)}
                        if isinstance(fl, dict) else {})
        old = self._prev.get("from_old_list")
        self.visited, self._from_old = owed_by_list(self.units, self.visited, old if isinstance(old, list) else [],
                                                    self.quarantined(), old_list, self.resting)
        self._failed_now: set = set()
        self.in_flight = None
        # A UNIT STILL IN FLIGHT from an earlier pass never reached visit(): its work raised out of
        # update() or the orchestrator killed the source mid-unit. That is a failed attempt, and it
        # must count - otherwise such a unit is never visited, never counted, never quarantined, and
        # freezes the rest (review AR-127 P5: a merge DefinitiveError that stat_latvia, ssb and
        # stat_slovenia do not catch). Counted once, here, and persisted at once.
        died = self._prev.get("in_flight")
        if died in set(self.units):
            self.visited.discard(died)
            self.failing[died] = self.failing.get(died, 0) + 1
            print(f"[rotation-cycle] {died} was in flight when the last pass ended (raised or killed): "
                  f"counted as a failed attempt ({self.failing[died]} in a row)", flush=True)
            self._save(self.visited)
        # A pass that DIES never reaches close_if_complete. If every unit but the quarantined ones is
        # already visited, that pass would have closed the cycle - close it now, or a unit that raises
        # on every pass keeps the rest skipped for ever even after quarantine.
        q = self.quarantined()
        if q and self.visited and not self.resting and not old_list and not (set(self.unvisited()) - q):
            print(f"[rotation-cycle] closing the cycle the last pass could not close: every unit but "
                  f"{sorted(q)[:5]} (quarantined) was visited", flush=True)
            self._close(q)
        self._rested = set(self.visited) if self.resting else set()      # not asked since the rest began
        # Units that this pass will not ask: it does not cover the source, so "everything came back
        # empty" says nothing about the publisher (see floor()).
        self.resumed = bool(self.visited)

    def _close(self, q) -> None:
        """Reset the cycle. Over quarantined units, and with `sweep_days`, begin the rest instead."""
        now = _utc_z()
        rest = bool(q and self.sweep_days)
        self.visited = set(self.units) - q if rest else set()
        self.resting = rest
        self._prev["resting_since"] = now if rest else None  # a later save of this pass keeps the date
        self._save(self.visited, completed_utc=now, closed_over_quarantined=sorted(q) or None)

    def _end(self, tally) -> None:
        """What this pass must SAY about the rest, before finalize: wake(), or the rest note."""
        if self.wake(tally) or not (self.sweep_days and self.visited):
            return
        owed, failed = set(self.unvisited()), self.failures(tally)
        if self.resting:
            if owed or failed:
                tally.rest = rest_text(len(self.visited), self._prev["resting_since"], self.sweep_days)
        elif (owed and not (owed - self.quarantined()) and (self._failed_now or not failed)
                and not self.old_list):
            tally.rest = rest_text(len(self.visited), _utc_z(), self.sweep_days)      # close_if_complete begins it

    def wake(self, tally) -> bool:
        """A clean, complete pass during a rest of `young_days` or more: book the units that rested as deferred,
        end the rest, owe every unit. See "THE END OF A REST BY A RECOVERY"."""
        since = self._prev.get("resting_since")
        if (not (self.resting and self._rested) or self.unvisited() or self.failures(tally)
                or rest_left(since, self.young_days)):
            return False
        for u in self.units:
            if u in self._rested:
                tally.deferred_unit(u)
        print(f"[rotation-cycle] {self.path}: nothing is lost any more, but {len(self._rested)} unit(s) were not "
              f"asked since {since}: this pass is partial and every unit is owed", flush=True)
        self.visited, self._rested, self.resting = set(), set(), False
        self._prev["resting_since"] = self._prev["closed_over_quarantined"] = None
        return True

    def floor(self, tally, default: int = 10) -> int:
        """finalize's empty_window_floor. A pass that asks only what is left can find every one of its units
        missing on a day when the publisher is healthy, so it never trips the all-empty stop."""
        return tally.attempted + 1 if self.resumed else default

    def begin(self, unit) -> None:
        """Mark `unit` in flight before its work starts (see __init__ for why)."""
        self.in_flight = unit
        self._begun = _dt.datetime.now(_dt.timezone.utc).isoformat()
        self._save(self.visited)

    def release(self, unit) -> None:
        """`unit`'s work STOPPED WITHOUT A VERDICT - a budget cut inside it (ssb stops mid-group):
        neither visited nor failed. Without this the next load would count the cut as a failed
        attempt, and two cuts in a row would quarantine a unit that never failed."""
        if self.in_flight == unit:
            self.in_flight = None
            self._save(self.visited)

    def _save(self, visited, **extra):
        d = {k: v for k, v in self._prev.items()
             if k not in ("visited", "failing", "in_flight", "from_old_list", "started_utc")}
        d.update(extra)
        if self._from_old & set(visited):
            d["from_old_list"] = sorted(self._from_old & set(visited))
        if visited and self.started:
            d["started_utc"] = self.started
        for k in ("closed_over_quarantined", "resting_since"):
            if d.get(k) is None:
                d.pop(k, None)                           # a clean close clears it (AR-127 P4)
        d["visited"] = sorted(visited)
        d["failing"] = dict(sorted(self.failing.items()))
        d["in_flight"] = self.in_flight
        try:
            self._blob.write_bytes_atomic(self.path, json.dumps(d, indent=1).encode("utf-8"))
        except Exception as e:                               # noqa: BLE001
            # The orchestrator's hard limit arrives as UnitTimeout (an Exception, raised by SIGALRM
            # wherever the fetcher is) - swallowing it here let the fetcher run on past its window
            # (review R1114, measured on begin()). Re-raise it; only a real save failure is printed.
            import sys as _sys
            orch = _sys.modules.get("updater.orchestrate")
            if orch is not None and (getattr(orch, "UNIT_TIMEOUT_FIRED", False) or
                                     isinstance(e, getattr(orch, "UnitTimeout", ()))):
                raise
            # Losing it re-owes the cycle (safe), but SAY so: a cycle file that never saves keeps
            # the source partial on every pass with no other trace (review R1103, P3; R393).
            print(f"[rotation-cycle] could not save {self.path} ({type(e).__name__}: {e}) - this "
                  f"cycle's progress is not recorded", flush=True)

    @staticmethod
    def failures(tally) -> int:
        """The tally's failure count, to compare before and after one unit's work."""
        return int(tally.transient) + int(tally.structural)

    def visit(self, unit, failed: bool = False) -> None:
        """Record `unit` as done this cycle - unless its work failed, in which case it stays owed and
        its run of consecutive failures grows (see QUARANTINE_AFTER)."""
        if unit == self.in_flight:
            self.in_flight = None
        self._mark(unit, failed)
        self._save(self.visited)

    def _mark(self, unit, failed) -> None:
        if failed:
            self.visited.discard(unit)
            if unit not in self._failed_now:                 # one count per pass
                self._failed_now.add(unit)
                self.failing[unit] = self.failing.get(unit, 0) + 1
        else:
            self.failing.pop(unit, None)
            if not self.visited:
                self.started = self._begun
            self.visited.add(unit)
            if self.old_list:
                self._from_old.add(unit)

    def step(self, unit, tally) -> None:
        """For a fetcher that merges once, at its end: the work on `unit` starts, and the unit before it is
        finished. step(None, tally) finishes the last one, and says what the pass owes (_end). Nothing is saved
        before settle()."""
        if self._open is not None:
            u, before = self._open
            self._mark(u, self.failures(tally) > before)
        self._open = None if unit is None else (unit, self.failures(tally))
        self._begun = _dt.datetime.now(_dt.timezone.utc).isoformat()
        if unit is None:
            self._end(tally)

    def settle(self, tally) -> None:
        """The one save of such a fetcher, after its merge and its finalize."""
        if not self.close_if_complete(tally):
            self._save(self.visited)

    def forget_if_started_before(self, instant) -> bool:
        """Un-visit every unit when this cycle began before `instant` (an aware datetime: a release of the publisher), or
        when nobody wrote down when it began. Else a cycle that ends after the release would read `ok` although most units
        were asked before it. True: they were forgotten."""
        if not self.visited:
            return False
        try:
            if _dt.datetime.fromisoformat(self.started) >= instant:
                return False
        except (TypeError, ValueError):
            pass
        self.forget(self.units)
        return True

    def forget(self, units) -> None:
        """Un-visit `units` whose work turned out to be void - a wholesale outage judged only after the
        pass (unsdg: a first pass whose every code came back empty). They stay owed this cycle; their
        failure counts are untouched."""
        self.visited -= set(units)
        self._save(self.visited)

    def quarantined(self) -> set:
        return {u for u, n in self.failing.items() if n >= self.QUARANTINE_AFTER}

    def unvisited(self) -> list:
        return [u for u in self.units if u not in self.visited]

    def done(self, unit) -> bool:
        """Visited this cycle: the loop SKIPS it (review R1105, P1). Re-walking visited units spent
        the budget on work already done, and a unit that can be stopped part-way (ssb stops inside a
        group) then booked deferrals on the pass that completed the cycle, so it never read ok."""
        return unit in self.visited

    def defer_unvisited(self, tally, label=str, skip_failed: bool = False) -> int:
        """`skip_failed`: leave out the units that failed in this pass. They were reached."""
        owed = [u for u in self.unvisited() if not (skip_failed and u in self._failed_now)]
        for u in owed:
            tally.deferred_unit(label(u))
        return len(owed)

    def close_if_complete(self, tally) -> bool:
        """Reset the cycle when every unit was visited AND this pass failed nothing: a pass with a
        failed sub-unit is partial/red anyway, and resetting there would start a fresh cycle where
        one clean pass would have closed this one (statfin review AR-119).

        EXCEPT a QUARANTINED unit (failed on QUARANTINE_AFTER consecutive attempts): it neither holds
        the cycle open nor blocks the reset with its own failure - otherwise it freezes every other
        unit for good (R1111). The pass still tallies its failure, so the source stays partial (or
        red, for a structural failure), and the reset says which units it closed over.

        Call it BEFORE finalize: it books the deferrals of wake() and sets the rest note."""
        rested = self.resting
        self._end(tally)
        if rested and not self.resting:
            self._save(self.visited)
            return True
        if self.old_list:
            return False                     # owed_by_list: such a pass never closes a cycle
        q = self.quarantined()
        if set(self.unvisited()) - q:
            return False                     # includes every non-quarantined unit that failed now
        if (tally.transient or tally.structural) and not self._failed_now:
            return False                                     # a failure no unit owned: do not guess
        if q and self.resting:
            # Only the owed units were asked. The rest keeps its first date, or it would never end.
            self._save(self.visited, closed_over_quarantined=sorted(q))
            return True
        if q:
            after = f"after {self.sweep_days:g} days" if self.sweep_days else "again"
            print(f"[rotation-cycle] cycle closed over {len(q)} unit(s) that failed "
                  f"{self.QUARANTINE_AFTER}+ passes in a row: {sorted(q)[:5]} - they are still attempted "
                  f"every pass and keep the source partial or red; every other unit is refreshed {after}",
                  flush=True)
        self._close(q)
        return True


CONSECUTIVE_TRANSIENT_LIMIT = 25


class TransientStreak:
    """Stop walking sub-units once the upstream is plainly refusing all of them.

    THE COST THIS AVOIDS, measured. insee_bdm walks 201 flows. On 2026-07-31 every one of
    them transient-failed and the fetcher ground through all 201 anyway, each with its own
    retry-and-backoff budget: 104.5 MINUTES to establish that the upstream was throttling,
    against 11.1 minutes for the same source's healthy run two weeks earlier. It then
    consumed 44% of the whole 240-minute daily budget to produce nothing. Probed afterwards
    the API answered 200 in 0.6s, so the block was temporary — which is exactly the case
    where spending an hour proving it is worst.

    A handful of scattered transient failures is normal and must NOT trip this: one flaky
    endpoint should never stop the other 200. But N IN A ROW is not flakiness, it is the
    upstream saying no — rate limit, outage, or revoked access — and every further request
    is both futile and, if it is a rate limit, actively counter-productive.

    Honest status is unchanged: the caller records the remaining sub-units transient, so the
    run is `partial`, the vintage is not advanced, and it retries. The only thing that
    changes is how long we take to reach that conclusion.

        streak = TransientStreak()
        for unit in units:
            if streak.tripped:
                tally.transient_unit(f"{unit} not attempted (upstream refusing)")
                continue
            try:
                ...
                streak.ok()
            except TransientError:
                tally.transient_unit(unit)
                streak.fail()
    """

    def __init__(self, limit: int = CONSECUTIVE_TRANSIENT_LIMIT):
        self.limit = max(1, int(limit))
        self.streak = 0
        self.tripped = False
        self.tripped_after = 0

    def ok(self) -> None:
        """A sub-unit succeeded — the upstream is answering, so reset."""
        self.streak = 0

    def fail(self) -> bool:
        """A sub-unit transient-failed. Returns True once the breaker has tripped."""
        self.streak += 1
        if not self.tripped and self.streak >= self.limit:
            self.tripped = True
            self.tripped_after = self.streak
        return self.tripped


def structural_on_zero_rows(stored_max, resp) -> bool:
    """Uniform PxWeb-family rule for a 200 body that parsed to 0 observations: is it a
    STRUCTURAL break (True) or a benign empty/quiet (False)?  Shared by the PxWeb S3
    fetchers so they classify identically (statfin / stat_estonia / hagstofa).

    A break is ONLY the loss of data we ALREADY serve: `stored_max` is the table's SANE
    on-disk boundary (callers pass sane_since(raw_max), so a corrupt far-future sentinel
    is already demoted to None), the body is a real json-stat2 envelope (declared `id`
    dimensions + a `value` array), and that array still carries at least one NON-NULL
    value — real observations are present yet none parsed, i.e. the cube's shape / time
    coding regressed. Everything else is benign:
      - stored_max is None   -> never-landed, or a corrupt-boundary table demoted to a
                                full pull: not (yet) part of the data we serve.
      - no `id` / no `value`  -> not a real time-series envelope.
      - every value is null   -> a period slot published ahead of its data, not a break.

    (Fixes the stat_estonia inversion — its old gate fired on never-landed tables and
    stayed silent when a populated table went dark, the actual break. MISTAKES R25.)
    """
    if stored_max is None or not isinstance(resp, dict):
        return False
    if not resp.get("id"):
        return False
    vals = resp.get("value")
    if isinstance(vals, dict):
        vals = list(vals.values())
    return any(v is not None for v in (vals or []))


def cancellable_pool(max_workers: int):
    """A ThreadPoolExecutor whose shutdown CANCELS queued work instead of draining it.

    WHY THIS EXISTS — the 2026-08-07 daily updater outage. `with ThreadPoolExecutor(...) as ex`
    calls `shutdown(wait=True)` on the way out, INCLUDING when an exception is propagating, and
    that waits for every future already submitted. The orchestrator's per-unit hard timeout is a
    SIGALRM that raises `UnitTimeout` in the main thread, so on a slow source the sequence is:

        10:02  the source starts, submits all 150 slugs to a 6-worker pool
        10:47  SIGALRM fires, UnitTimeout raised inside the as_completed loop
        10:47  the `with` block starts shutdown(wait=True) and drains the remaining ~100 slugs
        12:32  GitHub kills the step at its 250-minute cap

    The source printed nothing for 150 minutes and the timeout message never appeared, because the
    exception could not escape the context manager. The 45-minute cap was armed and correct; it
    simply could not take effect. Other fetchers share the pattern (boe, ksh_stadat, ons_uk).

    `cancel_futures=True` drops the QUEUED futures and `wait=True` still joins the at most
    `max_workers` already running, so shutdown is bounded by one task, not by the backlog. On the
    success path nothing is queued and this is a no-op.
    """
    import contextlib
    from concurrent.futures import ThreadPoolExecutor

    @contextlib.contextmanager
    def _cm():
        ex = ThreadPoolExecutor(max_workers=max_workers)
        try:
            yield ex
        finally:
            ex.shutdown(wait=True, cancel_futures=True)
    return _cm()
