"""Daily operator digest for the Aqueduct updater — the econ twin of the
hfdatalibrary morning email.

Runs as the LAST step of updater-daily.yml (even when earlier steps failed:
`if: always()`), reads the run's state.db off the runner, and emails a short
honest summary via Resend: per-source status, data frontiers, and anything
needing attention. Sender reuses the Resend-verified hfdatalibrary.com domain.

Honesty rules: the digest reports what the ledger says — counts and dates come
from unit_state rows written only after verified publishes; a red overall run
status is stated in the subject line, never softened. If RESEND_API_KEY is
absent the step prints a loud notice and exits 0 (email is an add-on, not a
gate — the health gate step is what turns runs red).

AFTER T0 the workstation sends the same report: tools/selfhost/run_daily_gate.ps1 runs the checks, and
tools/selfhost/daily_mail.py calls main(selfhost=<the checks' results>). Then the guard beat comes from the
self-hosted store, the gate's verdict covers every source, one section says how this machine's passes and checks
ended (updater/desktop_passes.py), and main() RETURNS how the mail went, because the runner may stamp the day only
after a confirmed send. Without `selfhost` nothing changes.
"""
from __future__ import annotations

import datetime as dt
import datetime as _dt
import json as _json
import re as _re
import os
import sqlite3
import time as _time
import sys

FROM = "Econ Data Library <noreply@hfdatalibrary.com>"
# Recipient comes from the environment (DIGEST_TO secret in CI) — never hardcode a
# personal address in a public repo. `or` (not a dict default) because an unset repo
# secret expands to an EMPTY STRING, which would otherwise send the digest to "".
TO = os.environ.get("DIGEST_TO") or "admin@hfdatalibrary.com"
STATE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                     "data", "_aqueduct", "state.db")



# An age means nothing without the cadence it is measured against. Measured 2026-09-03 across all
# live sources: 6 are late by this rule, while the four OLDEST ages in the render (38.2 days —
# pwt, oxcgrt, barro_lee, gppd) are cadence `static` and perfectly fine. Before this, the digest's
# `tried=` column read as alarming exactly where nothing was wrong, and read as unremarkable for
# eia at 11.6 days, which is DAILY and four cycles late.
#
# Limits are deliberately generous: a source is late only after missing several of its own cycles,
# so a LATE marker is unarguable rather than borderline.
CADENCE_LIMIT_DAYS = {"daily": 3, "weekly": 14, "monthly": 45, "quarterly": 120, "annual": 400}

# IN PROGRESS (NORMAL), owner's order 2026-10-11. A source that is too large for one run takes a part of its
# sub-units each run and says so: "N sub-unit(s) attempted, none failed; M deferred by budget, not reached in
# this pass" (rows stored before that wording end "... and taken next tick"; the gate reads both). Such rows
# stood under "Needs attention" every day (2026-10-10, run 38086608492), beside the rows that
# are real trouble, and the report read as a failure every morning.
#
# THE CALM LIST IS THE HEALTH GATE'S `ROTATING` CLASS, read from the gate's own verdict of this run
# (health.json, which `python -m updater.health` writes beside state.db a few seconds before this step; in
# the three runs of 2026-10-10/11 the gate step took 2.3 to 3.2 minutes, so the report does not run it again).
# Two earlier cuts were refused by review AR-298:
#   - a list of trouble words (R1538) called "csv_derive crashed (...)" and a zero-attempt note calm;
#   - the gate's TEXT rule alone (R1540) called a source calm that the gate holds RED-DATA or ATTENTION: the
#     gate also asks the data clock (a rotation that runs every day and brings no new data), a re-derive that
#     is owed and CSVs owed to the desktop. The report now asks none of these itself. It reads the answer.
# A row is in progress only when ALL of these hold; in every other case it needs attention:
#   - the gate's verdict of this run is there, is at most GATE_VERDICT_MAX_AGE_HOURS old, and says ROTATING
#     for the row's source;
#   - the gate JUDGED that source: its run_location is the cloud. For a source that runs on the workstation
#     the gate's word is not a verdict (health.gate_failures leaves it out and main() prints it under NOT
#     JUDGED HERE), so the report must not say "the health check found nothing else wrong" of it;
#   - its last attempt is not later than the verdict (a row that changed after the gate looked);
#   - its status is `partial`;
#   - its last attempt is not older than the unit's own retry clock (strategies/base.py: a partial unit is
#     tried again after min(cadence, PARTIAL_RETRY_DAYS) x 0.9 days) plus IN_PROGRESS_MARGIN_HOURS. Past that
#     the unit is overdue, which is a real row for the other list. A fixed 36 hours was wrong: a weekly or
#     monthly rotator is retried every 6.3 days, so it would stand under attention two mornings in three;
#   - it is not LATE for its own cadence.
# A source with one row that fails a condition has all its rows under attention (never one source in two lists).
# If the verdict or the retry clock cannot be read, NO row is in progress and both bodies say so.
# WHAT THE LIST DOES NOT SAY: that a source moves forward from run to run. health.py says the same of its
# ROTATING class; the instrument for that is a run-over-run position check, which this report does not hold.
# No row is dropped: the two lists together are the old list.
IN_PROGRESS_MARGIN_HOURS = 36
GATE_VERDICT_MAX_AGE_HOURS = 6


def _utc(ts):
    """A readable time as an aware datetime, else None."""
    if not ts:
        return None
    try:
        t = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    return t if t.tzinfo is not None else t.replace(tzinfo=_dt.timezone.utc)


def _gate_verdict(health_path, now, not_before=None):
    """(the gate's report of this run, its time, None), or (None, None, why it cannot be used). The rules are in
    gate_rotating, below; gate_attention_rows reads the same verdict."""
    try:
        with open(health_path, encoding="utf-8") as f:
            rep = _json.load(f)
    except FileNotFoundError:
        # No cause is named: the report knows only that the file is not there. (Until 2026-10-13 this line
        # said the gate "does not run when an earlier step fails". The gate now runs after a failed step.)
        return None, None, "the health check wrote no verdict in this run"
    except Exception as e:                                            # noqa: BLE001
        return None, None, f"the health check's verdict could not be read ({repr(e)[:120]})"
    try:
        made = _utc(rep.get("generated_utc"))
        if made is None:
            return None, None, "the health check's verdict has no readable time"
        age_h = (now - made).total_seconds() / 3600.0
        if not 0 <= age_h <= GATE_VERDICT_MAX_AGE_HOURS:
            return None, None, f"the health check's verdict is {age_h:.1f} hours old, so it is not of this run"
        if not_before is not None and made < not_before:
            return None, None, "the health check wrote no verdict in this run (the file is of an earlier run)"
        return rep, made, None
    except Exception as e:                                            # noqa: BLE001
        return None, None, f"the health check's verdict could not be read ({repr(e)[:120]})"


def _values_words(selfhost, rep) -> str:
    """What the health gate's row says about the value check, which can make the gate red without any failing source. Its
    own text is not repeated here: it can name sources, and it has its own lines in the mail."""
    from updater import desktop_passes                                # noqa: PLC0415
    state = next((p.get("state") for p in selfhost.get("parts") or [] if p.get("name") == desktop_passes.VALUE_PART), "ok")
    text = str((rep or {}).get("value_check") or "")
    if state not in ("ok", "red") or "DID NOT RUN" in text:
        return "values NOT CHECKED (see the value check in this mail)"
    return "the value check is not clean (see its lines in this mail)" if text else ""


def gate_attention_rows(selfhost, health_path, now, listed) -> list:
    """AFTER T0: the rows of the FIRST list ("Needs attention") for the health gate, as (name, verdict, data through,
    detail). [] before T0 and when the gate passed.

    WHY: the list holds the sources whose LAST RUN was not good. The gate also judges the clocks, so a source whose
    runs all say ok and whose data stands still (RED-SLA, RED-DATA) fails the gate and has no row. Before T0 the red
    workflow told it. After T0 selfhost-watch prints a red gate as a note only, on the condition that this mail shows
    it in its first list (coordinator, 2026-12-23).

    One row for the gate, then one for each failing source that is not in `listed` (the ids with a row already). The
    failing sources are health.gate_failures of the gate's own verdict of this run: one rule, not a second one. A gate
    that hung, crashed or handed over nothing gets its row too: "not measured" is not "passed". Never raises."""
    if selfhost is None:
        return []
    name = "health gate"
    try:
        from updater import desktop_passes                            # noqa: PLC0415
        name = desktop_passes.GATE_PART
        state = next((p.get("state") for p in selfhost.get("parts") or [] if p.get("name") == name), None)
        if state == "ok":
            return []
        if state != "red":
            return [(name, "NOT MEASURED", None, f"it gave no answer today ({state or 'no result'}): which sources fail "
                                                 f"it is not known")]
        rep, _made, why = _gate_verdict(health_path, now, _utc(selfhost.get("started")) or now)
        values = _values_words(selfhost, rep)
        if rep is None:
            return [(name, "RED", None, f"{values + '; ' if values else ''}which sources fail it is not known: {why}")]
        from updater.health import gate_failures                      # noqa: PLC0415
        failing = {line.split(None, 1)[1].strip() for line in gate_failures(rep)}
        if not failing:
            return [(name, "RED", None, values or "its verdict names no failing source: read its log")]
        named, withheld = _split_withheld(sorted(failing))
        own = [r for r in rep["sources"] if r["source"] in named and r["source"] not in listed]
        out = [(name, "RED", None,
                f"{values + '; ' if values else ''}{len(failing)} source(s) fail it: {len(own)} in the next rows, {len(named) - len(own)} in this list by "
                f"another row" + (f", {withheld} not named" if withheld else ""))]
        for r in own:
            def days(key):
                return "?" if r.get(key) is None else f"{r[key]:.0f}"
            first = str((r.get("attention") or [""])[0])
            out.append((r["source"], r["health"], r.get("newest_obs"),
                        f"last good run {days('last_success_age_d')} d ago, newest data {days('newest_obs_age_d')} d old"
                        + (f"; {first}" if first else "")))
        return out
    except Exception as e:                                            # noqa: BLE001 - said, never an empty list
        return [(name, "RED or not read", None, f"its rows could not be built ({type(e).__name__}): read its log")]


def gate_rotating(health_path, now, judged_all=False, not_before=None):
    """(the sources the cloud gate judged and calls ROTATING, the verdict's time, None), or
    (None, None, why the verdict cannot be used).

    AFTER T0 (judged_all=True) one machine runs and judges every source, so a `run_location` other than the cloud
    no longer means "not judged". That machine KEEPS its folder, so the reason under WHY 6 HOURS does not hold
    there: `not_before` is the start of this run, and an older verdict (the gate hung today) is not used.

    WHY 6 HOURS IS ENOUGH: the workflow job has a limit of 355 minutes on a fresh machine, nothing pulls or
    pushes health.json, and its only writer is health.main(). So a file that is there was written by the
    gate step of this job, and is younger than the job. On a machine that keeps the folder, a verdict of
    another process up to 6 hours old would be read as "of this run"; this report runs in the workflow only."""
    rep, made, why = _gate_verdict(health_path, now, not_before)
    if rep is None:
        return None, None, why
    try:
        # A row held at ATTENTION by the CSV-RETRY BACKLOG alone that was ROTATING without it
        # (health: rotating_before_backlog) stays in the calm list: the backlog has its own section in this report,
        # and moving such a source under "Needs attention" every morning is what the owner's order of 2026-10-11
        # removed (review AR-285 F4). Any other hold keeps it out: such a row has csv_retry_backlog_hold False.
        return ({str(r["source"]) for r in rep["sources"]
                 if (r.get("health") == "ROTATING"
                     or (r.get("health") == "ATTENTION" and r.get("csv_retry_backlog_hold") is True
                         and r.get("rotating_before_backlog") is True))
                 and (judged_all or (r.get("run_location") or "cloud") == "cloud")},
                made, None)
    except Exception as e:                                            # noqa: BLE001
        return None, None, f"the health check's verdict could not be read ({repr(e)[:120]})"


def retry_clock():
    """(CADENCE_DAYS, PARTIAL_RETRY_DAYS) of the scheduler, or None when they cannot be imported.

    ABSOLUTE FIRST, RELATIVE SECOND, as for the registry in main(): the workflow runs this file as a script,
    where a relative import raises."""
    try:
        _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if _root not in sys.path:
            sys.path.insert(0, _root)
        from updater.strategies import base as _base                  # noqa: PLC0415
    except Exception:                                                 # noqa: BLE001
        try:
            from .strategies import base as _base                     # noqa: PLC0415
        except Exception:                                             # noqa: BLE001
            return None
    return _base.CADENCE_DAYS, _base.PARTIAL_RETRY_DAYS


def attempt_window_hours(cadence, clock) -> float:
    """How old the last attempt of a `partial` unit may be: its retry clock plus the margin."""
    cadence_days, partial_retry_days = clock
    return min(cadence_days.get(cadence, 7), partial_retry_days) * 0.9 * 24.0 + IN_PROGRESS_MARGIN_HOURS


def attempted_within(ts, hours, now) -> bool:
    """True only when `ts` is a readable time that is at most `hours` old and not in the future."""
    t = _utc(ts)
    if t is None:
        return False
    return 0 <= (now - t).total_seconds() / 3600.0 <= hours


def is_in_progress(source_id, status, late, last_attempt, cadence, rotating, verdict_time, clock, now) -> bool:
    """True only for a row of a source the gate judged and calls ROTATING, whose own last attempt is inside its
    window and not later than the verdict."""
    if rotating is None or verdict_time is None or clock is None or source_id not in rotating:
        return False
    if status != "partial" or late:
        return False
    tried = _utc(last_attempt)
    if tried is None or tried > verdict_time:
        return False
    return attempted_within(last_attempt, attempt_window_hours(cadence, clock), now)


# THE RECORD OF THE RUN WAS NOT SAVED (2026-10-13). The run keeps its record (state.db) in one stored
# file. It pulls the file at the start and saves it at the end, and the save is refused when another
# writer saved the file in between (updater/run.py, push_state: never a blind overwrite). The run was
# then red and the report did not say why, or what it means for the data.
#
# The report says ONLY what the workflow hands it (updater-daily.yml, the env of this step):
#   PULL_STATE_OUTCOME, PUSH_STATE_OUTCOME   GitHub's result of the two steps (success, failure,
#                                            cancelled, skipped)
#   PUSH_STATE_REFUSED                       'another_writer' when the save was refused because another
#                                            writer saved after this run's pull (updater.run writes it;
#                                            tests/test_digest_state_not_saved.py ties the two)
# Nothing is said when the pull did not succeed (there is no record of this run to lose), when the save
# succeeded, and when a result is absent or is not one of GitHub's four words (a local run, an older
# workflow file): not knowing is not a failure.
# Two wordings, because the report must not name a cause it was not given. A save step that failed for
# any other reason may have saved the record before it failed, so that wording does not say "not saved".
#
# THE THIRD SENTENCE PROMISES NO REPEAT OF THE WORK (review AR-310). Its first form said "The next run does
# the work of this run again", and that was not true: a source that works in parts keeps its place in the
# STORE (strategies/fetchers/_common.py, load_rotation / save_rotation; the manifest files of some sources),
# so a later run goes on after this run's part; and the next run has its own order and budget. What is lost
# is what the state file alone holds: the times and the results of this run.
# NOT SAID IN THE MAIL, AND AN OPEN ITEM OLDER THAN THIS NOTE: the state file alone also holds three records
# of work that is owed (csv_retry_queue, full_rederive_owed, csv_desktop_owed; updater/state.py,
# enqueue_csv_retry, note_full_rederive_owed, note_csv_desktop_owed). A refused save loses what this run
# wrote there too. (Since 2026-11-17 the mail shows the csv_retry_queue's size and age in its own section,
# csv_retry_lines; the loss on a refused save is still not said.)
# The sentence also does not say "a later run checks these sources again". A dispatch that names a source
# runs it also when it is outside the live tier (orchestrate.py, the live-only rule), and such a source may
# have no later scheduled run. So the words are "when they next run": true with or without a schedule.
PUSH_REFUSED_ANOTHER_WRITER = "another_writer"
_STEP_OUTCOMES = ("success", "failure", "cancelled", "skipped")
_SAVE_STEP_ENDED = {"failure": "failed", "cancelled": "was stopped before its end", "skipped": "did not run"}
DATA_STAYS = "The data that this run published stays published."


def state_not_saved_note(pull_outcome, push_outcome, refused) -> list:
    """The sentences for the top of the report when the run's record was not saved; [] when there is
    nothing to say or nothing is known."""
    pull = str(pull_outcome or "").strip().lower()
    push = str(push_outcome or "").strip().lower()
    if pull != "success" or push not in _STEP_OUTCOMES or push == "success":
        return []
    if push == "failure" and str(refused or "").strip() == PUSH_REFUSED_ANOTHER_WRITER:
        return ["The record of this run was not saved, because another updater or tool saved its record first.",
                DATA_STAYS,
                "The times and results that this run recorded are lost. These sources are checked again when "
                "they next run. A source that works in parts goes on from its saved place."]
    return [f"The step that saves the record of this run {_SAVE_STEP_ENDED[push]}, and this report does not "
            "know the cause.",
            DATA_STAYS,
            "If the record was not saved, the times and results that this run recorded are lost, and these "
            "sources are checked again when they next run."]



def _gated_ids() -> set:
    """Ids the committed denylist gates, read through the repo's ONE reader.

    Returns None - meaning "cannot tell" - rather than an empty set when the gate cannot be read.
    An unreadable gate is not an empty gate (R900), and here the consequence of guessing wrong is
    that a withheld id is emailed.
    """
    try:
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if here not in sys.path:
            sys.path.insert(0, here)        # this module also runs as a script, not only as a package
        from core.gen_denylist import committed_gate
        return {s.lower() for s in committed_gate()}
    except Exception:
        return None


def _split_withheld(ids):
    """(nameable, withheld_count). Fails CLOSED: if the gate cannot be read, nothing is named.

    The daily digest listed every unmanaged leftover state row BY ID. A released or gated source is
    by construction absent from the registry, so its id is exactly what lands in that list - and
    the digest is emailed. The count still tells the reader the rows are there; the ids do not have
    to be in an email to do that.
    """
    gate = _gated_ids()
    if gate is None:
        return [], len(ids)
    named = [i for i in ids if i.lower() not in gate]
    return named, len(ids) - len(named)


def _orphan_text(named, withheld: int) -> str:
    if named and withheld:
        return f"{', '.join(named)} (+{withheld} withheld)"
    if named:
        return ", ".join(named)
    return f"{withheld} withheld" if withheld else "none"


def late_label(cadence: str, run_location: str, ts, now) -> str:
    """The marker a digest row carries: '', ' LATE', or ' LATE(<route>)'.

    The route is named because it is the diagnosis more often than the source is. On 2026-09-03
    all 6 late sources in the fleet were on the local route — whose full sweep is ~17.7 days
    (R683) — and none were in the cloud. `eia` is declared DAILY and was 11.6 days stale. Reading
    "eia LATE" sends someone to eia; "eia LATE(local)" sends them to what is actually wrong.

    An absent `run_location` means "any" (the reading orchestrate.py uses), and "any" is not
    printed: labelling every row with the default would be noise, not signal.
    """
    if not is_late(cadence, ts, now):
        return ""
    where = run_location or "any"
    return " LATE" if where == "any" else f" LATE({where})"

def live_source_ids(entries) -> set:
    """The live tier, read EXACTLY as `registry.to_units()` reads it.

    `registry.load()["sources"]` hands back raw yaml entries, and 15 of them have no `live` key
    at all. `to_units` normalises with `bool(entry.get("live", False))`, so an absent flag means
    NOT live; a reader testing `e.get("live") is False` would classify those 15 as live and
    silently restore the noise this removes. One expression, one place — two interpretations of a
    single flag is how R676 and R685 happened.
    """
    return {e["source_id"] for e in entries if bool(e.get("live", False))}


NEVER_RUN_NAMES = 40


def never_run_line(entries, seen, paused_ids=()) -> str:
    """The live sources without a unit_state row, or "" when every one has a row. The mail is built from those rows, so
    such a source failed the health gate (RED-UNRUN) and the mail did not name it. `seen` holds the source ids that
    have a row. A killed first run leaves no row either, so the words are "to an end"."""
    ids = sorted(live_source_ids(entries or []) - set(seen) - set(paused_ids))
    if not ids:
        return ""
    named, withheld = _split_withheld(ids)
    more = len(named) - NEVER_RUN_NAMES
    return (f"live, but never run to an end ({len(ids)} source(s), no state row): "
            f"{_orphan_text(named[:NEVER_RUN_NAMES], withheld)}" + (f" and {more} more" if more > 0 else ""))


# The first-pass crawlers (orchestrate.py FIRSTPASS_DIRS) are excluded from the normal run and
# have no unit_state row, so nothing reported them at all until 2026-09-03 — the day gus_dbw sat
# stalled for two hours and was found only by accident. Six hours is deliberately loose: cbs_nl
# was 0.01 h old and gus_dbw 1.99 h when this was written, so it alarms on a dead crawler without
# firing on a slow one.
FIRSTPASS_STALE_HOURS = 6.0


def firstpass_ages(store_root: str, names, now: float):
    """[(name, age_hours, newest_filename)] for those that exist, oldest first.

    The age is of the newest file of ANY type, not the newest parquet. gus_dbw writes a checkpoint
    continuously and parquet about every ten days; cbs_nl writes both constantly. A parquet-only
    signal reports gus_dbw as ten days dead while it is working normally — precisely the false
    alarm that trains a reader to skip the section.

    A directory that does not exist is OMITTED, not alarmed: it means no first pass is in flight
    (the banned relay has none, R251).
    """
    from core import crawl_out                               # noqa: PLC0415
    own_store = os.path.normcase(os.path.abspath(store_root)) == os.path.normcase(os.path.abspath(crawl_out.STORE_ROOT))
    out = []
    for name in sorted(names):
        # the folder that the crawler writes to now: the store's, or its waiting folder
        d = crawl_out.out_dir(name) if own_store else os.path.join(store_root, name)
        if not os.path.isdir(d):
            continue
        newest, newest_name = 0.0, ""
        try:
            with os.scandir(d) as it:
                for e in it:
                    try:
                        if not e.is_file():
                            continue
                        m = e.stat().st_mtime
                    except OSError:
                        continue
                    if m > newest:
                        newest, newest_name = m, e.name
        except OSError:
            continue
        if newest:
            out.append((name, (now - newest) / 3600.0, newest_name))
    return sorted(out, key=lambda r: -r[1])


GUS_DBW_SUMMARY_OLD_H = 2.0   # the guard beat carries the summary every 5 minutes: GUARD_BEAT_OLD_H's rule
GUS_DBW_UNKNOWN = "     gus_dbw publish: ATTENTION UNKNOWN ({why}) - owed and refused areas cannot be told this morning"


def _age_h(iso, now):
    t = dt.datetime.fromisoformat(iso)
    t = t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)
    return (now - t).total_seconds() / 3600.0


def gus_dbw_summary_lines(summary: dict, now: dt.datetime) -> list:
    """Text lines from one jobs.gus_dbw_refresh.publish_summary() dict: what gus_dbw's crawler has
    rebuilt but nobody has published, and what its row-loss guard is holding back (PR #291,
    R1936-R1938). The crawler only RECORDS a debt and never publishes, so without this line a passed
    rebuild would sit unserved with nothing saying so. ONE renderer for both sources of the dict (the
    local store and the workstation beat), so the two can never word a fact differently (R676)."""
    out = []
    owed = int(summary.get("owed") or 0)
    if owed:
        try:
            oldest = (f"oldest rebuilt {_age_h(summary['oldest_owed_utc'], now):.1f}h ago "
                      f"(area_{summary.get('oldest_owed_area')})")
        except (KeyError, TypeError, ValueError):
            oldest = "rebuild time unreadable"
        out.append(f"     gus_dbw publish: {owed} area(s) rebuilt and OWED to the publisher, {oldest}")
    else:
        out.append("     gus_dbw publish: 0 areas owed")
    if summary.get("bad_lines"):
        out.append(f"     gus_dbw publish: ATTENTION {summary['bad_lines']} unreadable line(s) in the "
                   f"owed/published records")
    refused = int(summary.get("refused") or 0)
    if refused:
        try:
            when = f"{_age_h(summary['newest_refusal_utc'], now):.1f}h ago"
        except (KeyError, TypeError, ValueError):
            when = "at an unreadable time"
        names = ", ".join("area_" + str(x) for x in (summary.get("refused_areas") or [])[:10])
        out.append(f"     gus_dbw guard: ATTENTION {refused} area(s) refused and still due, newest refusal "
                   f"{when} ({names})")
    g = summary.get("lists")
    if isinstance(g, dict):
        out.append(f"     gus_dbw lists: {g.get('sections_newer')} section(s) in {g.get('areas_newer')} area(s) have newer years at Statistics Poland "
                   f"than our file and were NOT refreshed; {g.get('not_reached')} due area(s) not looked at yet; "
                   f"{g.get('listed_no_rows')} section(s) where Statistics Poland lists a newer year without a value")
        if g.get("areas_new") or g.get("areas_gone"):
            out.append(f"     gus_dbw lists: areas new at Statistics Poland without a file here {g.get('areas_new')}; "
                       f"files whose area Statistics Poland no longer lists {g.get('areas_gone')}")
        if g.get("not_renewed"):
            out.append(f"     gus_dbw lists: ATTENTION {g['not_renewed']} list(s) older than 30 days could not be read again")
    return out


def gus_dbw_publish_lines(gus_dir: str, now: dt.datetime) -> list:
    """The gus_dbw lines from the LOCAL store (a run on the workstation). An unreadable record is SAID,
    never an empty line."""
    try:
        from jobs.gus_dbw_refresh import publish_summary                  # noqa: PLC0415
        summary = publish_summary(gus_dir, now)
    except Exception as e:                                                   # noqa: BLE001
        return [f"     gus_dbw publish: ATTENTION the owed-publish record could not be read "
                f"({type(e).__name__}) - how many rebuilt areas are unserved is unknown"]
    return gus_dbw_summary_lines(summary, now)


def gus_dbw_beat_lines(beat, now: dt.datetime) -> list:
    """The gus_dbw lines from the workstation's guard beat (the CI digest: data/ is absent on the runner,
    so the local record cannot be read there - R1938). A missing, unreadable or stale summary is an
    ATTENTION UNKNOWN line, never silence and never "0 owed"."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        why = beat.get("unreadable") if isinstance(beat, dict) else "no beat"
        return [GUS_DBW_UNKNOWN.format(why="the workstation beat could not be read: " + str(why)[:100])]
    g = beat.get("gus_dbw")
    if not isinstance(g, dict):
        return [GUS_DBW_UNKNOWN.format(why="summary missing from the workstation beat")]
    try:
        age = _age_h(g["measured_utc"], now)
    except (KeyError, TypeError, ValueError):
        return [GUS_DBW_UNKNOWN.format(why="summary has no readable measured_utc")]
    if age > GUS_DBW_SUMMARY_OLD_H:
        return [GUS_DBW_UNKNOWN.format(why=f"summary stale, {age:.1f}h old > {GUS_DBW_SUMMARY_OLD_H:.0f}h")]
    if "unreadable" in g:
        return [GUS_DBW_UNKNOWN.format(why="the workstation could not read the record: " + str(g["unreadable"])[:100])]
    if not g.get("dir_present"):
        return [GUS_DBW_UNKNOWN.format(why="the workstation has no gus_dbw store directory")]
    return gus_dbw_summary_lines(g, now)


def crawler_stops_mail_lines(beat) -> list:
    """A crawler of the workstation that ends at each start. An unreadable beat is already said by the lines after it."""
    from tools.guard_heartbeat import crawler_stop_lines     # noqa: PLC0415 - one text for the check and the mail
    return ["     ATTENTION " + x for x in crawler_stop_lines(beat)]


LOCAL_PUBLISH_OLD_H = 48.0     # the desktop pass is due about once a day
LOCAL_PUBLISH_RUN_H = 9.0      # longer than its limit (6 h) and the time after which a hanging run is ended (2 h)


def not_prepared_lines(beat) -> list:
    """One line for each crawler that stopped because its waiting folder is not prepared (tools/guard_heartbeat.py
    _not_prepared_beat). A beat without the field is of an older guard: nothing to say."""
    doc = beat.get("crawlers_not_prepared") if isinstance(beat, dict) else None
    out = [f"     {job}: ATTENTION the crawler is stopped. {str(line)[:600]}" for job, line in sorted((doc or {}).items())]
    closed = beat.get("sending_closed") if isinstance(beat, dict) else None
    if closed:
        out.append("     sending to the cloud store is closed until the switch, on purpose: "
                   + ", ".join(f"{s} since {str(d)[:60]}" for s, d in sorted(closed.items()))
                   + ". If the switch is given up: python tools/crawl_waiting.py open-sending --source <source> --reason <why> --apply")
    return out


def local_publish_lines(beat, now: dt.datetime) -> list:
    """What tools/publish_local_crawl.py --round sent of the locally crawled sources, and what waits for a person. From the
    workstation's beat only. An unreadable beat is already said by gus_dbw_beat_lines, so it gives no second line."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        return []
    doc, out = beat.get("local_publish"), []
    if not isinstance(doc, dict):
        return ["     local publish: ATTENTION UNKNOWN - the workstation beat carries no publish status"]
    from updater.writer_lock import LOCAL_CRAWLS             # noqa: PLC0415
    for src in sorted({*LOCAL_CRAWLS, *doc}):
        s, head = doc.get(src), f"     {src} publish round: "
        if src not in doc:                                   # a source that the beat leaves out must not leave the mail
            out.append(head + "ATTENTION the workstation beat does not name it, so its state is UNKNOWN")
            continue
        if not isinstance(s, dict) or "unreadable" in s:
            out.append(head + "ATTENTION the status could not be read: " + str(s)[:120])
            continue
        if s.get("absent"):
            out.append(head + "ATTENTION it never ran on the workstation")
            continue
        if s.get("off"):
            out.append(head + f"ATTENTION switched off: {str(s['off'])[:300]}")
            continue
        try:
            age = _age_h(s["measured_utc"], now)
        except (KeyError, TypeError, ValueError):
            out.append(head + "ATTENTION the status has no readable time")
            continue
        old = f" ATTENTION not checked for {age:.0f} h;" if age > LOCAL_PUBLISH_OLD_H else ""
        if s.get("running_since") and age > LOCAL_PUBLISH_RUN_H:       # end_round empties it; a killed run does not
            old += f" ATTENTION the run of {s['running_since']} did not end;"
        if not s.get("stamp"):
            out.append(head + (old or " ").strip() + " no crawl round to publish yet")
            continue
        out.append(head.rstrip() + old + f" last run {s['stamp']}: {s.get('published', 0):,} published, "
                   f"{s.get('current', 0):,} already current" + (f"; not finished: {s['ended_early']}" if s.get("ended_early") else ""))
        new = s.get("new") or {}
        why = "; ".join(f"{t}: {w}" for t, w in (new.get("refused") or {}).items())
        out.append(f"     {src} new tables: stored {new.get('published', 0)}, waiting {new.get('waiting', 0)}, refused "
                   f"{new.get('refused_n', 0)}" + (f" - ATTENTION {why}" if why else ""))
        if s.get("refused_n"):
            out.append(f"     {src}: ATTENTION {s['refused_n']} table(s) wait for a person: "
                       + "; ".join(f"{t}: {w}" for t, w in s["refused"].items())
                       + ("; and " + ", ".join(map(str, s["refused_more"])) if s.get("refused_more") else ""))
        if s.get("held_n"):
            out.append(f"     {src}: {s['held_n']} table(s) could not be taken this time: " + ", ".join(s["held"]))
        for key, text in (("failed", "table(s) failed"), ("half_done", "table(s) with an upload that is not proved"),
                          ("steps_failed", "step(s) failed"),
                          ("cannot_fit", "table(s) cannot fit into any gap between the update passes, so they stay old")):
            if s.get(key):
                out.append(f"     {src}: ATTENTION {len(s[key])} {text}: " + ", ".join(map(str, s[key][:10])))
        if s.get("not_in_search_n"):
            out.append(f"     {src}: {s['not_in_search_n']} new table(s) are stored but NOT visible to users yet: no search, "
                       f"no download (the D1 catalogue is frozen until T0)")
        dates_wait = int(s.get("catalogue_owed") or 0) - int(s.get("not_in_search_n") or 0)
        if dates_wait > 0:
            out.append(f"     {src}: {dates_wait} table(s) have corrected dates that users do NOT see yet: the public catalogue "
                       f"still shows the old ones (the D1 catalogue is frozen until T0)")
        if s.get("cut_over") and new.get("published"):
            out.append(f"     {src}: users see the new tables and dates after the next nightly swap of the catalogue")
        if s.get("names_to_clear_n"):
            out.append(f"     {src}: {s['names_to_clear_n']} repaired table(s) are still named in "
                       f"tools/flowgrain_known_store_defects.txt: take the names off")
        if s.get("never"):
            out.append(f"     {src}: {s['never']} table(s) on the never-publish list")
        b = s.get("backups")
        out.append(f"     {src}: " + (f"{b['objects']:,} backup object(s), {b['bytes'] / 1e9:.1f} GB" if isinstance(b, dict)
                                       else "the backups could not be counted"))
    return out


GUARD_BEAT_KEY = "_aqueduct/guard_heartbeat.json"
NOTICES_RUN_LATE_H = 30.0     # the runner is due once a day from 09:00 UTC; a day plus retries is late


GUARD_BEAT_READ_S = 20.0     # the read runs in the daily job's tail; botocore's defaults allow minutes
GUARD_BEAT_OLD_H = 2.0       # the guard publishes every 5 minutes: 2 h old means the loop is down


def ok_run_times(state_path):
    """{source: [the UTC time of each run that ended as ok]} of the runs history, or None when it cannot be read. An ok run
    wrote something; a no_change run did not, and it is not in here."""
    try:
        from updater.health import read_runs_readonly                 # noqa: PLC0415
        out: dict = {}
        for r in read_runs_readonly(state_path):
            if r["status"] == "ok":
                out.setdefault(r["source_id"], []).append(r["ts_utc"])
        return out
    except Exception:                                                 # noqa: BLE001 - None is said by exception_verdict
        return None


def exception_verdicts(entries, rows, now, held, cut_over, moved=None, ok_runs=None, release_held=None) -> dict:
    """{source: (is it red, text)} for each `desktop_lane: skip` source, by pass_plan.exception_verdict from its written
    exception in configs/desktop_passes.json. `moved`: release_watch.digest_view's {(source, unit): day},
    `release_held` its "held", `ok_runs` = ok_run_times(). Settings that cannot be read are red after T0 for every such
    source: nobody knows its latest day then."""
    from updater import pass_plan                                     # noqa: PLC0415
    sids = [e["source_id"] for e in entries or [] if held(e)]
    if not sids:
        return {}
    good, seen = {}, {}
    for r in rows:
        if r[3] and str(r[3]) > good.get(r[0], ""):
            good[r[0]] = str(r[3])
    for (sid, _uid), day in (moved or {}).items():
        seen[sid] = min(day, seen.get(sid, day))
    answered = {}
    for (sid, _uid), day in (release_held or {}).items():
        answered[sid] = min(day, answered.get(sid, day))
    try:
        settings = pass_plan.load_settings()
        return {s: pass_plan.exception_verdict(settings, s, now, cut_over, good.get(s), seen.get(s),
                                               None if ok_runs is None else ok_runs.get(s, []), answered.get(s)) for s in sids}
    except Exception as e:                                            # noqa: BLE001 - said, for each source
        return {s: (cut_over, f"latest day NOT KNOWN: configs/desktop_passes.json could not be used "
                              f"({type(e).__name__}: {str(e)[:160]})") for s in sids}


def exception_rows(selfhost, verdicts) -> list:
    """AFTER T0: one row of the FIRST list for each source whose exception is past its latest day, or has none that can be
    computed, in the shape of gate_attention_rows. [] before T0."""
    return [] if selfhost is None else [(s, "RED", None, text) for s, (red, text) in sorted(verdicts.items()) if red]


def giant_lane_lines(entries, rows, now, held, verdicts=None) -> list:
    """Text lines for the registry `desktop_lane` sources, or [] when none is declared.

    Its OWN section, not the first-pass crawlers' (their 6-h write clock measures a crawler, the wrong
    measurement here; review AR-467 C4). A `skip` source is labelled GIANT SKIP (ATTENTION): the scheduled
    desktop pass never attempts it, so its store does not refresh. After it stands its latest day and the reason
    (`verdicts`, from exception_verdicts); past that day the label says RED. A `last` source is still
    attempted, after every other unit. `rows` are the unit_state rows main() reads
    (source_id, status, last_obs_date, last_success_utc, ...); `held` is health.giant_skip_held, so the digest
    and the health gate use one rule."""
    flagged = sorted((e["source_id"], e) for e in (entries or []) if e.get("desktop_lane") in ("skip", "last"))
    if not flagged:
        return []
    newest = {}
    for r in rows:
        if r[3] and (r[0] not in newest or str(r[3]) > str(newest[r[0]])):
            newest[r[0]] = r[3]
    out = ["  giant units (registry desktop_lane) - SKIP: not attempted by the scheduled desktop pass, store "
           "frozen; LAST: attempted after every other unit:"]
    for sid, e in flagged:
        ts = newest.get(sid)
        age = None
        if ts:
            try:
                t = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
                if t.tzinfo is None:
                    t = t.replace(tzinfo=_dt.timezone.utc)
                age = (now - t).total_seconds() / 86400.0
            except (ValueError, TypeError):
                age = None
        red, limit = (verdicts or {}).get(sid) or (False, None)
        label = ("GIANT SKIP (RED)" if red else "GIANT SKIP (ATTENTION)") if held(e) else "ordered LAST"
        seen = (f"last success {age:5.1f}d ago" if age is not None
                else f"last success unreadable ({str(ts)[:25]})" if ts else "never succeeded")
        out.append(f"     {label:22} {sid:30} {seen} (cadence {e.get('cadence') or '?'})")
        if limit:
            out.append(f"          {limit}")
    return out + [""]


def paused_lines(entries, reason_of) -> list:
    """Text lines for the registry `paused:` sources, grouped by reason, or [] when none is paused. Shown in EVERY
    report until the pause ends, so that a pause cannot be forgotten. `reason_of` is health.paused_reason: the
    digest and the health table use one rule."""
    by: dict = {}
    for e in entries or []:
        why = reason_of(e)
        if why:
            by.setdefault(why, []).append(e["source_id"])
    if not by:
        return []
    n = sum(len(v) for v in by.values())
    out = [f"  paused on purpose ({n} source(s)) - no scheduled run updates them, their stored data stays served, "
           f"and they are in no count above. Served CSVs of theirs that wait for a re-derive (the csv retry queue, "
           f"the health table's owed notes) are not rebuilt by a scheduled run during the pause. To end a pause, "
           f"see the source's entry in updater/registry.yaml:"]
    for why, sids in sorted(by.items(), key=lambda x: (-len(x[1]), x[0])):
        out.append(f"     {len(sids)} source(s): {why}")
        out.append(f"        {', '.join(sorted(sids))}")
    return out + [""]


def read_csv_drain_crashes(state_path: str) -> list:
    """The rows of csv_drain_crash. A state file with no such table RAISES, as in read_csv_retry_queue."""
    con = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True)
    try:
        con.row_factory = sqlite3.Row
        return [dict(r) for r in con.execute("SELECT * FROM csv_drain_crash ORDER BY source_id")]
    finally:
        con.close()


def csv_drain_crash_lines(crashes, managed, gated, queue) -> list:
    """One line for each csv_drain_crash row: at once, not after the BACKLOG's days. `managed`: the registry's ids (None:
    not readable, so every id is kept). `gated`: _gated_ids(); None = name nothing. `queue`: read_csv_retry_queue(),
    or None when it could not be read."""
    from updater.health import csv_drain_crash_text                   # noqa: PLC0415
    from updater.state import CSV_DRAIN_ALL                           # noqa: PLC0415
    if crashes and gated is None:
        return ["CSV RETRY DRAIN: it crashed. The sources are not named, because the withheld list could not be read; "
                "the health check shows them."]
    return [f"{r['source_id']}: {csv_drain_crash_text(r, queue)}" for r in crashes
            if r["source_id"] == CSV_DRAIN_ALL
            or ((managed is None or r["source_id"] in managed) and r["source_id"].lower() not in gated)]


CSV_RETRY_DRAIN_NOT_RECORDED = ("Which sources the last leftover drain did not reach is NOT RECORDED in the state "
                                "file (only the desktop pass log names them, 'not drained this pass'), so this "
                                "report cannot say.")


def read_csv_retry_queue(state_path: str):
    """{source_id: (ids, oldest enqueued_utc, ids with no stamp)} from csv_retry_queue (one GROUP BY, the query of
    StateStore.csv_retry_backlog). A state file with no such table RAISES: StateStore always creates it, so its
    absence is not "an empty queue" and main() says the queue could not be read."""
    con = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True)
    try:
        if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='csv_retry_queue'").fetchone():
            raise LookupError("the state file has no csv_retry_queue table")
        return {sid: (int(n or 0), lo, int(nul or 0)) for sid, n, lo, nul in con.execute(
            "SELECT source_id, COUNT(*), MIN(enqueued_utc), SUM(CASE WHEN enqueued_utc IS NULL THEN 1 ELSE 0 END) "
            "FROM csv_retry_queue GROUP BY source_id")}
    finally:
        con.close()


def csv_ended_section(health_path, now, entries) -> list:
    """The CSV debts that a registry csv_ended claim excuses, from the verdict of this run's health check. When
    that verdict cannot be used and the registry holds such a claim, the section says so."""
    _judged, _made, why = gate_rotating(health_path, now)
    if why is None:
        try:
            from updater.health import csv_ended_lines                    # noqa: PLC0415
            with open(health_path, encoding="utf-8") as f:
                lines = csv_ended_lines(_json.load(f)["sources"])
            return lines + [""] if lines else []
        except Exception as e:                                            # noqa: BLE001
            why = f"the excused rows could not be read ({type(e).__name__})"
    ids = [str(c.get("series_id")) for e in entries or [] for c in e.get("csv_ended") or [] if isinstance(c, dict)]
    if not ids:
        return []
    return [f"  csv debts excused because the publisher ended the part: UNKNOWN this morning - {why}. "
            f"Claims in the registry: {', '.join(sorted(ids))}", ""]


def no_data_lines(rows, now, live=()) -> list:
    """One line for each source with public series that have no stored row (updater/health.no_data_hold_of). Its unit can
    be ok, and it can be not live: no other section of the mail would name it. `rows` are main()'s; [4] is last_error."""
    from updater.health import no_data_hold_of                            # noqa: PLC0415
    held = sorted((r[0], h["text"]) for r in rows if (h := no_data_hold_of(r[4], now)))
    if not held:
        return []
    return [f"  CATALOGUED WITHOUT DATA (ATTENTION): {len(held)} source(s) that a person must look at"] + [
        f"     {sid}{'' if sid in live else ' (not live)'}: {text}" for sid, text in held] + [""]


def csv_retry_lines(groups, now, backlog_of, days) -> list:
    """Text lines for the CSV RETRY QUEUE section: the fleet total, each source's count and oldest age (oldest
    first), the health gate's BACKLOG mark (`backlog_of` is health.csv_retry_backlog_of and `days` its
    CSV_RETRY_BACKLOG_DAYS, so the digest and the gate use one rule), and the sentence that the last drain's
    unreached sources are not recorded.

    Until 2026-11-17 the queue was "NOT SAID IN THE MAIL" (the note above state_not_saved_note): 848,541 ids in 20
    sources sat there, the oldest from 2026-08-23, while the mail listed only non-ok unit rows."""
    groups = {s: v for s, v in (groups or {}).items() if int((v or (0,))[0] or 0) > 0}
    if not groups:
        return ["  csv retry queue: empty (no served CSV is waiting for a re-derive)", ""]

    def age(lo):
        t = _utc(lo)
        return None if t is None else max(0.0, (now - t).total_seconds() / 86400.0)
    total = sum(int(v[0]) for v in groups.values())
    stamps = [age(v[1]) for v in groups.values()]
    known = [a for a in stamps if a is not None]
    n_back = sum(1 for s, v in groups.items() if backlog_of(v, now))
    # THE AGE COUNTS FROM THE FIRST BOOKING since 2026-12-23 (enqueue_csv_retry keeps it). Before, an id queued again
    # restarted its time (review AR-285 F5), so a row booked before that date can be older than its stamp: said below.
    # "MAY lag", not "lags": a row says that nobody has shown the CSV to be current, not that it is old. The
    # queue holds both kinds: December 2026 found CSVs equal to the store, and imf_gfssoo_direct's 275,760 ids serve
    # old rows (their store keys changed form, ledger R1725), which a comparison with the store cannot show.
    head = (f"  csv retry queue (ids whose served CSV waits for a re-derive; it may lag the store): {total:,} ids in "
            f"{len(groups)} source(s), oldest enqueue {max(known):.0f} days" if known else
            f"  csv retry queue (ids whose served CSV waits for a re-derive; it may lag the store): {total:,} ids in "
            f"{len(groups)} source(s), oldest enqueue unknown")
    out = [head + f" (counted from the first booking; a row booked before 2026-12-23 can be older); {n_back} past the "
           f"health check's {float(days):g}-day BACKLOG mark:"]
    for sid, v in sorted(groups.items(), key=lambda kv: (-(age(kv[1][1]) or 0.0), kv[0])):
        a = age(v[1])
        nul = int(v[2]) if len(v) > 2 and v[2] else 0
        mark = "BACKLOG (ATTENTION)" if backlog_of(v, now) else ""
        out.append(f"     {sid:38} {int(v[0]):>9,} ids  oldest enqueue "
                   + (f"{a:6.1f}d" if a is not None else "     ?")
                   + (f" ({nul:,} unstamped)" if nul else "") + (f"  {mark}" if mark else ""))
    return out + ["  " + CSV_RETRY_DRAIN_NOT_RECORDED, ""]


COVERAGE_OWED_DAYS = 2.0      # each unit of each pass tries to write them, so 2 nights is not a pass that was cut


def coverage_lines(state_path: str, now=None) -> list:
    """The mail's lines on catalogue dates (core/coverage_dates.py): how many are owed, ATTENTION with the age when some
    wait longer than COVERAGE_OWED_DAYS, and for each source how many ids are refused and why. A state file without the
    tables RAISES, as read_csv_retry_queue does."""
    from core.coverage_dates import refused_text                          # noqa: PLC0415
    con = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True)
    try:
        stamps = con.execute("SELECT noted_utc, COUNT(*) FROM coverage_owed GROUP BY noted_utc").fetchall()
        by: dict = {}
        for sid, why, n in con.execute("SELECT source_id, reason, COUNT(*) FROM coverage_refused "
                                       "GROUP BY source_id, reason"):
            by.setdefault(sid, {})[why] = n
    finally:
        con.close()
    total, owed = sum(sum(v.values()) for v in by.values()), sum(n for _t, n in stamps)
    now = now or dt.datetime.now(dt.timezone.utc)
    ages = [(None if _utc(t) is None else (now - _utc(t)).total_seconds() / 86400.0, n) for t, n in stamps]
    late = sum(n for a, n in ages if a is None or a > COVERAGE_OWED_DAYS)
    oldest = max((a for a, _n in ages if a is not None), default=None)
    old = (f"; (ATTENTION) {late:,} of the owed wait longer than {COVERAGE_OWED_DAYS:g} nights, the oldest "
           + (f"{oldest:.1f} days" if oldest is not None else "for an unknown time")
           + ": the catalogue shows old dates for them. Look for [coverage] in the newest logs/local_heavy_updater_*.log"
           if late else "")
    return ([f"  catalogue dates: {owed:,} owed, {total:,} refused in {len(by)} source(s){old}"]
            + [f"     {sid:38} {refused_text(v)}" for sid, v in sorted(by.items())] + [""])


def key_form_lines(rows, now, live=()) -> list:
    """One line for each source on a key-form hold (updater/health.key_form_hold_of), also for a source that is not live:
    for those the mail else prints only the name. `rows` are main()'s unit_state rows; [4] is last_error."""
    from updater.health import ATTENTION_STATUSES, key_form_hold_of       # noqa: PLC0415
    held = [(r[0], h) for r in rows if r[1] in ATTENTION_STATUSES and (h := key_form_hold_of(r[4], now))]
    if not held:
        return ["  key form holds: none", ""]
    held.sort(key=lambda x: (x[1]["since"], x[0]))
    return [f"  KEY FORM HOLD (ATTENTION): {len(held)} source(s) that a person must look at"] + [
        f"     {sid}{'' if sid in live else ' (not live)'}: {' '.join(h['text'].split())}" for sid, h in held] + [""]


PART_NOTES_OLD_H = 6                 # the check runs in the same job, minutes before the mail
PART_NOTES_NAMED = 10


def part_notes_lines(path: str, now) -> list:
    """The mail's lines on the notes "we hold only a part of this table", from the result of tools/check_part_notes.py: one line,
    and the false ones by name. No result, or an old one, is SAID: that is not "every note is true"."""
    try:
        with open(path, encoding="utf-8") as f:
            res = _json.load(f)
        first, *rest = res["lines"]
        age_h = (now - _dt.datetime.fromisoformat(res["at"].replace("Z", "+00:00"))).total_seconds() / 3600
    except Exception:                                                 # noqa: BLE001 - a section, not the run
        return ["  part notes: NOT MEASURED; the check wrote no result in this run, or it cannot be read", ""]
    if age_h > PART_NOTES_OLD_H:
        return [f"  part notes: NOT MEASURED; the last result is {age_h:.0f} h old", ""]
    more = [f"    ... and {len(rest) - PART_NOTES_NAMED} more (the log of the step has all)"] if len(rest) > PART_NOTES_NAMED else []
    return ["  " + line for line in [first, *rest[:PART_NOTES_NAMED]]] + more + [""]


def read_guard_beat(timeout_s: float = GUARD_BEAT_READ_S):
    """The workstation's guard beat (tools/guard_heartbeat.py --publish), or {"unreadable": why}. Before T0 from R2;
    after it from the self-hosted store, where --publish then writes it (the R2 client refuses every call after T0:
    review round 5, H6).
    It carries the publisher-notice summary, which this CI job cannot see any other way. BOUNDED: the read
    runs on a daemon thread joined for `timeout_s`, so a slow or black-holed R2 costs the mail 20 s, not
    botocore's retries of 60 s connects (review AR-436)."""
    import threading                                                      # noqa: PLC0415
    box = {}

    def _get():
        try:
            _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            if _root not in sys.path:
                sys.path.insert(0, _root)
            from core import cutover                                      # noqa: PLC0415
            if cutover.is_cut_over():
                box["from"] = "the self-hosted store"
                from updater.blob import SelfhostBlob                     # noqa: PLC0415
                raw = SelfhostBlob().get(GUARD_BEAT_KEY)
                if raw is None:
                    raise FileNotFoundError("no beat in the self-hosted store")
            else:
                from core import r2_util                                  # noqa: PLC0415
                raw = r2_util.client().get_object(Bucket="econ-data", Key=GUARD_BEAT_KEY)["Body"].read()
            beat = _json.loads(raw.decode("utf-8"))
            box["v"] = beat if isinstance(beat, dict) else {"unreadable": "not a JSON object"}
        except Exception as e:                                            # noqa: BLE001 - a section, not the run
            box["v"] = {"unreadable": f"{type(e).__name__}: {str(e)[:160]}"}
    t = threading.Thread(target=_get, daemon=True)
    t.start()
    t.join(timeout_s)
    return box.get("v") or {"unreadable": f"no answer from {box.get('from', 'R2')} in {timeout_s:.0f} s"}


def notices_lines(beat, now) -> list:
    """Text lines for the publisher-notice section (docs/maintenance/SOURCE_NOTICES.md), or [] when there is
    nothing to say: a beat that predates the watcher, or a watcher never run with an empty queue (a line
    printed every morning that says nothing trains the reader to skip the section). It names NEW queue items
    only - nothing in the queue is public - and says plainly when it could not look, so an unreadable beat
    never reads as "no notices". A beat older than GUARD_BEAT_OLD_H is named as such: a dead guard loop is a
    different fault from a late watcher."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        why = beat.get("unreadable") if isinstance(beat, dict) else "no beat"
        return ["  publisher notices: could not read the workstation beat (" + str(why)[:120] + ")", ""]
    n = beat.get("notices")
    if not isinstance(n, dict):
        return []
    run = n.get("run")
    if run is None and not n.get("new") and not n.get("unreadable"):
        return []
    out = []
    try:
        b = _dt.datetime.fromisoformat(str(beat.get("utc")).replace("Z", "+00:00"))
        age_h = (now - (b if b.tzinfo else b.replace(tzinfo=_dt.timezone.utc))).total_seconds() / 3600
    except (ValueError, TypeError):
        age_h = None
    stale = age_h is None or age_h > GUARD_BEAT_OLD_H
    if stale:
        out.append("  publisher notices: the workstation beat is "
                   + ("undated" if age_h is None else f"{age_h:.0f} h old") + " - the guard loop is not "
                   "publishing; what follows is as of that beat")
    if n.get("unreadable"):
        out.append(f"  publisher notices: the queue is unreadable ({str(n['unreadable'])[:120]})")
    if run is None:
        out.append(f"  publisher notices: {n.get('new', 0)} new, {n.get('broken', 0)} broken feed(s); "
                   f"the daily run has not run on the workstation yet")
    elif isinstance(run, dict) and run.get("unreadable"):
        out.append(f"  publisher notices: its status file is unreadable ({str(run['unreadable'])[:100]})")
    elif isinstance(run, dict):
        late = ""
        if not stale:                    # an old beat cannot tell whether the watcher is late
            try:
                ok = _dt.datetime.fromisoformat(str(run.get("last_ok_started")).replace("Z", "+00:00"))
                if (now - ok).total_seconds() > NOTICES_RUN_LATE_H * 3600:
                    late = f"  LATE (last ok run {run.get('last_ok_started')})"
            except (ValueError, TypeError):
                late = "  LATE (no ok run yet)"
        rc = run.get("rc")
        tail = "" if rc in (0, None) else f"  last run exited {rc}"
        out.append(f"  publisher notices: {n.get('new', 0)} new, {n.get('broken', 0)} broken feed(s){late}{tail}")
    for it in n.get("items") or []:
        out.append(f"     {str(it.get('publisher_id') or ''):10} {str(it.get('title') or '')[:90]}")
        if it.get("link"):
            out.append(f"                {str(it['link'])[:110]}")
    if out and (n.get("new") or 0) > len(n.get("items") or []):
        out.append(f"     ... and {n['new'] - len(n['items'])} more (python tools/maintenance_queue.py list --status new)")
    return out + ([""] if out else [])


def release_watch_lines(beat, unit_rows, acks, gated, now) -> list:
    """The release-watch section as lines (updater/release_watch.py digest_view holds the rules). unit_rows are
    unit_state (source_id, unit_id, upstream_vintage) rows from THIS run's state.db, or the exception reading them
    raised; acks the parsed updater/release_acks.yaml (or its exception); gated _gated_ids() (None = name nothing).
    Uses the notices section's own clocks: GUARD_BEAT_OLD_H for a stale beat, NOTICES_RUN_LATE_H for LATE."""
    from updater.release_watch import digest_view                         # noqa: PLC0415
    return digest_view(beat, unit_rows, acks, gated, now, GUARD_BEAT_OLD_H, NOTICES_RUN_LATE_H)["lines"]


def release_watch_view(beat, state_path, gated, now) -> dict:
    """{"lines", "suffix"} for main(). Never raises: an unreadable section is SAID, and leaves no suffix.
    After T0 the beat comes from the self-hosted store (read_guard_beat), as for the notices section."""
    try:
        _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if _root not in sys.path:
            sys.path.insert(0, _root)
        from updater import release_watch as rw                           # noqa: PLC0415
        try:
            rows = rw.read_store_tokens(state_path)
        except Exception as e:                                            # noqa: BLE001 - said in the section
            rows = e
        return rw.digest_view(beat, rows, rw.load_acks_doc(), gated, now, GUARD_BEAT_OLD_H, NOTICES_RUN_LATE_H)
    except Exception as e:                                                # noqa: BLE001 - a section, not the run
        return {"lines": [f"  release watch: could not be rendered ({type(e).__name__}) - publisher releases are "
                          f"unknown this morning", ""], "suffix": {}}


def release_watch_join(sres, suffix) -> None:
    """Put each unit's release verdict on its stuck-alarm line: `hit["release"]` for every hit in _sres["stuck"] and
    _sres["held"], matched on the STRUCTURED (source_id, unit_id), never on rendered text (R2.8)."""
    for kind in ("stuck", "held"):
        for hit in sres.get(kind) or []:
            v = suffix.get((hit.get("source_id"), hit.get("unit_id")))
            if v:
                hit["release"] = v


_KINDS_CACHE: list = []


def _kinds() -> tuple:
    """The digest's row kinds, in MATCH order. Built once, on first use.

    UNHOMED comes BEFORE SUBSET (review AR-477 r5 F3): a pass whose changed ids got no health-read home also
    carries 'csv coverage note' segments, and SUBSET (rank 8) is the permanent-by-construction group.

    NEVER IMPORT updater.orchestrate HERE (review AR-477 r6): it pulls pyarrow, and this digest is an
    `if: always()` step that must mail on a morning when the install failed. The marker lives in the
    stdlib-only updater/notes.py. If even that cannot be read, the UNHOMED kind is left out (the row then
    sorts as SUBSET or OTHER, never dropped) and the mail still goes."""
    if not _KINDS_CACHE:
        try:
            from updater.notes import UNHOMED_NOTE                    # noqa: PLC0415
            _unhomed = [("UNHOMED", 4, _re.compile(_re.escape(UNHOMED_NOTE), _re.I))]
        except Exception as e:                                        # noqa: BLE001 - a classifier never ends the mail
            print(f"[digest] WARNING: updater.notes unreadable ({type(e).__name__}) - the UNHOMED kind is off",
                  flush=True)
            _unhomed = []
        _KINDS_CACHE.extend((
            ("DAMAGED", 0, _re.compile(_DAMAGE_WORDS)),
            ("SCHEMA", 0, _re.compile(r"returned 200 but parsed 0 rows", _re.I)),
            ("SHRINK", 1, _re.compile(r"refusing shrink", _re.I)),
            ("MIGRATE", 2, _re.compile(r"migration has not completed", _re.I)),
            ("RETRY", 3, _re.compile(r"transient-failed|UNEXPECTED:|UnitTimeout", _re.I)),
            *_unhomed,
            ("SUBSET", 8, _re.compile(r"csv coherence unmet|csv coverage note", _re.I)),
            ("BUDGET", 9, _re.compile(r"deferred by budget", _re.I)),
        ))
    return tuple(_KINDS_CACHE)


# updater/notes.py STORE_UNREADABLE_NOTE, written out here: this report must name a damaged file also on a morning when
# notes.py cannot be imported (tests/test_store_file_damage.py holds the two together).
_DAMAGE_WORDS = "STORE FILE UNREADABLE"


def store_damage_lines(rows) -> list:
    """Sentences for the files of our store that the last pass of a source could not read; [] when there are none. A box of
    its own, because no later pass repairs such a file and the row in the list shows 72 characters."""
    out = []
    for r in rows:
        text = str(r[4] or "")
        if _DAMAGE_WORDS in text:
            out.append(f"{r[0]}: {text[text.index(_DAMAGE_WORDS):].split(';')[0][:400]}")
    if out:
        out.insert(0, "OUR OWN STORE HAS A FILE THAT CANNOT BE READ. No pass repairs it: put the file back from the backup "
                      "copy, then run the source.")
    return out


def kind_of(err) -> tuple:
    """(sort rank, short label). Unmatched rows sort with the actionable ones, never last."""
    text = str(err or "")
    for name, rank, pat in _kinds():
        if pat.search(text):
            return rank, name
    return 4, "OTHER"


def launcher_watchdog_lines(beat, now) -> list:
    """Text lines for the workstation's launcher watchdog (tools/guard_heartbeat.py `_launcher_watchdog_beat`: it
    relaunches the hf and IP log-on loops), or [] when there is nothing to say: no beat field (an older publisher),
    the watchdog not installed, or no problem. The problems were judged on the workstation when the beat was
    published; a beat older than GUARD_BEAT_OLD_H says so first, because then they are as of that beat. An
    unreadable beat is named by the publisher-notice section already, so it is not repeated here."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        return []
    lw = beat.get("launcher_watchdog")
    if not isinstance(lw, dict) or not lw.get("installed"):
        return []
    probs = [str(p) for p in (lw.get("problems") or [])]
    if not probs:
        return []
    out = []
    try:
        b = _dt.datetime.fromisoformat(str(beat.get("utc")).replace("Z", "+00:00"))
        age_h = (now - (b if b.tzinfo else b.replace(tzinfo=_dt.timezone.utc))).total_seconds() / 3600
    except (ValueError, TypeError):
        age_h = None
    if age_h is None or age_h > GUARD_BEAT_OLD_H:
        out.append("  launcher watchdog: the workstation beat is "
                   + ("undated" if age_h is None else f"{age_h:.0f} h old") + "; what follows is as of that beat")
    out.append(f"  launcher watchdog (F:\\launcher_watchdog on the workstation): {len(probs)} item(s) need a look:")
    out += [f"     {p[:160]}" for p in probs[:12]]
    if len(probs) > 12:
        out.append(f"     ... and {len(probs) - 12} more (status.json there)")
    return out + [""]


def list_renewal_lines(beat, now) -> list:
    """Tables that a publisher has and we do not (updater/list_renewal.py mail_lines holds the text). [] without a beat:
    the publisher-notice section names an unreadable one. Never raises."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        return []
    try:
        from updater.list_renewal import mail_lines                       # noqa: PLC0415
        return mail_lines(beat.get("list_renewal"), now)
    except Exception as e:                                                # noqa: BLE001 - a section, not the run
        return [f"  publishers' lists: could not be rendered ({type(e).__name__}), new tables are unknown (ATTENTION)", ""]


def store_audit_lines(beat, now, managed=None, gated=None, after_t0=False) -> tuple:
    """(for the red box, for the list) of updater/store_audit.py. ([], []) without a beat (the swap section names an unreadable
    one), and before T0 for a beat of a machine that does not have the audit yet. After T0 a beat that does not have it, and one
    older than GUARD_BEAT_OLD_H, are red: nobody knows then if a file is damaged. managed and gated: see mail_lines. Never raises."""
    if not isinstance(beat, dict) or "unreadable" in beat:
        return [], []
    if "store_audit" not in beat:
        return (["Our own store files: the workstation beat says nothing of the audit, so damage is unknown."] if after_t0 else []), []
    old = []
    if after_t0:
        try:
            made = _dt.datetime.fromisoformat(str(beat.get("utc")).replace("Z", "+00:00"))
            age_h = (now - (made if made.tzinfo else made.replace(tzinfo=_dt.timezone.utc))).total_seconds() / 3600
        except (ValueError, TypeError):
            age_h = None
        if age_h is None or age_h > GUARD_BEAT_OLD_H:
            old = ["Our own store files: the workstation beat is " + ("undated" if age_h is None else f"{age_h:.0f} h old")
                   + ", so damage that was found after it is not known here."]
    try:
        from updater.store_audit import mail_lines                        # noqa: PLC0415
        red, lines = mail_lines(beat["store_audit"], now, managed, gated)
        return old + red, lines
    except Exception as e:                                                # noqa: BLE001 - a section, not the run
        return [*old, f"Our own store files: the record of the audit could not be rendered ({type(e).__name__}), damage is unknown."], []


FALLBACK_ROUTE_HEAD = ("  ran on a fallback route - the NEWEST RECORDED pass of each unit below says so. The time is "
                       "that pass's own (UTC): it is a pass of this mail's run only if that time is inside this run.")
# runs rows that record no pass of the unit's fetcher: orchestrate writes `locked` when another run holds the
# unit's lease and `window_stopped` when a window ended with all work deferred; `running` is health's other
# neutral status (_STUCK_NEUTRAL_STATUSES). Such a row says nothing about the route of the last pass.
FALLBACK_NOT_A_PASS = ("locked", "window_stopped", "running")


# Tables that left a publisher's file (notes.TABLES_GONE_NOTE): news, so only a pass of the last TABLES_GONE_H hours is
# listed - the unit itself may not run again for a month, and its row would stand in each mail until then.
TABLES_GONE_HEAD = "  tables that left a publisher's file (we still serve their last content):"
TABLES_GONE_H = 36
NOT_WHOLE_HEAD = ("  tables that we do not hold whole - a load is needed, no pass repairs them (only the tables that the newest "
                  "recorded pass asked are counted; the time is that pass's own, UTC):")


def tables_gone_lines(runs, shown, mark, now) -> list:
    """fallback_route_lines' rule (the newest pass of each unit) for the passes of the last TABLES_GONE_H hours."""
    since = (now - _dt.timedelta(hours=TABLES_GONE_H)).isoformat(timespec="seconds")
    return fallback_route_lines([r for r in runs if str(r.get("ts_utc") or "") >= since], shown, mark,
                                head=TABLES_GONE_HEAD, width=700)


def fallback_route_lines(runs, shown, mark, head=FALLBACK_ROUTE_HEAD, width=150) -> list:
    """The units whose NEWEST `runs` row holds `mark` (notes.FALLBACK_USED_NOTE) in its note. [] when there is
    none: no heading, no line.

    WHY: an `ok` row of the mail shows id, status and data-through date only, so a unit that ended ok on a
    fallback route looked the same as one on the primary route (R344, R419; the cnb review of 2026-12-14).
    WHY THE RUNS TABLE AND NOT unit_state: a probe-matched pass moves unit_state.last_attempt_utc and leaves
    last_error as it was (orchestrate: "vintage probe matched stored"), so that pair would print an OLD
    message under a NEW time (R147, R23). A runs row holds one pass: its own time, status and note. Only the
    newest PASS row of a unit counts, so after a later pass without the words (a pass on the primary route, a
    probe match, a failure) the unit leaves the section. A row that is no pass (FALLBACK_NOT_A_PASS: the unit
    was leased by another run, or its window stopped before any work) is not read: after it the unit stays
    in the section with the time of its last pass. Any status is listed: a `partial` row under "Needs
    attention" cuts its message before the sentence. This changes no status, count, subject or gate.
    `runs`: health.read_runs rows, ordered by (ts_utc, id). `shown`: the (source_id, unit_id)
    pairs the mail reports on, so a unit that unit_state no longer has leaves no line behind."""
    newest = {}
    for r in runs:
        if r.get("status") not in FALLBACK_NOT_A_PASS:
            newest[(r["source_id"], r["unit_id"])] = r
    out = []
    for (sid, uid), r in sorted(newest.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]))):
        seg = next((s for s in str(r.get("note") or "").split("; ") if mark and mark in s), None)
        if seg is not None and (sid, uid) in shown:
            unit = sid if uid in (None, "", "_all") else f"{sid}/{uid}"
            out.append(f"     {unit:20} {str(r.get('status')):10} recorded {r.get('ts_utc')}  {seg[:width]}")
    return [head] + out + [""] if out else []


NEW_FILES_HEAD = ("  new files on their way to the users (from the newest recorded pass that says so; the time is that "
                  "pass's own, UTC):")


REST_HEAD = ("  resting - the sources below owe only things that they cannot get, and their other units are not asked "
             "until the date (from the newest recorded pass of each; the time is that pass's own, UTC):")
# A pass that failed as a whole says nothing about the rest: the line stays, with the time of the pass that said it.
REST_SAYS_NOTHING = FALLBACK_NOT_A_PASS + ("transient_fail", "definitive_fail", "killed_external")


STOPPED_HEAD = ("  stopped at the publisher - these tables still answer, but the publisher does not update them any more "
                "(from the newest recorded pass of each source; the time is that pass's own, UTC):")


def stopped_lines(runs, shown, mark) -> list:
    """rest_lines for notes.STOPPED_NOTE, with its own heading and room for the names."""
    got = rest_lines(runs, shown, mark, width=900)
    return [STOPPED_HEAD] + got[1:] if got else []


def rest_lines(runs, shown, mark, head=REST_HEAD, width=150) -> list:
    """The units whose newest pass holds a segment that starts with `mark` (notes.REST_NOTE), or [] for none. The row
    under "Needs attention" is cut before that segment, and a rest that nobody sees looks like a source that is well
    except for one table. The same reading of `runs` and `shown` as fallback_route_lines. Changes no status, no
    count and no gate."""
    newest = {(r["source_id"], r["unit_id"]): r for r in runs if r.get("status") not in REST_SAYS_NOTHING}
    out = []
    for (sid, uid), r in sorted(newest.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]))):
        seg = next((s for s in str(r.get("note") or "").split("; ") if mark and s.startswith(mark)), None)
        if seg is not None and (sid, uid) in shown:
            unit = sid if uid in (None, "", "_all") else f"{sid}/{uid}"
            out.append(f"     {unit:20} recorded {r.get('ts_utc')}  {seg[len(mark):].strip()[:width]}")
    return [head] + out + [""] if out else []


NO_CONNECTION_HEAD = ("  no connection to the publisher - every pass of the sources below since the date ended before the "
                      "publisher's computer took the connection. The stored data stays. If other sources work, the cause is probably at the publisher:")
_NO_CONNECTION = _re.compile(r"ConnectTimeout|NewConnectionError|NameResolutionError|getaddrinfo failed"
                             r"|Failed to establish a new connection|Connection refused", _re.I)
_HTTP_STATUS = _re.compile(r"\bHTTP[ /:]*(?:Error )?[1-5]\d\d\b|\b[45]\d\d (?:Client|Server) Error", _re.I)
NO_CONNECTION_PASSES = 2         # one such pass is an ordinary bad moment


def no_connection_lines(runs, shown) -> list:
    """The units whose last NO_CONNECTION_PASSES or more passes ALL ended with no connection, or [] for none.

    An answer of any kind breaks the row: an HTTP error, a slow body (ReadTimeout) and a dropped connection say that
    the publisher's computer is there. The same reading of `runs` and `shown` as fallback_route_lines. Changes no
    status, no count and no gate."""
    passes: dict = {}
    for r in runs:
        if r.get("status") not in FALLBACK_NOT_A_PASS:
            passes.setdefault((r["source_id"], r["unit_id"]), []).append(r)
    out = []
    for (sid, uid), rows in sorted(passes.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]))):
        n = 0
        for r in reversed(rows):
            note = str(r.get("note") or "")
            if (r.get("status") != "transient_fail" or not _NO_CONNECTION.search(note)
                    or _HTTP_STATUS.search(note)):              # one of its hosts answered
                break
            n += 1
        if n < NO_CONNECTION_PASSES or (sid, uid) not in shown:
            continue
        good = next((r for r in reversed(rows) if r.get("status") in ("ok", "no_change")), None)
        unit = sid if uid in (None, "", "_all") else f"{sid}/{uid}"
        out.append(f"     {unit:20} since {str(rows[-n].get('ts_utc'))[:10]} ({n} passes); last clean pass "
                   + (str(good.get("ts_utc"))[:10] if good else "not in the kept history"))
    return [NO_CONNECTION_HEAD] + out + [""] if out else []


LEFT_HEAD = ("  left files - earlier runs of the sources below left working files. They are set aside, no reader takes them, "
             "and they stay until a person deletes them (from the newest run that looked; its own time, UTC):")


def left_file_lines(runs, shown, mark) -> list:
    """The units whose newest word about left files (notes.LEFT_NOTE) is that there are some, or [] for none. An ok row
    of the mail shows no message, so files of many GB could lie there for months unseen. A complete run without the
    note takes the unit out: the files are gone. A row that did not look (REST_SAYS_NOTHING) does not, but a failed
    run that names them counts. The rest as rest_lines: no status, no count and no gate changes."""
    newest = {}
    for r in runs:
        unit = (r["source_id"], r["unit_id"])
        seg = next((s for s in str(r.get("note") or "").split("; ") if mark and s.startswith(mark)), None)
        if seg is not None:
            newest[unit] = (r.get("ts_utc"), seg[len(mark):].strip())
        elif r.get("status") not in REST_SAYS_NOTHING:
            newest.pop(unit, None)
    out = [f"     {sid if uid in (None, '', '_all') else f'{sid}/{uid}':20} recorded {ts}  "
           f"{said if len(said) <= 600 else said[:600] + ' ... (cut)'}"
           for (sid, uid), (ts, said) in sorted(newest.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1])))
           if (sid, uid) in shown]
    return [LEFT_HEAD] + out + [""] if out else []


def is_late(cadence: str, ts, now) -> bool:
    """True when `ts` is older than the source's cadence allows.

    `irregular` and `static` declare NO expectation and are never late — marking them would
    recreate the false alarm this exists to remove. An absent or unparseable timestamp is also
    never late: not knowing when something last ran is a different condition from knowing it ran
    too long ago, and reporting it as lateness would be a guess wearing a measurement's clothes.
    """
    lim = CADENCE_LIMIT_DAYS.get(cadence or "")
    if not lim or not ts:
        return False
    try:
        t = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return False
    if t.tzinfo is None:
        t = t.replace(tzinfo=_dt.timezone.utc)
    return (now - t).total_seconds() / 86400.0 > lim

def baci_attention_rows(selfhost) -> list:
    """AFTER T0: the row of the FIRST list for cepii_baci's credit line and titles (T0 plan, review round 7, Y4), in the
    shape of gate_attention_rows; [] before T0 and when there is nothing to say. The verdict is the fetcher's own:
    texts_problem() gives one line of text or None, and says itself when the store's file is missing. A checkout without
    that function, and one where it fails, are SAID: "cannot tell" is not "all right"."""
    if selfhost is None:
        return []
    try:
        from updater.strategies.fetchers import cepii_baci             # noqa: PLC0415
        cepii_baci_texts_problem = cepii_baci.texts_problem()
    except AttributeError as e:
        cepii_baci_texts_problem = f"cannot tell: texts_problem() is missing or broken ({str(e)[:100]})"
    except Exception as e:                                            # noqa: BLE001
        cepii_baci_texts_problem = f"cannot tell ({type(e).__name__})"
    if not cepii_baci_texts_problem:
        return []
    return [("cepii_baci", "TEXTS", None, " ".join(str(cepii_baci_texts_problem).split()))]


def backup_check(selfhost, now) -> tuple:
    """AFTER T0: (the row of the FIRST list for the nightly backup or [], its line in the section on the workstation), from
    updater/backup_state.py (T0 plan B43). ([], None) before T0. Never raises."""
    if selfhost is None:
        return [], None
    try:
        from updater import backup_state                              # noqa: PLC0415
        return backup_state.check(now)
    except Exception as e:                                            # noqa: BLE001
        return ([("nightly backup", "RED", None, f"its state could not be read ({type(e).__name__})")],
                "  ATTENTION Nightly backup: red, see the first list")


def selfhost_lines(selfhost, beat, now) -> list:
    """The section on the workstation's passes and checks (updater/desktop_passes.py), or [] before T0. Never raises:
    a section that cannot be built is SAID."""
    if selfhost is None:
        return []
    try:
        from updater import desktop_passes                            # noqa: PLC0415
        return desktop_passes.section(beat, selfhost.get("parts"), now, _split_withheld)
    except Exception as e:                                            # noqa: BLE001
        return [f"  ATTENTION passes and checks of this machine: could not be read ({type(e).__name__})", ""]


def main(selfhost=None):
    """Build and send the report. `selfhost` (after T0 only): {"day", "started", "parts"} from run_daily_gate.ps1;
    then the return value is send_status_mail's word ("cloudflare", "resend", "skipped", "failed"). Without it the
    return value is None, so the workflow step still exits 0."""
    run_status = os.environ.get("RUN_STATUS", "unknown")   # ${{ job.status }} from the yml
    run_id = os.environ.get("GITHUB_RUN_ID", "local")
    if selfhost is not None:
        run_id = f"workstation {selfhost.get('day')}"
        try:
            _r = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            if _r not in sys.path:
                sys.path.insert(0, _r)
            from updater import desktop_passes as _dp                 # noqa: PLC0415
            run_status = _dp.overall(selfhost.get("parts"))
        except Exception:                                             # noqa: BLE001 - never read as a success
            run_status = "not measured"

    # A MISSING OR UNREADABLE state.db (the pull_state step failed) used to crash this step before any mail was
    # built. The mail must still go and must SAY it: no source row, the run counted unhealthy, and the stuck
    # section's own "could not be read" line.
    state_err = None
    try:
        _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if _root not in sys.path:
            sys.path.insert(0, _root)        # this module also runs as a script, not only as a package
        from updater.error_text import no_request_query               # noqa: PLC0415
        if not os.path.isfile(STATE):
            raise FileNotFoundError(STATE)
        con = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
        try:
            rows = con.execute(
                "SELECT source_id, status, last_obs_date, last_success_utc, last_error, "
                "last_attempt_utc FROM unit_state ORDER BY source_id").fetchall()
        finally:
            con.close()
        rows = [(*r[:4], no_request_query(r[4]), *r[5:]) for r in rows]     # cleaned on read as well
    except Exception as _se:                                          # noqa: BLE001
        state_err, rows = _se, []

    # unit_state accumulates a row for every source that has EVER run, including ones
    # since removed from the registry. Those leftovers kept their last status forever, so
    # the digest reported de-registered sources as failing every single day — norgesbank
    # and unsdg were both counted as `partial` while being entirely unmanaged (no registry
    # entry, hence never re-run and never able to recover). Scope the pass/fail verdict to
    # what we actually manage, but list the orphans explicitly rather than dropping them:
    # a silent filter would be the same mistake in the other direction.
    # ABSOLUTE FIRST, RELATIVE SECOND. The workflow runs this as `python updater/send_digest.py`
    # (updater-daily.yml), i.e. as a SCRIPT - so `__package__` is empty and `from . import
    # registry` raises ImportError, is swallowed by the except below, and `managed` becomes None.
    # The orphan filter has therefore never run on a scheduled digest, which is why
    # sources de-registered in July, unschedulable and long unattempted, were
    # still being listed as needing attention every morning.
    #
    # The None fallback stays: a genuinely unreadable registry must report everything rather
    # than silently hide rows. It just must not be reached by an invocation style.
    managed = None
    try:
        import os as _os                                              # noqa: PLC0415
        import sys as _sys                                            # noqa: PLC0415
        _root = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
        if _root not in _sys.path:
            _sys.path.insert(0, _root)
        from updater import registry                                  # noqa: PLC0415
        _entries = registry.load().get("sources", [])
    except Exception:                                                 # noqa: BLE001
        try:
            from . import registry                                    # noqa: PLC0415
            _entries = registry.load().get("sources", [])
        except Exception:                                             # noqa: BLE001
            _entries = None     # registry genuinely unreadable -> report everything
    managed = {e["source_id"] for e in _entries} if _entries is not None else None
    # cadence comes from the SAME load, so a row can say whether its age is actually late
    cadence = {e["source_id"]: (e.get("cadence") or "") for e in (_entries or [])}
    # WHERE a late source runs is the first thing a reader needs: on 2026-09-03 all
    # 6 late sources were on the local route and no cloud source was late at all.
    route = {e["source_id"]: (e.get("run_location") or "any") for e in (_entries or [])}
    orphans = [r for r in rows if managed is not None and r[0] not in managed]
    orphan_named, orphan_withheld = _split_withheld(sorted(r[0] for r in orphans))
    if managed is not None:
        rows = [r for r in rows if r[0] in managed]

    # COMPUTED ONCE, rendered in BOTH bodies. The text body is a fallback almost nobody sees —
    # every HTML-capable client renders html_doc — so a section that exists only in `lines` has
    # not shipped. Computing it twice would be a second definition of one measurement (R676).
    try:
        from updater.orchestrate import FIRSTPASS_DIRS                # noqa: PLC0415
    except Exception:                                                 # noqa: BLE001
        FIRSTPASS_DIRS = None    # skip the section rather than report a remembered list
    fp = []
    if FIRSTPASS_DIRS:
        fp = firstpass_ages(
            os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                         "data", "clean_full"),
            FIRSTPASS_DIRS, _time.time())
    # The workstation's guard beat: read ONCE, used by the gus_dbw lines, the notices and the watchdog.
    _beat = read_guard_beat()
    # AFTER T0: how this machine's two passes and its checks ended. Computed once, rendered in both bodies.
    _machine = selfhost_lines(selfhost, _beat, dt.datetime.now(dt.timezone.utc))
    backup_rows, _backup_line = backup_check(selfhost, dt.datetime.now(dt.timezone.utc))
    if _backup_line:
        _machine[-1:-1] = [_backup_line]                              # before the empty line that ends the section
    # gus_dbw's owed publishes + guard refusals: computed once, rendered in both bodies (same reason as fp).
    # The digest is sent from CI, where data/ is absent (R1938): there the lines come from the beat.
    if any(r[0] == "gus_dbw" for r in fp):
        from core import crawl_out                           # noqa: PLC0415
        _gpub = gus_dbw_publish_lines(crawl_out.out_dir("gus_dbw"), dt.datetime.now(dt.timezone.utc))
    else:
        _gpub = gus_dbw_beat_lines(_beat, dt.datetime.now(dt.timezone.utc))
    _gpub = crawler_stops_mail_lines(_beat) + not_prepared_lines(_beat) + list(_gpub) + local_publish_lines(_beat, dt.datetime.now(dt.timezone.utc))
    # RELEASE WATCH (updater/release_watch.py, phase 1: the unctad trio): computed ONCE from the beat and this run's
    # state.db (read-only), rendered in both bodies; its per-unit verdict also rides on the stuck alarm's lines.
    _relw = release_watch_view(_beat, STATE, _gated_ids(), dt.datetime.now(dt.timezone.utc))
    _release = _relw["lines"]
    # GIANT UNITS: computed once, rendered in both bodies (same reason as fp). An unreadable rule is SAID, never a
    # silently empty section: a desktop_lane: skip store does not refresh on the scheduled pass. After the release watch:
    # a new release that it saw moves the latest day.
    try:
        from updater.health import giant_skip_held                    # noqa: PLC0415
        _now_g = dt.datetime.now(dt.timezone.utc)
        _limits = exception_verdicts(_entries, rows, _now_g, giant_skip_held, selfhost is not None, _relw.get("moved"),
                                     ok_run_times(STATE), _relw.get("held"))
        _giant = giant_lane_lines(_entries, rows, _now_g, giant_skip_held, _limits)
        limit_rows = exception_rows(selfhost, _limits)
    except Exception as _ge:                                          # noqa: BLE001
        _giant = [f"  giant units: could not be listed ({type(_ge).__name__}) - the scheduled desktop pass "
                  f"skips every registry desktop_lane: skip source (ATTENTION); check them by hand", ""]
        limit_rows = [] if selfhost is None else [("giant units", "RED", None, f"their latest days could not be computed "
                                                                              f"({type(_ge).__name__})")]
    # STUCK-RUN ALARM (updater/health.py repeat_failures): computed ONCE from the runs history over its OWN read-only
    # connection, rendered FIRST in both bodies. Not read from health.json: this step runs `if: always()`, also when
    # health wrote no verdict. An unreadable input (no state.db, no runs table, no registry) is SAID, never an empty
    # section, and the mail still goes. Phase 1: it changes no verdict and no gate.
    _snow = dt.datetime.now(dt.timezone.utc)
    _stuck_prefix, _smarks = "", {}
    try:
        from updater.health import (read_runs_readonly, repeat_failures, discontinued_ids_or_none,  # noqa: PLC0415
                                    load_stuck_acks_doc, stuck_section_lines, stuck_subject_prefix, stuck_marks)
        if _entries is None:
            raise RuntimeError("registry.yaml could not be read")    # never name every runs source_id instead
        _sres = repeat_failures(read_runs_readonly(STATE), _entries, discontinued_ids_or_none(),
                                load_stuck_acks_doc(), _snow, gated=_gated_ids())
        release_watch_join(_sres, _relw["suffix"])     # STRUCTURED join on (source_id, unit_id), never on text
        _stuck = stuck_section_lines(_sres, _snow)
        _stuck_prefix, _smarks = stuck_subject_prefix(_sres), stuck_marks(_sres)
    except Exception as _ste:                                         # noqa: BLE001
        try:
            from updater.health import stuck_unreadable_lines         # noqa: PLC0415
            _stuck = stuck_unreadable_lines(_ste)
        except Exception:                                             # noqa: BLE001
            _stuck = ["Stuck: the same failure run after run - UNKNOWN",
                      f"  stuck alarm: could not be read ({type(_ste).__name__}) - repeat failures are unknown "
                      f"this morning"]
    # CATALOGUED WITHOUT DATA: computed once, rendered in both bodies; empty when no unit says it.
    try:
        _nodata = no_data_lines(rows, dt.datetime.now(dt.timezone.utc),
                                {e["source_id"] for e in (_entries or []) if e.get("live")})
    except Exception as _nde:                                         # noqa: BLE001
        _nodata = [f"  catalogued without data: could not be read ({type(_nde).__name__})", ""]
    # ARE THE VALUES REAL? The value check of this job, computed once and rendered in both bodies, directly after the
    # stuck section. An absent, old or unreadable result says DID NOT RUN; it is never an empty section.
    try:
        from updater.value_check import mail_word, read_local, report_lines      # noqa: PLC0415
        _vres = read_local(os.path.dirname(STATE))
        _vcheck = report_lines(_vres)
        _vword = mail_word(_vres)                                   # "" only when all is measured and nothing is red
    except Exception as _vce:                                         # noqa: BLE001
        _vword, _vcheck = "values NOT CHECKED", [f"VALUE CHECK: DID NOT RUN ({type(_vce).__name__})."]
    # DID A RUN CHANGE A LARGE PART OF THE OLD VALUES? (updater/revisions.py) Computed once, in both bodies.
    try:
        from updater.revisions import mail_lines                      # noqa: PLC0415
        _rc = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
        try:
            _changed_red, _changed = mail_lines(_rc, dt.datetime.now(dt.timezone.utc),
                                                live_source_ids(_entries))      # no registry: said, no name
        finally:
            _rc.close()
    except Exception as _rve:                                         # noqa: BLE001
        _changed_red, _changed = False, [f"CHANGED OLD VALUES: could not be read ({type(_rve).__name__})."]
    # CSV RETRY QUEUE: computed once, rendered in both bodies. An unreadable queue is SAID, never an empty section.
    try:
        from updater.health import CSV_RETRY_BACKLOG_DAYS, csv_retry_backlog_of  # noqa: PLC0415
        _csvq = csv_retry_lines(read_csv_retry_queue(STATE), dt.datetime.now(dt.timezone.utc),
                                csv_retry_backlog_of, CSV_RETRY_BACKLOG_DAYS)
    except Exception as _qe:                                          # noqa: BLE001
        _csvq = [f"  csv retry queue: could not be read ({type(_qe).__name__}) - its size and age are unknown "
                 f"this morning; " + CSV_RETRY_DRAIN_NOT_RECORDED, ""]
    try:
        _csvq = _csvq + coverage_lines(STATE)
    except Exception as _ce:                                          # noqa: BLE001
        _csvq = _csvq + [f"  catalogue dates: could not be read ({type(_ce).__name__})", ""]
    try:
        _csvq = key_form_lines(rows, dt.datetime.now(dt.timezone.utc),
                               {e["source_id"] for e in (_entries or []) if e.get("live")}) + _csvq
    except Exception as _ke:                                          # noqa: BLE001
        _csvq = [f"  key form holds: could not be read ({type(_ke).__name__})", ""] + _csvq
    _csvq = _csvq + part_notes_lines(os.path.join(os.path.dirname(STATE), "part_notes.json"), dt.datetime.now(dt.timezone.utc))

    _seen, _paused_ids = {r[0] for r in rows}, set()
    # PAUSED ON PURPOSE: computed once, rendered in both bodies. Their state rows are frozen at the last run, so an
    # old "ok" must not count as current and an old error asks for nothing. An unreadable rule is SAID.
    try:
        from updater.health import paused_reason                      # noqa: PLC0415
        _paused = paused_lines(_entries, paused_reason)
        _paused_ids = {e["source_id"] for e in (_entries or []) if paused_reason(e)}
        rows = [r for r in rows if r[0] not in _paused_ids]
    except Exception as _pe:                                          # noqa: BLE001
        _paused = [f"  paused sources: could not be listed ({type(_pe).__name__})", ""]

    # An unreadable state file shows no row of any source and has its own sentence at the top.
    _never = never_run_line(_entries, _seen, _paused_ids) if state_err is None else ""

    # CSV DEBTS THAT A csv_ended CLAIM EXCUSES: computed once, rendered in both bodies.
    _ended = csv_ended_section(os.path.join(os.path.dirname(STATE), "health.json"),
                               dt.datetime.now(dt.timezone.utc), _entries)
    # PUBLISHED VALUES: stored numbers and zeros that became empty, and series without a number. Computed once, in both bodies.
    try:
        from updater.published_values import value_lines              # noqa: PLC0415
        _vc = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
        try:
            _values = value_lines(_vc, dt.datetime.now(dt.timezone.utc))
        finally:
            _vc.close()
        _values = ["  published values:"] + ["   " + x for x in _values] + [""] if _values else []
    except Exception as _ve:                                          # noqa: BLE001
        _values = [f"  published values: could not be read ({type(_ve).__name__}) - whether stored numbers became "
                   f"empty is unknown this morning", ""]
    # RELEASE CALENDARS: a calendar that cannot be used, a release that is not read. Shown with the lines above, in both bodies.
    try:
        from updater.release_calendar import calendar_lines          # noqa: PLC0415
        _cc = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
        try:
            _cal = calendar_lines(_cc, dt.datetime.now(dt.timezone.utc))
        finally:
            _cc.close()
        _values += ["  release calendars:"] + ["   " + x for x in _cal] + [""] if _cal else []
    except Exception as _ce:                                          # noqa: BLE001
        _values += [f"  release calendars: could not be read ({type(_ce).__name__}) - whether a release was missed is "
                    f"unknown this morning", ""]
    # QUIET UNITS that are not asked again before their regular date, each with its reason (updater/ask_again.py).
    try:
        from updater.ask_again import ask_again_lines                # noqa: PLC0415
        _qc = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
        try:
            _quiet = ask_again_lines(_qc, dt.datetime.now(dt.timezone.utc))
        finally:
            _qc.close()
        _values += ["  quiet units:"] + ["   " + x for x in _quiet] + [""] if _quiet else []
    except Exception as _qe:                                          # noqa: BLE001
        _values += [f"  quiet units: could not be read ({type(_qe).__name__}) - which units wait is unknown this "
                    f"morning", ""]

    ok = [r for r in rows if r[1] in ("ok", "no_change")]
    warn = [r for r in rows if r[1] in ("partial", "transient_fail")]
    bad = [r for r in rows if r[1] not in ("ok", "no_change", "partial", "transient_fail")]
    try:
        _queue = read_csv_retry_queue(STATE)
    except Exception:                                                 # noqa: BLE001 - the queue's own section says it
        _queue = None
    try:
        _dcrash = csv_drain_crash_lines(read_csv_drain_crashes(STATE), managed, _gated_ids(), _queue)
    except Exception as _de:                                          # noqa: BLE001
        _dcrash = [f"csv retry drain: the crash records could not be read ({type(_de).__name__}) - whether a drain "
                   f"crashed is unknown this morning"]
    # FALLBACK ROUTES and RESTING SOURCES: computed once, rendered in both bodies. Empty when no unit's newest run says
    # it. One read-only read of the runs history for both; an unreadable history is SAID, never an empty section. Each
    # section has its own try: a fault of one does not take the other out of the mail.
    _hist, _shown, _hist_err = [], set(), None
    try:
        from updater.health import read_runs_readonly as _read_runs  # noqa: PLC0415
        _fc = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)      # the units unit_state still has
        try:
            _pairs = {(s, u) for s, u in _fc.execute("SELECT source_id, unit_id FROM unit_state")}
        finally:
            _fc.close()
        _ids = {r[0] for r in rows}
        _shown, _hist = {p for p in _pairs if p[0] in _ids}, _read_runs(STATE)
    except Exception as _he:                                          # noqa: BLE001
        _hist_err = _he
    try:
        if _hist_err:
            raise _hist_err
        from updater.notes import REST_NOTE                           # noqa: PLC0415
        _rest = rest_lines(_hist, _shown, REST_NOTE)
    except Exception as _re_:                                         # noqa: BLE001
        _rest = [f"  resting sources: could not be read ({type(_re_).__name__}) - whether a source rests is "
                 f"unknown this morning", ""]
    try:
        if _hist_err:
            raise _hist_err
        from updater.notes import LEFT_NOTE                           # noqa: PLC0415
        _left = left_file_lines(_hist, _shown, LEFT_NOTE)
    except Exception as _le:                                          # noqa: BLE001
        _left = [f"  left files: could not be read ({type(_le).__name__}) - whether working files wait for a person "
                 f"is unknown this morning", ""]
    try:
        if _hist_err:
            raise _hist_err
        _noconn = no_connection_lines(_hist, _shown)
    except Exception as _nc:                                          # noqa: BLE001
        _noconn = [f"  no connection to the publisher: could not be read ({type(_nc).__name__}) - unknown this "
                   f"morning", ""]
    try:
        if _hist_err:
            raise _hist_err
        from updater.notes import STOPPED_NOTE                        # noqa: PLC0415
        _rest = _rest + stopped_lines(_hist, _shown, STOPPED_NOTE)
    except Exception as _se:                                          # noqa: BLE001
        _rest = _rest + [f"  tables that stopped at the publisher: could not be read ({type(_se).__name__})", ""]
    try:
        if _hist_err:
            raise _hist_err
        from updater.notes import FALLBACK_USED_NOTE, NOT_WHOLE_NOTE, TABLES_GONE_NOTE  # noqa: PLC0415
        _fbroute = fallback_route_lines(_hist, _shown, FALLBACK_USED_NOTE)
        _fbroute += tables_gone_lines(_hist, _shown, TABLES_GONE_NOTE, dt.datetime.now(dt.timezone.utc))
        _fbroute += fallback_route_lines(_hist, _shown, NOT_WHOLE_NOTE, head=NOT_WHOLE_HEAD, width=600)
    except Exception as _fe:                                          # noqa: BLE001
        _fbroute = [f"  fallback routes: could not be read ({type(_fe).__name__}) - whether a unit ran on a "
                    f"fallback route is unknown this morning", ""]
    try:
        if _hist_err:
            raise _hist_err
        from updater.notes import NEW_FILES_NOTE                      # noqa: PLC0415
        _newf = rest_lines(_hist, _shown, NEW_FILES_NOTE, NEW_FILES_HEAD, 400)
    except Exception as _nf:                                          # noqa: BLE001
        _newf = [f"  new files: could not be read ({type(_nf).__name__}) - how many wait is unknown this morning", ""]

    # NOT IN THE LIVE TIER -> CANNOT IMPROVE. updater-daily.yml sets AQUEDUCT_LIVE_ONLY=1 and
    # orchestrate.py:1536 honours it, so a non-live source is never executed by the daily run and
    # its status is frozen. Measured 2026-09-03: attention rows included such sources (bls,
    # census, imf_imts_direct, istat and oecd among them) in a list whose whole
    # purpose is to say what needs doing. Same shape as the unmanaged leftovers above, one layer
    # in: those had no registry entry, these have one and are simply not live.
    #
    # `bool(e.get("live", False))` is the EXACT expression registry.py:79 and health.py:507 use,
    # so an absent flag means not-live here too. Four of the seven have no `live` key at all, and
    # a second interpretation of the same field is how R676 and R685 happened.
    dormant = []
    if _entries is not None:
        _live_ids = live_source_ids(_entries)
        dormant = [r for r in warn + bad if r[0] not in _live_ids]
        warn = [r for r in warn if r[0] in _live_ids]
        bad = [r for r in bad if r[0] in _live_ids]

    _damage = store_damage_lines(warn + bad)
    try:
        from updater.unrecorded import mail_lines                     # noqa: PLC0415
        _unbooked, _unread = mail_lines(STATE)
        _damage, _csvq = _damage + _unbooked, _unread + _csvq
    except Exception as _ue:                                          # noqa: BLE001
        _csvq = [f"  notes of passes that ended early: could not be read ({type(_ue).__name__})", ""] + _csvq
    _audit_red, _audit = store_audit_lines(_beat, dt.datetime.now(dt.timezone.utc), managed, _gated_ids(), selfhost is not None)
    _damage = _damage + _audit_red
    # a pass that did not run, or a check that did not answer, is never "OK" (after T0 nothing else would say it)
    own_rows = backup_rows + baci_attention_rows(selfhost) + limit_rows
    healthy = (run_status.lower() == "success" and not bad and state_err is None and not own_rows and not _damage and not _vword
               and not _changed_red
               and not any("ATTENTION" in l for l in _machine))

    feed = "https://econdl-api.elkassabgi.workers.dev/v1/last-updates"
    runlog = f"https://github.com/elkassabgi/econdatalibrary/actions/runs/{run_id}"
    # who executes the live tier, in the words of the two bodies
    never_run = ("the daily run does not execute them (AQUEDUCT_LIVE_ONLY)" if selfhost is None
                 else "the passes do not execute them")
    gus_from = ("from the workstation beat; this runner has no first-pass store" if selfhost is None
                else "from the guard beat; the first-pass store could not be read")

    def late_mark(source_id, ts) -> str:
        """' LATE', with the route when it is not the default, else ''.

        The route is the diagnosis more often than the source is: every late source measured on
        2026-09-03 was on the local route, whose full sweep is ~17.7 days (R683), and `eia` is
        declared DAILY. "eia LATE" alone sends the reader to eia; "eia LATE(local)" sends them
        to the thing that is actually wrong.
        """
        return late_label(cadence.get(source_id, ""), route.get(source_id, "any"), ts,
                          _dt.datetime.now(_dt.timezone.utc))

    def tried_age(ts) -> str:
        """How long ago we last ATTEMPTED this source, as a short human string.

        Without it a 16-day-old error reads exactly like this morning's. eurostat's row on
        2026-09-03 described a re-key migration that had completed two days earlier - a fossil,
        indistinguishable in the email from a live failure.
        """
        if not ts:
            return "never"
        try:
            t = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
            if t.tzinfo is None:
                t = t.replace(tzinfo=_dt.timezone.utc)
        except Exception:                                             # noqa: BLE001
            return "?"
        h = (_dt.datetime.now(_dt.timezone.utc) - t).total_seconds() / 3600.0
        if h < 0:
            return "?"
        if h < 36:
            return f"{h:.0f}h ago"
        return f"{h / 24:.0f}d ago"

    # TWO LISTS, NO ROW DROPPED (is_in_progress above holds the rule). `warn` stays the whole set.
    _now = _dt.datetime.now(_dt.timezone.utc)
    if selfhost is None:
        rotating, verdict_time, calm_off = gate_rotating(os.path.join(os.path.dirname(STATE), "health.json"), _now)
    else:
        rotating, verdict_time, calm_off = gate_rotating(
            os.path.join(os.path.dirname(STATE), "health.json"), _now, judged_all=True,
            not_before=_utc(selfhost.get("started")) or _now)
    clock = retry_clock()
    if clock is None and not calm_off:
        calm_off = "the scheduler's retry clock could not be loaded"
    _not_calm = {r[0] for r in warn
                 if _DAMAGE_WORDS in str(r[4] or "")
                 or not is_in_progress(r[0], r[1], late_mark(r[0], r[5]), r[5], cadence.get(r[0], ""),
                                       rotating, verdict_time, clock, _now)}
    progress = [r for r in warn if r[0] not in _not_calm]
    # COMPUTED ONCE, rendered in BOTH bodies: the calm list is off when the gate's verdict cannot be used.
    gate_note = (f"The in-progress list is off: {calm_off}. Every such row stands under Needs attention."
                 ) if calm_off else ""
    attention = [r for r in warn if r not in progress]
    # COMPUTED ONCE, rendered in BOTH bodies, at the top of the first list: a health gate that is red or gave no answer
    # (after T0 only). Its sources count as "need attention"; its own row does not.
    _by_run = {r[0] for r in attention + bad}
    gate_rows = gate_attention_rows(selfhost, os.path.join(os.path.dirname(STATE), "health.json"), _now,
                                    _by_run | {r[0] for r in limit_rows})
    n_attention = (len(attention) + max(0, len(gate_rows) - 1) + len(own_rows)
                   - sum(r[0] in _by_run for r in limit_rows))                      # a source counts once
    gate_rows = gate_rows + own_rows           # one block of rows in both bodies: what no source's last run says
    # COMPUTED ONCE, rendered in BOTH bodies (state_not_saved_note above holds the rule).
    not_saved = state_not_saved_note(os.environ.get("PULL_STATE_OUTCOME"), os.environ.get("PUSH_STATE_OUTCOME"),
                                     os.environ.get("PUSH_STATE_REFUSED"))
    if state_err is not None:
        not_saved = [f"The run record (state.db) could not be read ({type(state_err).__name__}): no source row "
                     f"is shown this morning."] + list(not_saved)
    subject = (f"econdatalibrary daily: OK — {len(ok)} sources current"
               if healthy else
               f"econdatalibrary daily: ATTENTION — run={run_status}, {len(bad)} failed, "
               f"{n_attention} need attention, {len(progress)} in progress")
    if _vword:
        subject = f"{_vword} · " + subject
    subject = _stuck_prefix + subject          # "K stuck (N new) · ..." when the stuck alarm has a line

    def stuck_mark(source_id) -> str:
        n = _smarks.get(source_id)
        return f" STUCKx{n}" if n else ""

    # Ordering, not filtering. Measured 2026-09-03: 20 of 37 attention rows were permanent by
    # construction — a subset declaration or a budget window away from clearable — and a list
    # that is always that long cannot distinguish a new problem from the standing one. Rows are
    # sorted and given a reason; NONE is dropped, because a misclassification would otherwise
    # bury the row it misjudged, and this is a regex over error text, not an oracle.
    # kind_of is module-level (above main) so a test can call it (review AR-477 r5 F3).

    # ---- plain-text fallback (some clients / previews) ----
    lines = [f"Run {run_id}: {run_status}"]
    if _stuck:                                  # FIRST, directly after the run line (never empty: see above)
        lines += _stuck + [""]
    lines += _vcheck + [""] + _changed + [""]
    lines += [f"{len(ok)} ok/no_change · {n_attention} need attention · {len(progress)} in progress · "
              f"{len(bad)} failed", ""]
    if not_saved:
        lines += ["  " + s for s in not_saved]
        lines.append("")
    if _machine:
        lines += ["  passes and checks on the workstation (times in UTC):"] + _machine
    if gate_rows:
        lines += [f"  !! {g[0]:20} {'CHECK':8} {g[1]:15} {g[3][:200]}" for g in gate_rows]
    for r in sorted(attention + bad, key=lambda x: (kind_of(x[4])[0], x[0])):
        lines.append(f"  !! {r[0]:20} {kind_of(r[4])[1]:8} {r[1]:15} tried={tried_age(r[5]):>8}{late_mark(r[0], r[5]):<13}{stuck_mark(r[0])}  err={str(r[4] or '')[:72]}")
    if gate_rows or attention or bad:
        lines.append("")
    if _damage:
        lines += ["  !! " + s for s in _damage] + [""]
    if _dcrash:                                 # directly below the attention rows
        lines += ["  " + s for s in _dcrash] + [""]
    if _never:
        lines += ["  !! " + _never, ""]
    if progress:
        lines.append("  in progress (normal) - too large for one run; in its last run each attempted a part "
                     "of its work, nothing failed, and the health check found nothing else wrong (apart from a "
                     "csv retry backlog, which the csv retry queue section shows):")
        for r in sorted(progress, key=lambda x: x[0]):
            lines.append(f"  .. {r[0]:20} tried={tried_age(r[5]):>8}  {str(r[4] or '')[:90]}")
        lines.append("")
    if gate_note:
        lines.append("  " + gate_note)
        lines.append("")
    if orphans:
        lines.append(f"  ({len(orphans)} unmanaged leftover state row(s), excluded from the "
                     f"counts above — no registry entry, so they never re-run: "
                     f"{_orphan_text(orphan_named, orphan_withheld)})")
        lines.append("")
    if dormant:
        lines.append(f"  ({len(dormant)} source(s) not in the live tier, excluded from the "
                     f"counts above — {never_run}, so their status cannot change: "
                     f"{', '.join(sorted(r[0] for r in dormant))})")
        lines.append("")

    # FIRST-PASS CRAWLERS. These have no unit_state row and appeared NOWHERE in this email until
    # 2026-09-03, when gus_dbw sat stalled for two hours on upstream connection resets and was
    # found only by accident. They are not small: gus_dbw's completed backfill is 1,237,900,173
    # observations. FIRSTPASS_DIRS is imported, never copied — a second copy of one list is
    # R676's shape and drifts the first time a crawler is added.
    if fp:
        if True:
            lines.append("  first-pass crawlers (no unit_state row — invisible to the gate):")
            for name, age_h, newest in fp:
                mark = "  STALE" if age_h > FIRSTPASS_STALE_HOURS else ""
                lines.append(f"     {name:12} last wrote {age_h:5.1f}h ago "
                             f"({newest[:34]}){mark}")
            lines += _gpub
            lines.append("")
    elif _gpub:
        lines.append(f"  gus_dbw and cbs_nl ({gus_from}):")
        lines += _gpub
        lines.append("")
    lines += _paused
    lines += _giant
    lines += _nodata
    lines += _csvq
    if _ended:                                  # the text body
        lines += _ended
    lines += _values
    # PUBLISHER NOTICES (2026-11-05): what the workstation's watcher found that is ending or changing.
    _notices = notices_lines(_beat, dt.datetime.now(dt.timezone.utc))
    lines += _notices
    # RELEASE WATCH (2026-11-19): the counter, and a line only for NEW / MOVED / could not check / LATE / stale
    if _release:
        lines += _release
    # LAUNCHER WATCHDOG (2026-11-12): the same beat, its GAVE-UP / CANNOT TELL / stale-look / pinned-hash lines
    _lwatch = launcher_watchdog_lines(_beat, dt.datetime.now(dt.timezone.utc))
    lines += _lwatch
    # LISTS OF THE PUBLISHERS (2026-12-24): tables that they have and we do not, and how old each list is
    _lists = list_renewal_lines(_beat, dt.datetime.now(dt.timezone.utc))
    lines += _lists + _audit
    if _fbroute:
        lines += _fbroute
    lines += _noconn                            # [] when every publisher takes the connection
    lines += _rest                              # [] when nothing rests
    lines += _newf                              # [] when no new file waits
    lines += _left                              # [] when no file waits
    for r in ok:
        # A "data through" frontier far in the future is a legitimate projection
        # horizon (e.g. official multi-year forecasts that
        # extend ~10y out), NOT a data bug. Flag it so a projection is never mistaken
        # for a stale/garbled date in the digest.
        _proj = ""
        try:
            _d = dt.date.fromisoformat(str(r[2])[:10]) if r[2] else None
            if _d and (_d - dt.date.today()).days > 366:
                _proj = " (incl. forecast/projection horizon)"
        except (ValueError, TypeError):
            _proj = ""
        lines.append(f"     {r[0]:20} {r[1]:15} data through {r[2] or '—'}{_proj}")
    lines += ["", f"Live freshness feed: {feed}",
              f"Run log: {runlog}" if selfhost is None else "Run logs: logs/daily_gate_*.log on the workstation"]
    body = chr(10).join(lines)

    # ---- HTML (the real email) ----
    import html as H
    def esc(x): return H.escape(str(x if x is not None else "—"))
    ink, gold = "#0b1220", "#c9a961"
    green, amber, red, grey = "#15803d", "#b45309", "#b91c1c", "#6b7280"

    def chip(n, label, color):
        return (f'<td style="padding:10px 16px;background:#fff;border:1px solid #e5e7eb;'
                f'border-radius:10px;text-align:center;">'
                f'<div style="font-size:22px;font-weight:700;color:{color};'
                f'font-family:Georgia,serif;">{n}</div>'
                f'<div style="font-size:11px;color:{grey};text-transform:uppercase;'
                f'letter-spacing:.05em;">{label}</div></td>')

    # THE SAME THREE SECTIONS AS THE TEXT BODY. They were text-only until 2026-09-03, which
    # meant the reader of the actual email never saw them.
    def _note(text):
        return (f'<div style="margin:8px 0;padding:8px 11px;background:#f9fafb;'
                f'border-left:3px solid {grey};border-radius:4px;font-size:12px;'
                f'color:{grey};line-height:1.5;">{text}</div>')

    # The same sentences as the text body, at the top of the report: above the counts.
    def warn_box(said, edge=None) -> str:
        return (f'<div style="margin:0 0 14px;padding:10px 12px;background:#fffbeb;'
                f'border:1px solid #fde68a;border-left:4px solid {edge or amber};border-radius:6px;'
                f'font-size:13.5px;color:#111827;line-height:1.55;">'
                + "<br>".join(esc(s) for s in said) + "</div>")

    not_saved_html = ""
    if not_saved:
        not_saved_html = warn_box(not_saved)
    if _damage:
        not_saved_html += warn_box(_damage, red)
    if _dcrash:                                 # its own box, above the counts too
        not_saved_html += warn_box(_dcrash)

    # the same lines as the text body; it stands above the lists, because a pass that did not run explains them
    machine_html = ""
    if _machine:
        machine_html = ("<h3 style='font-family:Georgia,serif;font-size:15px;margin:6px 0 6px;'>Passes and checks on "
                        "the workstation (times in UTC)</h3><pre style='margin:0 0 12px;padding:8px 11px;background:"
                        "#f9fafb;border:1px solid #e5e7eb;border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                        + chr(10).join(f"<b style='color:{red};'>{esc(l.strip())}</b>" if "ATTENTION" in l
                                       else esc(l.strip()) for l in _machine if l.strip()) + "</pre>")

    notes_html = ""
    if _never:
        notes_html += _note(f"<b style='color:{amber};'>{esc(_never)}</b>")
    if orphans:
        notes_html += _note(
            f"<b>{len(orphans)}</b> unmanaged leftover state row(s), excluded from the counts "
            f"above — no registry entry, so they never re-run: "
            f"{esc(_orphan_text(orphan_named, orphan_withheld))}")
    if dormant:
        notes_html += _note(
            f"<b>{len(dormant)}</b> source(s) not in the live tier, excluded from the counts "
            f"above — {never_run}, so their status "
            f"cannot change: {esc(', '.join(sorted(r[0] for r in dormant)))}")
    if fp:
        _rows = ""
        for _name, _age, _newest in fp:
            _stale = _age > FIRSTPASS_STALE_HOURS
            _rows += (f'<tr><td style="padding:3px 10px 3px 0;">{esc(_name)}</td>'
                      f'<td style="padding:3px 10px 3px 0;color:{red if _stale else grey};'
                      f'font-weight:{"700" if _stale else "400"};">{_age:.1f}h ago'
                      f'{" — STALE" if _stale else ""}</td>'
                      f'<td style="padding:3px 0;color:{grey};">{esc(_newest)}</td></tr>')
        notes_html += _note(
            "<b>first-pass crawlers</b> — no unit_state row, so they are invisible to the health "
            f"gate:<table role='presentation' style='margin-top:5px;font-size:12px;'>{_rows}"
            "</table>" + "".join(
                (f"<b style='color:{amber};'>{esc(l.strip())}</b><br>" if "ATTENTION" in l
                 else f"{esc(l.strip())}<br>") for l in _gpub))
    elif _gpub:
        notes_html += _note(
            f"<b>gus_dbw and cbs_nl</b> — {gus_from}:<br>" + "".join(
                (f"<b style='color:{amber};'>{esc(l.strip())}</b><br>" if "ATTENTION" in l
                 else f"{esc(l.strip())}<br>") for l in _gpub))
    if _paused:
        notes_html += _note("<b>paused on purpose</b><br>" + "<br>".join(
            esc(l.strip()) for l in _paused if l.strip()))
    if _giant:
        notes_html += _note("<b>giant units</b><br>" + "<br>".join(
            f"<b style='color:{red if '(RED)' in l else amber};'>{esc(l.strip())}</b>"
            if "(RED)" in l or "ATTENTION" in l else esc(l.strip()) for l in _giant if l.strip()))
    if _ended:                                  # the HTML body
        notes_html += _note("<br>".join(esc(l.strip()) for l in _ended if l.strip()))
    if _nodata:                                 # the same lines as the text body
        notes_html += _note("<br>".join(f"<b style='color:{amber};'>{esc(l.strip())}</b>" for l in _nodata if l.strip()))
    if _csvq:
        notes_html += _note("<b>csv retry queue</b><pre style='margin:4px 0 0;font-size:11.5px;white-space:pre-wrap;'>"
                            + "\n".join(
                                f"<b style='color:{amber};'>{esc(l.rstrip())}</b>" if "(ATTENTION)" in l
                                else esc(l.rstrip()) for l in _csvq if l.strip()) + "</pre>")
    if _values:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _values if l.strip()))
    if _fbroute:                                # the same lines as the text body
        notes_html += _note("<br>".join(esc(l.strip()) for l in _fbroute if l.strip()))
    if _noconn:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _noconn if l.strip()))
    if _lists:                                  # the same lines as the text body
        notes_html += _note("<br>".join(f"<b style='color:{red};'>{esc(l.strip())}</b>" if "(ATTENTION)" in l
                                        else esc(l.strip()) for l in _lists if l.strip()))
    if _audit:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _audit if l.strip()))
    if _rest:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _rest if l.strip()))
    if _newf:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _newf if l.strip()))
    if _left:
        notes_html += _note("<br>".join(esc(l.strip()) for l in _left if l.strip()))

    progress_html = ""
    if progress:
        _prows = ""
        for r in sorted(progress, key=lambda x: x[0]):
            _prows += (
                f'<tr><td style="padding:6px 10px;border-top:1px solid #e5e7eb;'
                f'font-family:Consolas,monospace;font-size:13px;"><b>{esc(r[0])}</b></td>'
                f'<td style="padding:6px 10px;border-top:1px solid #e5e7eb;'
                f'font-family:Consolas,monospace;font-size:13px;">{esc(r[2])}</td>'
                f'<td style="padding:6px 10px;border-top:1px solid #e5e7eb;color:{grey};'
                f'font-family:Consolas,monospace;font-size:13px;">{esc(tried_age(r[5]))}</td>'
                f'<td style="padding:6px 10px;border-top:1px solid #e5e7eb;color:{grey};'
                f'font-size:12px;">{esc(str(r[4] or "")[:110])}</td></tr>')
        _th = (f"<th align='left' style='padding:6px 10px;font-size:11px;color:{grey};"
               "text-transform:uppercase;'>")
        progress_html = (
            f"<h3 style='font-family:Georgia,serif;font-size:15px;margin:18px 0 2px;color:{ink};'>"
            f"In progress (normal) ({len(progress)})</h3>"
            f"<div style='font-size:12px;color:{grey};margin:0 0 6px;'>Too large for one run. In its last "
            "run (see Last tried) each attempted a part of its work, nothing failed, and the health check "
            "found nothing else wrong (apart from a csv retry backlog, which the csv retry queue note shows). "
            "The rest waits for later runs.</div>"
            "<table role='presentation' width='100%' style='border-collapse:collapse;background:#f9fafb;"
            "border:1px solid #e5e7eb;border-radius:8px;'><tr>"
            f"{_th}Source</th>{_th}Data through</th>{_th}Last tried</th>{_th}Detail</th></tr>"
            f"{_prows}</table>")

    if gate_note:
        progress_html = (f"<div style='font-size:12px;color:{red};margin:14px 0 6px;'>"
                         f"{esc(gate_note)}</div>")
    attention_rows = ""
    if gate_rows:                               # the same rows as the text body, first in the first list
        for _g in gate_rows:
            attention_rows += (
                "<tr>" + "".join(
                    f'<td style="padding:7px 10px;border-top:1px solid #e5e7eb;font-size:13px;{_st}">{esc(_v)}</td>'
                    for _v, _st in ((_g[0], "font-weight:700;"), (_g[1], f"color:{red};font-weight:600;"), (_g[2], ""),
                                    ("check", f"color:{grey};"), (_g[3][:200], f"color:{grey};"))) + "</tr>")
    for r in sorted(attention + bad, key=lambda x: (kind_of(x[4])[0], x[0])):
        color = red if r in bad else amber
        attention_rows += (
            f'<tr><td style="padding:7px 10px;border-top:1px solid #e5e7eb;'
            f'font-family:Consolas,monospace;font-size:13px;"><b>{esc(r[0])}</b></td>'
            f'<td style="padding:7px 10px;border-top:1px solid #e5e7eb;color:{color};'
            f'font-weight:600;font-size:13px;">{esc(r[1])}</td>'
            f'<td style="padding:7px 10px;border-top:1px solid #e5e7eb;'
            f'font-family:Consolas,monospace;font-size:13px;">{esc(r[2])}</td>'
            f'<td style="padding:7px 10px;border-top:1px solid #e5e7eb;color:{grey};'
            f'font-family:Consolas,monospace;font-size:13px;">{esc(tried_age(r[5]) + late_mark(r[0], r[5]) + stuck_mark(r[0]))}</td>'
            f'<td style="padding:7px 10px;border-top:1px solid #e5e7eb;color:{grey};'
            f'font-size:12px;">{esc(str(r[4] or "")[:110])}</td></tr>')

    # The same lines as the text body, in the same section style: one place builds the words.
    notices_html = ""
    if _notices:
        notices_html = ("<h3 style='font-family:Georgia,serif;font-size:15px;margin:14px 0 6px;'>Publisher notices</h3>"
                        "<pre style='margin:0;padding:8px 11px;background:#f9fafb;border:1px solid #e5e7eb;"
                        "border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                        + esc(chr(10).join(l for l in _notices if l)) + "</pre>")
    if _release:
        notices_html += ("<h3 style='font-family:Georgia,serif;font-size:15px;margin:14px 0 6px;'>Release watch</h3>"
                         "<pre style='margin:0;padding:8px 11px;background:#f9fafb;border:1px solid #e5e7eb;"
                         "border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                         + esc(chr(10).join(l.strip() for l in _release if l.strip())) + "</pre>")
    if _lwatch:
        notices_html += ("<h3 style='font-family:Georgia,serif;font-size:15px;margin:14px 0 6px;'>Launcher watchdog</h3>"
                         "<pre style='margin:0;padding:8px 11px;background:#f9fafb;border:1px solid #e5e7eb;"
                         "border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                         + esc(chr(10).join(l for l in _lwatch if l)) + "</pre>")

    current_rows = ""
    for r in ok:
        st_color = green if r[1] == "ok" else grey
        current_rows += (
            f'<tr><td style="padding:5px 10px;border-top:1px solid #f3f4f6;'
            f'font-family:Consolas,monospace;font-size:12.5px;">{esc(r[0])}</td>'
            f'<td style="padding:5px 10px;border-top:1px solid #f3f4f6;color:{st_color};'
            f'font-size:12.5px;">{esc(r[1])}</td>'
            f'<td style="padding:5px 10px;border-top:1px solid #f3f4f6;'
            f'font-family:Consolas,monospace;font-size:12.5px;">{esc(r[2])}</td></tr>')

    # THE STUCK SECTION, the same lines as the text body, directly after the header chips.
    stuck_html = ""
    if _stuck:
        stuck_html = (f"<h3 style='font-family:Georgia,serif;font-size:15px;margin:6px 0 6px;color:{red};'>"
                      f"{esc(_stuck[0])}</h3>"
                      "<pre style='margin:0 0 12px;padding:8px 11px;background:#fef2f2;border:1px solid #fecaca;"
                      "border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                      + esc(chr(10).join(l.strip() for l in _stuck[1:] if l.strip())) + "</pre>")

    values_html = ("<pre style='margin:0 0 12px;padding:8px 11px;background:"
                   + ("#f0fdf4;border:1px solid #bbf7d0" if not _vword else "#fef2f2;border:1px solid #fecaca")
                   + ";border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                   + esc(chr(10).join(_vcheck)) + "</pre>"
                   + "<pre style='margin:0 0 12px;padding:8px 11px;background:"
                   + ("#fef2f2;border:1px solid #fecaca" if _changed_red else "#f8fafc;border:1px solid #e2e8f0")
                   + ";border-radius:8px;font-size:12px;white-space:pre-wrap;'>"
                   + esc(chr(10).join(_changed)) + "</pre>")

    banner_color = green if healthy else red
    banner_word = "All systems normal" if healthy else "Needs attention"
    runlog_html = (f'<a href="{runlog}" style="color:#1d4ed8;">Run log</a>' if selfhost is None
                   else "Run logs: logs/daily_gate_*.log on the workstation")
    html_doc = f"""<!doctype html><html><body style="margin:0;padding:0;background:#f4f5f7;">
<div style="max-width:680px;margin:0 auto;padding:18px;font-family:-apple-system,'Segoe UI',Roboto,Arial,sans-serif;color:#111827;">
  <div style="background:{ink};border-radius:12px 12px 0 0;padding:18px 22px;">
    <div style="color:{gold};font-size:11px;text-transform:uppercase;letter-spacing:.14em;">ElkassabgiData</div>
    <div style="color:#fff;font-family:Georgia,serif;font-size:20px;margin-top:2px;">Econ Data Library — daily report</div>
  </div>
  <div style="background:{banner_color};color:#fff;padding:8px 22px;font-size:13px;font-weight:600;">
    {banner_word} · run {esc(run_id)} · {esc(run_status)}
  </div>
  <div style="background:#fff;border:1px solid #e5e7eb;border-top:none;border-radius:0 0 12px 12px;padding:20px 22px;">
    {not_saved_html}
    <table role="presentation" cellspacing="8" style="border-collapse:separate;margin:0 auto 14px;"><tr>
      {chip(len(ok), "current", green)}{chip(len(progress), "in progress", grey)}{chip(n_attention, "need attention", amber)}{chip(len(bad), "failed", red)}
    </tr></table>
    {machine_html}
    {stuck_html}
    {values_html}
    {"<h3 style='font-family:Georgia,serif;font-size:15px;margin:14px 0 6px;color:" + red + ";'>Needs attention</h3><table role='presentation' width='100%' style='border-collapse:collapse;background:#fffbeb;border:1px solid #fde68a;border-radius:8px;'><tr><th align='left' style='padding:7px 10px;font-size:11px;color:" + grey + ";text-transform:uppercase;'>Source</th><th align='left' style='padding:7px 10px;font-size:11px;color:" + grey + ";text-transform:uppercase;'>Status</th><th align='left' style='padding:7px 10px;font-size:11px;color:" + grey + ";text-transform:uppercase;'>Data through</th><th align='left' style='padding:7px 10px;font-size:11px;color:" + grey + ";text-transform:uppercase;'>Last tried</th><th align='left' style='padding:7px 10px;font-size:11px;color:" + grey + ";text-transform:uppercase;'>Detail</th></tr>" + attention_rows + "</table>" if (gate_rows or attention or bad) else ""}
    {progress_html}
    {notes_html}
    {notices_html}
    <h3 style="font-family:Georgia,serif;font-size:15px;margin:18px 0 6px;">Current sources ({len(ok)})</h3>
    <table role="presentation" width="100%" style="border-collapse:collapse;">
      <tr><th align="left" style="padding:5px 10px;font-size:11px;color:{grey};text-transform:uppercase;">Source</th>
          <th align="left" style="padding:5px 10px;font-size:11px;color:{grey};text-transform:uppercase;">Status</th>
          <th align="left" style="padding:5px 10px;font-size:11px;color:{grey};text-transform:uppercase;">Data through</th></tr>
      {current_rows}
    </table>
    <p style="margin:18px 0 0;font-size:12.5px;color:{grey};line-height:1.6;">
      <a href="{feed}" style="color:#1d4ed8;">Live freshness feed</a> ·
      {runlog_html}<br>
      Dates only advance when observations were actually fetched — far-future dates are
      legitimate forecast datasets (e.g. WEO projections). Failures show here until fixed, never hidden.
    </p>
  </div>
</div>
</body></html>"""

    # INSPECT THE REAL EMAIL WITHOUT SENDING IT. On 2026-09-03 three sections shipped into the
    # text body alone — the orphan list, the non-live list and the first-pass crawlers — and no
    # one would have seen any of them, because the text body is the fallback almost no client
    # renders. There was no way to look: without an API key this script prints the TEXT and drops
    # the HTML. This runs before the send decision, so it works with no key present.
    _html_out = os.environ.get("AQUEDUCT_DIGEST_HTML_OUT")
    if _html_out:
        with open(_html_out, "w", encoding="utf-8") as _fh:
            _fh.write(html_doc)
        print(f"[digest] html written to {_html_out} ({len(html_doc):,} bytes)", flush=True)


    print(f"[digest] {subject}\n{body}\n", flush=True)
    # Cloudflare Email Service first, Resend as before when it is not configured or refuses
    # (core/status_mail.py). An email failure must not flip a green run red: the run's status is
    # governed by the health gate, and GitHub's red-run notice needs no secret.
    _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _root not in sys.path:
        sys.path.insert(0, _root)        # this module also runs as a script, not only as a package
    try:
        from core.status_mail import send_status_mail
    except Exception as e:  # noqa: BLE001 - a mail fault must not flip the run
        print(f"[digest] email FAILED: cannot load the mail module ({type(e).__name__})", flush=True)
        return None if selfhost is None else "failed"
    path = send_status_mail(subject, body, html_doc, sender=FROM, to=TO,
                            user_agent="econdatalibrary-digest/1.0",
                            log=lambda m: print(f"[digest] {m}", flush=True))
    if path in ("skipped", "failed"):
        print(f"[digest] email {path.upper()} (run status is still governed by the health gate, "
              f"not the email)", flush=True)
    return None if selfhost is None else path          # None: the workflow step's exit code stays 0


if __name__ == "__main__":
    sys.exit(main())
