"""After T0: what the daily mail says about the workstation's own runs (T0 plan B39, condition C10).

THE ONE TABLE of the names shared by the launcher (tools/run_local_heavy.ps1, the WRITER of the pass records), the
guard beat (tools/guard_heartbeat.py) and the daily mail (the READER). A name changes here, once.
tests/test_desktop_passes.py ties the two literals of run_daily_gate.ps1 to it.

Standard library only: this feeds a mail that must go out on a bad morning too (R1898).
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGS = os.path.join(ROOT, "logs")

# pass -> (its record in logs/, the words of the mail, the hours after which its last good end is a fault to name)
PASSES = {
    "small": ("desktop_pass_small.last.json", "small pass (daily sources)", 30.0),
    "big": ("desktop_pass_big.last.json", "big pass (large sources, at night)", 54.0),
}
# The second turn of the daily sources (D4). It has no limit of its own: only a turn that is on record is judged.
SECOND = ("desktop_pass_second.last.json", "small pass, second turn", float("inf"))
# the record's fields: day, started, ended, done, end, good, rc, advanced, stopped, not_reached, later, last_ok_ended, and
# unrecorded = the source whose stop could not be written into the state store: this mail is then the only list of it.
# `good` is the WRITER's verdict on the ended pass, and the reader does not judge a second time from rc (review round 6).
# The reader does say what a code that is not 0 means (_exit_text), beside the verdict.
# D1, a pass that ended because nothing was due is good; D3, a pass stopped by its clock WITH progress is good.
# `end` says which: one of END_WORDS. `later` = ids left for the second turn of the same day (D4): not missing.
END_WORDS = {"done": "finished", "nothing_due": "nothing was due", "clock": "stopped by the clock, the rest waits",
             "failed": "failed"}
BEAT_PASSES = "desktop_passes"                       # beat: {"small": record, "big": record, ...}
BEAT_PROBLEM = "desktop_pass_{}_problem"             # beat: text or null, one per pass
BEAT_STARVED = "desktop_pass_starved_problem"        # beat: daily sources 2 days without a try, or without a finished run
BEAT_UNFINISHED = "desktop_pass_big_unfinished"      # beat: ids of big sources not finished after 3 nights
BEAT_REFUSED = "desktop_pass_big_refused"            # beat: ids of big sources the start gate refused for 3 nights (D5)
BEAT_NEVER_FINISH = "desktop_pass_never_finish"      # beat: ids whose last 3 runs were all cut before they ended
MAX_IDS = 8

# THE CATALOGUE THAT USERS SEE (T0 plan B42, section (i)8). Two files of other programs, and one beat field:
SWAP_RECORD = "catalogue_swap.last.json"             # the nightly swap runner's record in logs/
COUNT_RECORD = "catalogue_count.last.json"           # {utc, series, pass}: written by a pass at its end, under its own lock (W5)
BEAT_SWAP = "catalogue_swap"                         # beat: guard_heartbeat._catalogue_swap_beat
# ONE MISSED NIGHT, said by the mail. A swap ends between 23:30 and about 05:36 Chicago and the mail goes between 06:00 and
# 24:00, so without a missed night the last good swap is at most about 24.5 h old, and with one it is seldom under 25 h.
SWAP_LATE_H = 25.0
SWAP_RED_H = 54.0                                    # two missed nights: the beat's verdict turns red


def _utc(v):
    try:
        t = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def read_record(which: str, logs: str | None = None):
    """The pass's own record (read_json)."""
    return read_json((SECOND if which == "second" else PASSES[which])[0], logs)


def read_json(name: str, logs: str | None = None):
    """A record in logs/. None = no file; {"unreadable": why} is said, never read as "no pass"."""
    try:
        with open(os.path.join(logs or LOGS, name), encoding="utf-8-sig") as fh:
            rec = json.load(fh)
    except FileNotFoundError:
        return None
    except Exception as e:                                            # noqa: BLE001
        return {"unreadable": type(e).__name__}
    return rec if isinstance(rec, dict) else {"unreadable": "not a JSON object"}


def _ids(ids, split) -> str:
    """'none', or the count and at most MAX_IDS names. `split` is send_digest._split_withheld: an id that may not be
    named is only counted."""
    if not isinstance(ids, list):
        return "not recorded"
    if not ids:
        return "none"
    named, withheld = split(sorted(str(i) for i in ids))
    more = len(named) - MAX_IDS
    text = ", ".join(named[:MAX_IDS]) + (f" and {more} more" if more > 0 else "")
    text += f"{' and ' if named else ''}{withheld} not named" if withheld else ""
    return f"{len(ids)} ({text})"


def _starved_text(text, split) -> str:
    """The beat's text on the starved daily sources, "...: id (why), id (why)". An id that may not be named is replaced."""
    text = str(text)
    ids = sorted(set(re.findall(r"([A-Za-z0-9_.-]+) \(", text)))
    named = set(split(ids)[0]) if ids else set()
    return re.sub(r"([A-Za-z0-9_.-]+) \(", lambda m: m.group(0) if m.group(1) in named else "(not named) (", text)[:300]


STILL_RUNS = "could not be ended and still runs"      # tools/desktop_pass_plan.ps1, Complete-PassRecord, kind 'runs'


def _reason_text(text, split) -> str:
    """A reason of a pass. It names one source at most, "(<id>, left out"; one that may not be named is replaced. Cut the
    text only after this: a cut one could end inside the name."""
    return re.sub(r"\(([^\s,()]+), left out",
                  lambda m: m.group(0) if split([m.group(1)])[0] else "(not named, left out", str(text or ""))


# What a code that is not 0 means, one sentence each. A source that fails gives 0: it has its own line in the mail.
EXIT_MEANS = {
    1: "the updater ended with an error (dates of published CSVs are lost, a crash of the csv retry drain is not on record, a live "
       "source has no adapter that runs, or it broke off): look for RUN FAILURE or Traceback in the newest logs/local_heavy_updater_*.err.log",
    2: "the updater refused its command and asked no source",
    124: "the launcher stopped the updater",
}
EXIT_OTHER = "the process of the updater crashed, or another program ended it"


def _exit_text(rec) -> str:
    """"exit 1: <meaning>", or '' for code 0, for no code, and for a pass that its own clock stopped (124), which is no
    fault. Said also when the pass is good: `good` says that it advanced something, and dates can be lost all the same."""
    rc = rec.get("rc")
    if not isinstance(rc, int) or rc == 0 or (rc == 124 and rec.get("end") == "clock"):
        return ""
    return f"exit {rc}: {EXIT_MEANS.get(rc, EXIT_OTHER)}"


def _why(rec, split) -> str:
    """The record's reason, ": ..." or ''."""
    why = _reason_text(rec.get("why"), split)
    return f": {why[:200]}" if why else ""


def pass_line(which: str, rec, now, split, problem=None) -> str:
    """ONE line for one pass. It starts with ATTENTION when something is wrong."""
    _file, words, late_h = SECOND if which == "second" else PASSES[which]
    if rec is None:
        return f"  ATTENTION {words}: no record - it has never run, or the launcher does not write one"
    if "unreadable" in rec:
        return f"  ATTENTION {words}: its record is unreadable ({rec['unreadable']})"
    started, ended, ok = _utc(rec.get("started")), _utc(rec.get("ended")), _utc(rec.get("last_ok_ended"))
    bad = []
    if problem:
        bad.append(_reason_text(problem, split)[:160])       # the beat puts the record's reason in it
    if ok is None:
        bad.append("no good pass on record")
    elif (now - ok).total_seconds() > late_h * 3600:
        bad.append(f"last good end {(now - ok).total_seconds() / 3600:.0f} h ago")
    if ended is None:
        when = (f"started {started:%Y-%m-%d %H:%M}Z, not ended" if started else "no readable start")
    else:
        when = f"ended {ended:%Y-%m-%d %H:%M}Z ({END_WORDS.get(rec.get('end'), 'how it ended is not recorded')})"
        if rec.get("good") is not True:
            bad.append(f"it was not a good pass (exit {rec.get('rc')}){_why(rec, split)}")
        if _exit_text(rec):
            bad.append(_exit_text(rec))
        if STILL_RUNS in str(rec.get("why")):
            bad.append("A PERSON MUST END THE UPDATER BY HAND: its process number (pid) is in the newest logs/local_heavy_*.log, "
                       "at STILL RUNNING")
    if rec.get("stopped"):
        bad.append("sources were stopped")
    if rec.get("unrecorded"):
        bad.append("a stop is not in the state store: " + _ids(rec["unrecorded"], split))
    adv = rec.get("advanced")
    if ended is not None and "advanced" in rec and adv is None:
        bad.append("the progress check gave no answer")
    return (f"  {'ATTENTION ' if bad else ''}{words}: day {rec.get('day') or '?'}, {when}, "
            f"{adv if isinstance(adv, int) else 'unknown number of'} unit(s) advanced; "
            f"stopped: {_ids(rec.get('stopped'), split)}; not reached: {_ids(rec.get('not_reached'), split)}"
            + (f"; later today: {_ids(rec['later'], split)}" if rec.get("later") else "")
            + (f" - {'; '.join(bad)}" if bad else ""))


def swap_lines(shown, own, now, split) -> list:
    """The lines on the catalogue that users see; the first is always there. `shown` = the beat's field (which copy the
    router shows, and when it was READ); `own` = read_json of the swap runner's record, read by the mail itself.

    HOW LONG NO SWAP SUCCEEDED IS WORKED OUT HERE, at mail time, from last_good_utc: a runner that is dead cannot write
    that it is late. No record, an unreadable record and a record without a good swap are each said. The mail counts
    nothing itself (W5)."""
    rec = own if isinstance(own, dict) and "unreadable" not in own else {}
    reason = str(rec.get("reason") or "the runner gave no reason")[:200]
    faults = []
    if own is None:
        faults.append("NO GOOD SWAP IS RECORDED: the swap runner has written no record")
    elif "unreadable" in own:
        faults.append(f"THE SWAP RECORD IS UNREADABLE ({own['unreadable']}): the last good swap is not known")
    else:
        good = _utc(rec.get("last_good_utc"))
        if good is None:
            faults.append(f"NO GOOD SWAP IS RECORDED: {reason}")
        elif (now - good).total_seconds() > SWAP_LATE_H * 3600:
            faults.append(f"SWAP MISSING SINCE {(now - good).total_seconds() / 86400:.1f} DAYS: {reason}")
    if rec.get("hold"):
        faults.append(f"SWAP ON HOLD, a person must look: {reason}")
    elif rec.get("red"):
        faults.append(f"SWAP CHECK RED: {reason}")

    copied = _utc(shown.get("copied_utc")) if isinstance(shown, dict) and not shown.get("unreadable") else None
    if copied is None:
        why = shown.get("unreadable") if isinstance(shown, dict) else "the guard beat gives no answer on it"
        first = f"cannot tell which copy is shown ({str(why or 'its time is not readable')[:160]})"
        mark = "ATTENTION "
    else:
        age_h = (now - copied).total_seconds() / 3600
        w = shown.get("waiting")
        if not isinstance(w, int):
            wait = "the number of series that wait for the next swap is not known"
        elif w < 0:
            wait = f"the last pass counted {-w} series fewer"
        else:
            wait = f"{w} series wait for the next swap"
        first = f"of {copied:%Y-%m-%d %H:%M}Z, {age_h / 24:.1f} days old; {wait}."
        if age_h > SWAP_LATE_H and not faults:
            faults.append("THE SHOWN COPY IS OLDER THAN THE LAST GOOD SWAP (was the router set back to an older copy?)")
        mark = "ATTENTION " if faults else ""
    out = [f"  {mark}Catalogue shown to users: {first}"] + [f"  ATTENTION {f}" for f in faults]
    if rec.get("small_losses"):
        lost = {str(x.get("source")): x.get("lost") for x in rec["small_losses"] if isinstance(x, dict)}
        out.append(f"  sources with fewer series in this copy than in the one before: {_ids(list(lost), split)}"
                   f"; {sum(v for v in lost.values() if isinstance(v, int))} series in all")
    return out


GATE_PART = "health gate"                            # the name of that part in run_daily_gate.ps1
VALUE_PART = "value check"                           # the same, for updater/value_check.py
PART_WORDS = {
    "ok": "ok",
    "red": "RED",
    "unmeasured": "NOT MEASURED (it ended without an answer)",
    "hung": "HUNG and was stopped - NOT MEASURED",
}


def part_lines(parts) -> list:
    """One line for each check of run_daily_gate.ps1. An unknown state is said as not measured, never as ok."""
    if not parts:
        return ["  ATTENTION checks: the runner handed over no result - nothing below was checked today"]
    out = []
    for p in parts:
        state = p.get("state")
        words = PART_WORDS.get(state, "NOT MEASURED (unknown state)")
        if p.get("name") == VALUE_PART and state not in ("ok", "red"):
            words = "values NOT CHECKED - " + words
        out.append(f"  {'' if state == 'ok' else 'ATTENTION '}{p.get('name')}: {words} "
                   f"({p.get('minutes')} min, limit {p.get('limit_min')} min, logs/{p.get('log')})")
    return out


def overall(parts) -> str:
    """The run word of the subject line: "success" only when every part answered ok."""
    if not parts:
        return "not measured"
    states = [p.get("state") for p in parts]
    if all(s == "ok" for s in states):
        return "success"
    return "not fully measured" if any(s not in ("ok", "red") for s in states) else "red checks"


def section(beat, parts, now, split, logs: str | None = None) -> list:
    """The mail's section on this machine's runs. The pass's own file first (it is on this machine and newer), the
    guard beat when there is no file; the two verdicts and the two name lists come from the beat."""
    beat = beat if isinstance(beat, dict) and "unreadable" not in beat else {}
    in_beat = beat.get(BEAT_PASSES) if isinstance(beat.get(BEAT_PASSES), dict) else {}
    out = []
    for which in PASSES:
        rec = read_record(which, logs)
        out.append(pass_line(which, rec if rec is not None else in_beat.get(which), now, split,
                             beat.get(BEAT_PROBLEM.format(which))))
    second = read_record("second", logs)
    second = second if second is not None else in_beat.get("second")
    if second is not None:                                            # it runs only when there is something to do again
        out.insert(1, pass_line("second", second, now, split))
    if beat.get(BEAT_STARVED):
        out.append(f"  ATTENTION daily sources without an update: {_starved_text(beat[BEAT_STARVED], split)}")
    if beat.get(BEAT_NEVER_FINISH):
        out.append("  ATTENTION sources stopped before the end in 3 runs one after the other: "
                   + _ids(beat[BEAT_NEVER_FINISH], split))
    if beat.get(BEAT_UNFINISHED):
        out.append(f"  ATTENTION large sources not finished after 3 nights: {_ids(beat[BEAT_UNFINISHED], split)}")
    if beat.get(BEAT_REFUSED):
        out.append(f"  ATTENTION large sources not started for 3 nights: {_ids(beat[BEAT_REFUSED], split)}")
    return out + swap_lines(beat.get(BEAT_SWAP), read_json(SWAP_RECORD, logs), now, split) + part_lines(parts) + [""]
