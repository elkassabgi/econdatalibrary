"""Ask a quiet unit again before its regular date (2026-12-24).

WHY. The updater waits 0.9 x cadence after a clean pass, also when that pass found NOTHING NEW. On 2026-12-24 seven
sources had data at the publisher that we did not have, and none of them was due: an annual unit whose pass on 07-27
came before the publisher's release is not looked at until the next June. The wait is right after a pass that brought
new data (0.9 is only slack, so that a daily run does not miss its day); it is wrong after a pass that did not.

THE RULE, for monthly, quarterly and annual units that their own rule calls NOT DUE.
  * New observations at the last pass, and no period has passed since the newest one: nothing changes.
  * The last pass found nothing new, or a whole period has passed since our newest date: the unit is asked again
    WAIT_DAYS after its last attempt (with the same 0.9 slack).
  * How it is asked: a fetcher with a cheap question (strategies/base.py RELEASE_CHECK) is asked that question, by the
    release check, and not here. Every other unit gets an ordinary pass, if one costs at most MAX_COST_S.
  * A unit that may not be asked is HELD, with the reason and the date of its regular pass. Every held unit is in the
    health report and in the daily mail: a wait that nobody sees is how the seven sources were missed.
  * One pass of the updater starts at most ASKS_PER_PASS such passes, MAX_SUM_S together; the longest wait goes first,
    so the cap never holds the same unit for ever.

It only ADDS passes. It cannot make a due unit wait, and an error in it leaves the regular schedule as it was.
"""
from __future__ import annotations

from datetime import timedelta

from .strategies import base

WAIT_DAYS = {"monthly": 3, "quarterly": 7, "annual": 30}
PERIOD_DAYS = {"daily": 1, "weekly": 7, "monthly": 31, "quarterly": 92, "annual": 366}
MAX_COST_S = 600.0
ASKS_PER_PASS = 3
MAX_SUM_S = 1200.0
NO_ANSWER_DAYS = 3.0        # a cheap question without an answer for this long is in the report; one bad day is not
HISTORY_RUNS = 5
HOLD_STATUSES = ("partial", "killed_external")

# A new edition of these replaces values that we published, over all years, and only a copy brings the old ones back. So neither
# this rule nor the release check (orchestrate._release_check) starts a pass of them. A name goes out of this list when a proved
# copy of its store file exists. A forced run and the regular annual pass are not held.
NEEDS_COPY = frozenset({"wgi", "fao_ep", "fao_fo", "fao_ga", "fao_gb", "fao_ge", "fao_gf", "fao_gn", "fao_gr", "fao_gt", "fao_gy",
                        "fao_ic", "fao_oa", "fao_qa", "fao_qcl", "fao_ql", "fao_qp", "fao_rp", "fao_et", "fao_pp", "etr", "ppi"})

# The first pass of new code changes the published dates (adb: the units too), and the catalogue takes them in a step by hand. So a
# person starts that pass, on the day of the step: --source <name> --force. After it the name goes out of this list.
NEEDS_STEP = frozenset({"adb", "ember"})

# Held by name: (test, reason). The regular schedule is the only one that asks these publishers.
HOLD_NAMES = ((lambda sid: sid.startswith("imf_"), "this publisher is asked on the regular schedule only"),
              (lambda sid: sid in NEEDS_COPY, "its store file has no proved copy yet"),
              (lambda sid: sid in NEEDS_STEP, "a person starts its next pass, on the day when its catalogue dates change too"))


def quiet_reason(unit, us, newest_obs, data_cadence, now):
    """Why this unit may hold less than the publisher has, or None."""
    if (us.get("status") or "") == "no_change":
        return "its last pass found nothing new"
    n = base._utc_instant(newest_obs)
    days = PERIOD_DAYS.get(data_cadence or unit.cadence)
    if n is not None and days and now - n > timedelta(days=days):
        return f"a period has passed since {str(newest_obs)[:10]}"
    return None


def look(unit, us, entry, n_units, cost_s, statuses, newest_obs, has_question, now) -> dict | None:
    """The answer for one NOT DUE unit: None (the rule does not concern it now) or
    {"verdict": "ask" | "held" | "wait", "reason": why it is quiet, "why_not": why it is held, "next": the next look}."""
    us = us or {}
    wait, last_ok = WAIT_DAYS.get(unit.cadence), base._utc_instant(us.get("last_success_utc"))
    if wait is None or last_ok is None or has_question:
        return None
    reason = quiet_reason(unit, us, newest_obs, (entry or {}).get("data_cadence"), now)
    if reason is None:
        return None
    held = next((why for test, why in HOLD_NAMES if test(unit.source_id)), None)
    if held is None:
        if n_units != 1:
            held = f"its source has {n_units} units, and the cost is known for the source only"
        elif (unit.config or {}).get("window_stop") is True:
            held = "it needs a window of its own"
        elif cost_s is None:
            held = "the cost of a pass is not known"
        elif cost_s > MAX_COST_S:
            held = f"a pass takes {cost_s / 60.0:.0f} min, and it has no cheap question"
        elif any(s in HOLD_STATUSES for s in statuses):
            held = "one of its last passes did not finish"
    regular = last_ok + timedelta(days=0.9 * base.CADENCE_DAYS[unit.cadence])
    if held:
        return {"verdict": "held", "reason": reason, "why_not": held, "next": regular}
    last_try = base._utc_instant(us.get("last_attempt_utc")) or last_ok
    due = last_try + timedelta(days=0.9 * wait)
    return {"verdict": "ask" if now >= due else "wait", "reason": reason, "why_not": None, "next": min(due, regular)}


def choose(looks: list, before=()) -> set:
    """The unit keys that this pass asks. looks: [(key, last attempt, cost, answer)] of all units with an answer. The
    longest wait first; a unit that does not fit in the sum lets a cheaper one through and keeps its place in the row.
    before: the costs of the units that an earlier process of the same pass asked. They count in both limits."""
    asks, total = set(), sum(before)
    for key, _last, cost, _a in sorted((x for x in looks if x[3]["verdict"] == "ask"), key=lambda x: (str(x[1] or ""), x[0])):
        if len(before) + len(asks) < ASKS_PER_PASS and total + cost <= MAX_SUM_S:
            asks.add(key)
            total += cost
    return asks


def keep(db, seen: list, looks: list, now, current: set, asked: set = frozenset()) -> None:
    """The answers for the report and the mail. seen: (source, unit) of every unit that was looked at; an old answer of
    one of them goes away when the rule does not concern it any more. current: every unit that is not paused; the answers
    of all others go away too. asked: units with a cheap question; their "no_answer" is note_question's and stays."""
    looked = set(seen)
    old = {(s, u): v for s, u, v in db.execute("SELECT source_id, unit_id, verdict FROM ask_again_check").fetchall()}
    gone = [k for k, v in old.items() if k not in current or (k in looked and not (v == "no_answer" and k in asked))]
    db.executemany("DELETE FROM ask_again_check WHERE source_id=? AND unit_id=?", gone)
    db.executemany("INSERT OR REPLACE INTO ask_again_check(source_id,unit_id,looked_utc,verdict,reason,why_not,next_utc) "
                   "VALUES(?,?,?,?,?,?,?)",
                   [(s, u, now.isoformat(timespec="seconds"), a["verdict"], a["reason"], a["why_not"],
                     a["next"].isoformat(timespec="seconds")) for (s, u), a in looks])
    db.commit()


def note_question(db, sid, uid, problem, now) -> None:
    """What the cheap question of a unit gave: problem None = an answer (an old note goes away), else why there was none.
    looked_utc stays the time of the first question without an answer."""
    if problem is None:
        db.execute("DELETE FROM ask_again_check WHERE source_id=? AND unit_id=? AND verdict='no_answer'", (sid, uid))
    else:
        old = db.execute("SELECT looked_utc FROM ask_again_check WHERE source_id=? AND unit_id=? AND verdict='no_answer'",
                         (sid, uid)).fetchone()
        db.execute("INSERT OR REPLACE INTO ask_again_check(source_id,unit_id,looked_utc,verdict,why_not) "
                   "VALUES(?,?,?,'no_answer',?)", (sid, uid, old[0] if old else now.isoformat(timespec="seconds"), problem))
    db.commit()


def ask_again_lines(db, now) -> list:
    """The held units, one line for each reason, and the units whose cheap question gets no answer. A state file without
    the table RAISES (the caller says so)."""
    by = {}
    for sid, uid, why, nxt in db.execute("SELECT source_id, unit_id, why_not, next_utc FROM ask_again_check "
                                         "WHERE verdict='held' ORDER BY next_utc, source_id, unit_id").fetchall():
        name = sid if uid == "_all" else f"{sid}/{uid}"
        by.setdefault(why, []).append(f"{name} (not before {str(nxt)[:10]})")
    out = [f"  {why}: {', '.join(names)}" for why, names in sorted(by.items())]
    if out:
        out.insert(0, f"  {sum(map(len, by.values()))} quiet unit(s) can be behind the publisher and are not asked again "
                      f"before their regular date:")
    silent = [(sid if uid == "_all" else f"{sid}/{uid}", since, why) for sid, uid, since, why in db.execute(
        "SELECT source_id, unit_id, looked_utc, why_not FROM ask_again_check WHERE verdict='no_answer' "
        "ORDER BY looked_utc, source_id, unit_id").fetchall()
        if (t := base._utc_instant(since)) is None or now - t >= timedelta(days=NO_ANSWER_DAYS)]
    if silent:
        out.append(f"  {len(silent)} unit(s) whose publisher is asked for a new release and gives no answer; a release shows "
                   f"only at their regular date: " + ", ".join(f"{n} (since {str(s)[:10]}: {w})" for n, s, w in silent))
    return out
