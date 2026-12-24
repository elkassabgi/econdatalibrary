"""How many OLD values did a run change, and by how much? One line in the daily mail when it is a large part.

WHY (2026-12-24). The merge refuses lost rows and lost values, but a run that replaces most of the old numbers of a source
was only a count in the log. It can be right: a new edition can revise the whole history. A reading fault gives the same
picture: a moved column, another unit. So a person must see it. Nothing is stopped and no data is held back.

WHAT IS COUNTED. merge._note_step has each stored row that the new data gives again beside its winner; Count.add takes the
two numbers. Kept in bounded memory: counts, a histogram of the relative change, a histogram of the factor new / old, the
largest change, three example series. A change below ROUNDING is a number printed with other digits: counted apart.
A number that became empty is not counted here (updater/merge_guard.py judges it).

THE LINE (judge). `of all` = changed / all stored values in the files that the run wrote. `of compared` = changed / stored
values that the new data gave again; a source that reads only its last months again changes most of these in a normal month,
so that share counts only when the median change is MEDIAN_LARGE or more. A factor that most changed values share is always
said. Fewer than CHANGED_MIN changed values give no line.

THE FIRST WEEK. Nobody has measured how often a normal day gives a large line. The first count that is booked also books its
own time, once, in state.db (table value_changes_start, StateStore.note_value_changes). For FIRST_WEEK after it the mail shows
the lines with the word LOOK, names the first day, and keeps its verdict. Then the same line says RED and the mail is not
"All systems normal". Set LINE_SHARE and RED_SHARE from the counts of that week (table value_changes) before it ends.
THE RECORD IS NEVER MADE NEW IN SILENCE. A record that lost its row, or whose dates cannot be right (first_day), makes the mail
red and says so, and large lines are RED. To repair it, put the two dates back; each mail of the first week names them. Where
the whole table is absent and counts are there (they are older than the table, or it was dropped), the start is the oldest
count, and the mail and the log say so. That cannot give a second first week: KEPT_DAYS is longer than FIRST_WEEK.

NOT COUNTED, and the mail says so: a merge with mode="overwrite", a table without a numeric `value` column, a merge in
another process, a writer that does not use updater/merge.py. A unit that is `ok` without one counted merge is such a unit.
Not known at all: the ingest programs that run outside the updater. A unit that runs twice on one day over different parts
of its source (a partial turn that continues) is shown with the run that changed more, not with the sum of both.
"""
from __future__ import annotations

import json
import math
from collections import Counter
from datetime import datetime, timedelta, timezone

LINE_SHARE, RED_SHARE = 0.05, 0.20
FIRST_WEEK = timedelta(days=7)
MEDIAN_LARGE = 0.25
CHANGED_MIN = 20
ROUNDING = 1e-6                  # relative; a smaller change is another way to print the same number
FACTOR_SHARE = 0.5               # of the changed values
SHOWN_DAYS = 2                   # a mail can fail to go out once
KEPT_DAYS = 21                   # the first week must still be there when the limits are set
BINS = 20                        # for each factor 10 of the relative change: the median is right to about 6 %
FACTOR_BINS = 1_000              # for each unit of ln(new / old): 0.1 %
EXAMPLES = 3


class Count:
    """What the written merges of one unit did to stored values. Pure counts: nothing here can stop a merge."""

    def __init__(self):
        self.stored = self.compared = self.changed = self.rounded = self.from_zero = self.not_counted = 0
        self.sizes: Counter = Counter()          # bin of log10(|new - old| / |old|) -> changed values
        self.factors: Counter = Counter()        # (bin of ln |new / old|, sign turned) -> changed values
        self.largest = None                      # [relative change, "series date", old, new]
        self.examples: list = []                 # [series, date, old, new], each of another series

    def add(self, old, new, name) -> None:
        """old, new: numpy floats of the same rows. name(i) -> (series, date) of row i; asked for a few rows only."""
        import numpy as np                                               # noqa: PLC0415
        both = np.isfinite(old) & np.isfinite(new)
        self.compared += int(both.sum())
        at = np.flatnonzero(both & (old != new))
        if not len(at):
            return
        o, w = old[at].astype(float), new[at].astype(float)
        with np.errstate(all="ignore"):
            rel = np.abs(w / o - 1.0)                                    # old 0: infinite
        small = rel < ROUNDING
        self.rounded += int(small.sum())
        at, o, w, rel = at[~small], o[~small], w[~small], rel[~small]
        if not len(at):
            return
        self.changed += len(at)
        num = np.isfinite(rel)
        self.from_zero += int((~num).sum())
        if num.any():
            self.sizes.update(_counts(np.floor(np.log10(rel[num]) * BINS)))
            top = int(np.argmax(np.where(num, rel, -1.0)))
            if self.largest is None or rel[top] > self.largest[0]:
                self.largest = [float(rel[top]), " ".join(name(int(at[top]))), float(o[top]), float(w[top])]
        f = num & (w != 0)
        if f.any():
            ln, turned = np.log(np.abs(w[f] / o[f])), (w[f] / o[f]) < 0
            far = turned | (np.abs(ln) > 0.01)                           # a factor of nearly 1 is a small revision
            b = np.clip(np.rint(ln * FACTOR_BINS), -40_000, 40_000)
            for t in (False, True):
                self.factors.update({(k, t): n for k, n in _counts(b[far & (turned == t)]).items()})
        have = {e[0] for e in self.examples}
        step = max(1, len(at) // 50)                                     # a few places over the whole table
        for i in range(0, len(at), step):
            if len(self.examples) >= EXAMPLES:
                break
            series, day = name(int(at[i]))
            if series not in have:
                have.add(series)
                self.examples.append([series, day, float(o[i]), float(w[i])])

    def join(self, other) -> None:
        for k in ("stored", "compared", "changed", "rounded", "from_zero", "not_counted"):
            setattr(self, k, getattr(self, k) + getattr(other, k))
        self.sizes.update(other.sizes)
        self.factors.update(other.factors)
        if other.largest and (self.largest is None or other.largest[0] > self.largest[0]):
            self.largest = list(other.largest)
        for e in other.examples:
            if len(self.examples) < EXAMPLES and e[0] not in {x[0] for x in self.examples}:
                self.examples.append(list(e))

    # ------------------------------------------------------------------ what the numbers say
    def median(self) -> "float | None":
        """The middle of the relative changes; an old 0 counts as larger than every number. Infinite when it is one."""
        n = sum(self.sizes.values()) + self.from_zero
        if not n:
            return None
        seen, half = 0, (n + 1) // 2
        for b in sorted(self.sizes):
            seen += self.sizes[b]
            if seen >= half:
                return 10 ** ((b + 0.5) / BINS)
        return math.inf

    def factor(self) -> "tuple | None":
        """(factor, changed values that have it) when at least FACTOR_SHARE of the changed values share one."""
        if self.changed < CHANGED_MIN or not self.factors:
            return None
        (b, turned), _n = self.factors.most_common(1)[0]
        n = sum(self.factors.get((b + d, turned), 0) for d in (-1, 0, 1))        # a value near the edge of a bin
        if n < FACTOR_SHARE * self.changed:
            return None
        x = math.exp(b / FACTOR_BINS)
        ten = round(math.log10(x))
        if ten and abs(math.log(x) - ten * math.log(10)) <= 1.5 / FACTOR_BINS:
            x = 10.0 ** ten
        return (-x if turned else x), n

    def to_json(self) -> str:
        d = {"rounded": self.rounded, "from_zero": self.from_zero, "sizes": sorted(self.sizes.items()),
             "factors": [[b, t, n] for (b, t), n in self.factors.most_common(30)], "largest": self.largest,
             "examples": self.examples}
        return json.dumps(d, separators=(",", ":"))

    @classmethod
    def from_row(cls, stored, compared, changed, not_counted, detail) -> "Count":
        c, d = cls(), json.loads(detail)
        c.stored, c.compared, c.changed, c.not_counted = stored, compared, changed, not_counted
        c.rounded, c.from_zero = d["rounded"], d["from_zero"]
        c.sizes.update({int(b): n for b, n in d["sizes"]})
        c.factors.update({(int(b), bool(t)): n for b, t, n in d["factors"]})
        c.largest, c.examples = d["largest"], d["examples"]
        return c


def _counts(bins) -> dict:
    import numpy as np                                                   # noqa: PLC0415
    b, n = np.unique(bins, return_counts=True)
    return dict(zip(b.astype(int).tolist(), n.tolist()))


def note_step(count, t, keys, is_new, old, win) -> None:
    """Called by merge._note_step for one step of the sorted table. old, win: row numbers of the stored rows that the new
    data gives again, and of their winners. A fault is said and counted as "not counted"; the merge goes on."""
    import numpy as np                                                   # noqa: PLC0415
    import pyarrow as pa                                                 # noqa: PLC0415
    import pyarrow.compute as pc                                         # noqa: PLC0415
    try:
        typ = t.schema.field("value").type if "value" in t.column_names else None
        if typ is None or not (pa.types.is_floating(typ) or pa.types.is_integer(typ) or pa.types.is_decimal(typ)):
            count.not_counted = 1
            return
        count.stored += int((~is_new).sum())
        if not len(old):
            return
        val = t.column("value")

        def numbers(rows):
            x = pc.cast(pc.take(val, pa.array(rows)), pa.float64(), safe=False)
            return np.asarray(pc.fill_null(x, float("nan")))

        def name(i):
            row = t.slice(int(old[i]), 1)
            got = [str(row.column(k)[0].as_py()) for k in keys if k in row.column_names]
            return got[0], " ".join(got[1:])
        count.add(numbers(old), numbers(win), name)
    except Exception as e:                                               # noqa: BLE001
        print(f"[merge] the size of the changes could not be counted ({type(e).__name__})", flush=True)
        count.not_counted = 1


def record(store, unit, results) -> None:
    """After a unit's turn, also a failed one: what its written merges changed goes to state.db. `results`: the list of
    (unit key, status) of the pass. Never raises: this count must not change the result of a unit."""
    try:
        from . import merge                                              # noqa: PLC0415
        rep = merge.change_report()
        merge.begin_change_report()                      # taken: a unit that does not run cannot book it again
        c = rep["values"]
        if not rep["merges"]:
            if not results or tuple(results[-1]) != (unit.key, "ok"):
                return
            c.not_counted = 1
        store.note_value_changes(unit.source_id, unit.unit_id, c, KEPT_DAYS)
    except Exception as e:                                               # noqa: BLE001
        print(f"[orchestrator] {unit.key}: the count of the changed values was not booked ({type(e).__name__})", flush=True)


# ---------------------------------------------------------------------- the mail
def judge(c) -> str:
    """"red", "line" or ""."""
    if c.changed < CHANGED_MIN:
        return ""
    share = c.changed / c.stored if c.stored else 0.0
    if c.compared and (c.median() or 0) >= MEDIAN_LARGE:
        share = max(share, c.changed / c.compared)
    return "red" if share >= RED_SHARE else "line" if share >= LINE_SHARE or c.factor() else ""


def _n(x) -> str:
    return f"{x:,.10g}" if abs(x) < 1e15 else f"{x:.6g}"


def _pct(x) -> str:
    return "without limit (the old value was 0)" if math.isinf(x) else f"{x:,.0%}" if x >= 0.1 else f"{x * 100:.2g}%"


def text(source, day, c, how, word="RED") -> list:
    out = [f"{word + ' ' if how == 'red' else ''}{source}, {day}: {c.changed:,} old values changed: "
           f"{_pct(c.changed / c.stored)} of all {c.stored:,} in the files written, "
           f"{_pct(c.changed / c.compared)} of the {c.compared:,} that came again; "
           f"median change {_pct(c.median())}"
           + (f", largest {_pct(c.largest[0])} ({c.largest[1]}: {_n(c.largest[2])} -> {_n(c.largest[3])})" if c.largest else "")
           + (f"; {c.from_zero:,} were 0 before" if c.from_zero else "")]
    f = c.factor()
    if f:
        x, n = f
        ten = abs(x) != 1 and abs(math.log10(abs(x)) - round(math.log10(abs(x)))) < 1e-9
        out.append(f"   SAME FACTOR: {n:,} of the {c.changed:,} are the old value x {x:.6g}. "
                   + ("That is nearly always another UNIT, not a revision." if ten and x > 0
                      else "Only the sign turned." if x == -1
                      else "Another base year or another unit?"))
    out += [f"   e.g. {s} {d}: {_n(a)} -> {_n(b)}" for s, d, a, b in c.examples]
    if c.not_counted:
        out.append("   a part of this source was not counted")
    return out


def by_source(rows) -> list:
    """[(source, day, Count)] from the rows of value_changes. A unit that ran twice on a day counts once, with the run that
    changed more: the second run finds the new values already there."""
    best: dict = {}
    for source, unit, noted, stored, compared, changed, not_counted, detail in rows:
        k = (source, str(noted)[:10], unit)
        if k not in best or changed > best[k][2]:
            best[k] = (stored, compared, changed, not_counted, detail)
    out: dict = {}
    for (source, day, _unit), r in sorted(best.items()):
        out.setdefault((source, day), Count()).join(Count.from_row(*r))
    return [(s, d, c) for (s, d), c in out.items()]


def first_day(db, now) -> tuple:
    """(first count, red from, "") - or (None, None, why the record cannot be right) - or (None, None, "") when nothing was
    ever counted - or, without the table, (oldest count, red from, "no table"). The two dates are written together and once,
    so one that was changed alone does not fit the other."""
    import sqlite3                                                       # noqa: PLC0415
    oldest = db.execute("SELECT MIN(noted_utc) FROM value_changes").fetchone()[0]
    try:
        rows = db.execute("SELECT first_utc, red_utc FROM value_changes_start").fetchall()
    except sqlite3.OperationalError as e:
        if "locked" in str(e):
            raise                                                        # says nothing about the record
        if "no such table" not in str(e):
            return None, None, "it cannot be read"
        if not oldest:
            return None, None, ""
        try:
            first = datetime.fromisoformat(oldest)
            _ = now - first                                              # a time without a zone is no answer
        except (ValueError, TypeError):
            return None, None, f"it is not there, and the oldest count has no date that can be read: {oldest}"
        return first, first + FIRST_WEEK, "no table"
    if not rows:
        return None, None, "it is empty"
    try:
        [(a, b)] = rows
        first, red = datetime.fromisoformat(a), datetime.fromisoformat(b)
        if red - first != FIRST_WEEK:
            return None, None, f"its two dates do not fit: {a}, {b}"
        if first > now + timedelta(hours=1):
            return None, None, f"it is in the future: {a}"
        if oldest and first > datetime.fromisoformat(oldest):
            return None, None, f"it is {a}, but a count of {oldest} is there"
    except (ValueError, TypeError):
        return None, None, "it cannot be read"
    return first, red, ""


def mail_lines(db, now, live=None) -> tuple:
    """(is the mail not normal?, [lines]) for the daily mail, from an open state.db. live: only these sources. In the first
    week the first is always False; with a record of the first day that cannot be right it is always True. A state file that
    no pass has opened since this table came says that nothing is counted yet."""
    import sqlite3                                                       # noqa: PLC0415
    since = (now - timedelta(days=SHOWN_DAYS)).strftime("%Y-%m-%dT%H:%M:%S")
    try:
        rows = db.execute("SELECT source_id, unit_id, noted_utc, stored, compared, changed, not_counted, detail "
                          "FROM value_changes WHERE noted_utc >= ?", (since,)).fetchall()
    except sqlite3.OperationalError as e:
        if "no such table" not in str(e):
            raise
        return False, ["CHANGED OLD VALUES: not counted yet."]
    days = [x for x in by_source([tuple(r) for r in rows]) if live is None or x[0] in live]
    judged = [(judge(c), s, d, c) for s, d, c in days]
    shown = sorted((x for x in judged if x[0]), key=lambda x: (x[0] != "red", -x[3].changed / max(x[3].stored, 1), x[1], x[2]))
    first, red_from, fault = first_day(db, now)
    no_table = first is not None and bool(fault)
    fault = "" if no_table else fault
    large, active = any(x[0] == "red" for x in shown), bool(fault) or (first is not None and now >= red_from)
    word = "RED" if active else "LOOK"
    head = (f"CHANGED OLD VALUES, last {SHOWN_DAYS} days: {len({s for s, _d, _c in days}):,} source(s) looked at, "
            f"{len({x[1] for x in shown}):,} with a large part changed.")
    if large:
        head += f" {word}: look at the publisher's page before you trust it. Nothing was stopped."
    lines = [head]
    for how, s, d, c in shown[:20]:
        lines += ["  " + x for x in text(s, d, c, how, word)]
    if len(shown) > 20:
        lines.append(f"  and {len(shown) - 20} more")
    none = sorted({s for s, _d, c in days if c.not_counted} - {s for s, _d, c in days if c.compared or c.stored})
    if none:
        lines.append(f"  not counted ({len(none)}; own way to write, or nothing written): {', '.join(none[:15])}"
                     + (f" and {len(none) - 15} more" if len(none) > 15 else ""))
    if no_table:
        lines.append(f"  No record of the first day is there. Taken from the oldest count: {first:%Y-%m-%d %H:%M}Z.")
    if fault:
        lines.append(f"  RED: THE RECORD OF THE FIRST DAY OF THIS COUNT IS NOT RIGHT: {fault}. Put it back (table value_changes_start in "
                     f"state.db). Until then a large part is RED.")
    elif first is not None and not active:
        lines.append(f"  First week: counted since {first:%Y-%m-%d %H:%M}Z. It does not change the verdict of this mail before "
                     f"{red_from:%Y-%m-%d %H:%M}Z. If this is not the first week, the record was lost.")
    return bool(fault) or (large and active), lines
