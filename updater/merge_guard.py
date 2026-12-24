"""The merge guard: no write that takes stored values away, or that brings rows without values.

WHY (2026-12-24). The merge keeps the LAST row of a key, so a row without a value replaces a good one, and the pass is
booked `ok`. updater/value_check.py finds that the next day; this stops it before the write. merge.merge_and_write and
merge_and_write_bounded feed the guard from the table that their own dedup has sorted, and ask it before they publish.
A refusal is a DefinitiveError like every other refusal of the merge: the stored file stays, the caller books the unit as
failed, its vintage does not move, so a later pass tries again.

NO VALUE means: empty (null), NaN or infinite. The guard refuses ONE file when
  LOST        more than LOST_FREE and more than LOST_SHARE of the stored numbers that the answer covers would become
              empty. Numbers other than 0 and stored zeros are judged apart: zeros must not make room for a loss;
  ZEROED      more than ZEROED_FREE and more than ZEROED_SHARE of the stored numbers other than 0 would become 0;
  NO VALUE IN A NEW PERIOD  every row of a period newer than the stored ones is empty, PERIOD_MIN rows or more, and at
              least half of the newest stored period has values (_empty_periods: up to today, and after it);
  NaN         more than LOST_FREE and more than LOST_SHARE of the new keys bring NaN, in a file that holds none;
  NOTHING     a first or a full file of PERIOD_MIN rows or more has not one value.

A LOSS THAT IS RIGHT goes through by an entry in updater/value_withdrawals.yaml that names exactly these cells, who
looked, and until when (updater/withdrawals.py; the same form as bea_withdrawals.yaml). Every accepted loss goes to
Result.withdrawn_numbers and so into state.db, the health report and the mail.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import os

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from .errors import DefinitiveError

LOST_FREE, LOST_SHARE = 5, 0.01          # the limits of the bea fetcher (EMPTIED_FREE, EMPTIED_MAX_SHARE)
ZEROED_FREE, ZEROED_SHARE = 20, 0.10     # wider: a real revision can print a small number as 0
PERIOD_MIN = 20
NAME_STEP_ROWS = 1_000_000               # rows whose text columns are looked at in one step for the names (memory)
CELLS_CAP = 200_000                      # above this many cells of one kind no hash is made, so no entry can be signed
ACCEPTED_CAP = 2_000                     # a process without a strategy around it never empties the list


class ValuesRefused(DefinitiveError):
    """The write would take values away or bring rows without values. Nothing was written."""


_refused: list = []                      # [text], since the last begin()
_accepted: list = []                     # [entry of Result.withdrawn_numbers], since the last begin()


def begin() -> None:
    _refused.clear()
    _accepted.clear()


def _bad(col):
    """True where a cell has no value: null, NaN, infinite."""
    if pa.types.is_floating(col.type):
        return pc.invert(pc.fill_null(pc.is_finite(col), False))
    return pc.is_null(col)


def _flat(a):
    if not hasattr(a, "combine_chunks"):
        return a
    return a.chunk(0) if a.num_chunks == 1 else a.combine_chunks()       # combine_chunks copies even one chunk


def _sum(mask) -> int:
    return pc.sum(mask).as_py() or 0


def _numeric(t) -> bool:
    return pa.types.is_floating(t) or pa.types.is_integer(t) or pa.types.is_decimal(t)


class Watch:
    """Counts, over the sorted chunks of ONE merge, what it does to stored values. `own_guard`: the caller has judged
    the emptied cells itself (bea), so LOST is not judged here; all the other rules are."""

    def __init__(self, out_path, keys, *, own_guard=False):
        self.path, self.keys, self.own_guard = str(out_path), list(keys), own_guard
        self.source, self.group = _name(self.path)
        self.covered = self.covered0 = self.old_rows = self.old_nan = 0
        self.n_lost = self.n_lost0 = self.n_zeroed = self.n_nan = self.n_new = self.new_values = 0
        self.cells = {"lost": [], "zeroed": [], "nan": [], "new": []}            # "<key> <date>" of each cell
        self.dates: dict = {}                    # date of a key not stored before -> [rows, rows with a value]
        self.top = [None, 0, 0]                  # the newest stored period up to today: [date, rows, rows with a value]
        self.last = [None, 0, 0]                 # the newest stored period of all: a forecast or an empty slot too
        self.capped: set = set()
        self.today = dt.datetime.now(dt.timezone.utc).date()

    # ------------------------------------------------------------------ fed by the merge
    def feed(self, t, same_as_next, n_existing) -> None:
        """`t`: sorted by (keys..., __i). `same_as_next`: row i has the key of row i + 1 (None for one row)."""
        if "value" not in t.column_names or not _numeric(t.schema.field("value").type):
            return
        n = t.num_rows
        val, idx = _flat(t.column("value")), _flat(t.column("__i"))
        bad = _flat(_bad(val))
        old = _flat(pc.less(idx, pa.scalar(n_existing, pa.int64())))
        obs = _flat(t.column("obs_date")) if "obs_date" in t.column_names else None
        true1 = pa.array([True], pa.bool_())
        if n == 1:
            keep = first = true1
            trans = pa.array([], pa.int64())
        else:
            same = _flat(pc.cast(same_as_next, pa.bool_()))
            not_same = _flat(pc.invert(same))
            keep, first = pa.concat_arrays([not_same, true1]), pa.concat_arrays([true1, not_same])
            # at most one stored -> new step in a run; the row before it is the stored value that readers see
            trans = pc.indices_nonzero(pc.and_(same, pc.and_(old.slice(0, n - 1), pc.invert(old.slice(1, n - 1)))))
        kept, firsts = pc.indices_nonzero(keep), pc.indices_nonzero(first)

        self.old_rows += _sum(old)
        if pa.types.is_floating(val.type):
            self.old_nan += _sum(pc.and_(old, pc.and_(bad, pc.is_valid(val))))
        if obs is not None:
            self._top(pc.filter(obs, old), pc.filter(bad, old))

        if len(trans):
            run = pc.subtract(pc.cumulative_sum(pc.cast(first, pa.int64())), pa.scalar(1, pa.int64()))
            after = pc.take(kept, pc.take(run, trans))
            ok, now_bad = pc.invert(pc.take(bad, trans)), pc.take(bad, after)
            zero = pc.fill_null(pc.equal(pc.cast(pc.take(val, trans), pa.float64(), safe=False), 0.0), False)
            now0 = pc.fill_null(pc.equal(pc.cast(pc.take(val, after), pa.float64(), safe=False), 0.0), False)
            number = pc.and_(ok, pc.invert(zero))
            self.covered += _sum(number)
            self.covered0 += _sum(pc.and_(ok, zero))
            lost, lost0 = pc.and_(number, now_bad), pc.and_(pc.and_(ok, zero), now_bad)
            zeroed = pc.and_(number, now0)
            self.n_lost += _sum(lost)
            self.n_lost0 += _sum(lost0)
            self.n_zeroed += _sum(zeroed)
            self._cells("lost", t, pc.filter(after, pc.or_(lost, lost0)))
            self._cells("zeroed", t, pc.filter(after, zeroed))

        new = pc.filter(kept, pc.invert(pc.take(old, firsts)))                   # keys that are not stored
        if len(new):
            nb = pc.take(bad, new)
            self.n_new += len(new)
            self.new_values += len(new) - _sum(nb)
            if _sum(nb):
                at = pc.filter(new, nb)
                nan = pc.filter(at, pc.is_valid(pc.take(val, at)))
                self.n_nan += len(nan)
                self._cells("nan", t, nan)
                self._cells("new", t, at, with_date=True)
                if obs is not None:
                    self._count_dates(pc.take(obs, new), 0)
                    self._count_dates(pc.take(obs, pc.filter(new, pc.invert(nb))), 1)
            elif obs is not None:                       # a period with a value anywhere is no empty period
                self._count_dates(pc.take(obs, new), 0)
                self._count_dates(pc.take(obs, new), 1)

    def _top(self, dates, bad) -> None:
        self._newest(self.last, dates, bad)
        if pa.types.is_date(dates.type):
            past = pc.fill_null(pc.less_equal(dates, pa.scalar(self.today, dates.type)), False)
            dates, bad = pc.filter(dates, past), pc.filter(bad, past)
        self._newest(self.top, dates, bad)

    @staticmethod
    def _newest(top, dates, bad) -> None:
        m = pc.max(dates).as_py() if len(dates) else None
        if m is None or (top[0] is not None and m < top[0]):
            return
        at = pc.fill_null(pc.equal(dates, pa.scalar(m, dates.type)), False)
        if top[0] is None or m > top[0]:
            top[:] = [m, 0, 0]
        top[1] += _sum(at)
        top[2] += _sum(pc.and_(at, pc.invert(bad)))

    def _empty_periods(self) -> set:
        """New periods without one value. A period up to today is compared with the newest stored one up to today, so a stored
        forecast does not switch the rule off; a later one with the newest stored of all, so a calendar of empty slots may
        grow. The rule holds only when at least half of the rows of that stored period have a value."""
        def after(d):
            top = self.last if type(d) is dt.date and d > self.today else self.top
            return top[0] is not None and d > top[0] and top[2] * 2 >= top[1]
        return {d for d, (n, v) in self.dates.items() if n >= PERIOD_MIN and not v and after(d)}

    def _count_dates(self, dates, i) -> None:
        for x in pc.value_counts(dates):
            d = x["values"].as_py()
            if d is not None:
                self.dates.setdefault(d, [0, 0])[i] += x["counts"].as_py()

    def _cells(self, kind, t, at, with_date=False) -> None:
        into = self.cells[kind]
        if not len(at):
            return
        if len(into) + len(at) > CELLS_CAP:
            self.capped.add(kind)
            at = at.slice(0, max(0, CELLS_CAP - len(into)))
        # In steps: a take from the whole table copies the whole text column for one cell (1,838 MB for 30 million rows).
        at = np.asarray(at)
        step_of = at // NAME_STEP_ROWS
        for i in np.unique(step_of).tolist():
            part, rows = t.slice(i * NAME_STEP_ROWS, NAME_STEP_ROWS), pa.array(at[step_of == i] - i * NAME_STEP_ROWS)
            got = {k: pc.take(_flat(part.column(k)), rows).to_pylist()
                   for k in dict.fromkeys((*self.keys, "obs_date")) if k in t.column_names}
            names = [" ".join(str(x) for x in r) for r in zip(*[got[k] for k in self.keys if k in got])]
            if with_date:
                into.extend(zip(got.get("obs_date") or [None] * len(names), names))
            else:
                into.extend(names)

    # ------------------------------------------------------------------ asked by the merge, before it publishes
    def _reasons(self) -> tuple:
        """([why], [cells], all cells known?) of everything that is over a limit."""
        why, cells, kinds = [], [], set()

        def over(n, of, free=LOST_FREE, share=LOST_SHARE):
            return n > max(free, share * of)

        if not self.own_guard and (over(self.n_lost, self.covered) or over(self.n_lost0, self.covered0)):
            why.append(f"{self.n_lost:,} of {self.covered:,} stored numbers and {self.n_lost0:,} of {self.covered0:,} "
                       f"stored zeros would become empty")
            cells += self.cells["lost"]
            kinds.add("lost")
        if over(self.n_zeroed, self.covered, ZEROED_FREE, ZEROED_SHARE):
            why.append(f"{self.n_zeroed:,} of {self.covered:,} stored numbers would become 0")
            cells += self.cells["zeroed"]
            kinds.add("zeroed")
        if not self.old_rows:
            if self.n_new >= PERIOD_MIN and not self.new_values:
                why.append(f"a new file of {self.n_new:,} rows has not one value")
                cells += [c for _d, c in self.cells["new"]]
                kinds.add("new")
        elif (empty := self._empty_periods()):
            why.append(f"{len(empty)} new period(s) without one value ({min(empty)} to {max(empty)})")
            cells += [c for d, c in self.cells["new"] if d in empty]
            kinds.add("new")
        if not self.old_nan and over(self.n_nan, self.n_new):
            why.append(f"{self.n_nan:,} of {self.n_new:,} new rows are NaN")
            cells += self.cells["nan"]
            kinds.add("nan")
        return why, sorted(set(cells)), not kinds & self.capped

    def check(self) -> None:
        """Raise ValuesRefused, or return. Nothing is on record before done()."""
        self.allowed = "within the limit, no person looked"
        why, cells, known = self._reasons()
        if not why:
            return
        sha = cells_sha256(cells) if known else None
        text = f"{self.source}/{self.group}: " + "; ".join(why)
        entry, no = _entry(f"{self.source}/{self.group}", cells, sha)
        if entry:
            self.allowed = f"accepted by a person as withdrawn ({entry['by']}, {entry['acked']}, value_withdrawals.yaml)"
            print(f"[merge guard] {text}: {self.allowed}", flush=True)
            return
        print(f"[merge guard] REFUSED {text}. For an entry in updater/value_withdrawals.yaml, after a person has looked: "
              + (f"cells {len(cells)}, cells_sha256 {sha}" if sha else f"not possible, more than {CELLS_CAP:,} cells")
              + f"; {no}; e.g. {cells[:5]}", flush=True)
        _refused.append(f"{text}, stored rows kept")
        raise ValuesRefused(f"merge guard: the write was refused, stored rows kept: {text}")

    def done(self) -> None:
        """The write is published: put what it took away on record."""
        if self.n_zeroed:                       # the log only: the table in state.db is about cells that became EMPTY
            print(f"[merge guard] {self.source}/{self.group}: {self.n_zeroed:,} of {self.covered:,} stored number(s) are 0 "
                  f"now, {self.allowed}", flush=True)
        if not self.own_guard and (self.n_lost or self.n_lost0):
            print(f"[merge guard] {self.source}/{self.group}: {self.n_lost:,} stored number(s) and {self.n_lost0:,} stored "
                  f"zero(s) are empty now, {self.allowed}", flush=True)
            del _accepted[ACCEPTED_CAP:]
            _accepted.append({"group": self.group, "noted_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                              "cells": self.n_lost, "zeros": self.n_lost0, "covered": self.covered,
                              "allowed_by": self.allowed, "sample": self.cells["lost"][:5]})


def _name(path) -> tuple:
    """(source, file) of a store path or key: the folder below clean_full, or the last folder."""
    parts = path.replace("\\", "/").split("/")
    i = len(parts) - 1 - parts[::-1].index("clean_full") if "clean_full" in parts[:-2] else max(len(parts) - 3, -1)
    rest = parts[i + 1:]
    return (rest[0], "/".join(rest[1:])) if len(rest) > 1 else ("?", rest[0])


def cells_sha256(cells) -> str:
    return hashlib.sha256("\n".join(sorted(cells)).encode("utf-8")).hexdigest()


def _entry(group, cells, sha) -> tuple:
    from . import withdrawals                                            # noqa: PLC0415
    valid, bad = withdrawals.load(dt.datetime.now(dt.timezone.utc).date(), WITHDRAWALS_FILE)
    e = valid.get(group)
    if bad:
        return None, f"value_withdrawals.yaml is void: {bad}"
    if not e:
        return None, "no valid entry"
    if sha is None or (e["cells"], e["sha256"]) != (len(cells), sha):
        return None, f"the entry is for {e['cells']:,} other cell(s)"
    return e, None


WITHDRAWALS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "value_withdrawals.yaml")


def watch(out_path, table, keys, *, own_guard=False) -> "Watch | None":
    """A Watch when `table` can take a value away: it has a cell without a value, or a zero. None costs nothing."""
    if "value" not in table.column_names or not _numeric(table.schema.field("value").type):
        return None
    c = table.column("value")
    if c.null_count or pc.any(pc.equal(pc.cast(c, pa.float64(), safe=False), 0.0)).as_py() or pc.any(_bad(c)).as_py():
        return Watch(out_path, keys, own_guard=own_guard)
    return None


# ---------------------------------------------------------------------- asked by the strategies, after the fetcher
def guarded(run):
    """Wrap Strategy.run: whatever the fetcher made of a refusal, the unit is not clean and the note names the file; and
    an accepted loss goes on record. base.Strategy puts this around every strategy."""
    def wrapped(self, unit, since):
        begin()
        try:
            r = run(self, unit, since)
        except DefinitiveError as e:
            _say(e)
            raise
        except Exception as e:                                           # noqa: BLE001
            from .errors import TransientError                           # noqa: PLC0415
            if isinstance(e, TransientError):
                _say(e)
            raise
        return finish(r)
    wrapped.__wrapped__ = run
    return wrapped


def _text() -> str:
    more = f"; and {len(_refused) - 5} more file(s)" if len(_refused) > 5 else ""
    return "VALUES REFUSED: " + "; ".join(_refused[:5]) + more


def _say(e) -> None:
    if _refused and "VALUES REFUSED" not in str(e):
        e.args = (f"{_text()}. {e}",)                                    # the class and its attributes stay


def finish(r):
    if r is None:
        return r
    if _refused:
        if r.status in ("ok", "no_change"):
            r.status = "partial"
        r.error = _text() + (f". {r.error}" if r.error else "")
    if _accepted:
        r.withdrawn_numbers = list(r.withdrawn_numbers or []) + [dict(x) for x in _accepted]
    return r
