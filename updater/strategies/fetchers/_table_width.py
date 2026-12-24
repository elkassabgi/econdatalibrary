"""A pass never asks a table for fewer series than the store holds for its last full period.

The PxWeb-family fetchers (scb, ssb, statfin, hagstofa, stat_latvia, stat_slovenia, stat_estonia, bfs) and dst take one
value of each dimension when a request is larger than a cell limit. For a table that was always stored that way this is
its grain. For a table that was stored whole it is a break: the table grows over the limit, the request brings ONE
series, the others stop, and the one new row moves the table's last date on, so that the others are never asked again.

Width() answers three questions for one source:

  read()  from the last date of each series: the last FULL period of each table and how many series it holds there. Last
          dates that only ONE series has, after a date where FULL_MIN series or more end together, are not the last
          full period. The fetcher's own table dates are set back to the full period, so the gap is asked again.
  plan()  the requests for one table. The fetcher's own request passes unchanged when it can bring as many series as
          are held, or when it already takes every value that the publisher lists (a table that LOST a value at the
          publisher is asked and stored as it is now: nothing blocks it). Otherwise the same periods are asked in the
          grain that is stored: a dimension of which the stored series have ONE value keeps that value, the others
          are asked with every value; the oldest periods first, in parts below the publisher's own limit, at most
          MAX_PARTS in one pass. A table whose stored keys carry the time dimension itself (rows from a time axis
          that was read wrongly once) has no width that can be trusted: the fetcher's own request passes.
          A table that read() set back gets the fetcher's own request from its newest stored date first, always: if
          one series really goes on alone, it is never held up by the others. more() then takes a part that brings
          this series alone as the answer that the others ended, and asks no other part.
          A table of which NOTHING is stored is asked whole too, all periods in every value: its first request took one
          value of each dimension once, and about 1,300 tables are held that way. All or nothing: a later pass follows
          what is stored, and the oldest periods can hold fewer series than the table. A part that does not come, or a
          refusal, stores nothing (Narrow). One period over the limit is asked in blocks, as below. Over NEW_CELLS or
          NEW_PARTS it is not asked at all (TooLarge): a load in parts takes it.
          A new table whose request the publisher REFUSES (400, 403, 404) is a failure on REFUSED_DAYS different days
          (Refused, counted in REFUSED_FILE beside the store). After that it is asked once a week, and the note of each
          pass has its name, but the source is judged without it. A timeout, 429 or 5xx is not counted and changes no
          count (scb raises an error for a 403, so there only a 400 and a 404 count). The count ends when the table is
          stored.
          A table held in ONE series stays in one series here; the note of the pass counts it (book), the log names it.
  older() a code that no stored series of the table has (a new list value, or a recoded one) came with the new periods:
          the periods before them are asked for it too, or the hole would stay without a word. When the publisher
          refuses them, or they are too many cells, the rows of the new codes are LEFT OUT and the known codes are
          stored: the public table goes on. LEFT_FILE beside the store keeps the table and the codes, and the note of
          each pass and the mail name them until the codes are stored (by a load, or by a pass in which their past
          comes) or the publisher no longer lists them (said in the log). If no known code has a row, nothing is stored and it is a failure: the table would stand still.
          A timeout, 429 or 5xx stores nothing of the table; it is asked again. Too many cells: up to PROBES older
          periods, spread over the past, the newest one included, are asked first; with no number in them the code
          begins now. When the time of the pass is too short for the requests, the table is deferred (Later).
          ONE PERIOD OVER THE LIMIT is asked in blocks: the longest lists are cut, each block is under the limit. The
          oldest periods first, as many as fit in PERIOD_CELLS and PERIOD_PARTS. All or nothing: a half period would
          move the last date and leave a hole. The last stored period is not asked again in blocks (it could cost 60
          requests in each pass): with no newer period the fetcher's own small request passes. A correction of that
          period comes when the whole table is read again; the log names each table that is asked in blocks.
          MEMORY: the rows of a pass are held until its files are merged. So the blocks and the new tables of one pass
          have PERIOD_CELLS together; the next such table is deferred to a later pass (Later). A table counts when its rows
          came, not when it is asked: one that fails in each pass takes no room from the others. Measured with the codes of
          a real Estonian table: 5 million cells that all have a number, asked in one pass, need 8.1 GB. The ordinary
          requests are not limited together (they ask their last period again in each pass and would take the room of the
          others); the log has the rows of the whole pass.
  Narrow  raised by plan() when one period in the stored grain is over PERIOD_CELLS or PERIOD_PARTS (for a table that was
          set back: one period over the limit is only booked, the own request goes). The stored rows stay, the last date
          does not move, and the pass is partial and names the table with both counts until a person decides: a load
          in parts, or the smaller grain on purpose.

Not seen: a break where the last dates hold two series or more, and a table with fewer than FULL_MIN series. When a
stop of the whole pass comes between two parts, the parts that came are asked again in a later pass."""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import time
from collections import Counter
from math import prod

from ... import blob, config
from ...errors import TransientError

FULL_MIN = 10
MAX_PARTS = 12
# Cells in one answer that a publisher allows, from `<api>/?config` (read 2026-12-24); ssb: from its API guide.
PUBLISHER_CELLS = {"statfin": 120_000, "stat_slovenia": 50_000_000, "stat_estonia": 25_000_000, "ssb": 800_000}
_DIM = re.compile(r":(?=[^:=]+=)")
MOST_CELLS = 1_000_000       # of ours, for the memory and the time of one answer

NEW_CELLS = 2_000_000        # a table that we never held and that is larger is not taken by a pass (memory: an estimate)
NEW_PARTS = 40               # and not one that needs more requests
PERIOD_CELLS = 5_000_000     # the same two limits for the newer periods of a held table, one period alone over the limit;
#                              and the most cells of one pass in blocks and in new tables together, and of one table's gap
PERIOD_PARTS = 60
# Latvia (read 2026-12-24): one of several measures comes back as "EliminatedValue", so this list is never cut; and at most
# so many codes in one request.
WHOLE_LISTS = {"stat_latvia": ("ContentsCode",)}
MOST_CODES = {"stat_latvia": 4_000}
REFUSED_DAYS = 7
REFUSED_FILE = "_refused_new_tables.json"     # {table: {"days": different days with a refusal, "last": the newest}}
LEFT_FILE = "_new_codes_left_out.json"         # {table: {list: [codes]}}
PROBES = 5
REQUEST_S = 10               # an estimate for one request with its pause, against the time that the pass has left
WIDTHS: dict = {}            # source -> its Width (finalize asks it for the names)
# Decided BY THE OWNER as too large to hold: the log names them, the mail does not. {(source, table): reason}
# Empty: the rule is to load every table in full.
NOT_HELD: dict = {}


class Narrow(TransientError):
    """The request would bring fewer series than are held, or the rows have the time axis in the key. The text names the
    table; the callers book it."""

    def book(self, tally) -> None:
        tally.transient_unit(str(self))


class Refused(Narrow):
    """The publisher refused a request of a new table. `n`: on how many days, this one included."""

    def __init__(self, table: str, why: str, n: int):
        super().__init__(f"{table}: {why} (refused on {n} day{'s' * (n != 1)})")
        self.table, self.n = table, n

    def book(self, tally) -> None:
        if self.n < REFUSED_DAYS:
            tally.transient_unit(str(self))
            return
        tally.refused_long.append(self.table)
        tally.empty_unit(str(self))
        print(f"[new table refused for a long time] {self}", flush=True)


class Later(Narrow):
    """The pass has not the time or the memory for these requests. Nothing is stored, the table is asked again."""

    def book(self, tally) -> None:
        tally.deferred_unit(str(self))


class TooLarge(Narrow):
    """A new table that a pass can not take. No failure: a failure in each pass would hide the next real one. The note of
    the pass and the daily mail have its name until a load in parts has brought it, or until it stands in NOT_HELD."""

    def __init__(self, source: str, table: str, why: str):
        super().__init__(f"{table}: {why}")
        self.source, self.table = source, table

    def book(self, tally) -> None:
        listed = (self.source, self.table) in NOT_HELD
        if not listed:
            tally.too_large.append(self.table)
        tally.empty_unit(str(self))
        print(f"[{self.source}] table not taken{' (NOT_HELD)' if listed else ''}: {self}", flush=True)


def _names(lists: dict, n: int) -> str:
    """REG=1/2/3 and 7 more, SEX=9"""
    return ", ".join(f"{c}={'/'.join(map(str, v[:n]))}{f' and {len(v) - n} more' if len(v) > n else ''}" for c, v in lists.items())


class Width:
    def __init__(self, source: str):
        self.source = source
        self.held: dict[str, int] = {}        # table -> series held in its last full period
        self.keys: dict[str, list] = {}       # table -> the keys of these series
        self.until: dict[str, dt.date] = {}   # table -> its last full period
        self.newest: dict[str, dt.date] = {}  # table that read() set back -> its newest stored date
        self.left: dict[str, str] = {}        # table -> what this pass did not ask
        self.all: dict[str, list] = {}        # table -> the keys of all its stored series
        self.asked: dict[str, tuple] = {}     # table -> what plan() was given (older() reads it)
        self.series: dict[str, int] = {}      # table -> series stored, the ended ones too
        self.one: dict[str, int] = {}         # table held in one series -> the series that the publisher lists
        self.new: dict[str, int] = {}         # table of which nothing is stored, asked whole -> its requests
        self.blocks: dict[str, int] = {}      # table whose periods are asked in blocks -> its requests
        self._refused: dict | None = None     # REFUSED_FILE, read when a new table is asked
        self._left_out: dict | None = None    # LEFT_FILE
        self._bad: set = set()                # files that could not be read: they are not written over
        self.began = False                    # read() ran in this process
        self.deadline = None                  # the pass's Deadline, set by the fetcher
        self._used: list = [None, 0, 0]       # [the deadline = the pass, its cells in blocks and new tables that came, its rows]
        self._pending: tuple = ("", 0)        # (large table that is asked now, its cells)
        WIDTHS[source] = self

    def limit(self, ours: int) -> int:
        """The publisher's limit less a tenth, never under the fetcher's own."""
        return max(ours, min(PUBLISHER_CELLS.get(self.source, 0) * 9 // 10, MOST_CELLS))

    def read(self, last: dict, table_of, dates: dict) -> None:
        """`last`: {series_key: its last plausible date}. `dates`: the fetcher's {table: last date}, changed in place."""
        ends: dict[str, Counter] = {}
        for key, d in last.items():
            ends.setdefault(table_of(key), Counter())[d] += 1
        self.series.update({t: sum(n.values()) for t, n in ends.items()})
        self._refused = self._left_out = None                  # the files are read again in each pass
        self._bad.clear()
        self.began = True
        full: dict[str, dt.date] = {}
        for table, n in ends.items():
            self.newest.pop(table, None)
            days = sorted(n, reverse=True)
            alone = next((i for i, d in enumerate(days) if n[d] > 1), 0)        # the newest dates with one series each
            if alone and n[days[alone]] >= FULL_MIN and dates.get(table) == days[0]:
                full[table] = dates[table] = days[alone]
                self.newest[table] = days[0]
                print(f"[{self.source}] {table}: one series has rows after {days[alone]}, {n[days[alone]]:,} end there; "
                      f"asked again from {days[alone]}", flush=True)
            else:
                full[table] = max(days[:2], key=n.get)
            self.held[table] = n[full[table]]
            self.until[table] = full[table]
        self.keys.update({t: [] for t in full})
        self.all.update({t: [] for t in full})
        for key, d in last.items():
            self.all[table_of(key)].append(key)
            if full[t := table_of(key)] == d:
                self.keys[t].append(key)

    def _stored_values(self, table: str) -> dict:
        return self._values(self.keys.get(table, ()))

    @staticmethod
    def _values(keys) -> dict:
        """{dimension: its values in the keys `<table>:<code>=<value>:<code>=<value>`}"""
        out: dict[str, set] = {}
        for key in keys:
            for part in _DIM.split(key)[1:]:
                code, _, value = part.partition("=")
                out.setdefault(code, set()).add(value)
        return out

    def plan(self, table: str, query: list, variables: list, time_code, parse, ours: int) -> list:
        """The PxWeb queries to send for `table`, the oldest periods first. `parse`: time code -> date or None."""
        held, self._pending = self.held.get(table, 0), ("", 0)
        self.remember(table, query, variables, time_code, parse, ours)
        self.left.pop(table, None)
        self.one.pop(table, None)
        self.new.pop(table, None)
        self.blocks.pop(table, None)
        sizes = {v.get("code"): len(v.get("values") or []) for v in variables if v.get("values")}
        asked = {q["code"]: q["selection"]["values"] for q in query}
        dims = [c for c in asked if c != time_code]
        n = prod(len(asked[c]) for c in dims)
        if time_code in asked and held < 2:
            whole = prod(sizes.get(c, 1) for c in dims)
            if held:
                if whole > 1 and self.series.get(table, held) < 2:
                    self.one[table] = whole
                return [query]
            return [query] if n >= whole else self._new(table, query, variables, time_code, parse, ours, whole)
        if time_code not in asked or n >= held or all(len(asked[c]) >= sizes.get(c, 0) for c in dims):
            return [query]
        stored, listed = self._stored_values(table), {v.get("code"): list(v.get("values") or []) for v in variables}
        if time_code in stored:
            return [query]
        values = {c: [x for x in listed[c] if x in stored[c]] or asked[c] if len(stored.get(c, ())) == 1 else listed[c]
                  for c in dims}
        full, limit = prod(len(values[c]) for c in dims), self.limit(ours)
        step = limit // full
        newest = self.newest.get(table)
        if step < 1:
            if newest:
                self.left[table] = f"the gap of {held:,} series (one period is {full:,} cells, the limit {limit:,}) is"
                return [query]
            blocks = self._cut(values, limit)
            fit = min(PERIOD_CELLS // full, PERIOD_PARTS // len(blocks))
            if fit < 1:
                raise Narrow(f"{table}: {held:,} series held in the last full period, the request takes {n:,}; one period "
                             f"in the stored grain is {full:,} cells in {len(blocks):,} requests, over the limit of "
                             f"{PERIOD_CELLS:,} cells or {PERIOD_PARTS} requests - not asked, stored rows kept, a job of "
                             f"its own is needed")
            times = sorted((c for c in asked[time_code] if (parse(c) or dt.date.max) > self.until[table]),
                           key=lambda c: parse(c) or dt.date.max)
            if not times:
                return [query]
            if len(times) > fit:
                self.left[table] = f"{len(times) - fit} newer period(s)"
            self.blocks[table] = len(blocks) * len(times[:fit])
            print(f"[{self.source}] {table}: one period of {full:,} cells is over the limit - {len(times[:fit])} newer period(s) asked "
                  f"in {self.blocks[table]} blocks; the last stored period is not asked again (a correction needs a whole reading)",
                  flush=True)
            self._in_time(table, self.blocks[table])
            self._room(table, full * len(times[:fit]))
            return [self._query(query, time_code, [c], b) for c in times[:fit] for b in blocks]
        times = sorted(asked[time_code], key=lambda c: parse(c) or dt.date.max)
        own = [c for c in times if newest and (parse(c) or dt.date.min) >= newest]
        parts = [times[i:i + step] for i in range(0, len(times), step)]
        most = max(1, min(MAX_PARTS, PERIOD_CELLS // (step * full)) - bool(own))
        if len(parts) > most:
            self.left[table] = f"{sum(len(p) for p in parts[most:])} newer period(s)"
        return [[{"code": c, "selection": {"filter": "item", "values": part if c == time_code else (
            asked[c] if part is own else values[c])}} for c in asked] for part in ([own] if own else []) + parts[:most]]

    def _new(self, table: str, query: list, variables: list, time_code, parse, ours: int, whole: int) -> list:
        """The requests for a table of which nothing is stored and whose own request leaves values out."""
        listed, limit = {v.get("code"): list(v.get("values") or []) for v in variables}, self.limit(ours)
        times = sorted(next(q for q in query if q["code"] == time_code)["selection"]["values"],
                       key=lambda c: parse(c) or dt.date.max)
        large, parts = whole * len(times) > NEW_CELLS, []
        for b in () if large else self._cut({q["code"]: listed[q["code"]] for q in query if q["code"] != time_code}, limit):
            step = max(1, limit // prod(map(len, b.values())))
            parts += [(b, times[i:i + step]) for i in range(0, len(times), step)]
        if large or len(parts) > NEW_PARTS:
            why = f"{NEW_CELLS:,} cells for a new table" if large else f"{NEW_PARTS} requests for a new table"
            raise TooLarge(self.source, table, f"a new table of {whole:,} series and {len(times):,} periods, over the limit "
                                               f"of {why} - nothing stored, a load in parts is needed")
        self.new[table] = len(parts)
        was = self._refusals().get(table)
        if was and was["days"] >= REFUSED_DAYS and (self._today() - dt.date.fromisoformat(was["last"])).days < 7:
            raise Refused(table, f"a new table, not asked again before 7 days after {was['last']} - nothing stored", was["days"])
        self._room(table, whole * len(times))
        return [self._query(query, time_code, part, b) for b, part in parts]

    @staticmethod
    def _query(query: list, time_code, times: list, values: dict) -> list:
        return [{"code": q["code"], "selection": {"filter": "item", "values":
                 times if q["code"] == time_code else values[q["code"]]}} for q in query]

    @staticmethod
    def _today() -> dt.date:
        return dt.datetime.now(dt.timezone.utc).date()

    def _refusals(self) -> dict:
        if self._refused is None:
            self._refused = {t: v for t, v in self._load(REFUSED_FILE).items() if t not in self.all}    # stored: it ends
        return self._refused

    def _load(self, name: str) -> dict:
        try:
            raw = blob.read_bytes(os.path.join(config.source_dir(self.source), name))
            return dict(json.loads(raw.decode("utf-8"))) if raw else {}
        except Exception as e:                                           # noqa: BLE001 - said, and not written over
            print(f"[{self.source}] {name} could not be read ({type(e).__name__})", flush=True)
            self._bad.add(name)
            return {}

    def _save(self, name: str, what: dict) -> bool:
        """False when it is not on record. A file that could not be read is never written over: it holds other tables."""
        if name in self._bad:
            return False
        try:
            blob.write_bytes_atomic(os.path.join(config.source_dir(self.source), name),
                                    json.dumps(what, indent=1, sort_keys=True).encode("utf-8"))
            return True
        except Exception as e:                                           # noqa: BLE001 - said; the caller decides
            print(f"[{self.source}] {name} could not be written ({type(e).__name__})", flush=True)
            return False

    def _lefts(self) -> dict:
        """LEFT_FILE without the codes that are stored now"""
        if self._left_out is None:
            self._left_out = {}
            for t, lists in self._load(LEFT_FILE).items():
                have = self._values(self.all.get(t, ()))
                rest = {c: r for c, codes in lists.items() if (r := [x for x in codes if x not in have.get(c, ())])}
                if rest:
                    self._left_out[t] = rest
        return self._left_out

    def left_names(self) -> list:
        """For the note of the pass: each table with new codes that are not stored, and the first of them."""
        if not self.began:
            return []
        out = [f"{t} {_names(c, 2)}" for t, c in sorted(self._lefts().items())]
        if LEFT_FILE in self._bad:
            out.append(f"{LEFT_FILE} could not be read")
        return out

    @staticmethod
    def _has(key: str, lists: dict) -> bool:
        return any(v in lists.get(c, ()) for c, _, v in (p.partition("=") for p in _DIM.split(key)[1:]))

    def _leave_out(self, table: str, rows: list, fresh: dict, why: str) -> list:
        """Takes the rows of the new codes out of `rows` and puts the codes on record. No known code left: a failure."""
        known = [r for r in rows if not self._has(r[0], fresh)]
        if not known:
            raise Narrow(f"{why} - and no known code has a row (the publisher changed the whole list): nothing stored. To do: "
                         f"load the whole table with the new codes; the series of the old codes stay")
        kept = dict(self._lefts())
        old = kept.get(table, {})
        kept[table] = {c: sorted({*old.get(c, ()), *fresh.get(c, ())}) for c in {*old, *fresh}}
        if kept[table] != old and not self._save(LEFT_FILE, kept):
            raise Narrow(f"{why} - the codes could not be put on record, so nothing is stored")
        self._left_out = kept
        print(f"[{self.source}] {why} - {len(rows) - len(known):,} row(s) of the new code(s) left out, "
              f"{len(known):,} row(s) of known codes stored", flush=True)
        rows[:] = known
        return []

    def _room(self, table: str, cells: int) -> None:
        """No room left in this pass: the table is deferred. The first one always has room. _came() counts it."""
        used = self._of_pass()[1]
        if used and used + cells > PERIOD_CELLS:
            raise Later(f"{table}: {cells:,} cells, and this pass has {used:,} of {PERIOD_CELLS:,} for large tables already")
        self._pending = (table, cells)

    def _of_pass(self) -> list:
        if self._used[0] is not self.deadline or self.deadline is None:
            self._used = [self.deadline, 0, 0]
        return self._used

    def _came(self, table: str, rows: int) -> None:
        used = self._of_pass()
        used[2] += rows
        if self._pending[0] == table and rows:
            used[1] += self._pending[1]
            self._pending = ("", 0)

    def rows_of_pass(self) -> int:
        return self._used[2]

    def _in_time(self, table: str, n: int) -> None:
        budget, t0 = getattr(self.deadline, "budget", None), getattr(self.deadline, "t0", None)
        if isinstance(budget, (int, float)) and isinstance(t0, (int, float)):
            left = budget - (time.monotonic() - t0)
            if n * REQUEST_S > left:
                raise Later(f"{table}: {n} request(s) belong together, {max(left, 0):.0f} s of the pass left")

    def refused(self, table: str, part: int = 1) -> Narrow | None:
        """What to book or raise when the publisher REFUSED a request (400, 403, 404) of a new table, or a block of one
        period. None: any other request, the fetcher's own rule."""
        if table in self.blocks:
            return Narrow(f"{table}: request {part} of {self.blocks[table]} for one period was refused - nothing stored")
        if table not in self.new:
            return None
        day, all_ = self._today().isoformat(), self._refusals()
        was = all_.get(table, {"days": 0, "last": ""})
        if was["last"] != day:
            all_[table] = was = {"days": was["days"] + 1, "last": day}
            self._save(REFUSED_FILE, all_)                               # not on record: it stays a failure
        return Refused(table, f"a new table, request {part} of {self.new[table]} for all its values was refused - "
                              f"nothing stored", was["days"])

    def remember(self, table: str, query: list, variables: list, time_code, parse, ours: int) -> None:
        """For older(). plan() calls it; a fetcher calls it for a request that does not go through plan()."""
        self.asked[table] = (query, variables, time_code, parse, ours)
        if not (was := self._lefts().get(table)):
            return
        listed = {v.get("code"): set(v.get("values") or ()) for v in variables}
        gone = {c: r for c, codes in was.items() if listed.get(c) and (r := [x for x in codes if x not in listed[c]])}
        if gone:
            rest = {c: r for c, codes in was.items() if (r := [x for x in codes if x not in gone.get(c, ())])}
            kept = {t: v for t, v in {**self._lefts(), table: rest}.items() if v}
            if self._save(LEFT_FILE, kept):
                self._left_out = kept
                print(f"[{self.source}] {table}: the publisher no longer lists {_names(gone, 3)[:200]} - taken off the record of codes "
                      f"left out", flush=True)

    def older(self, table: str, rows: list, ask) -> list:
        """The rows of the older periods for the codes that are in `rows` and in no stored series. [] = no such code, or
        their rows were taken out of `rows` (changed in place) and the codes are on record. Each fetcher calls it for each
        table whose rows came, so it also counts them."""
        behind = self._older(table, rows, ask)
        self._came(table, len(rows) + len(behind))
        return behind

    def _older(self, table: str, rows: list, ask) -> list:
        stored, asked = self._values(self.all.get(table, ())), self.asked.get(table)
        if not stored or not rows or asked is None:
            return []
        query, variables, time_code, parse, ours = asked
        listed, came = {v.get("code"): list(v.get("values") or []) for v in variables}, self._values({r[0] for r in rows})
        have, fresh = {}, {}
        for q in query:
            c = q["code"]
            if c == time_code:
                continue
            if came.get(c) == {"EliminatedValue"}:        # Latvia, a list with one code: the answer does not name it
                have[c] = q["selection"]["values"]
                continue
            if c not in stored and c in came:
                print(f"[{self.source}] {table}: the stored keys have no dimension {c!r} - older periods not asked", flush=True)
                return []
            have[c] = [x for x in listed.get(c, ()) if x in stored.get(c, ()) or x in came.get(c, ())] or q["selection"]["values"]
            if c in stored and (new := [x for x in have[c] if x not in stored[c]]):
                fresh[c] = new
        dated = sorted(((d, c) for c in listed.get(time_code, ()) if (d := parse(c)) is not None), key=lambda x: x[0])
        first = min((d for c in next((q["selection"]["values"] for q in query if q["code"] == time_code), ())
                     if (d := parse(c)) is not None), default=None)
        times = [c for d, c in dated if first is not None and d < first]
        if not fresh or not times or time_code in stored:
            return []
        limit, blocks, done, uncut = self.limit(ours), [], set(), WHOLE_LISTS.get(self.source, ())
        for c, new in fresh.items():                      # disjoint: a pair of two new codes is in the first block only
            block = {k: v if k in uncut else new if k == c else [x for x in v if x not in fresh.get(k, ())] if k in done else v
                     for k, v in have.items()}
            done.add(c)
            if all(block.values()):
                blocks += self._cut(block, limit)
        cells = sum(prod(map(len, b.values())) for b in blocks) * len(times)
        asks = []
        for b in blocks if cells <= NEW_CELLS else ():
            step = limit // prod(map(len, b.values()))
            asks += [(b, times[i:i + step]) for i in range(0, len(times), step)]
        what = f"{table}: {len(times):,} older period(s) of new code(s) {_names(fresh, 3)[:200]}"
        large = not asks or len(asks) > NEW_PARTS
        if large:
            n = min(PROBES, len(times))
            some = [times[-1 - i * (len(times) - 1) // max(n - 1, 1)] for i in range(n)]      # the newest and the oldest too
            asks = []
            for b in blocks:
                step = limit // prod(map(len, b.values()))
                asks += [(b, some[i:i + step]) for i in range(0, len(some), step)]
            why = f"{what}: {cells:,} cells, too many for a pass, a load in parts is needed"
            if len(asks) > NEW_PARTS:
                return self._leave_out(table, rows, fresh, why)
        self._in_time(table, len(asks))
        got = []
        for b, part in asks:
            r = self._part(b, part, query, time_code, ask, what)
            if r is None:
                return self._leave_out(table, rows, fresh, f"{what}: refused by the publisher")
            if large and any(self._has(x[0], fresh) for x in r):
                return self._leave_out(table, rows, fresh, why)
            got += r
        if any(c in uncut for c in fresh):                # asked with the known codes, which are stored already
            got = [(k, d, v) for (k, d), v in {(k, d): v for k, d, v in got if self._has(k, fresh)}.items()]
        if large:
            print(f"[{self.source}] {what}: no number in {', '.join(some)}, so the code(s) begin now", flush=True)
        else:
            print(f"[{self.source}] {what}: asked in {len(asks)} request(s), {len(got):,} row(s)", flush=True)
        return got

    def _cut(self, block: dict, limit: int) -> list:
        """The block in blocks of at most `limit` cells for one period: its longest list is cut in the longest pieces
        that fit, or in halves when even one of its codes is over the limit; then the next longest."""
        todo, out, uncut = [block], [], WHOLE_LISTS.get(self.source, ())
        codes = MOST_CODES.get(self.source, 0) * 9 // 10 or None
        while todo:
            b = todo.pop()
            cells, many = prod(map(len, b.values())), sum(map(len, b.values()))
            c = max((k for k in b if k not in uncut), key=lambda k: len(b[k]), default=None)
            if (cells <= limit and (codes is None or many <= codes)) or c is None or len(b[c]) < 2:
                out.append(b)
                continue
            n = len(b[c])
            size = limit // (cells // n) or (n + 1) // 2
            if codes is not None:
                size = min(size, codes - (many - n)) if codes > many - n else (n + 1) // 2
            todo += [{**b, c: b[c][i:i + size]} for i in reversed(range(0, n, size))]
        return out

    def _part(self, block: dict, times: list, query: list, time_code, ask, what: str) -> list | None:
        """The rows, or None when the publisher refused."""
        try:
            return ask([{"code": q["code"], "selection": {"filter": "item", "values":
                        times if q["code"] == time_code else block[q["code"]]}} for q in query])
        except TransientError as e:
            if type(e) is not TransientError:
                raise                        # a stop of the whole pass: the fetcher's own
            print(f"[{self.source}] {what}: {str(e)[:120]}", flush=True)
            raise Narrow(f"{what} did not come - nothing stored") from e

    def alone(self, table: str, rows: list) -> bool:
        """A part of a table that was set back brought one series or none: the others ended there too, nothing is owed."""
        if table not in self.newest or len({r[0] for r in rows}) > 1:
            return False
        self.left.pop(table, None)
        return True

    def more(self, table: str, queries: list, ask) -> list:
        """The rows of the parts after the first. `ask(query)`: rows, or None for a refusal. The first part that does
        not come ends the table for this pass: the parts before it are older, so no gap stands behind them."""
        rows: list = []
        for i, q in enumerate(queries):
            came = True
            try:
                got = ask(q)
            except TransientError as e:
                if type(e) is not TransientError:
                    raise                    # a stop of the whole pass (a long Retry-After, the budget): the fetcher's own
                got, came = None, False
                print(f"[{self.source}] {table}: part {i + 2} did not come - {str(e)[:120]}", flush=True)
            if got is None:
                if table in self.new and came:
                    raise self.refused(table, i + 2)
                if table in self.new:
                    raise Narrow(f"{table}: a new table, request {i + 2} of {self.new[table]} for all its values did not "
                                 f"come - nothing stored")
                if table in self.blocks:
                    raise Narrow(f"{table}: request {i + 2} of {self.blocks[table]} for one period did not come - nothing "
                                 f"stored, a half period would leave a hole")
                self.left[table] = f"{len(queries) - i} of {len(queries) + 1} parts"
                break
            if self.alone(table, got):
                break
            rows += got
        return rows

    def _at_one_value(self, table: str) -> str:
        """"SEX 1 of 3" for each list of which every stored series has the same one code, though the publisher lists more.
        That is a table held at its totals (or one that got a second code just now): a whole reading brings the rest."""
        stored, asked = self._values(self.all.get(table, ())), self.asked.get(table)
        if not stored or asked is None or asked[2] in stored:
            return ""
        size = {v.get("code"): len(v.get("values") or []) for v in asked[1]}
        return ", ".join(f"{c} 1 of {size[c]:,}" for c, v in stored.items() if len(v) == 1 and c != asked[2] and size.get(c, 0) > 1)

    def book(self, tally, table: str) -> None:
        """Say in the tally what plan() or more() left for a later pass, and that a table is held in one series only."""
        if table in self.one:
            tally.one_series.append(f"{table} (1 of {self.one.pop(table):,})")
        elif at_one := self._at_one_value(table):
            tally.one_value.append(f"{table} ({at_one})")
        if table in self.left:
            tally.deferred_unit(f"{table}: {self.left.pop(table)} not asked yet")
