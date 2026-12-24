"""merge_and_write — the extension invariant.

A write either ADVANCES last_obs_date / obs_count for a unit, or it is a no-op.
It NEVER replaces good data with fewer or zero rows. This guards two bug classes:
  - "skip series if key already present" -> existing series freeze (67 sources)
  - "silently write a 0-row group, then mark done" (bea)

mode='merge'     : union new rows with the existing parquet, dedup on dedup_keys
                   (new rows win on revision), sort, publish atomically.
mode='overwrite' : new_table IS the full content (whole-table refresh); still
                   never-shrink checked before publish.

Cloud portability (UPDATER_BUILD_PLAN.md §1.3): merge_and_write accepts an
optional blob= handle. With blob=None (the default) behavior is byte-identical
to the original local-filesystem path. With a Blob (e.g. blob.R2Blob in CI),
out_path is the object KEY and the same read-modify-write + invariants run
against R2: GET existing object -> concat/dedup/never-shrink -> single atomic
PUT. The invariants themselves are one shared code path — only the I/O layer
switches — so local and cloud publishes can never drift apart.
"""
from __future__ import annotations

import datetime as dt
import io
import os
import threading

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import blob as fsblob
from . import merge_guard, revisions
from . import unrecorded
from .errors import DefinitiveError

DEDUP_KEYS = ("series_key", "obs_date")


def _max_obs_date(table) -> str | None:
    if table.num_rows == 0 or "obs_date" not in table.column_names:
        return None
    m = pc.max(table.column("obs_date")).as_py()
    return str(m) if m is not None else None


# Promote a string column PRE-EMPTIVELY once it gets near Arrow's 2 GiB int32-offset
# ceiling. 1 GiB leaves room for the concat that follows to double it without crossing.
_LARGE_STRING_TRIGGER = 1 << 30


def _needs_large_string(table) -> bool:
    """True if any 32-bit `string` column is close enough to 2 GiB to be worth promoting."""
    for name in table.column_names:
        col = table.column(name)
        if col.type == pa.string() and col.nbytes >= _LARGE_STRING_TRIGGER:
            return True
    return False


def _same_vals(a, b):
    """Element-wise 'these two values are THE SAME OBSERVATION' — the value-identity
    used by the changed-key report. GROUPING semantics like the key comparison below:
    null==null is SAME, and (for floats) NaN==NaN is SAME — IEEE equality would report
    a NaN-valued row as 'revised' on every re-fetch, forever. Otherwise BITWISE
    equality, deliberately: a publisher restating 1.0 as 1.0000001 IS a revision, and
    a tolerance would be a policy hidden inside a mechanism (step-2 decision in
    PHASE3_CURSOR_CONTRACT_BRIEF.md)."""
    same = pc.or_(pc.fill_null(pc.equal(a, b), False),
                  pc.and_(pc.is_null(a), pc.is_null(b)))
    if pa.types.is_floating(a.type) and pa.types.is_floating(b.type):
        same = pc.or_(same, pc.and_(pc.fill_null(pc.is_nan(a), False),
                                    pc.fill_null(pc.is_nan(b), False)))
    return same


def _collect_changed(t, keys, same_as_next, n_existing, out):
    """Fill `out` with {series_key: max changed obs_date (str|None)} from the dedup's
    own sorted working table — the ONLY place that knows what actually changed.

    `t` is sorted by (keys..., __i) with existing rows carrying __i < n_existing, so
    within one dedup-key RUN the existing rows are a contiguous PREFIX and the run has
    AT MOST ONE existing->new transition. That is what makes this a set of linear
    vector passes with positional per-run alignment — kept-row, first-row and
    transition-row index arrays each hold at most one entry per run, all ascending —
    and never a group_by (the 0xC0000005 class this module already bans).

    A run is CHANGED iff it is all-new (an observation key we did not have), or its
    kept (winning) value differs from the last EXISTING row's value under _same_vals —
    i.e. what a derived CSV would SERVE for that key changed. A boundary re-fetch that
    re-returns the identical value is NOT a change (the false-positive class the
    fetched-keys channel institutionalises). An all-existing run is untouched. If the
    table has no `value` column, every collision run reports changed — over-reporting
    is the safe direction and the caller opted into a report, not a guess.
    """
    n = t.num_rows
    series = t.column(keys[0]).combine_chunks()
    idx = t.column("__i").combine_chunks()
    new_flag = pc.greater_equal(idx, pa.scalar(n_existing, pa.int64()))
    obs = (t.column("obs_date").combine_chunks()
           if "obs_date" in t.column_names else None)
    val = (t.column("value").combine_chunks()
           if "value" in t.column_names else None)

    if n == 1:
        if new_flag[0].as_py():
            d = obs[0].as_py() if obs is not None else None
            d = str(d) if d is not None else None
            s = series[0].as_py()
            prev = out.get(s)
            # The same max-merge rule as the loop at the bottom, NOT a plain assignment: `out`
            # can already hold this series when merge_and_write_bounded feeds a stream chunk by
            # chunk, and a one-row chunk carrying a null date used to overwrite the series'
            # real max with None (caught by tests/test_bounded_merge.py's randomized cases).
            # With an empty `out` — every merge_and_write call — the result is unchanged.
            if s not in out or (d is not None and (prev is None or d > prev)):
                out[s] = d
        return

    sarn = (same_as_next.combine_chunks()
            if hasattr(same_as_next, "combine_chunks") else same_as_next)
    sarn = pc.cast(sarn, pa.bool_())
    not_same = pc.invert(sarn)
    true1 = pa.array([True], pa.bool_())
    keep = pa.concat_arrays([not_same.combine_chunks() if hasattr(not_same, "combine_chunks")
                             else not_same, true1])
    first = pa.concat_arrays([true1, not_same.combine_chunks()
                              if hasattr(not_same, "combine_chunks") else not_same])
    # one entry per run, ascending — the positional alignment everything below rides on
    kept_idx = pc.indices_nonzero(keep)
    first_idx = pc.indices_nonzero(first)

    # existing->new transition INSIDE a run: same key, lhs existing, rhs new. The
    # transition row IS the last existing row of its run (the value a CSV served).
    trans = pc.and_(sarn, pc.and_(pc.invert(new_flag.slice(0, n - 1)),
                                  new_flag.slice(1, n - 1)))
    trans_idx = pc.indices_nonzero(trans)

    run_all_new = pc.take(new_flag, first_idx)          # run's first row is new -> no history
    # Two DISJOINT changed populations (a run with a transition has existing history,
    # so it is never all-new), each taken directly — no run-universe scatter needed:
    parts = [pc.take(kept_idx, pc.indices_nonzero(run_all_new))]
    if len(trans_idx):
        # run id = rank of the run start; maps each transition to its run, so the
        # transition rows and the kept rows of those same runs align element-wise.
        run_id = pc.subtract(pc.cumulative_sum(pc.cast(first, pa.int64())),
                             pa.scalar(1, pa.int64()))
        kept_of_t = pc.take(kept_idx, pc.take(run_id, trans_idx))
        if val is not None:
            rev = pc.invert(_same_vals(pc.take(val, trans_idx), pc.take(val, kept_of_t)))
        else:
            rev = pa.array([True] * len(trans_idx), pa.bool_())
        parts.append(pc.take(kept_of_t, pc.indices_nonzero(rev)))
    changed_pos = pa.concat_arrays([p.combine_chunks() if hasattr(p, "combine_chunks")
                                    else p for p in parts])
    if not len(changed_pos):
        return
    ch_series = pc.take(series, changed_pos)
    ch_obs = pc.take(obs, changed_pos) if obs is not None else None
    if isinstance(out, _Folded) and ch_obs is not None:
        # a giant: up to every row of a batch changed. One step for each series, not one for each row.
        g = pa.table({"s": ch_series, "d": ch_obs}).group_by("s").aggregate([("d", "max")])
        ch_series, ch_obs = (g.column(c).combine_chunks() for c in ("s", "d_max"))
        changed_pos = ch_series
    for i in range(len(changed_pos)):        # bounded by changed_keys_cap at entry
        s = ch_series[i].as_py()
        d = ch_obs[i].as_py() if ch_obs is not None else None
        d = str(d) if d is not None else None
        prev = out.get(s)
        if s not in out or (d is not None and (prev is None or d > prev)):
            out[s] = d


# WHAT DID THE MERGES OF THIS UNIT CHANGE? (2026-12-23) Counted for the orchestrator, for every merge of this process,
# whatever the caller asked for. About 100 fetchers judge a pass by the ROWS it added; a publisher that only corrects
# numbers adds none, so the pass read "no_change", the CSV step did not run and users kept the old value (ledger
# R1125, for all of them). And a fetcher's cursors name what it READ, cut at a cap, not what changed.
# Two steps: _note_changes writes to the merge in work (this thread's _TLS.pending); _commit_changes moves that into
# the unit's report, AFTER the file is written. A merge that is refused or fails leaves nothing.
# NOT counted: a merge in another process, a writer that does not use this module, a change in a column other than
# `value` (the served CSV holds series_id, obs_date, value).
WHOLE_MIN_ROWS = 1_000                       # below this many stored rows the rule whole=True does not judge
CHANGED_NAMED_CAP = 500_000                  # named series for each unit; above it the report says "not all named"
CHANGED_ROWS_CAP = 5_000_000                 # changed rows of one merge; above it the names are not collected (memory)
CHANGED_STEP_ROWS = 1_000_000                # rows of the sorted table that the count looks at in one step (memory)
_CHANGES_LOCK = threading.Lock()
_TLS = threading.local()


def _no_changes() -> dict:
    return {"merges": 0, "revised_rows": 0, "revised": set(), "added": set(), "all_named": True, "seen": set(),
            "values": revisions.Count()}


_CHANGES = _no_changes()


def begin_change_report() -> None:
    """Start of one unit's run (orchestrate.run_once)."""
    with _CHANGES_LOCK:
        _CHANGES.clear()
        _CHANGES.update(_no_changes())


def change_report() -> dict:
    """What the written merges of this unit changed:
    revised_rows  stored rows whose value was replaced
    revised       the series of those rows          added   the series that got a new row
    all_named     False: a set is not complete      seen    some series keys of the new data, changed or not
    merges        number of merges that were written
    values        revisions.Count: how many stored values were changed, and by how much."""
    with _CHANGES_LOCK:
        return {k: set(v) if isinstance(v, set) else v for k, v in _CHANGES.items()}


class _Folded(dict):
    """A changed-key report whose keys are folded by `fold` (a series to its table) as they come in, so that its size is
    the number of tables and not of series. _collect_changed only asks `in`, get and []= of it."""

    def __init__(self, fold):
        super().__init__()
        self._fold = lambda k: None if k is None else fold(k)

    def __contains__(self, k):
        return super().__contains__(self._fold(k))

    def get(self, k, default=None):
        return super().get(self._fold(k), default)

    def __setitem__(self, k, v):
        super().__setitem__(self._fold(k), v)


def _what_changes(final, keys, old_rows) -> "dict | None":
    """The counted change of the file that is about to be written, for unrecorded.before_write; None = not known. In a new
    file every series is new."""
    if old_rows:
        return getattr(_TLS, "pending", None)
    if not keys or keys[0] not in final.column_names:
        return None
    names = pc.unique(final.column(keys[0]))
    if len(names) > unrecorded.NAMES_MAX:
        return None
    return {"all_named": True, "revised_rows": 0, "revised": set(), "added": {k for k in names.to_pylist() if k is not None}}


def _commit_changes() -> None:
    p, _TLS.pending = getattr(_TLS, "pending", None), None
    with _CHANGES_LOCK:
        _CHANGES["merges"] += 1
        if not p:
            _CHANGES["values"].not_counted += 1           # mode="overwrite": nothing compared the old rows
            return
        _CHANGES["values"].join(p["values"])
        _CHANGES["revised_rows"] += p["revised_rows"]
        _CHANGES["all_named"] &= p["all_named"]
        _CHANGES["seen"] |= p["seen"]
        for name in ("revised", "added"):
            _CHANGES[name] |= p[name]
            if len(_CHANGES[name]) > CHANGED_NAMED_CAP:
                _CHANGES[name], _CHANGES["all_named"] = set(sorted(_CHANGES[name], key=str)[:CHANGED_NAMED_CAP]), False


class _Names:
    """The names of one kind (revised, added, seen) of ONE call of _note_changes, taken in steps: a whole merge in memory, one
    batch of the bounded merge. Together the steps do what one step over all rows of the call did: more than
    CHANGED_ROWS_CAP rows = no name of this call; of more than CHANGED_NAMED_CAP names the first ones
    in order are kept. most: only that many rows, the first ones."""

    def __init__(self, p, kind, most=None):
        self.p, self.into, self.before, self.rows, self.most = p, p[kind], set(p[kind]), 0, most

    def take(self, series, rows) -> None:
        if self.most is not None:
            rows = rows[:self.most - self.rows]
        self.rows += len(rows)
        if self.rows > CHANGED_ROWS_CAP:
            self.into.clear()
            self.into.update(self.before)
            self.p["all_named"] = False
        elif len(rows):
            fold = self.p.get("fold") or (lambda k: k)    # merge_and_write_bounded(fold_key=...)
            self.into.update(fold(k) for k in pc.unique(pc.take(series, pa.array(rows))).to_pylist() if k is not None)
            if len(self.into) > 2 * CHANGED_NAMED_CAP:
                self.cut()

    def cut(self) -> None:
        if len(self.into) > CHANGED_NAMED_CAP:
            self.p["all_named"] = False
            for k in sorted(self.into, key=str)[CHANGED_NAMED_CAP:]:
                self.into.discard(k)


def _note_changes(t, keys, same_as_next, n_existing) -> None:
    """Note in _TLS.pending which series of the sorted working table `t` get a new row, and which stored rows lose to a
    new row with another value (_same_vals, the comparison of the changed-key report; the winner is the last row of a
    run). A table without a `value` column is compared on every column that is not a key. A fault here must not stop a
    merge; it counts as a revision, because a CSV made again is harmless and a CSV left old is not.

    MEMORY. The table is read in steps of CHANGED_STEP_ROWS rows, each a little longer where a run of one key would be cut.
    Only the names grow with the data, and they have a cap. One step over all rows copied the whole text column: measured
    2026-12-24 on 30.5 million rows of cso that came whole, 2,316 MB more than the merge itself."""
    p = getattr(_TLS, "pending", None)
    if p is None:
        return                                            # a caller outside merge_and_write*: nobody reads it
    try:
        import numpy as np                                               # noqa: PLC0415
        n = t.num_rows
        revised, added = _Names(p, "revised"), _Names(p, "added")
        seen = _Names(p, "seen", most=1_000 if len(p["seen"]) < 1_000 else 0)
        a = 0
        while a < n:
            # goes_on: does the run of this key go on after this row? A step ends where a run ends
            goes_on, b = np.zeros(0, dtype=bool), a
            while b < n and goes_on.all():                # not one run ends here yet
                c = min(b + CHANGED_STEP_ROWS, n)
                goes_on = np.append(goes_on, _bools(same_as_next, b, min(c, n - 1), np))
                if c == n:
                    goes_on = np.append(goes_on, False)   # the last row of the table ends its run
                b = c
            b = a + int(np.flatnonzero(~goes_on)[-1]) + 1
            _note_step(t.slice(a, b - a), keys, goes_on[:b - a], n_existing, p, revised, added, seen, np)
            a = b
        for x in (revised, added, seen):
            x.cut()
    except Exception as e:                                               # noqa: BLE001
        print(f"[merge] the changed values could not be counted ({e!r}) - counted as a revision", flush=True)
        p["revised_rows"] += 1
        p["all_named"] = False


def _bools(x, a, b, np):
    """The rows a to b of a boolean Array or ChunkedArray, as numpy."""
    if b <= a:
        return np.zeros(0, dtype=bool)
    x = x.slice(a, b - a)
    x = x.combine_chunks() if hasattr(x, "combine_chunks") else x
    return np.asarray(pc.cast(x, pa.bool_()))


def _note_step(t, keys, goes_on, n_existing, p, revised, added, seen, np) -> None:
    """_note_changes for the rows `t`, which hold only whole runs."""
    is_new = np.asarray(pc.greater_equal(t.column("__i").combine_chunks(), pa.scalar(n_existing, pa.int64())))
    if not is_new.any():
        revisions.note_step(p["values"], t, keys, is_new, (), ())
        return
    series = t.column(keys[0]).combine_chunks()           # a copy of these rows only
    seen.take(series, np.flatnonzero(is_new))
    starts = np.ones(len(goes_on), dtype=bool)
    starts[1:] = ~goes_on[:-1]
    added.take(series, np.flatnonzero(starts & is_new))   # the run starts with a new row: no stored row

    old = np.flatnonzero(goes_on[:-1] & ~is_new[:-1] & is_new[1:])
    if not len(old):
        revisions.note_step(p["values"], t, keys, is_new, (), ())
        return
    win = old + 1
    if goes_on[win].any():                                # the new data repeats a key: take the end of its run
        ends = np.flatnonzero(~goes_on)
        win = ends[np.searchsorted(ends, win, side="left")]
    revisions.note_step(p["values"], t, keys, is_new, old, win)
    a_old, a_win = pa.array(old), pa.array(win)
    cols = ["value"] if "value" in t.column_names else [c for c in t.column_names if c != "__i" and c not in keys]
    differs = np.zeros(len(old), dtype=bool)
    for c in cols:
        col = t.column(c).combine_chunks()
        differs |= ~np.asarray(_same_vals(pc.take(col, a_old), pc.take(col, a_win)))
    p["revised_rows"] += int(differs.sum())
    revised.take(series, old[differs])


def _dedup(table, keys, _changed_out=None, _n_existing=0, _watch=None):
    keys = [k for k in keys if k in table.column_names]
    if not keys or table.num_rows == 0:
        return table

    # PROMOTE BEFORE GROUPING, NOT AFTER FAILING. _concat and _sort both recover from the
    # 2 GiB ceiling by catching pa.ArrowInvalid("offset overflow") and retrying on
    # large_string. group_by DOES NOT RAISE — it dereferences past the overflowed offsets
    # and takes the process down: measured on bis/LBS.parquet (36,379,671 rows whose
    # series_key column holds 13,203,140,215 bytes, 6.6x the ceiling) it exits
    # 0xC0000005 ACCESS_VIOLATION on Windows and SIGABRT/134 on Linux via
    # `std::length_error: vector::_M_default_append`. Neither is catchable from Python, so a
    # reactive guard here is not possible — the promotion has to happen first.
    #
    # This is what actually killed the daily updater, and it is NOT a memory problem: the
    # same crash occurred on a 382 GB workstation with 337 GB free. Verified in isolation —
    # group_by on the raw table dies, while sort_by on the SAME table cast to large_string
    # completes all 36,379,671 rows.
    if _needs_large_string(table):
        table = _promote_large_string(table)[0]

    # SORT-BASED, NOT HASH-BASED. This used to be
    #     grouped = t.group_by(keys).aggregate([("__i", "max")])
    #     mask    = pc.is_in(t.column("__i"), value_set=grouped.column("__i_max"))
    # and group_by is what crashed. Measured on bis/LBS.parquet: it dies on a `string`
    # column (0xC0000005 ACCESS_VIOLATION) AND on the same data cast to `large_string`
    # (0xC0000409), so promoting the type is necessary but NOT sufficient — the hash
    # aggregation itself cannot handle this size. sort_by on the identical table completes
    # all 36,379,671 rows, so the dedup is expressed with sort + vector comparisons only.
    #
    # Same semantics as before: sorting by (keys..., __i) puts each key-combo's rows in
    # ORIGINAL order, so the last row of each run is the one group_by's max(__i) chose.
    # New data is appended after existing, so last still means "new wins".
    t = table.append_column("__i", pa.array(range(table.num_rows), type=pa.int64()))
    t = _sort(t, tuple(keys) + ("__i",))
    return _keep_last_sorted(t, keys, _changed_out, _n_existing, _watch)


def _keep_last_sorted(t, keys, _changed_out=None, _n_existing=0, _watch=None):
    """The half of _dedup that runs AFTER its sort, shared with merge_and_write_bounded.

    `t` must already be sorted by (keys..., __i) and carry the int64 `__i` column (existing
    rows first, then new rows, in original order). Keeps the LAST row of every key run and
    feeds the changed-key report from the same sorted table. Extracted verbatim from _dedup
    (2026-09-14) so the in-memory merge and the bounded, externally sorted merge share ONE
    keep-last and ONE report implementation instead of two that could drift apart.
    """
    n = t.num_rows
    if n == 0:
        return t.drop_columns(["__i"])
    if n == 1:
        if _changed_out is not None:
            _collect_changed(t, keys, None, _n_existing, _changed_out)
        _note_changes(t, keys, None, _n_existing)
        if _watch is not None:
            _watch.feed(t, None, _n_existing)
        return t.drop_columns(["__i"])

    # NULL == NULL MUST MEAN "SAME KEY" HERE. Arrow's equal() returns NULL when either side
    # is null; that NULL survives and_(), invert() turns it into NULL, and filter() DROPS
    # null-mask rows. So a dedup key that is null silently discarded every row but the last:
    # measured on treasury's four DATELESS endpoints, where obs_date is null BY DESIGN and
    # identity is the dimension columns — fbp_dpai_account_summary deduped 185 distinct rows
    # down to 1, every run since 2026-07-23.
    #
    # It only surfaced because the never-shrink ratio refused the write (185 -> 1 is far
    # under 97%), and that is the dangerous part: a source with SOME null keys would lose
    # only those rows, stay above the ratio, and publish as a clean merge. Silent data loss
    # that happened to be caught by a different guard.
    #
    # These are GROUPING semantics, not SQL comparison semantics: two rows whose key is null
    # in the same position ARE the same key. fill_null(False) makes a null comparison "not
    # equal", then both-null is added back explicitly.
    same_as_next = None
    for k in keys:
        col = t.column(k).combine_chunks()
        lhs, rhs = col.slice(0, n - 1), col.slice(1, n - 1)
        eq = pc.or_(pc.fill_null(pc.equal(lhs, rhs), False),
                    pc.and_(pc.is_null(lhs), pc.is_null(rhs)))
        same_as_next = eq if same_as_next is None else pc.and_(same_as_next, eq)

    # keep a row when the NEXT row begins a different key-combo; the final row always ends
    # its own run
    keep = pa.concat_arrays([
        pc.invert(same_as_next).cast(pa.bool_()).combine_chunks()
        if hasattr(same_as_next, "combine_chunks") else pc.invert(same_as_next).cast(pa.bool_()),
        pa.array([True], pa.bool_()),
    ])
    if _changed_out is not None:
        # The changed-key report reads the SAME sorted table and same_as_next the dedup
        # itself is about to filter on — one pass, no second sort, and (crucially) no
        # possibility of the report and the dedup disagreeing about what a run is.
        _collect_changed(t, keys, same_as_next, _n_existing, _changed_out)
    _note_changes(t, keys, same_as_next, _n_existing)
    if _watch is not None:                      # the merge guard reads the same sorted table (updater/merge_guard.py)
        _watch.feed(t, same_as_next, _n_existing)
    return t.filter(keep).drop_columns(["__i"])


def _sort(table, keys):
    keys = [k for k in keys if k in table.column_names]
    if not keys:
        return table
    try:
        return table.sort_by([(k, "ascending") for k in keys])
    except pa.ArrowInvalid as e:
        if "offset overflow" not in str(e):
            raise
        # sort_by() materialises the result via take(), which re-concatenates the string
        # columns and so hits Arrow's 2 GiB 32-bit `string` offset ceiling — the same wall
        # as concat, just reached later. Retry on the 64-bit type. Real case: ons_uk's
        # 200+ char colon-joined series_keys over ~3.9M rows.
        return _promote_large_string(table)[0].sort_by([(k, "ascending") for k in keys])


def _promote_large_string(*tables):
    """Cast every `string` column to `large_string` across the given tables.

    Arrow's 32-bit `string` type caps a column's total bytes at 2 GiB; concatenating past
    that raises ArrowInvalid("offset overflow while concatenating arrays"). Sources with long
    identifiers hit this for real — ons_uk builds colon-joined `dim=value` series_keys of
    200+ chars (it stores both code AND label, e.g. `sex=female:Sex=Female`), so ~3.9M rows
    overflow. `large_string` is the 64-bit variant and is written back to parquet as ordinary
    UTF-8, so this changes nothing on disk for readers.
    """
    out = []
    for t in tables:
        fields = [f.with_type(pa.large_string()) if f.type == pa.string() else f
                  for f in t.schema]
        out.append(t.cast(pa.schema(fields)) if fields != list(t.schema) else t)
    return out


def _concat(existing, new_table):
    if existing.schema.equals(new_table.schema):
        try:
            return pa.concat_tables([existing, new_table])
        except pa.ArrowInvalid as e:
            if "offset overflow" not in str(e):
                raise
            # 2 GiB string-offset ceiling: retry with the 64-bit string type rather than
            # failing the source. Keeps ALL rows — the alternative would be silent loss.
            big_existing, big_new = _promote_large_string(existing, new_table)
            return pa.concat_tables([big_existing, big_new])
    # NEVER drop a column that exists in the published data (silent column-level loss).
    # If the new table is missing any existing column, that's a schema regression -> refuse.
    missing = [c for c in existing.column_names if c not in new_table.column_names]
    if missing:
        raise DefinitiveError(
            f"new data is missing column(s) {missing} present in the published file "
            f"(existing={existing.column_names}, new={new_table.column_names}); refusing to "
            f"drop historical columns — keeping old data, surfacing as partial")
    # New may add columns; permissive union preserves ALL columns and null-fills the rest.
    return pa.concat_tables([existing, new_table], promote_options="permissive")


def _table_from_bytes(data: bytes):
    return pq.read_table(io.BytesIO(data))


def _table_to_bytes(table, compression: str = "zstd") -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression=compression)
    return buf.getvalue()


# No published statistical series reaches this far. The longest real horizon in this fleet is
# UN WPP at 2101, and health.py documents the other genuine projections (ABS to 2046 and 2071,
# IMF WEO to 2031). 2200 sits far above all of them, so anything past it is a parse artifact,
# not data — the point is to be unarguable, not tight.
_IMPOSSIBLE_AFTER = dt.date(2200, 1, 1)


# IMPOSSIBLE DATES SEEN THIS UNIT. The guard below has always returned its count and the
# caller has always thrown it away, so the only record was a printed line — and a warning that
# never blocks and never AGGREGATES is indistinguishable from silence. It was printed on every
# affected run for weeks while 273,980 rows across six sources sat published with dates between
# 2999-12-31 and 9999-12-31, and it was found by finally running a standalone audit, not by
# anyone reading a log (ledger R320).
#
# Accumulating it here lets the orchestrator report a per-source total next to the row counts,
# where a number that grows is noticeable. Still does NOT block a publish: dropping rows on a
# heuristic would be data loss, and that judgement is unchanged.
_impossible_seen: dict = {"rows": 0, "files": 0, "worst": None}


def impossible_reset() -> None:
    """Called by the orchestrator before each unit runs."""
    _impossible_seen["rows"] = 0
    _impossible_seen["files"] = 0
    _impossible_seen["worst"] = None


def impossible_report() -> dict:
    """Snapshot of impossible-date rows written since the last reset."""
    return dict(_impossible_seen)


def _report_impossible_dates(table, out_path) -> int:
    """Count and ANNOUNCE observations dated beyond any possible publication horizon.

    WHY THIS EXISTS. Every instrument in this system measures RECENCY — is the newest
    observation old? A fabricated FUTURE date passes that trivially; it makes a source look
    maximally fresh. The health gate even filters forward-dated periods out of its recency
    signal, correctly, so that real projections do not cry wolf — which means the same
    mechanism hides fabricated dates. Nothing anywhere asked whether a value was POSSIBLE.

    Measured 2026-08-03: cso had been serving 434,408 rows (0.887% of 48,960,271, across 11
    files) dated beyond 2100 — 272,445 in Census 2016 at 9998-12-31, because a classification
    dimension whose codes are CSO sentinels (3001, 9998, 9999) was being read as the time axis.
    It reached users. No check in the fleet could see it, and it was found only by reading the
    store by hand.

    REPORTS, NEVER DROPS. Silently discarding rows would be data loss decided by a heuristic,
    and this runs on the path EVERY fetcher takes — the blast radius of a wrong bound is the
    whole fleet. Refusing the publish would be worse still: it would reject a good pull over a
    handful of bad cells. So it prints, loudly, into the run log that is already read daily,
    and the humans decide.

    Cheap by construction: one Arrow comparison over a column already materialised, next to a
    sort and a serialise that dominate this function's cost.
    """
    n_bad, key, when = _impossible_in(table)
    if not n_bad:
        return 0
    return _announce_impossible(n_bad, table.num_rows, key, when, out_path)


def _impossible_in(table):
    """(rows dated after _IMPOSSIBLE_AFTER, sample series_key, sample date) for ONE table, or
    (0, None, None) when there are none or they cannot be computed.

    The COUNT half of _report_impossible_dates, split out (2026-09-14) so that
    merge_and_write_bounded can count per streamed chunk and still announce ONCE per file with
    the first offending row as its sample — exactly what the in-memory path prints."""
    try:
        if "obs_date" not in table.column_names:
            return 0, None, None
        col = table.column("obs_date").combine_chunks()
        bad = pc.greater(col, _IMPOSSIBLE_AFTER)
        n_bad = pc.sum(pc.cast(bad, "int64")).as_py() or 0
        if not n_bad:
            return 0, None, None
        sample = table.filter(bad).slice(0, 1)
        key = (sample.column("series_key")[0].as_py()
               if "series_key" in sample.column_names else "?")
        when = sample.column("obs_date")[0].as_py()
        return int(n_bad), key, when
    except Exception:                                        # noqa: BLE001
        return 0, None, None                                 # never fail a good publish


def _announce_impossible(n_bad, n_rows, key, when, out_path) -> int:
    """The ANNOUNCE half: one aggregated counter update and one printed line per FILE."""
    try:
        _impossible_seen["rows"] += int(n_bad)
        _impossible_seen["files"] += 1
        print(f"[merge] IMPOSSIBLE DATES: {n_bad:,} of {n_rows:,} row(s) at {out_path} "
              f"are dated after {_IMPOSSIBLE_AFTER.year} — e.g. {str(key)[:80]} -> {when}. "
              f"Published anyway (dropping would be data loss decided by a heuristic), but a "
              f"time axis is almost certainly being read off a non-time dimension.", flush=True)
        if (_impossible_seen["worst"] is None
                or when > _impossible_seen["worst"][1]):
            _impossible_seen["worst"] = (str(key)[:80], when)
        return n_bad
    except Exception:                                        # noqa: BLE001
        return 0                                             # never fail a good publish


CHANGED_KEYS_CAP = 2_000_000
"""Above this many NEW rows `report_changed_keys=True` refuses BEFORE any I/O (the per-key
materialisation is bounded by new_table's size and a giant merge must not discover the limit
mid-publish). A module constant, not only a keyword default, so a caller can PRE-CHECK
`new_table.num_rows` and choose the plain call instead of asking and catching a ValueError —
`_giant.run_giant` does exactly that, because a ValueError escaping its merge block would
book the whole source transient_fail (design review of 2026-09-07, change 2)."""


def merge_and_write(out_path, new_table, *, mode="merge", dedup_keys=DEDUP_KEYS,
                    min_ratio=0.97, allow_empty=False, blob=None,
                    report_changed_keys=False, changed_keys_cap=CHANGED_KEYS_CAP, own_guard=False, whole=False):
    """Publish new_table to out_path under the never-shrink invariant.

    Returns (rows_written, last_obs_date).
    Raises DefinitiveError if: a published column would be dropped; the dedup keys
    are absent (dedup would silently break); the result is empty (and not
    allow_empty); or the result would shrink below min_ratio of the existing row
    count. In every refusal the existing file is left untouched (caller keeps good
    data and surfaces the unit as partial). `min_ratio` defaults to 0.97 so a
    truncated/partial upstream pull can't silently overwrite good data; sources
    that legitimately shrink more must pass an explicit lower min_ratio.

    blob=None publishes to the local filesystem exactly as before. Passing a
    Blob handle (blob.LocalBlob/blob.R2Blob) treats out_path as the object key
    and runs the identical invariants against that backend.

    report_changed_keys=True (opt-in; the default path is byte-identical and keeps
    the 2-tuple return every existing call site unpacks) returns a THIRD element:
    {series_key: max changed obs_date or None} for exactly the keys whose SERVED
    value this write changed — a key extends the store, or wins a dedup collision
    with a different value under _same_vals (bitwise; null==null and NaN==NaN are
    "same"). An idempotent boundary re-fetch reports {}. This is the merge-measured
    changed set of the cursor-contract design (PHASE3_CURSOR_CONTRACT_BRIEF.md):
    the fetched-key channel over-reports (ecb: changed==attempted 25/25 runs) and
    max-date cursors miss same-period revisions; only the merge sees both. MERGE
    MODE ONLY (overwrite has no collisions to compare — asking is a caller bug),
    and refused above changed_keys_cap new rows BEFORE any I/O: the report's
    per-key materialisation is bounded by new_table's size, and a giant merge
    (abs: 376M distinct series) must not discover that limit mid-publish. On any
    refusal the exception propagates and NOTHING escapes — no partial report.

    VALUES (2026-12-24): a write that would take stored values away, or bring rows without values, above a small limit,
    raises merge_guard.ValuesRefused (a DefinitiveError) and writes nothing; see updater/merge_guard.py. own_guard=True:
    the caller judged the emptied cells itself with a finer rule (bea); every other rule of the guard holds.

    whole=True (2026-12-24): the caller asked the publisher for the WHOLE file. An answer with less than 1 % of the rows that
    we hold is then no update: DefinitiveError, nothing is written, and the caller stores no stamp. Without this the merge
    kept the old rows, the pass was quiet, and the stamp of the broken file stopped every later question.
    """
    if report_changed_keys:
        if mode != "merge":
            raise ValueError(
                "report_changed_keys is merge-mode only: overwrite has no dedup "
                "collisions to compare, so a 'changed set' there would be a guess")
        if new_table.num_rows > changed_keys_cap:
            raise ValueError(
                f"report_changed_keys refused: new_table has {new_table.num_rows:,} rows "
                f"(> cap {changed_keys_cap:,}); raise changed_keys_cap deliberately or "
                f"do not opt in for this source")
        # The missing-dedup-key refusal below guards only the merge-with-existing
        # branch; on FIRST publish a table missing all keys reported a silent {} and
        # one missing only series_key reported keyed by the WRONG column (the
        # reviewer's C2 — both contradict the "whole deduped key set" contract).
        # Refuse loudly here, in the module's own style, BEFORE any I/O.
        _absent = [k for k in dedup_keys if k not in new_table.column_names]
        if _absent:
            raise ValueError(
                f"report_changed_keys refused: dedup key(s) {_absent} absent from "
                f"new_table columns {new_table.column_names} — the report would be "
                f"empty or keyed by the wrong column")
    changed: "dict | None" = {} if report_changed_keys else None
    if blob is None:
        # Local filesystem — the original code path, byte-identical behavior.
        old_rows = fsblob.stored_rows(out_path)               # raises for a file that cannot be read
        try:
            existing = (fsblob.read_table(out_path)
                        if mode == "merge" and fsblob.exists(out_path) else None)
        except Exception as e:                               # noqa: BLE001
            if fsblob.is_damage(e, out_path):                # the footer is good and the data is not
                raise fsblob.note_unreadable(out_path, e) from e
            raise
    else:
        # Blob handle: one GET serves both the never-shrink baseline and the merge
        # base (an R2 GET is the expensive step — never fetch the object twice).
        raw = blob.get(out_path)
        prior = _table_from_bytes(raw) if raw is not None else None
        old_rows = prior.num_rows if prior is not None else 0
        existing = prior if mode == "merge" else None
    if whole and old_rows >= WHOLE_MIN_ROWS and new_table.num_rows * 100 < old_rows:
        raise DefinitiveError(f"ANSWER REFUSED: {os.path.basename(str(out_path))}: the publisher's whole file has {new_table.num_rows:,} "
                              f"rows, we hold {old_rows:,}; nothing was written")
    watch = merge_guard.watch(out_path, new_table, dedup_keys, own_guard=own_guard)

    _TLS.pending = _no_changes() if mode == "merge" else None
    if existing is not None:  # merge mode with a published object to extend
        combined = _concat(existing, new_table)  # raises if a published column would vanish
        missing_keys = [k for k in dedup_keys if k not in combined.column_names]
        if dedup_keys and missing_keys:
            raise DefinitiveError(
                f"dedup key(s) {missing_keys} absent from columns {combined.column_names} at "
                f"{out_path}; refusing to merge (dedup would silently break)")
        final = _dedup(combined, dedup_keys, _changed_out=changed,
                       _n_existing=existing.num_rows, _watch=watch)
    elif mode == "merge":
        # No published object yet: every surviving key is new, so the report (if
        # asked for) is the whole deduped key set — _n_existing=0 makes every run
        # all-new inside the same code path, no special case.
        final = _dedup(new_table, dedup_keys, _changed_out=changed, _n_existing=0, _watch=watch)
    else:  # overwrite — new_table is the full content; never-shrink still guards it
        final = new_table
        if watch is not None:                     # no dedup here, so the comparison is made for the guard alone
            prior = (fsblob.read_table(out_path) if fsblob.exists(out_path) else None) if blob is None else prior
            cols = [c for c in dict.fromkeys((*dedup_keys, "value")) if c in new_table.column_names]
            if prior is not None and all(c in prior.column_names for c in cols):
                _dedup(pa.concat_tables([prior.select(cols), new_table.select(cols)], promote_options="permissive"),
                       dedup_keys, _n_existing=prior.num_rows, _watch=watch)
            elif prior is None:
                _dedup(new_table.select(cols), dedup_keys, _watch=watch)

    n = final.num_rows
    if n == 0 and not allow_empty:
        raise DefinitiveError(f"refusing to publish 0 rows to {out_path} (existing={old_rows})")
    if old_rows and n < old_rows * min_ratio:
        raise DefinitiveError(
            f"refusing shrink {old_rows}->{n} at {out_path} (< {min_ratio:.0%} of existing)")
    if watch is not None:
        watch.check()

    _report_impossible_dates(final, out_path)

    final = _sort(final, dedup_keys)
    unrecorded.before_write(out_path, _what_changes(final, dedup_keys, old_rows))
    if blob is None:
        fsblob.write_table_atomic(out_path, final)
    else:
        blob.put_atomic(out_path, _table_to_bytes(final))
    _commit_changes()                                     # only now: the file is written
    if watch is not None:
        watch.done()
    last = _max_obs_date(final)

    # RETURN THE WORKING SET TO THE OS BEFORE THE NEXT CALL (2026-07-30).
    # This function is the hot loop of every batched fetcher: read the whole existing
    # parquet, concat, dedup (which allocates an index column, a group-by hash table and
    # an is_in value set), sort, serialise. Dropping the references is not enough — Arrow
    # keeps freed blocks in its pool, so across many calls RSS only climbs.
    #
    # THIS KILLED A RUN. bis streams LBS.parquet (36,379,671 rows) in BATCH=500,000
    # chunks, i.e. 73 merges over a growing table, and memory went 1,516MB -> 15,700MB in
    # under seven minutes (~2,100 MB/min, seven times abs's rate) before Arrow aborted the
    # process: `std::length_error: vector::_M_default_append`, exit 134 (SIGABRT). That is
    # a THIRD way this class evades the workflow's rc=137/143 OOM branch, after a destroyed
    # runner reporting "cancelled" and a plain unbounded fold.
    #
    # Placed here rather than in bis so all ~26 bulk_snapshot_if_changed sources and every
    # other batched merger get the bound, instead of one fetcher at a time.
    del final, existing, new_table
    try:
        pa.default_memory_pool().release_unused()
    except Exception:                                        # noqa: BLE001
        pass                                                 # never fail a good publish
    if report_changed_keys:
        return n, last, changed
    return n, last


# ---------------------------------------------------------------------------------------------
# BOUNDED MERGE — peak memory set by DuckDB's memory_limit and one streamed chunk, NOT by the
# size of the file already published (2026-09-14).
#
# merge_and_write materialises the WHOLE existing parquet, concatenates the new rows, appends an
# index, sorts (sort_by materialises a full copy through take), filters, sorts again and writes.
# Its peak therefore scales with the STORED file, however small the tail being merged. Measured
# on eurostat demo_r_mweek3 — 83,287,439 stored rows plus a 1,656,986-row tail — under Python
# 3.11 / pyarrow 25.0.1: 21,057 MB peak RSS (in-process sampler) and 23,493 MB peak commit (Job
# Object); under a 14,000 MB cap it dies in _dedup -> _sort -> take with ArrowMemoryError. On
# the 16 GB GitHub runner that is the "runner has received a shutdown signal" which ended
# updater-daily 34780466566 and 34841580535 inside eurostat's flows 26-50, before any state was
# pushed — and, since nothing was saved, at the same flow on every run after.
#
# This path writes the SAME rows in the SAME order with the SAME keep-last winner and the SAME
# changed-key report:
#   * DuckDB sorts existing (read_parquet with file_row_number as __i) UNION ALL new
#     (__i = n_existing + position) by (dedup keys..., __i) with NULLS LAST — the order
#     _dedup's sort_by(keys + __i) produces — spilling to disk under memory_limit;
#   * the sorted result streams back in batches; every chunk is cut at a key-run boundary (the
#     trailing run is carried into the next chunk) and goes through _keep_last_sorted, the SAME
#     helper _dedup calls after its own sort, so keep-last and the report cannot drift apart;
#   * a ParquetWriter streams the kept rows to a temp file; the zero-row and never-shrink
#     refusals run on the streamed count; blob.commit_local_file publishes it.
# One representational difference: a column the in-memory path would have promoted to
# `large_string` (>= 1 GiB of keys) is written as `string` here. Same values; parquet stores
# both as UTF-8.
# ---------------------------------------------------------------------------------------------

BOUNDED_IN_MEMORY_MAX_BYTES = 4 * 1024 * 1024
"""A stored object of at most this many bytes, merged with a tail of at most
BOUNDED_IN_MEMORY_MAX_NEW_ROWS rows, is handed to merge_and_write unchanged — the proven path
for every small flow. Judged in stored BYTES because one HEAD answers it before anything is
downloaded; the densest eurostat file measured packs ~1 row per byte (DEMO_R_MWEEK3.parquet:
84,094,441 B for 83,287,439 rows), so this keeps the in-memory table to a few million rows."""
BOUNDED_IN_MEMORY_MAX_NEW_ROWS = 1_000_000
BOUNDED_MEMORY_LIMIT = "2GB"
BOUNDED_THREADS = 2
BOUNDED_BATCH_ROWS = 1 << 19
# DISK, NOT ONLY MEMORY (DeepSeek advisory review F3, 2026-09-15). DuckDB's default spill cap is
# 90% of free disk, and the runner holds the unpacked state and catalogue databases on the same
# volume; the largest eurostat stores hold 8-13 GB of uncompressed rows. The spill is capped at
# free space minus this reserve (plus room for the output file), and a merge that
# would get less than BOUNDED_MIN_SPILL_BYTES is refused up front with a named reason.
BOUNDED_DISK_RESERVE_BYTES = 3 * 1024 ** 3
BOUNDED_MIN_SPILL_BYTES = 256 * 1024 ** 2
_BOUNDED_TYPES = (pa.string(), pa.large_string(), pa.date32(), pa.float64(), pa.float32(),
                  pa.int64(), pa.int32(), pa.bool_())


def _interrupted(exc) -> bool:
    """True for an INTERRUPTION reported by a native library, which is never a property of the
    data: DuckDB's InterruptException, or the RuntimeError('Query interrupted') DuckDB raises when
    a Python signal handler - the orchestrator's SIGALRM UnitTimeout, or Ctrl-C - fires while a
    query runs (measured 2026-09-14: the UnitTimeout itself never reaches Python)."""
    if type(exc).__name__ in ("InterruptException", "KeyboardInterrupt"):
        return True
    # "query interrupted", not any message containing "interrupted": a fetcher's own
    # "read interrupted" must stay one flow's error (DeepSeek advisory review F5, 2026-09-15).
    return isinstance(exc, RuntimeError) and "query interrupted" in str(exc).lower()


def _unit_timeout_fired() -> bool:
    """True once the orchestrator's per-unit alarm has fired (updater.orchestrate.UNIT_TIMEOUT_FIRED).
    Any error surfacing from DuckDB after that is the timeout arriving in another form."""
    import sys                                                       # noqa: PLC0415
    orch = sys.modules.get("updater.orchestrate")
    return bool(orch is not None and getattr(orch, "UNIT_TIMEOUT_FIRED", False))


def _bounded_temp_cap(spill: str, stored_bytes) -> int:
    """Bytes DuckDB may spill for one bounded merge: free space on the spill volume minus
    BOUNDED_DISK_RESERVE_BYTES (env AQUEDUCT_BOUNDED_DISK_RESERVE_BYTES) and the stored object's
    size once more (room for the new output file; under r2 its local copy is already on disk when
    free space is measured, so it is not counted twice). Raises DefinitiveError, before any
    query runs, when that leaves less than BOUNDED_MIN_SPILL_BYTES."""
    import os                                                        # noqa: PLC0415
    import shutil                                                    # noqa: PLC0415
    free = shutil.disk_usage(spill).free
    reserve = int(os.environ.get("AQUEDUCT_BOUNDED_DISK_RESERVE_BYTES", BOUNDED_DISK_RESERVE_BYTES))
    cap = free - reserve - int(stored_bytes or 0)
    if cap < BOUNDED_MIN_SPILL_BYTES:
        raise DefinitiveError(
            f"bounded merge refused: {free / 1024 ** 3:.1f} GiB free on the spill disk leaves "
            f"{max(cap, 0) / 1024 ** 2:,.0f} MiB after the reserve, below the "
            f"{BOUNDED_MIN_SPILL_BYTES / 1024 ** 2:,.0f} MiB minimum; existing data kept")
    return cap


def _repeats(t, keys) -> tuple:
    """(rows whose key is the key of the row before them, the first such key) of a table sorted by `keys`; null == null."""
    n = t.num_rows
    if n <= 1:
        return 0, None
    same = None
    for k in keys:
        col = t.column(k).combine_chunks()
        lhs, rhs = col.slice(0, n - 1), col.slice(1, n - 1)
        eq = pc.or_(pc.fill_null(pc.equal(lhs, rhs), False), pc.and_(pc.is_null(lhs), pc.is_null(rhs)))
        same = eq if same is None else pc.and_(same, eq)
    at = pc.indices_nonzero(same)
    return len(at), t.column(keys[0])[at[0].as_py()].as_py() if len(at) else None


def _parquet_column_bytes(path) -> dict:
    """{column: total uncompressed bytes over every row group}, from the parquet footer alone."""
    out = {}
    md = pq.read_metadata(path)
    for g in range(md.num_row_groups):
        rg = md.row_group(g)
        for c in range(rg.num_columns):
            col = rg.column(c)
            out[col.path_in_schema] = out.get(col.path_in_schema, 0) + col.total_uncompressed_size
    return out


def _mirror_large_string(schema, ex_types, new_bytes, local_src):
    """String column types exactly as merge_and_write would write them (DeepSeek advisory re-review
    N1, 2026-09-15). merge_and_write keeps a published large_string column large_string (its
    permissive concat), and when any 32-bit string column of the merged table reaches
    _LARGE_STRING_TRIGGER bytes it promotes EVERY string column (_needs_large_string and
    _promote_large_string). pyarrow stores that type in the file, so readers get it back; writing
    plain string instead would change what they read. The bounded path never holds the merged column,
    so the size test uses the stored file's uncompressed column bytes plus the new rows' bytes
    (`new_bytes`, {column: bytes}: the Arrow nbytes of an in-memory new table, or the footer's
    uncompressed bytes of a new parquet FILE - the same measure already used for the stored side)."""
    stored_bytes = _parquet_column_bytes(local_src) if local_src is not None else {}

    def published_large(name):
        return ex_types is not None and ex_types.get(name) == pa.large_string()

    promote_all = any(
        f.type == pa.string() and not published_large(f.name)
        and stored_bytes.get(f.name, 0) + new_bytes.get(f.name, 0) >= _LARGE_STRING_TRIGGER
        for f in schema)
    return pa.schema([pa.field(f.name, pa.large_string())
                      if f.type == pa.string() and (promote_all or published_large(f.name)) else f
                      for f in schema])


def _bounded_type(t):
    return pa.string() if t == pa.large_string() else t


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _trailing_run_start(t, keys) -> int:
    """Row index where the LAST key run of a keys-sorted table starts (0 when it is one run).
    Key equality uses the same GROUPING semantics as _keep_last_sorted: null == null."""
    n = t.num_rows
    if n <= 1:
        return 0
    same = None
    for k in keys:
        col = t.column(k).combine_chunks()
        lhs, rhs = col.slice(0, n - 1), col.slice(1, n - 1)
        eq = pc.or_(pc.fill_null(pc.equal(lhs, rhs), False),
                    pc.and_(pc.is_null(lhs), pc.is_null(rhs)))
        same = eq if same is None else pc.and_(same, eq)
    ends = pc.indices_nonzero(pc.invert(same))
    return 0 if len(ends) == 0 else ends[len(ends) - 1].as_py() + 1


def _bounded_spill_dir() -> str:
    """A DuckDB spill directory private to this call (the R228 rule: a shared temp_directory
    makes concurrent sorts collide on DuckDB's fixed spill-file name). Beside the repo's data
    tree by default, as core/derive_csv.py does; ECONDL_DUCKDB_TMP overrides."""
    import os                                                        # noqa: PLC0415
    import uuid                                                      # noqa: PLC0415
    base = os.environ.get("ECONDL_DUCKDB_TMP")
    if not base:
        from . import config                                         # noqa: PLC0415
        base = os.path.join(config.ROOT, "data", "_duckdb_spill")
    d = os.path.join(base, f"merge_pid{os.getpid()}_{uuid.uuid4().hex[:8]}")
    os.makedirs(d, exist_ok=True)
    return d


def merge_and_write_bounded(out_path, new_table=None, *, new_path=None, dedup_keys=DEDUP_KEYS,
                            min_ratio=0.97, allow_empty=False, report_changed_keys=False,
                            changed_keys_cap=CHANGED_KEYS_CAP, in_memory_max_bytes=None,
                            in_memory_max_new_rows=None, memory_limit=None, batch_rows=None,
                            stored_copy=None, own_guard=False, key_cuts=None, fold_key=None):
    """merge_and_write(out_path, new_table, mode="merge", ...) with memory independent of the
    stored file's size. Same contract: returns (rows_written, last_obs_date), plus the
    changed-key dict when report_changed_keys=True; raises ValueError from the report's entry
    guards before touching the store; raises DefinitiveError on a zero-row, would-shrink or
    column-drop publish, leaving the published object untouched.

    Inputs at or under BOUNDED_IN_MEMORY_MAX_BYTES stored bytes and
    BOUNDED_IN_MEMORY_MAX_NEW_ROWS new rows go to merge_and_write itself. Everything larger is
    merged by the external sort described above. Supports the flat column shapes a giant flow
    stores (_BOUNDED_TYPES); any other shape is refused rather than guessed at.

    NEW ROWS FROM A FILE (2026-09-22). Pass `new_path` - a local parquet file - instead of
    `new_table` when the new side is itself too large to hold: a whole-table re-download of a
    statcan cube is as big as the stored cube (24100055: 201,474,607 rows). DuckDB then reads the
    new rows with read_parquet exactly as it reads the stored ones, positioned after them
    (__i = stored rows + file row number), so keep-last, the report and every refusal are the
    same code; tests/test_bounded_merge.py holds the two forms byte-identical. The file is only
    read, never moved or removed - it is the caller's.

    NEW ROWS FROM MANY FILES (2026-12-24, the unctad giants: 394 million and 2.3 billion rows). `new_path` may be a LIST of
    parquet files that hold one release between them. There is then no "last" among the new rows, so a key that the
    new rows hold twice is refused before the publish; the small in-memory path is not used.
    `key_cuts`: sorted values of the first dedup key. The sort then runs one key range after the other, so DuckDB's
    spill is that of the largest range and not of the whole store; the output is the same file.
    With either of the two every row read is counted, and the publish is refused when the stored and the new rows were
    not all given back.
    `fold_key`: a function from a series key to the name that is reported for it (its table), so the report stays small.
    A caller that uses none of the three gets the statements, the settings and the file it got before
    (tests/test_bounded_merge_other_callers.py).
    """
    import os                                                        # noqa: PLC0415
    import shutil                                                    # noqa: PLC0415
    import uuid                                                      # noqa: PLC0415

    if (new_table is None) == (new_path is None):
        raise ValueError("merge_and_write_bounded takes exactly one of new_table or new_path")
    many = new_path is not None and not isinstance(new_path, (str, os.PathLike))
    new_files = [str(p) for p in new_path] if many else [new_path]
    if many and (not new_files or len(set(new_files)) != len(new_files)):
        raise ValueError("merge_and_write_bounded: new_path is an empty list or names a file twice")
    if key_cuts is not None and list(key_cuts) != sorted(set(key_cuts)):
        raise ValueError("merge_and_write_bounded: key_cuts must be sorted, each value once")
    if new_path is not None:
        _new_md = pq.read_metadata(new_files[0])
        new_schema, n_new = _new_md.schema.to_arrow_schema(), _new_md.num_rows
        for f in new_files[1:]:
            _new_md = pq.read_metadata(f)
            if not _new_md.schema.to_arrow_schema().equals(new_schema):
                raise ValueError(f"merge_and_write_bounded: {f} has other columns than {new_files[0]}")
            n_new += _new_md.num_rows
    else:
        new_schema, n_new = new_table.schema, new_table.num_rows
    new_cols = list(new_schema.names)

    keys = list(dedup_keys)
    if report_changed_keys:
        # The same entry guards, with the same messages, as merge_and_write.
        if n_new > changed_keys_cap:
            raise ValueError(
                f"report_changed_keys refused: new_table has {n_new:,} rows "
                f"(> cap {changed_keys_cap:,}); raise changed_keys_cap deliberately or "
                f"do not opt in for this source")
        _absent = [k for k in keys if k not in new_cols]
        if _absent:
            raise ValueError(
                f"report_changed_keys refused: dedup key(s) {_absent} absent from "
                f"new_table columns {new_cols} — the report would be "
                f"empty or keyed by the wrong column")

    max_bytes = BOUNDED_IN_MEMORY_MAX_BYTES if in_memory_max_bytes is None else in_memory_max_bytes
    max_new = (BOUNDED_IN_MEMORY_MAX_NEW_ROWS if in_memory_max_new_rows is None
               else in_memory_max_new_rows)
    stored = fsblob.stored_size(out_path)
    if not many and (stored is None or stored <= max_bytes) and n_new <= max_new:
        if new_table is None:
            new_table = pq.read_table(new_path)      # at most max_new rows: the small path
        return merge_and_write(out_path, new_table, mode="merge", dedup_keys=dedup_keys,
                               min_ratio=min_ratio, allow_empty=allow_empty,
                               report_changed_keys=report_changed_keys,
                               changed_keys_cap=changed_keys_cap, own_guard=own_guard)

    absent = [k for k in keys if k not in new_cols]
    if absent:
        raise DefinitiveError(
            f"dedup key(s) {absent} absent from columns {new_cols} at "
            f"{out_path}; refusing to merge (dedup would silently break)")

    import duckdb                                                    # noqa: PLC0415

    # A local copy of the stored object the CALLER already fetched (statcan reads it first for its
    # key gate): used as-is and never deleted here - the caller owns it. Saves a second full GET of
    # a cube under r2 (round-3 review: up to 880 MB twice per cube).
    if stored_copy is not None and stored is not None:
        copy = (stored_copy, False)
    else:
        copy = fsblob.local_copy(out_path) if stored is not None else None
    local_src, src_is_tmp = copy if copy is not None else (None, False)
    spill = None
    tmp = f"{out_path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    writer = None
    published = False
    try:
        cols = new_cols
        if local_src is not None:
            try:
                old_rows = pq.read_metadata(local_src).num_rows
                ex_schema = pq.read_schema(local_src)
            except Exception as e:                           # noqa: BLE001
                if fsblob.is_damage(e, local_src):
                    raise fsblob.note_unreadable(out_path, e) from e
                raise
            order = list(ex_schema.names)
            missing = [c for c in order if c not in cols]
            if missing:
                raise DefinitiveError(
                    f"new data is missing column(s) {missing} present in the published file "
                    f"(existing={order}, new={cols}); refusing to "
                    f"drop historical columns — keeping old data, surfacing as partial")
            extra = [c for c in cols if c not in order]
            if extra:
                raise DefinitiveError(
                    f"bounded merge at {out_path}: new column(s) {extra} are not in the "
                    f"published file {order}; refusing — merge_and_write would null-fill "
                    f"them, this path does not widen a schema. Existing data kept.")
            ex_types = {f.name: f.type for f in ex_schema}
        else:
            old_rows, order, ex_types = 0, cols, None
        fields = []
        for name in order:
            nt = new_schema.field(name).type
            et = ex_types[name] if ex_types is not None else nt
            if (name in ("__i", "file_row_number") or nt not in _BOUNDED_TYPES
                    or et not in _BOUNDED_TYPES or _bounded_type(nt) != _bounded_type(et)):
                raise DefinitiveError(
                    f"bounded merge at {out_path}: column {name!r} (new {nt}, published {et}) "
                    f"is outside what this path round-trips; refusing. Existing data kept.")
            fields.append(pa.field(name, _bounded_type(nt)))
        new_bytes = {c: new_table.column(c).nbytes for c in new_cols} if new_path is None else {}
        for f in new_files if new_path is not None else ():
            for c, b in _parquet_column_bytes(f).items():
                new_bytes[c] = new_bytes.get(c, 0) + b
        out_schema = _mirror_large_string(pa.schema(fields), ex_types, new_bytes, local_src)

        spill = _bounded_spill_dir()
        con = duckdb.connect()
        try:
            _limit = (memory_limit or os.environ.get("AQUEDUCT_BOUNDED_MERGE_MEMORY")
                      or BOUNDED_MEMORY_LIMIT)
            if not all(ch.isalnum() or ch == "." for ch in str(_limit)):
                raise ValueError(f"bad DuckDB memory_limit {_limit!r}")
            con.execute(f"SET memory_limit='{_limit}'")
            con.execute(f"PRAGMA threads={BOUNDED_THREADS}")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET temp_directory='%s'"
                        % spill.replace("\\", "/").replace("'", "''"))
            con.execute(f"SET max_temp_directory_size='{_bounded_temp_cap(spill, stored) // 1_000_000}MB'")
            sel = ", ".join(_qi(c) for c in order)
            parts = []
            if local_src is not None:
                src_q = local_src.replace("\\", "/").replace("'", "''")
                parts.append(f"SELECT {sel}, CAST(file_row_number AS BIGINT) AS __i "
                             f"FROM read_parquet('{src_q}', file_row_number=true)")
            if new_path is not None:
                # After every stored row, in file order: the same __i the table form assigns.
                # (Of several files each counts from there: the order among new rows is never used, see above.)
                new_q = ", ".join("'" + str(f).replace("\\", "/").replace("'", "''") + "'" for f in new_files)
                new_q = f"[{new_q}]" if many else new_q
                parts.append(f"SELECT {sel}, CAST(file_row_number AS BIGINT) + {int(old_rows)} "
                             f"AS __i FROM read_parquet({new_q}, file_row_number=true)")
            else:
                new_i = new_table.select(order).append_column(
                    "__i", pa.array(range(old_rows, old_rows + n_new), type=pa.int64()))
                con.register("__bounded_new_rows", new_i)
                parts.append(f"SELECT {sel}, __i FROM __bounded_new_rows")
            order_by = ", ".join(f"{_qi(k)} ASC NULLS LAST" for k in keys) + ", __i ASC"

            def batches():
                k0 = _qi(keys[0])
                lits = ["'" + str(c).replace("'", "''") + "'" for c in key_cuts or ()]
                for i in range(len(lits) + 1):
                    cond = ([f"{k0} >= {lits[i - 1]}"] if i else []) + ([f"{k0} < {lits[i]}"] if i < len(lits) else [])
                    where = " WHERE " + " AND ".join(cond) if cond else ""
                    if i == len(lits) and lits:
                        where += f" OR {k0} IS NULL"                     # NULLS LAST: they belong to the last range
                    q = " UNION ALL ".join(p + where for p in parts)
                    if lits:
                        print(f"[merge] {dt.datetime.now(dt.timezone.utc):%H:%M:%SZ} key range {i + 1} of {len(lits) + 1}: "
                              f"{n_read:,} rows read before it", flush=True)
                    yield from con.execute(f"SELECT * FROM ({q}) AS u ORDER BY {order_by}"
                                           ).to_arrow_reader(batch_rows or BOUNDED_BATCH_ROWS)

            reader = batches()
            changed = (_Folded(fold_key) if fold_key else {}) if report_changed_keys else None
            watch = (merge_guard.watch(out_path, new_table, keys, own_guard=own_guard) if new_table is not None
                     else merge_guard.Watch(out_path, keys, own_guard=own_guard))
            n_out = 0
            n_read = 0
            twice = [0, None]                  # new rows whose key another new row has too, first such key
            last = None
            imp = [0, None, None]              # rows, first sample key, first sample date

            def emit(chunk):
                nonlocal writer, n_out, last
                if chunk.num_rows == 0:
                    return
                if many:
                    n2, k2 = _repeats(chunk.filter(pc.greater_equal(chunk.column("__i"), old_rows)), keys)
                    twice[0], twice[1] = twice[0] + n2, twice[1] if twice[0] else k2
                kept = _keep_last_sorted(chunk.combine_chunks(), keys, changed, old_rows, watch)
                if kept.num_rows == 0:
                    return
                kept = kept.cast(out_schema)
                if writer is None:
                    writer = pq.ParquetWriter(tmp, out_schema, compression="zstd")
                writer.write_table(kept)
                n_out += kept.num_rows
                if "obs_date" in kept.column_names:
                    m = pc.max(kept.column("obs_date")).as_py()
                    if m is not None and (last is None or m > last):
                        last = m
                nb, k, w = _impossible_in(kept)
                if nb:
                    if not imp[0]:
                        imp[1], imp[2] = k, w
                    imp[0] += nb

            carry = None
            _TLS.pending = {**_no_changes(), "fold": fold_key} if fold_key else _no_changes()
            for batch in reader:
                if batch.num_rows == 0:
                    continue
                n_read += batch.num_rows
                t = pa.Table.from_batches([batch])
                if carry is not None and carry.num_rows:
                    t = pa.concat_tables([carry, t])
                cut = _trailing_run_start(t, keys)
                emit(t.slice(0, cut))
                carry = t.slice(cut)
            if carry is not None:
                emit(carry)
        finally:
            # A unit limit can end the query with an exception while DuckDB's threads still work on it. close() waits
            # for them, so without this it returns only when the query is done.
            con.interrupt()
            con.close()

        if writer is not None:
            writer.close()
            writer = None
        if (many or key_cuts) and n_read != old_rows + n_new:
            raise DefinitiveError(f"bounded merge at {out_path}: {n_read:,} rows were read, {old_rows:,} stored + {n_new:,} "
                                  f"new were there; existing data kept")
        if twice[0]:
            raise DefinitiveError(f"bounded merge at {out_path}: {twice[0]:,} new row(s) repeat a key of the new data (first: "
                                  f"{twice[1]!r}) - the key does not identify a row, or a part is there twice; existing "
                                  f"data kept")
        if n_out == 0 and not allow_empty:
            raise DefinitiveError(f"refusing to publish 0 rows to {out_path} (existing={old_rows})")
        if old_rows and n_out < old_rows * min_ratio:
            raise DefinitiveError(
                f"refusing shrink {old_rows}->{n_out} at {out_path} (< {min_ratio:.0%} of existing)")
        if watch is not None:
            watch.check()
        if n_out == 0:
            pq.write_table(out_schema.empty_table(), tmp, compression="zstd")
        if imp[0]:
            _announce_impossible(imp[0], n_out, imp[1], imp[2], out_path)
        unrecorded.before_write(out_path, getattr(_TLS, "pending", None) if old_rows else None)
        fsblob.commit_local_file(tmp, out_path)
        published = True
        _commit_changes()
        if watch is not None:
            watch.done()
        last_s = str(last) if last is not None else None
    except (duckdb.Error, OSError, MemoryError, pa.ArrowMemoryError) as e:
        # A spill directory that runs out of disk, an allocation DuckDB cannot satisfy inside its
        # limit, a failed read of the downloaded copy: nothing was published, so this is the
        # same outcome as a refusal — the stored object is untouched and the caller keeps the
        # flow for a retry (_giant books it transient and does not advance its vintage). Letting
        # it escape instead would end the whole giant sweep on one flow.
        if published or _interrupted(e) or _unit_timeout_fired():
            # An interruption is the orchestrator's hard timeout (or Ctrl-C) arriving through
            # DuckDB, never a property of this flow: it must keep ending the unit.
            raise
        raise DefinitiveError(
            f"bounded merge at {out_path} failed before publishing "
            f"({type(e).__name__}: {str(e)[:200]}); existing data kept") from e
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:                                        # noqa: BLE001
                pass
        if not published and os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
        if src_is_tmp and local_src and os.path.exists(local_src):
            try:
                os.remove(local_src)
            except OSError:
                pass
        if spill:
            shutil.rmtree(spill, ignore_errors=True)
        try:
            pa.default_memory_pool().release_unused()
        except Exception:                                            # noqa: BLE001
            pass
    if report_changed_keys:
        return n_out, last_s, dict(changed) if fold_key else changed
    return n_out, last_s
