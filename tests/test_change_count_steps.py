"""The count of the changed rows of a merge reads the sorted table in steps (2026-12-24). The result must be that of one look
at all rows, and the memory must not follow the size of the table: one step over 30.5 million rows of cso took 2,316 MB more
than the merge itself."""
from __future__ import annotations

import random

import pytest

pa = pytest.importorskip("pyarrow")

from updater import merge  # noqa: E402

NAN = float("nan")


def _chunked(values, typ, cuts):
    """A column with chunks at `cuts`; two equal cuts give an empty chunk."""
    at = [0, *cuts, len(values)]
    return pa.chunked_array([pa.array(values[a:b], typ) for a, b in zip(at, at[1:])], typ)


def _table(rnd, typ):
    """A sorted working table as _keep_last_sorted has it: rows of (name, day), stored ones first, then new ones."""
    stored, new, seen = [], [], set()
    names = [None, "", *(f"n{i:03d}" for i in range(rnd.choice((3, 40))))]
    for _ in range(rnd.randint(0, 60)):
        k = (rnd.choice(names), rnd.randint(1, 3))
        if k not in seen:                                 # a stored file has each key once
            seen.add(k)
            stored.append((*k, rnd.choice([None, NAN, 1.0, 2.0])))
    for _ in range(rnd.randint(0, 60)):
        new.append((rnd.choice(names), rnd.randint(1, 3), rnd.choice([None, NAN, 1.0, 2.0])))
    rows = [(*r, i) for i, r in enumerate(stored + new)]
    rows.sort(key=lambda r: (r[0] is None, r[0] or "", r[1], r[3]))
    n = len(rows)
    cuts = sorted(rnd.randint(0, n) for _ in range(rnd.randint(0, 5)))
    t = pa.table({"series_key": _chunked([r[0] for r in rows], typ, cuts), "obs_date": _chunked([r[1] for r in rows], pa.int32(), cuts),
                  "value": _chunked([r[2] for r in rows], pa.float64(), cuts), "__i": _chunked([r[3] for r in rows], pa.int64(), cuts)})
    same = pa.array([rows[i][:2] == rows[i + 1][:2] for i in range(n - 1)], pa.bool_())
    return t, (pa.chunked_array([same]) if rnd.random() < 0.5 else same), len(stored), rows


def _same(a, b):
    return a == b or (a is not None and b is not None and a != a and b != b)


def _expected(rows, n_stored, p, named_cap, rows_cap):
    """The same count in plain Python, one look at all rows."""
    revised, added, i, v = [], [], 0, p["values"]
    v.stored += sum(r[3] < n_stored for r in rows)
    while i < len(rows):
        j = i
        while j + 1 < len(rows) and rows[j + 1][:2] == rows[i][:2]:
            j += 1
        if rows[i][3] >= n_stored:
            added.append(rows[i][0])
        elif j > i:
            real = all(x is not None and x == x for x in (rows[i][2], rows[j][2]))
            v.compared += real
            v.changed += real and rows[i][2] != rows[j][2]
            if not _same(rows[i][2], rows[j][2]):
                revised.append(rows[i][0])
        i = j + 1
    new = [r[0] for r in rows if r[3] >= n_stored]
    p["revised_rows"] += len(revised)
    for kind, got in (("seen", new[:1_000] if len(p["seen"]) < 1_000 else []), ("added", added), ("revised", revised)):
        if len(got) > rows_cap:
            p["all_named"] = False
            continue
        p[kind] |= {x for x in got if x is not None}
        if len(p[kind]) > named_cap:
            p["all_named"], p[kind] = False, set(sorted(p[kind], key=str)[:named_cap])


@pytest.mark.parametrize("typ", [pa.string(), pa.large_string()], ids=str)
@pytest.mark.parametrize("named_cap, rows_cap", [(500_000, 5_000_000), (7, 5_000_000), (500_000, 12), (5, 20)])
def test_the_steps_give_what_one_look_at_all_rows_gives(monkeypatch, typ, named_cap, rows_cap):
    monkeypatch.setattr(merge, "CHANGED_NAMED_CAP", named_cap)
    monkeypatch.setattr(merge, "CHANGED_ROWS_CAP", rows_cap)
    rnd, hit = random.Random(20261224 + named_cap + rows_cap), {"cut": 0, "all": 0, "revised": 0}
    for _ in range(120):
        monkeypatch.setattr(merge, "CHANGED_STEP_ROWS", rnd.choice((1, 2, 3, 7, 1_000)))
        want = merge._no_changes()
        merge._TLS.pending = merge._no_changes()
        try:
            for _two in range(2):                         # two merges write to one report
                t, same, n_stored, rows = _table(rnd, typ)
                merge._note_changes(t, ["series_key", "obs_date"], same if t.num_rows > 1 else None, n_stored)
                _expected(rows, n_stored, want, named_cap, rows_cap)
            got = dict(merge._TLS.pending)
            a, b = got.pop("values"), want.pop("values")
            assert got == want
            assert (a.stored, a.compared, a.changed, a.not_counted) == (b.stored, b.compared, b.changed, 0)
        finally:
            merge._TLS.pending = None
        hit["all" if want["all_named"] else "cut"] += 1
        hit["revised"] += want["revised_rows"]
    assert hit["revised"] > 100 and (hit["all"] if named_cap + rows_cap > 5_000_100 else hit["cut"]) > 30, hit


def _memory(monkeypatch, rows):
    """(largest sum of Arrow during the count, bytes of the series column) for `rows` stored rows and as many new ones."""
    monkeypatch.setattr(merge, "CHANGED_STEP_ROWS", 5_000)
    name = [f"{'x' * 80}{i // 100:09d}" for i in range(rows) for _ in (0, 1)]
    cuts = list(range(10_000, 2 * rows, 10_000))
    t = pa.table({"series_key": _chunked(name, pa.string(), cuts), "obs_date": _chunked([i // 2 for i in range(2 * rows)], pa.int32(), cuts),
                  "value": _chunked([float(i % 2) for i in range(2 * rows)], pa.float64(), cuts),
                  "__i": _chunked([i // 2 + (i % 2) * rows for i in range(2 * rows)], pa.int64(), cuts)})
    same = pa.array([i % 2 == 0 for i in range(2 * rows - 1)], pa.bool_())
    before, pool = pa.default_memory_pool(), pa.proxy_memory_pool(pa.default_memory_pool())
    merge._TLS.pending = merge._no_changes()
    pa.set_memory_pool(pool)
    try:
        merge._note_changes(t, ["series_key", "obs_date"], same, rows)
        assert merge._TLS.pending["revised_rows"] == rows and len(merge._TLS.pending["revised"]) == rows // 100
    finally:
        pa.set_memory_pool(before)
        merge._TLS.pending = None
    return pool.max_memory(), t.column("series_key").nbytes


def test_the_memory_does_not_follow_the_size_of_the_table(monkeypatch):
    """A copy of the whole series column, also only for the changed rows, makes this fail."""
    small, large = _memory(monkeypatch, 50_000), _memory(monkeypatch, 200_000)
    assert small[0] > 100_000, "the instrument must see the steps"
    assert large[0] < 1.2 * small[0] and large[0] < large[1] / 10, (small, large)
