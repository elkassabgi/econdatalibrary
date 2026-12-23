"""A pass that only corrects stored values makes the CSVs of the corrected series (2026-12-23).

About 100 fetchers call a pass "no_change" when it added no row. A revised GDP number adds no row: the store had it,
the CSV step did not run, and the user kept the old number. merge.py now counts every replaced value, and the
orchestrator turns such a pass into "ok". Real run_once, real merges (in memory and bounded), real local store.
"""
from __future__ import annotations

import datetime as dt
import os
import random

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from tests.test_drain_retry_on_no_change import SRC, _Strategy, rig  # noqa: E402,F401 - rig is a fixture
from updater import config, merge, orchestrate  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _common as C  # noqa: E402

D1, D2 = dt.date(2026, 6, 30), dt.date(2026, 9, 30)
BASE = [("A", D1, 1.0), ("A", D2, 2.0), ("B", D1, 3.0), ("C", D1, None), ("D", D1, float("nan"))]


def _tbl(rows):
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def _mem(path, new):
    return merge.merge_and_write(path, new)


def _bounded(path, new):
    return merge.merge_and_write_bounded(path, new, in_memory_max_bytes=0, in_memory_max_new_rows=0, batch_rows=2)


CASES = {
    "the same data again": (BASE, 0, set()),
    "one value revised": ([("A", D1, 1.5)], 1, {"A"}),
    "the last digit": ([("B", D1, 3.0000000000000004)], 1, {"B"}),
    "a value where there was none": ([("C", D1, 7.0)], 1, {"C"}),
    "a value withdrawn": ([("B", D1, None)], 1, {"B"}),
    "a new period only": ([("A", dt.date(2026, 12, 31), 9.0)], 0, set()),
    "two series, one unchanged row": ([("A", D1, 8.0), ("A", D2, 2.0), ("B", D1, 8.0)], 2, {"A", "B"}),
    "the new data repeats a key, the last one wins and is new": ([("A", D1, 1.0), ("A", D1, 6.0)], 1, {"A"}),
    "the new data repeats a key, the last one is the stored value": ([("A", D1, 6.0), ("A", D1, 1.0)], 0, set()),
}


@pytest.mark.parametrize("how", [_mem, _bounded], ids=["in memory", "bounded"])
@pytest.mark.parametrize("name", CASES)
def test_1_the_merge_counts_replaced_values_and_only_them(tmp_path, name, how):
    p = str(tmp_path / "s.parquet")
    _mem(p, _tbl(BASE))
    merge.begin_change_report()
    how(p, _tbl(CASES[name][0]))
    rep = merge.change_report()
    assert (rep["revised_rows"], rep["revised"], rep["all_named"]) == (CASES[name][1], CASES[name][2], True)
    stored = {r[:2] for r in BASE}
    assert rep["added"] == {r[0] for r in CASES[name][0] if r[:2] not in stored} and rep["merges"] == 1


def test_1_a_first_publish_revises_nothing(tmp_path):
    merge.begin_change_report()
    _mem(str(tmp_path / "s.parquet"), _tbl(BASE + BASE))
    assert merge.change_report()["revised_rows"] == 0 and merge.change_report()["added"] == set("ABCD")


@pytest.mark.parametrize("how", [_mem, _bounded], ids=["in memory", "bounded"])
def test_1_a_refused_merge_leaves_no_count(tmp_path, how):
    p = str(tmp_path / "s.parquet")
    pq.write_table(_tbl(BASE * 4), p)                    # an inflated store: the merge shrinks it and is refused
    merge.begin_change_report()
    with pytest.raises(DefinitiveError):
        how(p, _tbl([("A", D1, 1.5)]))
    rep = merge.change_report()
    assert (rep["merges"], rep["revised_rows"], rep["revised"], rep["added"]) == (0, 0, set(), set())
    _mem(str(tmp_path / "other.parquet"), _tbl(BASE))
    assert merge.change_report()["revised_rows"] == 0, "and nothing of it reaches the next merge"


def test_1_a_failed_write_leaves_no_count(tmp_path, monkeypatch):
    p = str(tmp_path / "s.parquet")
    _mem(p, _tbl(BASE))
    merge.begin_change_report()
    monkeypatch.setattr(merge.fsblob, "write_table_atomic", lambda *a, **k: (_ for _ in ()).throw(OSError("planted")))
    with pytest.raises(OSError):
        _mem(p, _tbl([("A", D1, 1.5)]))
    assert merge.change_report()["revised_rows"] == 0


def test_1_a_key_repeated_many_times_in_the_new_data(tmp_path):
    p = str(tmp_path / "s.parquet")
    _mem(p, _tbl(BASE))
    merge.begin_change_report()
    _mem(p, _tbl([("A", D1, float(i)) for i in range(5_000)] + [("B", D1, 3.0)]))
    assert merge.change_report()["revised"] == {"A"}


def test_1_too_many_changed_series_are_said_to_be_not_all_named(tmp_path, monkeypatch):
    monkeypatch.setattr(merge, "CHANGED_NAMED_CAP", 2)
    merge.begin_change_report()
    _mem(str(tmp_path / "s.parquet"), _tbl(BASE))
    assert not merge.change_report()["all_named"] and len(merge.change_report()["added"]) == 2


def test_1_random_tables_against_a_plain_dict(tmp_path):
    rnd = random.Random(20261223)
    for i in range(60):
        def rows(n):
            return [(rnd.choice("ABCDE"), dt.date(2026, 1, rnd.randint(1, 4)), rnd.choice([None, 1.0, 2.0, 3.0]))
                    for _ in range(n)]
        old, new = rows(rnd.randint(1, 15)), rows(rnd.randint(1, 15))
        p = str(tmp_path / f"r{i}.parquet")
        _mem(p, _tbl(old))
        before, after = {r[:2]: r[2] for r in old}, {r[:2]: r[2] for r in new}
        want = {k for k in after if k in before and before[k] != after[k]}
        merge.begin_change_report()
        (_mem if i % 2 else _bounded)(p, _tbl(new))
        rep = merge.change_report()
        assert (rep["revised_rows"], rep["revised"]) == (len(want), {k[0] for k in want}), (old, new)
        assert rep["added"] == {k[0] for k in after if k not in before}, (old, new)


def test_1_a_table_without_a_value_column_compares_the_other_columns(tmp_path):
    p = str(tmp_path / "w.parquet")

    def wide(x):
        return pa.table({"id": ["a", "b"], "open": [1.0, 2.0], "close": [3.0, x]})
    merge.merge_and_write(p, wide(4.0), dedup_keys=("id",))
    merge.begin_change_report()
    merge.merge_and_write(p, wide(4.0), dedup_keys=("id",))
    assert merge.change_report()["revised_rows"] == 0
    merge.merge_and_write(p, wide(5.0), dedup_keys=("id",))
    assert merge.change_report()["revised"] == {"b"}


def test_1_a_fault_in_the_count_does_not_stop_the_merge_and_counts_as_a_revision(tmp_path, monkeypatch):
    p = str(tmp_path / "s.parquet")
    _mem(p, _tbl(BASE))
    merge.begin_change_report()
    monkeypatch.setattr(merge, "_same_vals", lambda a, b: (_ for _ in ()).throw(RuntimeError("planted")))
    _mem(p, _tbl([("A", D1, 1.5)]))
    assert pq.read_table(p).num_rows == len(BASE)
    assert merge.change_report()["revised_rows"] == 1 and not merge.change_report()["all_named"]


# ---- the whole pass ---------------------------------------------------------------------------------------------

class Src:
    """A fetcher of the common shape: merge, count added rows, report a cursor for every series it read."""

    def __init__(self, rig, mp):  # noqa: F811
        self.rig, self.cursors = rig, True
        self.path = os.path.join(config.source_dir(SRC), "x.parquet")
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        mp.setattr(orchestrate, "_map_changed", lambda s, ch, merge_measured: ([f"{s}:{k}" for k in ch], []))

    def turn(self, rows, cap=C.CURSOR_CAP):
        def update(unit, since=None):
            before = pq.read_table(self.path).num_rows if os.path.exists(self.path) else 0
            n, last = merge.merge_and_write(self.path, _tbl(rows))
            tally = C.Tally()
            tally.added_unit(max(0, n - before))
            return C.finalize(tally, n, last, source=SRC, merged_rows=len(rows),
                              series_cursors=C.cursors_from_table(_tbl(rows), cap=cap) if self.cursors else None)
        self.rig.derived.clear()
        s = _Strategy(vintage="v2")
        s.run = update
        ((_u, status),) = self.rig.run(strategy=s)
        return status, {i.split(":", 1)[1] for i in self.rig.derived}


@pytest.fixture
def src(rig, monkeypatch):  # noqa: F811
    x = Src(rig, monkeypatch)
    assert x.turn(BASE) == ("ok", {"A", "B", "C", "D"})
    assert x.turn(BASE) == ("no_change", set()), "the same data again is no change and makes nothing"
    return x


def _row(src):
    return src.rig.state.db.execute("SELECT last_error FROM unit_state WHERE source_id=?", (SRC,)).fetchone()[0]


def test_2_a_revision_makes_the_csv_of_the_revised_series_only(src):
    rows = [("A", D1, 1.25)] + BASE[1:]
    assert src.turn(rows) == ("ok", {"A"})
    assert "1 stored value(s) revised without a new row" in _row(src)
    assert src.turn(rows) == ("no_change", set()), "the count does not leak into the next pass"


def test_2_a_revised_series_that_the_cap_cut_is_made_too(src):
    rows = BASE[:2] + [("B", D1, 9.0)] + BASE[3:]
    assert src.turn(rows, cap=1) == ("ok", {"B"}), "A is in the report, but it did not change"
    assert not src.rig.state.full_rederives_owed()


def _map_only(monkeypatch, ids, form=lambda k: k):
    monkeypatch.setattr(orchestrate, "_map_changed", lambda s, ch, merge_measured: (
        [f"{s}:{form(k)}" for k in ch if form(k) in ids], [k for k in ch if form(k) not in ids]))


def test_2_a_revised_series_without_a_catalogue_id_makes_nothing(src, monkeypatch):
    _map_only(monkeypatch, {"A", "C"})
    rows = [("A", D1, 1.25), BASE[1], ("B", D1, 9.0)] + BASE[3:]
    assert src.turn(rows) == ("ok", {"A"})
    rows[2] = ("B", D1, 10.0)
    assert src.turn(rows) == ("ok", set()), "only B moved, and B has no CSV"
    assert not src.rig.state.full_rederives_owed()


def test_2_a_report_in_another_key_form_is_made_whole(src, monkeypatch):
    """The store holds 'B', the fetcher reports 'T/B' and the catalogue knows 'T/B': the names of the merge do not fit."""
    _map_only(monkeypatch, {"T/A", "T/B", "T/C", "T/D"})
    real = C.cursors_from_table
    monkeypatch.setattr(C, "cursors_from_table", lambda *a, **k: {"T/" + x: d for x, d in real(*a, **k).items()})
    rows = BASE[:2] + [("B", D1, 9.0)] + BASE[3:]
    assert src.turn(rows) == ("ok", {"T/A", "T/B", "T/C", "T/D"})


def test_2_a_revision_without_any_cursor_is_owed_and_not_quiet(src):
    src.cursors = False
    assert src.turn([("B", D1, 9.0)])[0] == "partial"
    assert SRC in {r["source_id"] for r in src.rig.state.full_rederives_owed()}
