"""cso: a table that stands two times. The four cases of 2026-12-24 (moved to another subject, the same dimensions
in another order, one period that CSO no longer gives, death between two writes), through the real update()."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
sys.path.insert(0, os.path.join(ROOT, "tools"))

import audit_cso_copies as tool  # noqa: E402
from test_cso_search import OLD, Pass, quick, row  # noqa: E402,F401
from updater.strategies.fetchers import _cso_copies as copies  # noqa: E402
from updater.strategies.fetchers import cso  # noqa: E402

DAY = [dt.date(y, 12, 31) for y in (2022, 2023, 2024)]
T = "LISTED1"
NOW, TURNED = f"CSO:{T}:STATISTIC=S:C1=a:C2=b", f"CSO:{T}:STATISTIC=S:C2=b:C1=a"
OTHER = [("CSO:LISTED2:STATISTIC=S:C1=a", DAY[0], 7.0)]          # a neighbour whose rows must never move


class Store(Pass):
    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch)
        monkeypatch.delenv(copies.SWITCH, raising=False)
        self.rows[1][0] = row(T, 1, cls=("C1", "C2"))
        self.bodies[T] = [(NOW, d, float(i)) for i, d in enumerate(DAY)]
        self.cursor({**self.current(), **OLD})                   # only LISTED1 is loaded
        self.put("2_S2", OTHER)

    def put(self, name, rows):
        k, d, v = zip(*rows)
        pq.write_table(pa.table({"series_key": k, "obs_date": pa.array(d, pa.date32()), "value": v}),
                       str(self.dir / f"{name}.parquet"))

    def got(self, name):
        t = pq.read_table(str(self.dir / f"{name}.parquet"), partitioning=None)
        return sorted(zip(*(t[c].to_pylist() for c in ("series_key", "obs_date", "value"))))

    def go(self, switch=None):
        if switch is not None:
            self.mp.setenv(copies.SWITCH, switch)
        return self.run()


@pytest.fixture
def p(tmp_path, monkeypatch):
    return Store(tmp_path, monkeypatch)


def moved(p, days=DAY, value=5.0):
    p.put("9_S9", OTHER + [(NOW, d, value) for d in days])


def fresh():
    return [(NOW, d, float(i)) for i, d in enumerate(DAY)]


def test_the_switch_is_off(p, capsys):
    moved(p)
    before = (p.dir / "9_S9.parquet").read_bytes()
    assert copies.switch() == "" and p.go().status == "ok"
    assert (p.dir / "9_S9.parquet").read_bytes() == before and "OLD COPY" not in capsys.readouterr().out


def test_list_names_what_can_go_and_changes_no_file(p, capsys):
    moved(p)
    before = (p.dir / "9_S9.parquet").read_bytes()
    assert p.go("list").status == "ok" and (p.dir / "9_S9.parquet").read_bytes() == before
    out = capsys.readouterr().out
    assert f"OLD COPY\tWOULD TAKE OUT\t{T}\t9_S9.parquet\t3\t3\t0\t\n" in out
    assert "1 tables loaded, 1 have old rows, 0 of them keep them" in out


def test_list_names_what_stays(p, capsys):
    """A period of 1999 in the home file only: the table keeps its old rows in both files."""
    moved(p)
    p.put("1_S1", [(TURNED, DAY[0], 0.0), (TURNED, dt.date(1999, 12, 31), 1.0)])
    assert p.go("list").status == "ok" and len(p.got("1_S1")) == 5, "the load itself: 2 old rows and 3 new ones"
    out = capsys.readouterr().out
    assert f"OLD COPY\tKEEP\t{T}\t9_S9.parquet\t3\t3\t0\t\n" in out
    assert f"OLD COPY\tKEEP\t{T}\t1_S1.parquet\t2\t0\t1\t{TURNED} 1999-12-31\n" in out


def test_a_moved_table_leaves_the_old_file(p):
    moved(p)
    res = p.go("yes")
    assert res.status == "ok", res.error
    assert p.got("9_S9") == OTHER and p.got("1_S1") == fresh() and p.got("2_S2") == OTHER
    assert p.after == p.current()
    assert list(res.series_cursors) == [NOW], "so the public CSV of the table is made again in this pass"


def test_old_rows_go_also_when_the_load_brings_nothing_new(p):
    """The home file is right already. The pass is not `no_change`, or the CSV phase would not run."""
    p.put("1_S1", fresh())
    moved(p)
    res = p.go("yes")
    assert res.status == "ok" and p.got("9_S9") == OTHER and list(res.series_cursors) == [NOW], res.error


def test_an_old_file_with_no_other_table_stays_as_an_empty_file(p):
    p.put("9_S9", [(NOW, DAY[0], 5.0)])
    assert p.go("yes").status == "ok" and p.got("9_S9") == []
    assert p.got("1_S1") == fresh()


def test_another_order_of_the_dimensions_goes_in_the_same_file(p):
    turned = ("CSO:ONLY1:C1=a:STATISTIC=S", DAY[0], 3.0)
    p.put("1_S1", [turned] + [(TURNED, d, 5.0) for d in DAY[:2]])
    res = p.go("yes")
    assert res.status == "ok", res.error
    assert p.got("1_S1") == sorted(fresh() + [turned]), "ONLY1 was not loaded, so it is not judged"


@pytest.mark.parametrize("where", ["other file", "other order", "other value", "lost dimension"])
def test_one_missing_cell_keeps_every_old_row_and_names_the_table(p, where):
    gone = dt.date(2019, 12, 31)
    extra = {"other file": (NOW, gone, 5.0), "other order": (TURNED, gone, 5.0),
             "other value": (NOW.replace("C1=a", "C1=z"), DAY[0], 5.0),
             "lost dimension": (f"CSO:{T}:STATISTIC=S:C1=a", DAY[0], 5.0)}[where]
    moved(p)
    p.put("8_S8", [extra])
    nine, eight = p.got("9_S9"), p.got("8_S8")
    res = p.go("yes")
    assert p.got("9_S9") == nine and p.got("8_S8") == eight and p.got("1_S1") == fresh()
    assert res.status == "partial" and f"1 tables keep old rows that CSO's answer lacks: {T}" in res.error, res.error


@pytest.mark.parametrize("dies_at", [1, 2])
def test_a_process_that_dies_leaves_the_table_in_a_file_and_the_next_run_ends_the_work(p, dies_at):
    """Three writes: the home file, then two old files. It dies in the first or in the second of the old ones."""
    moved(p)
    p.put("8_S8", [(NOW, DAY[0], 5.0)])
    real, n = copies.merge.merge_and_write, [0]

    class Dead(BaseException):
        pass

    def write(path, tbl, **kw):
        if kw.get("mode") == "overwrite":
            n[0] += 1
            assert p.got("1_S1") == fresh(), "the new rows are in the store before any old row goes"
            if n[0] == dies_at:
                raise Dead()
        return real(path, tbl, **kw)
    with p.mp.context() as mp:
        mp.setattr(copies.merge, "merge_and_write", write)
        mp.setenv(copies.SWITCH, "yes")
        with pytest.raises(Dead):
            p.run()
        at_death = json.loads((p.dir / "_collupd.json").read_text())
    assert p.got("1_S1") == fresh() and len(p.got("9_S9")) == 4
    assert at_death[T] == OLD[T], "so the table is loaded and looked at again"
    assert p.go("yes").status == "ok"
    assert p.got("9_S9") == OTHER and p.got("8_S8") == [] and p.got("1_S1") == fresh()


def test_a_write_that_fails_is_named_and_the_other_file_goes_on(p):
    moved(p)
    p.put("8_S8", [(NOW, DAY[0], 5.0)])
    real = copies.merge.merge_and_write

    def write(path, tbl, **kw):
        if kw.get("mode") == "overwrite" and "8_S8" in path:
            raise OSError("disk")
        return real(path, tbl, **kw)
    p.mp.setattr(copies.merge, "merge_and_write", write)
    res = p.go("yes")
    assert res.status == "partial" and "8_S8.parquet: old rows of 1 tables not taken out (OSError)" in res.error, res.error
    assert len(p.got("8_S8")) == 1 and p.got("9_S9") == OTHER


def test_the_time_limit_of_the_source_is_not_taken_for_a_bad_file(p):
    class UnitTimeout(Exception):
        pass
    moved(p)
    p.mp.setattr(copies, "_take_out", lambda *a: (_ for _ in ()).throw(UnitTimeout()))
    with pytest.raises(UnitTimeout):
        p.go("yes")


def test_new_rows_that_are_not_in_the_store_protect_the_old_ones(p):
    moved(p)
    real = copies.merge.merge_and_write

    def write(path, tbl, **kw):                                  # says that it wrote, and wrote one row less
        return real(path, tbl.slice(1) if "1_S1" in path else tbl, **kw)
    p.mp.setattr(copies.merge, "merge_and_write", write)
    nine = p.got("9_S9")
    assert p.go("yes").status == "partial" and p.got("9_S9") == nine


def test_a_table_whose_dimensions_cso_does_not_list_is_not_judged(p):
    p.rows[1][0] = row(T, 1, cls=())
    moved(p)
    nine = p.got("9_S9")
    p.go("yes")
    assert p.pulled == [T] and p.got("9_S9") == nine


def test_a_file_that_changed_after_it_was_judged_is_not_written(p):
    moved(p)
    real = copies.blob.read_table

    def later(path, columns=None):
        t = real(path, columns=columns)
        return pa.concat_tables([t, t.slice(1, 1)]) if "9_S9" in path and columns is None else t
    p.mp.setattr(copies.blob, "read_table", later)
    nine = p.got("9_S9")
    res = p.go("yes")
    assert res.status == "partial" and "not taken out (ValueError)" in res.error and p.got("9_S9") == nine, res.error


@pytest.mark.parametrize("bad", ["1", "true", "dry"])
def test_another_value_of_the_switch_does_nothing_and_is_named(p, bad):
    moved(p)
    nine = p.got("9_S9")
    res = p.go(bad)
    assert res.status == "partial" and copies.SWITCH in res.error and p.got("9_S9") == nine, res.error


def test_a_table_with_years_and_spans_has_one_form_and_two_spans_with_one_end_stay(p, capsys):
    """'2018' and '2018-2021' stand in one table of jobs/cso_span_tables.tsv. Neither is an old copy of the other."""
    p.mp.setattr(cso, "SPAN_TABLES", frozenset({T}))
    p.mp.setattr(copies, "_SPAN_END", f"^(CSO:{T}:.*):PERIOD=$")
    mine = [(NOW, DAY[0], 1.0), (f"{NOW}:PERIOD=2018-2024", DAY[2], 2.0), (f"{NOW}:PERIOD=2020-2024", DAY[2], 3.0)]
    p.bodies[T] = mine
    p.put("9_S9", OTHER + [mine[1]])
    res = p.go("yes")
    out = capsys.readouterr().out
    assert res.status == "ok" and p.got("1_S1") == sorted(mine) and p.got("9_S9") == OTHER, (res.error, out)
    assert out.count("OLD COPY\t") == 1 and "TAKE OUT\tLISTED1\t9_S9.parquet\t1\t0\t0" in out, out


# ---- the check for the maintenance ------------------------------------------------------------

def check(p, capsys, *a):
    code = tool.main(["--dir", str(p.dir), "--least", "1", *a])
    return code, capsys.readouterr().out


def test_the_check_is_green_then_red(p, capsys, tmp_path):
    p.put("1_S1", fresh())
    code, out = check(p, capsys)
    assert code == 0 and "GREEN" in out, out
    p.put("1_S1", fresh() + [(TURNED, DAY[0], 1.0)])
    code, out = check(p, capsys)
    assert code == 1 and "0 stand in two or more files, 1 have two forms of the key in one file" in out, out
    p.put("1_S1", fresh())
    moved(p)
    code, out = check(p, capsys, "--out", str(tmp_path / "list.tsv"))
    assert code == 1 and "2 stand in two or more files" in out and f"  {T}: 1_S1.parquet" in out, out
    assert len((tmp_path / "list.tsv").read_text().splitlines()) == 5, "a head and two places for each of two tables"


def test_the_check_never_calls_an_unread_store_green(p, capsys):
    assert tool.main(["--dir", str(p.dir)]) == 2, "one table is not the store"
    (p.dir / "3_S3.parquet").write_bytes(b"cut")
    code, out = check(p, capsys)
    assert code == 2 and "3_S3.parquet" in out and "GREEN" not in out, out
    assert tool.main(["--dir", str(p.dir / "none")]) == 2
