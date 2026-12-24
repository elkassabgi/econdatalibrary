"""updater/standing.py and updater/strategies/fetchers/_faostat.py: published series that FAO's file of today has no numbers for.

Hermetic: FAO's index, its file, the catalogue and the store of the served files are planted. The map is the real one of fao_ic / fao_ql."""
import csv
import datetime as dt
import io
import json
import os
import sqlite3
import sys
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from updater import standing  # noqa: E402
from updater import state as S  # noqa: E402
from updater.published_values import value_lines  # noqa: E402
from updater.strategies.fetchers import _faostat as F  # noqa: E402

COLS = ["Area Code", "Item Code", "Element Code", "Year Code", "Year", "Value", "Flag"]
YEARS = range(2015, 2021)


class Store:
    def __init__(self):
        self.got, self.puts = {}, 0

    def get(self, key):
        return self.got.get(key)

    def put_atomic(self, key, data):
        self.got[key] = data
        self.puts += 1


@pytest.fixture
def fao(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(F.config, "source_dir", lambda s: str(tmp_path))
    store = Store()
    monkeypatch.setattr(standing, "_store", lambda: store)
    known = {}
    monkeypatch.setattr(F, "_catalog_ids", lambda s: set(known.get(s, ())))
    real = F.load
    monkeypatch.setattr(F, "load", lambda s: {**real(s), "id_floor": 0.0})

    def go(rows, day="2025-11-20", source="fao_ic", public=None):
        """rows: {(element, area, item): {year: number or (number, flag)}}: FAO's file of that day."""
        if public is not None:
            known.update(public)
        buf = io.StringIO()
        w = csv.DictWriter(buf, COLS)
        w.writeheader()
        for (element, area, item), numbers in rows.items():
            for y, v in numbers.items():
                v, flag = v if isinstance(v, tuple) else (v, "A")
                w.writerow(dict(zip(COLS, [area, item, element, y, y, v, flag])))
        z = io.BytesIO()
        with zipfile.ZipFile(z, "w") as f:
            f.writestr("X_E_All_Data_(Normalized).csv", buf.getvalue())
        monkeypatch.setattr(F, "_entry", lambda code: {"DatasetCode": code, "DateUpdate": day, "FileSize": "1KB", "FileLocation": "planted"})
        monkeypatch.setattr(F, "_get", lambda *a, **k: z.getvalue())
        go.result = F.run(source)
        go.note = go.result.mail_note
        raw = store.got.get(f"_aqueduct/standing/{source}.json")
        return json.loads(raw) if raw else None
    go.store, go.dir = store, tmp_path
    return go


def _stored(folder, source, series):
    rows = [(k, dt.date(y, 1, 1), float(v)) for k, x in series.items() for y, v in x.items()]
    pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows], pa.date32()), "value": [r[2] for r in rows]}),
                   folder / f"{source}.parquet")


def _line(first, step=7.0):
    return {y: first + step * i for i, y in enumerate(YEARS)}


OLD, NEW, MOVES = "FAO_IC:6109.1.23018", "FAO_IC:6224.1.23018", "FAO_IC:6110.1.23018"
MOVE = {("6110", "1", "23018"): _line(5)}


def test_the_first_list_and_a_series_that_goes_on(fao):
    lost = "FAO_IC:6159.1.23018"
    _stored(fao.dir, "fao_ic", {OLD: _line(100), lost: _line(9), MOVES: _line(5)})
    doc = fao({**MOVE, ("6224", "1", "23018"): _line(100)}, public={"fao_ic": [OLD, NEW, lost, MOVES]})
    assert doc == {"version": 1, "source": "fao_ic", "publisher": "FAO", "file": "2025-11-20", "projections_after": None,
                   "ids": {OLD: {"on": f"fao_ic:{NEW}"}, lost: {}}}, "no date: we never read a file that had them"
    assert fao.note is None, "the first list is no news"
    fao({**MOVE, ("6224", "1", "23018"): _line(100)})
    assert fao.store.puts == 2, "the list and the ids of the file; the same ones are not written again"
    # it comes back: it leaves the list
    assert fao({**MOVE, ("6224", "1", "23018"): _line(100), ("6159", "1", "23018"): _line(9)}, day="2026-05-01")["ids"].keys() == {OLD}


def test_a_series_that_fao_drops_later_has_the_date_of_the_last_file(fao):
    a, b = "FAO_IC:6110.1.23063", "FAO_IC:6110.2.23063"
    public = {"fao_ic": [MOVES, a, b, OLD]}
    first = {**MOVE, ("6110", "1", "23063"): _line(50), ("6110", "2", "23063"): _line(70, 3)}
    _stored(fao.dir, "fao_ic", {OLD: _line(100)})
    assert fao(first, public=public)["ids"] == {OLD: {}}
    # the next edition: a has other codes there, b is gone; the file has another series of the area with other numbers
    doc = fao({**MOVE, ("6999", "1", "23063"): _line(50), ("6998", "2", "23063"): _line(4, 1)}, day="2026-11-19")
    assert doc["file"] == "2026-11-19" and doc["ids"] == {OLD: {}, a: {"last": "2025-11-20"}, b: {"last": "2025-11-20"}}
    assert fao.note.startswith("2 series stand still: FAO's file of 2026-11-19 has no numbers for them, the file of 2025-11-20 had (e.g. FAO_IC:6110.1.23063).")
    assert "The same numbers now stand under other codes: Element 6110 -> 6999 (1 series)." in fao.note and "A person must add" in fao.note
    # the edition after it: no news, and the date stays
    doc = fao({**MOVE, ("6999", "1", "23063"): _line(50)}, day="2027-11-18")
    assert doc["ids"][a] == {"last": "2025-11-20"} and fao.note is None


def test_the_same_file_twice_gives_no_date(fao):
    """An id that comes into the catalogue between two readings of one file: "the file of X has no numbers, the last one with it is of X" is nonsense."""
    _stored(fao.dir, "fao_ic", {OLD: _line(100), MOVES: _line(5)})
    fao(MOVE, public={"fao_ic": [MOVES]})
    assert fao(MOVE, public={"fao_ic": [MOVES, OLD]})["ids"] == {OLD: {}} and fao.note is None
    # FAO sends the file again with the same date, and MOVES is out of it
    assert fao({("6111", "1", "23018"): _line(5)}, public={"fao_ic": [MOVES, OLD]})["ids"] == {OLD: {}, MOVES: {}} and fao.note is None
    # the id comes with a new file: the older one is known, but nobody knows whether the id was in it
    young = "FAO_IC:6159.1.23018"
    assert fao(MOVE, day="2026-11-19", public={"fao_ic": [MOVES, OLD, young]})["ids"] == {OLD: {}, young: {}} and fao.note is None


def test_a_fault_in_the_list_does_not_spoil_the_pass(fao, monkeypatch):
    from updater.orchestrate import UnitTimeout
    _stored(fao.dir, "fao_ic", {OLD: _line(100), MOVES: _line(5)})
    before = fao(MOVE, public={"fao_ic": [OLD, MOVES, NEW]})
    for place, name in ((F, "_stored"), (fao.store, "put_atomic"), (F, "_goes_on")):
        with monkeypatch.context() as m:
            m.setattr(place, name, lambda *a, **k: 1 / 0)
            assert fao({**MOVE, ("6224", "1", "23018"): _line(100)}, day="2026-11-19") == before, name
        assert fao.result.status in ("ok", "no_change") and "ZeroDivisionError" in fao.note and "the list of the last pass stays" in fao.note, name

    def late(*a, **k):
        raise UnitTimeout("the time of the unit is over")
    monkeypatch.setattr(F, "_stored", late)
    with pytest.raises(UnitTimeout):
        fao({**MOVE, ("6224", "1", "23018"): _line(100)}, day="2026-11-20")


def test_the_pair_of_codes_alone_is_no_proof(fao):
    public = {"fao_ic": [OLD, NEW, MOVES]}
    _stored(fao.dir, "fao_ic", {OLD: _line(100), MOVES: _line(5)})
    for other in ({y: v * 1.1 for y, v in _line(100).items()}, {2019: _line(100)[2019], 2020: _line(100)[2020]}, {y: 0 for y in YEARS}):
        assert fao({**MOVE, ("6224", "1", "23018"): other}, public=public)["ids"][OLD] == {}
    # and a new series that nobody can open is not named
    assert fao({**MOVE, ("6224", "1", "23018"): _line(100)}, public={"fao_ic": [OLD, MOVES]})["ids"][OLD] == {}


def test_another_unit_in_another_source(fao):
    old, on = "FAO_QL:1020.100.5420", "fao_qcl:FAO_QCL:5417.100.1020"
    stays = {("5320", "100", "1020"): _line(3)}
    _stored(fao.dir, "fao_ql", {old: {2015: 497, 2016: 505, 2017: 512, 2018: 530}, "FAO_QL:1020.100.5320": _line(3)})
    public = {"fao_ql": [old, "FAO_QL:1020.100.5320"], "fao_qcl": [on.split(":", 1)[1]]}
    doc = fao({**stays, ("5417", "100", "1020"): {2015: 50, 2016: 51, 2017: 51, 2018: 53}}, source="fao_ql", public=public)
    assert doc["ids"] == {old: {"on": on, "times": 0.1}}


def test_projections_only_when_every_later_number_is_marked_as_a_forecast(fao):
    _stored(fao.dir, "fao_ic", {MOVES: _line(5)})
    row = ("6110", "1", "23018")
    public = {"fao_ic": [MOVES]}
    assert fao({row: {2020: 1, 2030: (2, "F"), 2050: (3, "F")}}, public=public)["projections_after"] == 2025
    assert fao({row: {2020: 1, 2030: (2, "F"), 2050: (3, "E")}})["projections_after"] is None
    assert fao({row: {2020: 1, 2025: (2, "F")}})["projections_after"] is None, "no number for a later year"


def test_a_list_that_cannot_be_read_stays_and_the_mail_says_so(fao):
    _stored(fao.dir, "fao_ic", {OLD: _line(100), MOVES: _line(5)})
    key = "_aqueduct/standing/fao_ic.json"
    fao.store.got[key] = b"{}"
    fao(MOVE, public={"fao_ic": [OLD, MOVES]})
    assert fao.store.got[key] == b"{}" and "could not be read" in fao.note and key in fao.note


def test_a_run_that_serves_nobody_writes_no_list(monkeypatch):
    from core import cutover
    monkeypatch.setattr(standing.blob, "_r2_routed", lambda: None)
    monkeypatch.setattr(standing.blob, "csv_store", lambda: "store")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    assert standing._store() is None
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    assert standing._store() == "store"


def test_the_rule_of_the_proof():
    x = _line(100)
    assert standing.proved(x, x) and standing.proved(x, {**x, 2020: 1.0}, 1.0) is False, "5 of 6 is less than 9 of 10"
    assert not standing.proved({y: 5.0 for y in YEARS}, {y: 5.0 for y in YEARS}), "one number, all years: no proof"
    small = {y: 6.0 + i for i, y in enumerate(range(2010, 2019))}
    assert not standing.proved(small, {y: 1.0 for y in small}, 0.1), "6 to 14 times 0.1 is always about 1"
    assert not standing.proved(small, {y: float(round(v / 10)) for y, v in small.items()}, 0.1)
    assert not standing.proved({1: 12.0, 2: 19.0, 3: 31.0}, {1: 1.0, 2: 2.0, 3: 3.0}, 0.1), "1, 2, 3 by rounding only"
    assert standing.proved({1: 10.0, 2: 20.0, 3: 30.0}, {1: 1.0, 2: 2.0, 3: 3.0}, 0.1), "the same numbers without rounding"
    assert standing.proved({y: v * 100 for y, v in small.items()}, {y: v * 10 for y, v in small.items()}, 0.1)
    assert standing.proved({1: 104.0, 2: 114.0, 3: 124.0}, {1: 10.0, 2: 11.0, 3: 12.0}, 0.1), "rounded to whole numbers, and the numbers tell it"
    assert not standing.proved({1: 104.0, 2: 101.0, 3: 98.0}, {1: 10.0, 2: 10.0, 3: 10.0}, 0.1), "one new number: no proof"
    assert standing.ratio(x, {y: v / 298 for y, v in x.items()}) == pytest.approx(1 / 298)
    assert standing.ratio(x, {y: v ** 1.2 for y, v in x.items()}) is None and standing.ratio(x, {}) is None


def test_the_line_stands_in_the_mail_for_some_days(tmp_path):
    db = S.StateStore(str(tmp_path / "state.db"))
    try:
        db.add_mail_note("fao_ic", "_all", "2 series stand still")
        other = sqlite3.connect(tmp_path / "state.db")
        assert other.execute("SELECT COUNT(*) FROM mail_notes").fetchone() == (1,), "seen from outside at once"
        db.put_editions_refused("bea", [{"group": "Regional/X", "since": "2026-12-24", "n": 5, "of": 100, "sample": "s", "id": "e1"}])
        assert other.execute("SELECT unit_id FROM editions_refused").fetchall() == [("Regional/X",)], "seen from outside at once"
        other.close()
        db.put_editions_refused("bea", [])
        now = dt.datetime.now(dt.timezone.utc)
        line, = value_lines(db.db, now)
        assert line == f"  fao_ic, {now:%Y-%m-%d}: 2 series stand still"
        assert value_lines(db.db, now + dt.timedelta(days=15)) == []
    finally:
        db.close()
