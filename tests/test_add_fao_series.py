"""tools/add_fao_series.py: catalogue rows for the FAO series in which published ones go on. Hermetic: FAO's file and the catalogue are planted,
the map is the real one of fao_ic / fao_gf."""
import csv
import io
import json
import os
import sqlite3
import sys
import zipfile

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core import catalog_path  # noqa: E402
from tools import add_fao_series as T  # noqa: E402
from updater.strategies.fetchers import _faostat  # noqa: E402

COLS = ["Area Code", "Area", "Item Code", "Item", "Element Code", "Element", "Year Code", "Year", "Source", "Unit", "Value", "Flag"]


def _row(element, area, item, year, value="5", unit="million", source="FAO TIER 1 (biomass)"):
    return dict(zip(COLS, [area, "Area " + area, item, "Item " + item, element, "Element " + element, year, year, source, unit, value, "A"]))


@pytest.fixture
def world(tmp_path, monkeypatch):
    db = tmp_path / "catalog.db"
    con = sqlite3.connect(db)
    con.execute(f"CREATE TABLE series ({', '.join(T.FIELDS)}, PRIMARY KEY (series_id))")
    con.execute("CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography)")
    for sid in ("fao_ic:FAO_IC:6109.1.23018", "fao_ic:FAO_IC:6224.2.23018", "fao_gf:FAO_GF:5110.6646.1"):
        con.execute("INSERT INTO series (series_id, source_id, title, license_id) VALUES (?,?,?,?)", (sid, sid[:6], "Old title", "verified-nc"))
    con.commit()
    con.close()
    monkeypatch.setattr(catalog_path, "connect", lambda write=False: sqlite3.connect(db))

    def file(rows):
        buf = io.StringIO()
        w = csv.DictWriter(buf, COLS)
        w.writeheader()
        w.writerows(rows)
        z = io.BytesIO()
        with zipfile.ZipFile(z, "w") as f:
            f.writestr("X_E_All_Data_(Normalized).csv", "\ufeff" + buf.getvalue())
        monkeypatch.setattr(_faostat, "_entry", lambda code: {"DateUpdate": "2025-11-20T00:00:00", "FileLocation": "planted"})
        monkeypatch.setattr(_faostat, "_get", lambda *a, **k: z.getvalue())
    file.path, file.db = str(tmp_path / "plan.json"), db
    return file


def _rows(db, table="series"):
    con = sqlite3.connect(db)
    try:
        return con.execute(f"SELECT * FROM {table} ORDER BY series_id").fetchall()
    finally:
        con.close()


IC = [_row("6224", "1", "23018", 2001), _row("6224", "1", "23018", 2024), _row("6224", "1", "23018", 2025, value=""),
      _row("6224", "2", "23018", 2024), _row("6110", "3", "23018", 2024),           # has a row; no new code
      _row("61133", "4", "23068", 2024, unit="%"), _row("61133", "4", "23068", 2023, unit="share")]


def test_the_plan_has_the_missing_series_with_the_new_codes_and_nothing_else(world, capsys):
    world(IC)
    before = _rows(world.db)
    assert T.main(["fao_ic", "--plan", world.path]) == 0
    doc = json.load(open(world.path, encoding="utf-8"))
    assert [doc[k] for k in ("source", "file", "in_the_catalogue", "with_the_new_codes")] == ["fao_ic", "2025-11-20", 2, 3]
    assert [tuple(r.values()) for r in doc["rows"]] == [
        ("fao_ic:FAO_IC:61133.4.23068", "fao_ic", "Element 61133, Item 23068 - Area 4", None, None, None, None, "verified-nc", "2023-01-01", "2024-01-01", None, "{}"),
        ("fao_ic:FAO_IC:6224.1.23018", "fao_ic", "Element 6224, Item 23018 - Area 1", None, "million", None, None, "verified-nc", "2001-01-01", "2024-01-01", None, "{}")]
    assert _rows(world.db) == before, "a plan writes nothing"
    assert "3 series with the new codes, 2 of them have no catalogue row" in capsys.readouterr().out
    with pytest.raises(FileExistsError):
        T.main(["fao_ic", "--plan", world.path])


def test_only_the_label_that_we_publish(world):
    """fao_gf pins one label of FAO's three; the rule keeps the element and changes the item."""
    world([_row("5110", "1", "6751", 2024), _row("5110", "2", "6751", 2024, source="FAO TIER 1"), _row("72332", "1", "6751", 2024), _row("5110", "1", "6750", 2024)])
    assert [r["series_id"] for r in T.plan("fao_gf")["rows"]] == ["fao_gf:FAO_GF:5110.6751.1"]


def _sha(path):
    import hashlib
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def test_apply_writes_the_rows_of_the_plan_and_their_search_text(world):
    world(IC)
    T.main(["fao_ic", "--plan", world.path])
    before = _rows(world.db)
    assert T.main(["fao_ic", "--plan", world.path, "--sha256", _sha(world.path), "--apply"]) == 0
    after = _rows(world.db)
    assert set(before) < set(after) and len(after) == len(before) + 2
    assert [r[:2] for r in _rows(world.db, "series_fts")] == [("fao_ic:FAO_IC:61133.4.23068", "Element 61133, Item 23068 - Area 4"),
                                                              ("fao_ic:FAO_IC:6224.1.23018", "Element 6224, Item 23018 - Area 1")]
    assert open(world.path + ".ids", encoding="utf-8").read().split() == ["fao_ic:FAO_IC:61133.4.23068", "fao_ic:FAO_IC:6224.1.23018"]
    # a second time: the catalogue is not the one of the plan any more
    with pytest.raises(SystemExit, match="has 4 rows now, 2 when the plan was made"):
        T.main(["fao_ic", "--plan", world.path, "--sha256", _sha(world.path), "--apply"])
    assert _rows(world.db) == after


def test_apply_reads_the_search_table_once(world, monkeypatch):
    """series_fts has no index on series_id: a statement for each row would read all of it each time, with the writer lock held."""
    world(IC)
    T.main(["fao_ic", "--plan", world.path])
    said = []

    def connect(write=False):
        con = sqlite3.connect(world.db)
        con.set_trace_callback(said.append)
        return con
    monkeypatch.setattr(catalog_path, "connect", connect)
    T.main(["fao_ic", "--plan", world.path, "--sha256", _sha(world.path), "--apply"])
    assert len([s for s in said if s.startswith("DELETE FROM series_fts")]) == 1


def test_what_apply_refuses(world):
    world(IC)
    T.main(["fao_ic", "--plan", world.path])
    before = _rows(world.db)
    for args, why in ((["fao_ic", "--sha256", "0" * 64], "not the one with this sha256"), (["fao_ic"], "not the one with this sha256"),
                      (["fao_gf", "--sha256", _sha(world.path)], "for another source")):
        with pytest.raises(SystemExit, match=why):
            T.main([*args, "--plan", world.path, "--apply"])
    # one id of the plan is there by now, and another row is gone: the count is the same, the insert stops, nothing stays
    con = sqlite3.connect(world.db)
    con.execute("UPDATE series SET series_id='fao_ic:FAO_IC:6224.1.23018' WHERE series_id='fao_ic:FAO_IC:6109.1.23018'")
    con.commit()
    con.close()
    changed = _rows(world.db)
    with pytest.raises(sqlite3.IntegrityError):
        T.main(["fao_ic", "--plan", world.path, "--sha256", _sha(world.path), "--apply"])
    assert _rows(world.db) == changed != before and _rows(world.db, "series_fts") == []


def test_a_source_without_a_rule_or_with_two_licences_is_refused(world):
    world(IC)
    with pytest.raises(SystemExit, match="no successors"):
        T.plan("fao_qcl")
    con = sqlite3.connect(world.db)
    con.execute("UPDATE series SET license_id='other' WHERE series_id='fao_ic:FAO_IC:6109.1.23018'")
    con.commit()
    con.close()
    with pytest.raises(SystemExit, match="2 licences"):
        T.plan("fao_ic")
