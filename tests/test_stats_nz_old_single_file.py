"""stats_nz: the first single file (December 2024) is still in the store beside the two files that replaced it."""
import datetime as dt
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
from econdl import _resolve  # noqa: E402

SID = "stats_nz:gdp_quarterly:SNEA.A"
D1, D2 = dt.date(2023, 3, 1), dt.date(2024, 3, 1)


def _put(root, name, rows):
    d = root / "stats_nz"
    d.mkdir(exist_ok=True)
    pq.write_table(pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                             "value": [r[2] for r in rows]}), d / (name + ".parquet"))


@pytest.fixture
def store(tmp_path):
    _put(tmp_path, "stats_nz", [("gdp_quarterly:SNEA.A", D1, 7981.0), ("retail:R", D1, 1.0)])
    _put(tmp_path, "gdp_quarterly", [("gdp_quarterly:SNEA.A", D1, 8294.0), ("gdp_quarterly:SNEA.A", D2, 13258.0)])
    _put(tmp_path, "retail", [("retail:R", D1, 2.0)])
    return tmp_path


def _rows(root, sid=SID):
    t = _resolve.read_native(_resolve.resolve(sid, str(root)))
    return sorted(zip(t.column("obs_date").to_pylist(), t.column("value").to_pylist()))


def test_one_row_for_each_date_with_the_value_of_the_new_file(store):
    assert _rows(store) == [(D1, 8294.0), (D2, 13258.0)]
    assert _rows(store, "stats_nz:retail:R") == [(D1, 2.0)]


def test_the_csv_has_one_row_for_each_date(store, monkeypatch):
    from core import derive_csv
    monkeypatch.setenv("ECONDL_DATA", str(store))
    lines = derive_csv._series_csv_bytes(SID).decode().split()
    assert len(lines) == 3 and "7981" not in " ".join(lines), lines


def test_an_unknown_third_file_is_read(store):
    _put(store, "labour", [("gdp_quarterly:SNEA.A", dt.date(2025, 3, 1), 5.0)])
    assert (dt.date(2025, 3, 1), 5.0) in _rows(store)


@pytest.mark.parametrize("gone", ["gdp_quarterly", "retail"])
def test_the_old_file_is_read_while_one_new_file_is_missing(store, gone):
    os.remove(store / "stats_nz" / (gone + ".parquet"))
    names = {os.path.basename(p) for p in _resolve.resolve(SID, str(store)).parquet_path}
    assert "stats_nz.parquet" in names


def test_another_source_with_the_same_shape_keeps_its_file():
    files = ["/s/vdem/vdem.parquet", "/s/vdem/gdp_quarterly.parquet", "/s/vdem/retail.parquet"]
    assert _resolve.without_replaced_file("vdem", files) == files


@pytest.mark.parametrize("tool", ["derive_csv_bulk", "series_census"])
def test_the_other_readers_use_the_same_rule(tool):
    with open(os.path.join(ROOT, "tools", tool + ".py"), encoding="utf-8") as f:
        assert "without_replaced_file(" in f.read()


def test_the_census_does_not_count_the_old_file(store, monkeypatch):
    from tools import series_census
    monkeypatch.setattr(series_census, "ROOTS", [str(store)])
    assert {os.path.basename(p) for p in series_census.source_files()["stats_nz"]} == {"gdp_quarterly.parquet", "retail.parquet"}
