"""fdic: the title has the name of the bank (2026-12-24). Before, none of the 298,869 public titles had one.

No network and no catalogue of the library: every file is under tmp_path."""
import datetime as dt
import sqlite3

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from jobs import ingest_fdic
from tools import catalog_fdic

UNITY = {"CERT": [11446.0], "NAME": ["Unity Bank of Mississippi"], "CITY": ["Holly Springs"], "STALP": ["MS"], "STNAME": ["Mississippi"]}
TITLE = "Unity Bank of Mississippi, Holly Springs, MS (FDIC CERT 11446): Total assets"


@pytest.fixture
def run(tmp_path, monkeypatch, capsys):
    fin, inst, db = tmp_path / "financials.parquet", tmp_path / "institutions.parquet", tmp_path / "catalog.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id, title, frequency, unit, geography, category, "
                "license_id, start_date, end_date, last_updated, metadata)")
    con.commit()
    monkeypatch.setattr(catalog_fdic, "FIN", fin.as_posix())
    monkeypatch.setattr(catalog_fdic, "INST", inst.as_posix())
    monkeypatch.setattr(catalog_fdic.catalog_path, "connect", lambda **_k: sqlite3.connect(db))

    def go(banks, table):
        pq.write_table(pa.table({"series_key": [f"CERT={c}:ASSET" for c in banks],
                                 "obs_date": pa.array([dt.date(2026, 9, 30)] * len(banks), pa.date32()), "value": [1.0] * len(banks)}), fin)
        pq.write_table(pa.table(table), inst)
        rc = catalog_fdic.main()
        return rc, {i: (t, g) for i, t, g in sqlite3.connect(db).execute("SELECT series_id, title, geography FROM series")}, capsys.readouterr().out
    return go


def test_the_title_has_the_name_and_the_place(run):
    rc, rows, _out = run([11446], UNITY)                       # the number is stored as a decimal, as in the real table
    assert rc == 0 and rows == {"fdic:CERT=11446:ASSET": (TITLE, "Mississippi")}


def test_a_table_without_names_writes_nothing(run):
    rc, rows, out = run([11446], {"CERT": [11446.0], "INSTNAME": pa.array([None], pa.float64()), "CITY": ["Holly Springs"], "STALP": ["MS"]})
    assert rc == 1 and rows == {} and "1 banks have a name neither" in out


def test_a_bank_that_is_not_in_the_list_keeps_its_name_in_the_catalogue(run):
    assert run([11446], UNITY)[0] == 0
    other = {**UNITY, "CERT": [1.0], "NAME": ["Another Bank"]}
    rc, rows, _out = run([1, 11446], other)
    assert rc == 0 and rows["fdic:CERT=11446:ASSET"] == (TITLE, "Mississippi") and len(rows) == 2


def test_the_loader_asks_the_list_for_fields_that_it_has():
    assert {"NAME", "STNAME"} <= set(ingest_fdic.INST_FIELDS) and "INSTNAME" not in ingest_fdic.INST_FIELDS
    assert {"NAME", "PSTALP"} <= set(ingest_fdic.FAIL_FIELDS) and "INSTNAME" not in ingest_fdic.FAIL_FIELDS


def test_an_empty_name_is_no_name(tmp_path):
    p = tmp_path / "i.parquet"
    pq.write_table(pa.table({"CERT": [1.0, 2.0], "NAME": ["", "B"], "CITY": ["X", "Y"], "STALP": ["MS"] * 2, "STNAME": ["Mississippi"] * 2}), p)
    assert catalog_fdic.bank_names(duckdb.connect(), p.as_posix()) == {"2": ("B", "Y", "MS", "Mississippi")}
