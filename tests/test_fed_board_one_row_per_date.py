"""One series, one row for each date (2026-12-24).

The Federal Reserve lists one series in several data sets of a release: IP.B50001.S stands in three data sets of G17, M1.M
in two of H6. The store keeps every copy, and the CSV held them all: 3,885 rows for 1,295 dates. The resolver now gives one
row for each date. Copies that do not agree are an error of that series.
"""
import datetime as dt
import os
import sqlite3
import sys
import types

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from core.derive_csv import _series_csv_bytes  # noqa: E402
from econdl import _resolve  # noqa: E402
from tools import clear_fed_board_z1_retries as clear  # noqa: E402
from tools import derive_csv_bulk as bulk  # noqa: E402

D = [dt.date(2026, 1, 31), dt.date(2026, 2, 28), dt.date(2026, 3, 31)]
NAN = float("nan")
ROWS = (
    [(ds, "THREE", d, v) for ds in ("A", "B", "C") for d, v in zip(D, (1.5, 1.5, -0.0))]        # equal values on two dates stay
    + [("A", "PART", d, v) for d, v in zip(D, (7.0, 8.0, 9.0))] + [("B", "PART", D[2], 9.0)]     # one copy is shorter
    + [("A", "GAP", D[0], NAN), ("B", "GAP", D[0], NAN), ("A", "GAP", D[1], 2.0)]
    + [("A", "ONE", d, v) for d, v in zip(D, (4.0, 5.0, 6.0))])
BAD = [("A", "BAD", D[0], 1.0), ("B", "BAD", D[0], 1.0), ("C", "BAD", D[0], 1.0000000000000002)]   # the last place differs


def _store(tmp_path, monkeypatch, rows, source="fed_board", stem="G17"):
    folder = tmp_path / "data" / "clean_full" / source
    folder.mkdir(parents=True)
    path = str(folder / f"{stem}.parquet")
    cols = list(zip(*sorted(rows, key=lambda r: (r[1], r[2]))))
    pq.write_table(pa.table({"dataset": pa.array(cols[0]), "series_key": pa.array(cols[1]),
                             "obs_date": pa.array(cols[2], pa.date32()), "value": pa.array(cols[3], pa.float64()),
                             "obs_status": ["A"] * len(rows)}), path)
    monkeypatch.setenv("ECONDL_DATA", str(tmp_path / "data" / "clean_full"))
    return path


def _lines(key, *values):
    return "".join(["series_id,obs_date,value\n"] + [f"G17:{key},{d},{v}\n" for d, v in zip(D, values)]).encode()


WANT = {"THREE": _lines("THREE", "1.5", "1.5", "-0.0"), "PART": _lines("PART", "7.0", "8.0", "9.0"),
        "GAP": _lines("GAP", "nan", "2.0"), "ONE": _lines("ONE", "4.0", "5.0", "6.0")}


def test_the_csv_has_one_row_for_each_date(tmp_path, monkeypatch):
    path = _store(tmp_path, monkeypatch, ROWS)
    assert pq.read_metadata(path).num_rows == 19                        # the copies are really there
    assert {k: _series_csv_bytes(f"fed_board:G17:{k}") for k in WANT} == WANT


def test_the_native_rows_of_a_bundle_are_not_doubled(tmp_path, monkeypatch):
    _store(tmp_path, monkeypatch, ROWS)
    t = _resolve.read_native(_resolve.resolve("fed_board:G17:THREE"))
    assert t.num_rows == 3 and t.column("dataset").to_pylist() == ["A"] * 3


def test_two_values_on_one_date_are_an_error_of_that_series_only(tmp_path, monkeypatch):
    _store(tmp_path, monkeypatch, ROWS + BAD)
    with pytest.raises(_resolve.ResolveError, match=r"fed_board:G17:BAD: two rows for 2026-01-31 have different values"):
        _series_csv_bytes("fed_board:G17:BAD")
    assert _series_csv_bytes("fed_board:G17:THREE") == WANT["THREE"]


def test_the_bulk_tools_write_the_same_bytes(tmp_path, monkeypatch):
    path = _store(tmp_path, monkeypatch, ROWS)
    got = {k: bulk._csv_bytes(k, rows) for k, rows in
           bulk._stream(duckdb.connect(), path, qualify=True, rule=bulk._one_row_per_date("fed_board"))}
    assert got == {f"G17:{k}": v for k, v in WANT.items()}
    ids = [f"fed_board:G17:{k}" for k in WANT]
    assert clear.derive_local(path, ids) == dict(zip(ids, WANT.values()))
    assert clear.spot_check(path, dict(zip(ids, WANT.values())), 9) == []


def test_the_bulk_tools_refuse_two_values_on_one_date(tmp_path, monkeypatch):
    path = _store(tmp_path, monkeypatch, ROWS + BAD)
    with pytest.raises(_resolve.ResolveError, match="fed_board:BAD: two rows"):
        list(bulk._stream(duckdb.connect(), path, qualify=True, rule=bulk._one_row_per_date("fed_board")))


def test_the_whole_bulk_command_writes_one_row_for_each_date(tmp_path, monkeypatch, capsys):
    """main(): the byte check against the resolver, and then what it really puts into the store."""
    from updater import blob, config
    _store(tmp_path, monkeypatch, ROWS)
    put = {}
    monkeypatch.setattr(blob, "csv_store", lambda bucket: types.SimpleNamespace(put_atomic=put.__setitem__))
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state.db"))
    monkeypatch.setattr(bulk, "ROOT", str(tmp_path))
    from core import r2_util
    from tests.test_derive_csv_bulk_blob_route import R2
    r2 = R2(tmp_path)                                                          # it lists the files that are here
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: r2)
    con = sqlite3.connect(tmp_path / "ids.db")                                 # the tool opens and closes it twice
    con.execute("create table series (series_id, source_id)")
    con.executemany("insert into series values (?, 'fed_board')", [(f"fed_board:G17:{k}",) for k in WANT])
    con.commit()
    con.close()
    monkeypatch.setattr(bulk, "_open_catalogue_ro", lambda: sqlite3.connect(tmp_path / "ids.db"))
    monkeypatch.setattr(bulk, "_durable_clear", lambda *a, **k: True)
    monkeypatch.setattr(sys, "argv", ["derive_csv_bulk.py", "--source", "fed_board", "--qualify-with-shard", "--only-catalogued",
                                      "--verify", "9", "--bucket", "none", "--workers", "1", "--allow-stale-mirror",
                                      "--failed-keys-file", str(tmp_path / "failed.tsv")])
    r2.extra = ["clean_full/fed_board/only_on_r2.parquet"]
    with pytest.raises(SystemExit) as e:
        bulk.main()
    assert e.value.code == 2 and put == {}, "a store file that is not here ends the run before the first upload"
    assert "only_on_r2.parquet" in capsys.readouterr().out
    r2.extra = []
    code = bulk.main()
    out = capsys.readouterr().out
    assert "verify: 4/4 byte-identical" in out and not code, out
    assert put == {bulk.csv_key("series", "fed_board", f"G17:{k}"): v for k, v in WANT.items()}


def test_no_other_source_changes(tmp_path, monkeypatch):
    """The rule is for the sources that are named. Another source with two rows on a date keeps both, as before."""
    assert _resolve._ONE_ROW_PER_DATE == {"fed_board"}
    path = _store(tmp_path, monkeypatch, [("A", "K", D[0], 1.0), ("B", "K", D[0], 2.0)], source="boe", stem="K")
    assert _series_csv_bytes("boe:K").decode().count("\n") == 3
    rows = [r for _k, r in bulk._stream(duckdb.connect(), path, rule=bulk._one_row_per_date("boe"))]
    assert [len(r) for r in rows] == [2]
