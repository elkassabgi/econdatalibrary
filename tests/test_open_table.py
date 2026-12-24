"""updater/open_table.py: a table file is read once for many series, and each CSV has the bytes of the normal way."""
import datetime as dt
import os
import sys

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.derive_csv import _series_csv_bytes  # noqa: E402
from econdl import _resolve  # noqa: E402
from updater import derive, open_table, orchestrate  # noqa: E402

D = dt.date
N = 70


def _table(name, first=1.0):
    """N series of 3 dates; the rows of :99999 stand at two places and not in the order of their dates, :88888 has no number."""
    rows = [(f"{name}:1:{i:05d}", D(y, 1, 1), first + i + y / 7, None) for i in range(N) for y in (1650, 2023, 2024)]
    rows += [(f"{name}:1:88888", D(2024, 1, 1), None, "(D)"), (f"{name}:1:99999", D(2024, 1, 1), 5.0, None)]
    rows = [(f"{name}:1:99999", D(2025, 1, 1), None, "(NA)"), (f"{name}:1:99999", D(2023, 1, 1), 1e-07, None)] + rows
    return pa.table({"series_key": [r[0] for r in rows], "obs_date": pa.array([r[1] for r in rows], pa.date32()),
                     "value": pa.array([r[2] for r in rows], pa.float64()), "value_note": pa.array([r[3] for r in rows], pa.string())})


@pytest.fixture
def store(tmp_path, monkeypatch):
    (tmp_path / "bea" / "Regional").mkdir(parents=True)
    for t in ("SAINC4", "CAGDP2", "SQINC4"):
        pq.write_table(_table(t), tmp_path / "bea" / "Regional" / f"{t}.parquet", row_group_size=50)
    monkeypatch.setenv("ECONDL_DATA", str(tmp_path))
    reads = {"filter": 0, "whole": []}
    dataset, whole = ds.dataset, pq.read_table

    def one(*a, **k):
        reads["filter"] += 1
        return dataset(*a, **k)

    monkeypatch.setattr(_resolve.ds, "dataset", one)
    monkeypatch.setattr(open_table.pq, "read_table", lambda p, *a, **k: reads["whole"].append(os.path.basename(str(p))) or whole(p, *a, **k))
    return tmp_path, reads


def _ids(t):
    return [f"bea:{t}:1:{i:05d}" for i in [*range(N), 99999]]


class Blob:
    def __init__(self):
        self.got = {}

    def put_atomic(self, key, data):
        self.got[key] = data


@pytest.mark.parametrize("workers", ["1", "8"])
def test_the_derive_reads_a_table_once_and_every_byte_is_the_same(store, monkeypatch, workers):
    _path, reads = store
    monkeypatch.setenv("AQUEDUCT_DERIVE_WORKERS", workers)
    ids = _ids("CAGDP2") + ["bea:CAGDP2:1:88888"] + _ids("SAINC4") + _ids("SQINC4")
    want = {derive.r2_key(i): _series_csv_bytes(i) for i in ids if not i.endswith("88888")}
    assert want[derive.r2_key("bea:CAGDP2:1:99999")] == b"series_id,obs_date,value\nCAGDP2:1:99999,2023-01-01,1e-07\nCAGDP2:1:99999,2024-01-01,5.0\n"
    reads["filter"] = 0
    b = Blob()
    out = derive.derive_and_put(ids, b)
    assert b.got == want and out["put"] == len(want) and out["failed"] == []
    assert list(out["no_numbers"].values()) == [{"word": "withheld", "periods": 1}], "a series without a number is still named"
    assert reads["whole"] == ["CAGDP2.parquet", "SAINC4.parquet", "SQINC4.parquet"], "each one once"
    assert reads["filter"] <= 3 * (open_table.AFTER + 1), "pyarrow's read of a whole file can count as one"


def test_few_changes_do_not_read_the_whole_file(store):
    _path, reads = store
    derive.derive_and_put(_ids("CAGDP2")[:open_table.AFTER], Blob())
    assert reads["whole"] == []


def test_only_one_file_of_the_named_sources(store):
    path, _reads = store
    o = open_table.OpenTables()
    file = str(path / "bea" / "Regional" / "CAGDP2.parquet")

    def res(source, where):
        return _resolve.Resolution(f"{source}:CAGDP2:1:00001", source, where, "series_key", None)
    for r in (res("bls", file), res("bea", str(path / "bea"))):
        assert [o.rows(r) for _ in range(open_table.AFTER + 2)] == [None] * (open_table.AFTER + 2)
    assert [o.rows(res("bea", file)) for _ in range(open_table.AFTER)] == [None] * open_table.AFTER
    assert o.rows(res("bea", file)).num_rows == 3


def test_a_file_that_changed_is_read_again_and_a_series_that_is_gone_is_a_failure(store, monkeypatch):
    path, _reads = store
    monkeypatch.setattr(open_table, "AFTER", 0)
    o = open_table.OpenTables()
    file, i = path / "bea" / "Regional" / "CAGDP2.parquet", "bea:CAGDP2:1:00003"
    old = _series_csv_bytes(i, o.rows)
    pq.write_table(_table("CAGDP2", first=100.0), file)
    os.utime(file, (1, 1))
    new = _series_csv_bytes(i, o.rows)
    assert new != old and new == _series_csv_bytes(i)
    with pytest.raises(_resolve.ResolveError, match="zero rows matched"):
        _series_csv_bytes("bea:CAGDP2:1:77777", o.rows)


def test_the_cap_of_the_retry_queue_lets_a_county_release_through():
    assert orchestrate.retry_cap("bea") >= 1_300_000 and orchestrate.retry_cap("bls") == orchestrate._CSV_RETRY_CAP
