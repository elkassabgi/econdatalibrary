"""Two names that differ only in capital letters are one file on a Windows disk: the second one is never written (2026-12-24).
WID lists the countries AL and Al. The tests that need such a disk are skipped on a disk that keeps both names."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from updater import blob, merge
from updater.errors import DefinitiveError


@pytest.fixture
def one_file(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    (tmp_path / "AL.parquet").write_bytes(b"")
    if not (tmp_path / "Al.parquet").exists():
        pytest.skip("this disk keeps both names")
    pq.write_table(_table("AL"), tmp_path / "AL.parquet")
    return tmp_path


def _table(name):
    return pa.table({"series_key": [name], "obs_date": pa.array([19000], pa.int32()).cast(pa.date32()), "value": [1.0]})


def test_no_writer_takes_the_file_of_the_other_name(one_file, tmp_path):
    al = str(one_file / "Al.parquet")
    new = one_file / "x.tmp"
    new.write_bytes(b"new")
    store = blob.LocalBlob(str(one_file))
    for write in (lambda: blob.write_table_atomic(al, _table("Al")), lambda: blob.write_bytes_atomic(al, b"new"),
                  lambda: blob.commit_local_file(str(new), al), lambda: store.put_atomic("Al.parquet", b"new"),
                  lambda: store.put_file("Al.parquet", str(new)),
                  lambda: merge.merge_and_write(al, _table("Al"), mode="merge", dedup_keys=("series_key", "obs_date"))):
        with pytest.raises(DefinitiveError, match="NAME REFUSED: Al.parquet and the stored AL.parquet"):
            write()
    assert pq.read_table(one_file / "AL.parquet").column("series_key").to_pylist() == ["AL"]
    assert sorted(os.listdir(one_file)) == ["AL.parquet", "x.tmp"], "and no temporary file stays"


def test_the_same_name_is_written_again(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    p = str(tmp_path / "Al.parquet")
    for value in ("a", "b"):
        blob.write_table_atomic(p, _table(value))
    blob.LocalBlob(str(tmp_path)).put_atomic("Al.parquet", b"x")
    assert (tmp_path / "Al.parquet").read_bytes() == b"x"


def test_the_rule_itself_on_every_disk(tmp_path, monkeypatch):
    """What a Windows disk answers is put in by hand, so that the rule is tested everywhere."""
    monkeypatch.setattr(blob.os.path, "exists", lambda p: True)
    for have, refused in (("AL.parquet", True), ("Al.parquet", False), ("other.parquet", False)):       # "other": a link
        monkeypatch.setattr(blob.os.path, "realpath", lambda p, have=have: os.path.join("d", have))
        if refused:
            with pytest.raises(DefinitiveError, match="NAME REFUSED"):
                blob.refuse_twin_name(os.path.join("d", "Al.parquet"))
        else:
            blob.refuse_twin_name(os.path.join("d", "Al.parquet"))
