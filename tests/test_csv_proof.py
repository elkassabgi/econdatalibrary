"""core/csv_proof.py: which files count as the stored ones. The tools' own tests use it end to end."""
import hashlib
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import csv_proof, cutover, r2_util  # noqa: E402


@pytest.fixture
def two(tmp_path, monkeypatch):
    """Two store files that R2 holds too: ([paths], {R2 key: ETag}, data root)."""
    root = tmp_path / "clean_full"
    (root / "zz").mkdir(parents=True)
    paths, etags = [], {}
    for n in "AB":
        p = root / "zz" / f"{n}.parquet"
        p.write_bytes(n.encode() * 10)
        paths.append(str(p))
        etags[f"clean_full/zz/{n}.parquet"] = hashlib.md5(n.encode() * 10).hexdigest()

    class S3:
        def head_object(self, Bucket, Key):                          # noqa: N803 - boto3's names
            return {"ContentLength": 10, "ETag": f'"{etags[Key]}"'}
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: S3())
    return paths, etags, str(root)


def test_every_file_must_be_the_stored_one(two):
    paths, etags, root = two
    got = csv_proof.checked(paths, "b", root)
    assert sorted(got) == sorted(paths) and csv_proof.moved(got, "b") == []
    etags["clean_full/zz/B.parquet"] = "0" * 32
    assert csv_proof.moved(got, "b") == [paths[1]], "R2 has another object now"
    assert csv_proof.checked(paths, "b", root) is None
    assert csv_proof.checked([], "b", root) is None, "no file is no proof"
    assert csv_proof.moved(None, "b") == []


def test_a_file_that_changes_here_is_seen(two):
    paths, _etags, root = two
    got = csv_proof.checked(paths, "b", root)
    with open(paths[0], "wb") as f:
        f.write(b"longer than before")
    assert csv_proof.moved(got, "b") == [paths[0]]


def test_no_answer_from_r2_is_no_proof(two, monkeypatch):
    def none(*a, **k):
        raise RuntimeError("planted")
    monkeypatch.setattr(r2_util, "client", none)
    assert csv_proof.checked(two[0], "b", two[2]) is None


@pytest.mark.parametrize("why", ["local", "after T0"])
def test_where_the_local_file_is_the_store_r2_is_not_asked(two, tmp_path, monkeypatch, why):
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 was asked"))
    if why == "after T0":
        (tmp_path / "CUTOVER").write_text("t0")
    got = csv_proof.checked(two[0], "b", two[2], local=why == "local")
    assert len(got) == 2 and csv_proof.moved(got, "b") == []
