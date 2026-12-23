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

        def get_paginator(self, _name):
            return self

        def paginate(self, Bucket, Prefix):                          # noqa: N803
            return [{"Contents": [{"Key": k} for k in etags if k.startswith(Prefix)]}]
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


@pytest.mark.parametrize("key,proof", [
    ("clean_full/zz/C.parquet", False), ("clean_full/zz/_live/A.parquet", False), ("clean_grouped/zz/C.parquet", False),
    ("clean_full/zz/_split_map.json", False), ("clean_full/zz/A__series.parquet", True), ("clean_full/zz/log.txt", True),
    ("clean_full/zz2/C.parquet", True)])
def test_a_store_file_that_is_only_on_r2_makes_no_proof(two, capsys, key, proof):
    """Every local file is equal, and the CSVs still lack the rows of the file that is not here."""
    paths, etags, root = two
    etags[key] = "0" * 32
    assert bool(csv_proof.checked(paths, "b", root)) is proof
    assert (f"only on R2: {key}" in capsys.readouterr().out) is not proof


@pytest.mark.parametrize("name,rel", [("vdem", "vparty.parquet"), ("wid", "wid.parquet"), ("fdic", "history.parquet"),
                                      ("eia", "_meta/PET.parquet")])
def test_a_named_exclusion_does_not_stop_the_proof(two, name, rel):
    paths, etags, root = two
    os.rename(os.path.join(root, "zz"), os.path.join(root, name))
    here = [os.path.join(root, name, os.path.basename(p)) for p in paths]
    for k in list(etags):
        etags[k.replace("/zz/", f"/{name}/")] = etags.pop(k)
    etags[f"clean_full/{name}/{rel}"] = "0" * 32
    assert csv_proof.checked(here, "b", root)
    etags[f"clean_full/{name}/other.parquet"] = "0" * 32
    assert csv_proof.checked(here, "b", root) is None


def test_a_local_file_that_was_not_read_must_be_equal_too(two):
    """It can be old here, and its new form on R2 can hold rows of the source."""
    paths, etags, root = two
    assert csv_proof.checked(paths[:1], "b", root)
    etags["clean_full/zz/B.parquet"] = "0" * 32
    assert csv_proof.checked(paths[:1], "b", root) is None


KEY_C = "clean_full/zz/C.parquet"


def test_a_file_that_is_missing_here_ends_the_run_unless_it_is_named(two, capsys):
    _paths, etags, root = two
    assert csv_proof.refuse_missing(["zz"], "b", root) == []
    etags["clean_full/zz/B.parquet"] = "0" * 32
    assert csv_proof.refuse_missing(["zz"], "b", root) == [], "here, but not equal: the rule of each tool"
    etags[KEY_C] = etags["clean_full/zz/D.parquet"] = "0" * 32
    for permitted in ([], [KEY_C], ["clean_full/zz"], ["all"]):
        with pytest.raises(SystemExit) as e:
            csv_proof.refuse_missing(["zz"], "b", root, permitted)
        assert e.value.code == 2
    assert "clean_full/zz/D.parquet" in capsys.readouterr().out
    both = [KEY_C, "clean_full/zz/D.parquet"]
    assert csv_proof.refuse_missing(["zz"], "b", root, both) == both
    assert capsys.readouterr().out.count("PERMITTED") == 2


@pytest.mark.parametrize("state", ["today", "after T0"])
def test_a_missing_file_ends_the_run_only_before_t0(two, tmp_path, monkeypatch, state):
    _paths, etags, root = two
    etags[KEY_C] = "0" * 32
    if state == "after T0":
        (tmp_path / "CUTOVER").write_text("t0")
        monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 was asked"))
        assert csv_proof.refuse_missing(["zz"], "b", root) == []
    else:
        with pytest.raises(SystemExit):
            csv_proof.refuse_missing(["zz"], "b", root)


def test_a_listing_that_fails_ends_the_run(two, monkeypatch):
    def none(*a, **k):
        raise RuntimeError("planted")
    monkeypatch.setattr(r2_util, "client", none)
    with pytest.raises(SystemExit) as e:
        csv_proof.refuse_missing(["zz"], "b", two[2])
    assert e.value.code == 2


@pytest.mark.parametrize("fault", ["error", "empty"])
def test_a_listing_that_shows_nothing_makes_no_proof(two, monkeypatch, fault):
    paths, _etags, root = two

    def paginate(self, Bucket, Prefix):                              # noqa: N803
        if fault == "error":
            raise ConnectionError("planted")
        return [{}]
    monkeypatch.setattr(type(r2_util.client()), "paginate", paginate)
    assert csv_proof.checked(paths, "b", root) is None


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
