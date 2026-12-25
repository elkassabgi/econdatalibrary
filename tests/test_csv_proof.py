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
    ("clean_full/zz2/C.parquet", True), ("clean_full/zz/C.part0.parquet", True), ("clean_full/zz/_staging_zz.parquet", True),
    ("clean_full/zz/parts/C.parquet", True), ("clean_full/zz/part_001.parquet", False),
    ("clean_full/zz/_catalog_c.parquet", False)])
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


@pytest.fixture
def nz(two):
    """The two new files of stats_nz, here and on R2, and the old single file, which is on R2 only."""
    paths, etags, root = two
    d = os.path.join(root, "stats_nz")
    os.rename(os.path.join(root, "zz"), d)
    here = [os.path.join(d, n) for n in ("gdp_quarterly.parquet", "retail.parquet")]
    for p, new, (key, md5) in zip(paths, here, list(etags.items())):
        os.rename(os.path.join(d, os.path.basename(p)), new)
        del etags[key]
        etags[f"clean_full/stats_nz/{os.path.basename(new)}"] = md5
    etags["clean_full/stats_nz/stats_nz.parquet"] = "0" * 32
    return here, etags, root


def test_the_old_file_of_stats_nz_is_not_needed_while_both_new_files_are_here(nz, monkeypatch):
    here, etags, root = nz
    assert csv_proof.refuse_missing(["stats_nz"], "b", root) == []
    got = csv_proof.checked(here, "b", root)
    assert got and csv_proof.arrived(got.stock, "b") == []
    with open(os.path.join(root, "stats_nz", "stats_nz.parquet"), "wb") as f:
        f.write(b"old")
    assert csv_proof.checked(here, "b", root), "here too, and not read"
    assert sorted(csv_proof._here(["stats_nz"], root)) == sorted(here)
    etags["clean_full/stats_nz/labour.parquet"] = "0" * 32
    assert csv_proof.checked(here, "b", root) is None, "any other file counts"


@pytest.mark.parametrize("gone", [0, 1])
def test_the_old_file_of_stats_nz_is_needed_while_one_new_file_is_missing(nz, capsys, gone):
    """The readers open the old file then (econdl._resolve.without_replaced_file). The missing file may be new to R2 too."""
    here, etags, root = nz
    os.remove(here[gone])
    del etags[f"clean_full/stats_nz/{os.path.basename(here[gone])}"]
    with pytest.raises(SystemExit):
        csv_proof.refuse_missing(["stats_nz"], "b", root)
    assert "clean_full/stats_nz/stats_nz.parquet" in capsys.readouterr().out
    assert csv_proof.checked([here[1 - gone]], "b", root) is None


def test_a_file_of_another_source_with_its_own_name_is_needed(two):
    _paths, etags, root = two
    for n in ("gdp_quarterly", "retail"):
        with open(os.path.join(root, "zz", n + ".parquet"), "wb") as f:
            f.write(b"x")
    etags["clean_full/zz/stats_nz.parquet"] = "0" * 32
    with pytest.raises(SystemExit):
        csv_proof.refuse_missing(["zz"], "b", root)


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


def test_the_refusal_does_not_advise_a_plain_copy(two, capsys):
    """A retired file that comes back puts its old rows into the CSVs."""
    _paths, etags, root = two
    etags[KEY_C] = "0" * 32
    with pytest.raises(SystemExit):
        csv_proof.refuse_missing(["zz"], "b", root)
    out = capsys.readouterr().out
    assert "copy only a current store file" in out and "retired must not come back here" in out
    assert "R2 lists 3 store file(s) for zz" in out


def test_a_folder_that_r2_does_not_show_ends_the_run(two, capsys):
    paths, etags, root = two
    etags.clear()
    etags["clean_full/zz/log.txt"] = "0" * 32
    with pytest.raises(SystemExit) as e:
        csv_proof.refuse_missing(["zz"], "b", root)
    assert e.value.code == 2 and "R2 lists 0 store file(s) for zz" in capsys.readouterr().out
    assert csv_proof.refuse_missing(["zz"], "b", root, local=True) == [], "the files here are the store"
    assert "R2 lists 0 store file(s) for zz" in capsys.readouterr().out
    etags["clean_full/zz/C.parquet"] = "0" * 32
    with pytest.raises(SystemExit):
        csv_proof.refuse_missing(["zz"], "b", root, local=True)
    del etags["clean_full/zz/C.parquet"]
    for p in paths:
        os.remove(p)
    assert csv_proof.refuse_missing(["zz"], "b", root) == [], "nothing here and nothing there"


def test_a_run_over_a_part_needs_only_the_files_of_that_part(two):
    _paths, etags, root = two
    etags["clean_full/zz/_live/A.parquet"] = etags[KEY_C] = "0" * 32
    assert csv_proof.refuse_missing(["zz"], "b", root, concerns=csv_proof.stems({"B"})) == []
    for want in ("A", "C"):
        with pytest.raises(SystemExit):
            csv_proof.refuse_missing(["zz"], "b", root, concerns=csv_proof.stems({want}))
    etags["clean_full/zz/_split_map.json"] = "0" * 32
    with pytest.raises(SystemExit):
        csv_proof.refuse_missing(["zz"], "b", root, concerns=csv_proof.stems({"B"}))


@pytest.mark.parametrize("sid,reads,gone,needs", [
    ("bls:X", "clean_full/bls/A.parquet", "clean_full/bls/_live/A.parquet", True),
    ("bls:X", "clean_full/bls/A.parquet", "clean_full/bls/_live/B.parquet", False),
    ("bls:X", "clean_full/bls/A.parquet", "clean_full/bls/B.parquet", False),
    ("zz:X", "clean_full/zz/A.parquet", "clean_full/zz/B.parquet", True),               # the generic resolver
    ("zz:X", "clean_full/zz/A.parquet", "clean_full/other/B.parquet", False),
    ("usda:X", "clean_full/usda/a.parquet", "clean_full/usda/b.parquet", True),
    ("defillama:protocol_tvl:x", "clean_full/defillama/tvl_protocol_shard0.parquet",
     "clean_full/defillama/tvl_protocol_shard1.parquet", True),
    ("defillama:tvl:total", "clean_full/defillama/chains_tvl.parquet", "clean_full/defillama/pools.parquet", False),
    ("eia:AEO.2025.X", "clean_full/eia/AEO.parquet", "clean_full/eia/AEO.2025.parquet", True),
    ("eia:AEO.2025.X", "clean_full/eia/AEO.2025.parquet", "clean_full/eia/AEO.202.parquet", False),
    ("sec_edgar:a:b", "clean_grouped/sec_edgar/a_b.parquet", "clean_full/sec_edgar/a_b.parquet", True),
    ("fed_board:K.B", "clean_full/fed_board/H15.parquet", "clean_full/fed_board/CP.parquet", True),
    ("fed_board:H15:K.B", "clean_full/fed_board/H15.parquet", "clean_full/fed_board/CP.parquet", False),
    ("istat:F#P", "clean_full/istat/F.parquet", "clean_full/istat/_split_map.json", True),
    ("istat:F", "clean_full/istat/F.parquet", "clean_full/istat/_split_map.json", False)])
def test_which_ids_read_a_missing_file(sid, reads, gone, needs):
    assert csv_proof.read_by(sid, {reads}, gone) is needs


@pytest.mark.parametrize("state", ["today", "after T0"])
@pytest.mark.parametrize("own_resolver", [False, True])
def test_one_id_needs_only_the_files_that_it_reads(two, tmp_path, monkeypatch, own_resolver, state):
    import types

    from core import derive_csv                                      # noqa: F401 - it puts econdl on the path
    from econdl import _resolve
    paths, etags, root = two
    monkeypatch.setattr(_resolve, "default_data_root", lambda: root)
    monkeypatch.setattr(_resolve, "resolve", lambda sid, root=None: types.SimpleNamespace(parquet_path=paths[0]))
    if own_resolver:
        monkeypatch.setitem(_resolve._RESOLVERS, "zz", lambda sid, root: None)
    if state == "after T0":
        (tmp_path / "CUTOVER").write_text("t0")
        monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 asked after T0"))
    assert csv_proof.refuse_missing_for("zz:a", "b") == []
    for gone, needs in ((KEY_C, not own_resolver), ("clean_full/zz/_live/A.parquet", True)):
        etags[gone] = "0" * 32
        if needs and state == "today":
            with pytest.raises(SystemExit):
                csv_proof.refuse_missing_for("zz:a", "b")
            assert csv_proof.refuse_missing_for("zz:a", "b", [gone]) == [gone]
        else:
            assert csv_proof.refuse_missing_for("zz:a", "b") == []
        del etags[gone]


def test_the_resolvers_that_read_a_folder_are_named():
    """A new resolver that opens more than one file must be in READS_FOLDER, or a list of its ids is not refused."""
    import inspect

    from core import derive_csv                                      # noqa: F401 - it puts econdl on the path
    from econdl import _resolve
    many = {src for src, fn in _resolve._RESOLVERS.items()
            if any(x in inspect.getsource(fn) for x in ("glob.glob(", "os.path.isdir(", "data_files("))}
    # fed_board looks at all its files only for an id without a flow: read_by() names that case
    assert many == set(csv_proof.READS_FOLDER) | {"fed_board"}


@pytest.mark.parametrize("where", ["R2", "local", "after T0"])
@pytest.mark.parametrize("name,counts", [("C.parquet", True), ("_live/A.parquet", True), ("log.txt", False),
                                         ("part_001.parquet", True), ("C.part0.parquet", False), ("parts/C.parquet", False)])
def test_a_store_file_that_comes_during_the_run_is_no_proof(two, tmp_path, where, name, counts):
    paths, etags, root = two
    if where == "after T0":
        (tmp_path / "CUTOVER").write_text("t0")
    got = csv_proof.checked(paths, "b", root, local=where == "local")
    assert got and csv_proof.moved(got, "b") == []
    if where == "R2":
        etags[f"clean_full/zz/{name}"] = "0" * 32
    else:
        p = os.path.join(root, "zz", *name.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(b"new")
    assert bool(csv_proof.moved(got, "b")) is counts


def test_a_file_that_was_not_read_and_is_replaced_during_the_run_is_no_proof(two, monkeypatch):
    paths, etags, root = two
    monkeypatch.setattr(type(r2_util.client()), "paginate", lambda self, Bucket, Prefix: [
        {"Contents": [{"Key": k, "ETag": v} for k, v in etags.items() if k.startswith(Prefix)]}])
    got = csv_proof.checked(paths[:1], "b", root)
    assert got and csv_proof.moved(got, "b") == []
    etags["clean_full/zz/B.parquet"] = "0" * 32
    assert csv_proof.moved(got, "b") == ["clean_full/zz/B.parquet"]


def test_after_t0_the_new_files_are_looked_for_here(two, tmp_path, monkeypatch):
    paths, _etags, root = two
    (tmp_path / "CUTOVER").write_text("t0")
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 asked after T0"))
    before = csv_proof.stock(["zz"], "b", root)
    assert csv_proof.arrived(before, "b") == []
    new = os.path.join(root, "zz", "C.parquet")
    os.rename(paths[0], new)
    assert csv_proof.arrived(before, "b") == [new]


@pytest.mark.parametrize("when", ["start", "end"])
def test_a_listing_that_fails_at_the_start_or_the_end_is_no_proof(two, monkeypatch, when):
    def none(*a, **k):
        raise RuntimeError("planted")
    real = r2_util.client
    if when == "start":
        monkeypatch.setattr(r2_util, "client", none)
    before = csv_proof.stock(["zz"], "b", two[2])
    monkeypatch.setattr(r2_util, "client", real if when == "start" else none)
    assert csv_proof.arrived(before, "b")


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
