"""A loader's working file is never read as data, and a left one is named (2026-12-24).

The defect: the IMF direct loader wrote its stage as <store folder>/_staging_<source>.parquet, and a run by hand wrote
<source>.parquet.sliceNN.parquet. A stop between the write and the merge left them there, and every reader of
<folder>/**/*.parquet took them: the same series two times, with other values.
Each test puts a LEFT file with contradictory rows beside a GOOD one, and has the good file as its control.
"""
from __future__ import annotations

import datetime as dt
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import sys

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "clients", "python"), os.path.join(ROOT, "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core import store_files as S  # noqa: E402
from econdl import _resolve as R  # noqa: E402
from jobs import ingest_imf_direct as ing  # noqa: E402
import updater.send_digest as sd  # noqa: E402
from updater import health  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.base import LEFT_NOTE, NON_FAILURE_NOTES, Result  # noqa: E402
from updater.strategies.fetchers import _imf_direct as M  # noqa: E402

SRC = "imf_eer_direct"
LEFT = [f"_staging_{SRC}.parquet", f"{SRC}.parquet.slice00.parquet", f"_staging_{SRC}.parquet.slice03.parquet",
        "T1.part.parquet", "T1.part12.parquet", "_worldwide_ckpt.parquet", "parts/a/v1.parquet",
        "_parts/base.00001.parquet", "_cache/x.parquet", "_tmp/guard/x.parquet"]
KEPT = [f"{SRC}.parquet", "_live/T1.parquet", "_catalog_chains.parquet", "part_000.parquet", "part.parquet",
        "cube/part_001.parquet", "T1__series.parquet", "partner.parquet", "slice.parquet", "T1_staging_x.parquet"]


def _table(months, key="K", value=None):
    return pa.table({"series_key": [key] * len(months),
                     "obs_date": pa.array([dt.date(2026, m, 28) for m in months], pa.date32()),
                     "value": [float(m) if value is None else value for m in months]})


def _put(folder, rel, table):
    p = os.path.join(str(folder), *rel.split("/"))
    os.makedirs(os.path.dirname(p), exist_ok=True)
    pq.write_table(table, p)
    return p


def _store(folder, names=LEFT):
    """One good file with K = 4, 5, 6 and every kind of left file with K = -1 for the same dates and one more."""
    good = _put(folder, f"{SRC}.parquet", _table([4, 5, 6]))
    for n in names:
        _put(folder, n, _table([4, 5, 6, 7], value=-1.0))
    return good


# ---- the rule

@pytest.mark.parametrize("rel", LEFT)
def test_a_working_name_is_known(rel):
    assert S.is_working_file(rel) and S.is_working_file(rel.replace("/", "\\"))


@pytest.mark.parametrize("rel", KEPT)
def test_a_data_name_is_not_a_working_name(rel):
    assert not S.is_working_file(rel)


def test_only_what_is_below_the_store_folder_is_judged(tmp_path):
    folder = tmp_path / "parts" / "_tmp" / "src"
    good = _put(folder, "x.parquet", _table([4]))
    assert not S.is_working_file(good, folder) and S.data_files(folder) == [good]


def test_data_files_takes_a_folder_name_as_it_is(tmp_path):
    folder = tmp_path / "a[1]"
    good = _put(folder, "sub/x.parquet", _table([4]))
    assert S.data_files(folder) == [good]


# ---- each reader

@pytest.mark.parametrize("left", LEFT)
def test_the_general_reader_gives_each_date_once(tmp_path, left):
    good = _store(tmp_path / SRC, [left])
    res = R._resolve_generic_long(f"{SRC}:K", str(tmp_path))
    assert res.parquet_path == good
    got = ds.dataset(res.parquet_path).to_table(filter=res.predicate)
    assert got.column("value").to_pylist() == [4.0, 5.0, 6.0]


def test_a_folder_with_only_working_files_has_no_data(tmp_path):
    _put(tmp_path / SRC, LEFT[0], _table([4]))
    with pytest.raises(R.ResolveError, match="no parquet files"):
        R._resolve_generic_long(f"{SRC}:K", str(tmp_path))


def test_the_usda_reader_and_the_fed_board_reader_leave_them_out(tmp_path):
    usda = [n for n, r in R._RESOLVERS.items() if n == "usda"]
    assert usda, "the usda resolver is not registered under its name any more"
    good = [_put(tmp_path / "usda", f"cube/part_00{i}.parquet", _table([4 + i])) for i in range(2)]
    _put(tmp_path / "usda", "parts/x.parquet", _table([4]))
    res = R._RESOLVERS["usda"]("usda:SURVEY|STATE|CORN", str(tmp_path))
    assert [os.path.normpath(p) for p in ([res.parquet_path] if isinstance(res.parquet_path, str)
                                          else res.parquet_path)] == [os.path.normpath(p) for p in good]
    good = _put(tmp_path / "fed_board", "H15.parquet", _table([4]))
    _put(tmp_path / "fed_board", "H15.part0.parquet", _table([4], value=-1.0))
    res = R._RESOLVERS["fed_board"]("fed_board:K", str(tmp_path))
    assert res.parquet_path == good


def test_the_csv_derive_leaves_them_out(tmp_path):
    from core.derive_csv import resolved_paths
    good = _store(tmp_path)

    class Res:
        parquet_path = str(tmp_path)
    assert resolved_paths(Res) == [good]


def test_the_coverage_repair_leaves_them_out(tmp_path, monkeypatch):
    from core import backfill_coverage as B
    monkeypatch.setattr(B, "REPO", str(tmp_path))
    _store(tmp_path / "data" / "clean_full" / SRC)
    agg, _n = B.scan(SRC)
    assert [list(v) for v in agg.values()] == [["2026-04-28", "2026-06-28"]], agg


def test_the_upload_and_the_table_cataloguer_leave_them_out(tmp_path, monkeypatch):
    from core import upload_r2 as U
    from tools import catalog_table_grain as G
    _store(tmp_path / SRC)
    _put(tmp_path / SRC, "_live/T9.parquet", _table([4]))
    _put(tmp_path / SRC, "T9__series.parquet", _table([4]))
    assert sorted(rel for _p, rel in U._iter_parquet(str(tmp_path))) == [f"{SRC}/_live/T9.parquet",
                                                                        f"{SRC}/{SRC}.parquet"]
    monkeypatch.setattr(G, "STORE", str(tmp_path))
    assert [t for t, _p in G._tables(SRC)] == [SRC]


def _broaden_env(tmp_path):
    root = str(tmp_path)
    store = os.path.join(root, "data", "clean_full")
    con = sqlite3.connect(_mk(os.path.join(root, "data", "catalog.db")))
    con.execute("CREATE TABLE series (series_id TEXT, source_id TEXT)")
    con.execute("CREATE TABLE source (source_id TEXT, license_id TEXT)")
    con.execute("CREATE TABLE license (license_id TEXT, reservable INTEGER)")
    con.commit()
    con.close()
    return root, store


def _mk(p):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p


def test_the_cataloguer_scans_only_the_good_file(tmp_path, monkeypatch, capsys):
    from core import broaden_catalog as C
    root, store = _broaden_env(tmp_path)
    good = _store(os.path.join(store, SRC))
    seen = []
    monkeypatch.setattr(C, "STORE", store)
    monkeypatch.setattr(C, "OUTDIR", os.path.join(root, "dist"))
    monkeypatch.setattr(C, "_served_ids", lambda: {SRC})
    monkeypatch.setattr(C, "_scan_source", lambda files, k, f: seen.append(list(files)) or {})
    monkeypatch.setattr(C.catalog_path, "connect",
                        lambda write=False: sqlite3.connect(os.path.join(root, "data", "catalog.db")))
    monkeypatch.setattr(sys, "argv", ["broaden_catalog", "--dry-run"])
    C.main()
    assert seen == [[good]], (seen, capsys.readouterr().out)


def test_the_measure_of_uncatalogued_series_counts_only_the_good_file(tmp_path, monkeypatch, capsys):
    spec = importlib.util.spec_from_file_location("_mu", os.path.join(ROOT, "core", "measure_uncataloged.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    root, store = _broaden_env(tmp_path)
    _store(os.path.join(store, SRC))
    _put(os.path.join(store, SRC), LEFT[0], _table([4], key="ONLY_IN_THE_LEFT_FILE"))
    for k, v in (("ROOT", root), ("STORE", store), ("OUTDIR", os.path.join(root, "dist"))):
        monkeypatch.setattr(m, k, v)
    monkeypatch.chdir(root)
    monkeypatch.setattr(sys, "argv", ["measure_uncataloged"])
    m.main()
    made = [json.load(open(os.path.join(root, "dist", n), encoding="utf-8"))
            for n in os.listdir(os.path.join(root, "dist")) if n.endswith(".json")]
    text = json.dumps(made)
    assert '"n_files": 1' in text and '"n_files": 11' not in text, (text, capsys.readouterr().out)


def test_the_bulk_tools_ask_the_one_rule():
    """The two bulk walks are inside long mains. What can be pinned without them: each walk calls the shared rule,
    and no file of the list keeps its own copy of the names."""
    for rel in ("tools/derive_csv_bulk.py", "tools/audit_store_vs_catalog.py", "tools/catalog_table_grain.py",
                "core/upload_r2.py", "core/derive_csv.py", "core/broaden_catalog.py", "core/backfill_coverage.py",
                "core/measure_uncataloged.py", "tools/series_census.py"):
        text = open(os.path.join(ROOT, rel), encoding="utf-8").read()
        assert re.search(r"from \S*store_files import", text), rel
        assert len(re.findall(r"\b(?:is_working_file|data_files)\(", text)) >= 1, rel
        assert not re.search(r"\\\.part\\d|\"_staging_", text), rel


# ---- the loader

@pytest.fixture
def imf(tmp_path, monkeypatch):
    """The store with 4, 5, 6; IMF answers with 4 to 8. Returns (store folder, stage folder)."""
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    root = tmp_path / "data" / "clean_full"
    monkeypatch.setattr(M.config, "DATA_ROOT", str(root))
    _put(root / SRC, f"{SRC}.parquet", _table([4, 5, 6]))
    monkeypatch.setattr(M, "_flow_version", lambda flow: "6.0.0")
    asked = []

    def pull(flow, agency, sid, out_path=None, min_obs=0, resume_token=None):
        asked.append(out_path)
        pq.write_table(_table([4, 5, 6, 7, 8]), out_path)
        with open(out_path + ".dims.json", "w", encoding="utf-8") as fh:
            json.dump({"key_dims": ["A"]}, fh)
        return 5
    monkeypatch.setattr(M.ing, "pull", pull)
    M.asked = asked
    return root / SRC, tmp_path / "data" / "_staging_imf" / SRC


def _run():
    return M.run("EER", "IMF.STA", SRC)


def _aside(stage):
    """{name: bytes} of all files set aside for this source."""
    home = stage.parent / "_set_aside" / SRC
    return {n: open(os.path.join(d, n), "rb").read() for d, _x, names in os.walk(home) for n in names}


def _values(store):
    res = R._resolve_generic_long(f"{SRC}:K", str(store.parent))
    return ds.dataset(res.parquet_path).to_table(filter=res.predicate).column("value").to_pylist()


class Cut(BaseException):
    """A stop that no handler of the loader sees, as a killed process."""


def test_a_cut_between_the_write_and_the_replace_leaves_one_copy_for_the_readers(imf, monkeypatch):
    store, stage = imf
    with monkeypatch.context() as m:
        m.setattr(M.merge, "merge_and_write", lambda *a, **k: (_ for _ in ()).throw(Cut()))
        with pytest.raises(Cut):
            _run()
    assert sorted(os.listdir(store)) == [f"{SRC}.parquet"], "the stage is in the store folder again"
    assert sorted(os.listdir(stage)) == [f"{SRC}.stage", f"{SRC}.stage.dims.json"]
    assert _values(store) == [4.0, 5.0, 6.0]
    cut = {n: open(stage / n, "rb").read() for n in os.listdir(stage)}
    res = _run()
    assert res.status == "ok" and _values(store) == [4.0, 5.0, 6.0, 7.0, 8.0]
    assert LEFT_NOTE in res.error and "2 file(s) of earlier runs" in res.error and "(2 set aside now)" in res.error
    assert all(n in res.error for n in cut) and _aside(stage) == cut, "a left file is not named, or not kept"
    assert not stage.exists() and sorted(os.listdir(store)) == [f"{SRC}.parquet", f"{SRC}.parquet.dims.json"]
    later = _run().error
    assert "2 file(s) of earlier runs" in later and "(0 set aside now)" in later and all(n in later for n in cut)
    shutil.rmtree(stage.parent / "_set_aside")
    assert LEFT_NOTE not in (_run().error or ""), "a person deleted them, and the note is still there"


def test_a_clean_run_after_a_clean_run_has_no_note(imf):
    _run()
    assert LEFT_NOTE not in (_run().error or "")


def test_the_stage_is_on_the_drive_of_the_store_outside_it_and_is_no_parquet_name(imf):
    store, stage = imf
    _run()
    p = M.asked[0]
    assert os.path.dirname(p) == str(stage) and not p.endswith(".parquet")
    assert os.path.relpath(p, M.config.DATA_ROOT).startswith("..")
    assert os.path.splitdrive(p)[0] == os.path.splitdrive(M.config.DATA_ROOT)[0]


def _old(store):
    """What a run before this change left: the stage, its sidecar, a slice; and two slices of a run by hand."""
    names = [f"_staging_{SRC}.parquet", f"_staging_{SRC}.parquet.slice01.parquet", f"{SRC}.parquet.slice00.parquet"]
    out = [_put(store, n, _table([4, 5, 6, 7], value=-1.0)) for n in names]
    out.append(_put(store.parent, f"{SRC}.parquet.slice02.parquet", _table([4], value=-1.0)))
    side = os.path.join(str(store), f"_staging_{SRC}.parquet.dims.json")
    open(side, "w", encoding="utf-8").close()
    return out + [side]


def test_old_left_files_beside_the_good_one_are_named_and_set_aside(imf):
    store, stage = imf
    old = _old(store)
    was = {os.path.basename(p): open(p, "rb").read() for p in old}
    others = [_put(store, "_staging_imf_eer.parquet", _table([4])), _put(store, "T1.part0.parquet", _table([4])),
              _put(store.parent, "imf_fdi_direct.parquet.slice00.parquet", _table([4]))]
    live = os.path.join(str(store.parent), f"{SRC}.parquet.slice05.part")      # a run by hand that is active
    open(live, "wb").close()
    assert _values(store) == [4.0, 5.0, 6.0], "the readers take the left file"
    res = _run()
    assert res.status == "ok" and _values(store) == [4.0, 5.0, 6.0, 7.0, 8.0]
    note = res.error.split("; ")[-1]
    assert note.startswith(LEFT_NOTE) and "5 file(s) of earlier runs" in note and "(5 set aside now)" in note
    assert all(os.path.basename(p) in note for p in old), note
    assert not any(os.path.exists(p) for p in old) and _aside(stage) == was, "deleted, or changed"
    assert all(os.path.exists(p) for p in others + [live]), "a file that is not this source's was taken"


def test_the_census_does_not_count_a_working_file(tmp_path, monkeypatch):
    from tools import series_census
    root = tmp_path / "data" / "clean_full"
    good = [_put(root / SRC, f"{SRC}.parquet", _table([4])), _put(root / SRC, "_live/T1.parquet", _table([4]))]
    for n in LEFT:
        _put(root / SRC, n, _table([4]))
    monkeypatch.setattr(series_census, "ROOTS", [str(root)])
    assert sorted(series_census.source_files()[SRC]) == sorted(map(str, good))


def test_three_stopped_runs_do_not_add_three_documents(imf, monkeypatch, capsys):
    """A document can have several GB. The stopped download of the whole flow and of a slice, three times each."""
    store, stage = imf
    for name in (f"{SRC}.stage.sdmx.tmp", f"{SRC}.stage.slice01.part.sdmx.tmp"):
        def stopped(flow, agency, sid, out_path=None, min_obs=0, resume_token=None):
            assert not [n for n in os.listdir(stage) if n.endswith(".tmp")], "the document of the run before is there"
            (stage / name).write_bytes(b"x" * 1234)
            raise Cut()
        with monkeypatch.context() as m:
            m.setattr(M.ing, "pull", stopped)
            for _ in range(3):
                with pytest.raises(Cut):
                    _run()
        assert os.listdir(stage) == [name] and _aside(stage) == {}
        assert capsys.readouterr().out.count(f"deleted the cut write of a stopped run: {name} 1,234 bytes") == 2
        assert LEFT_NOTE not in (_run().error or ""), "nothing waits for a person"


def test_a_cut_write_that_cannot_be_deleted_stops_the_run(imf, monkeypatch):
    store, stage = imf
    stage.mkdir(parents=True)
    held = stage / f"{SRC}.stage.sdmx.tmp"
    held.write_bytes(b"x")

    def no(*a):
        raise PermissionError(13, "open")
    monkeypatch.setattr(M.os, "remove", no)
    monkeypatch.setattr(M.os, "rename", no)
    with pytest.raises(M.TransientError, match="cannot be set aside"):
        _run()
    assert held.exists() and M.asked == []


def test_the_old_document_in_the_store_is_reported_with_its_size(imf):
    store, stage = imf
    (store / f"_staging_{SRC}.parquet.sdmx.tmp").write_bytes(b"x" * 1234)
    note = _run().error
    assert f"_staging_{SRC}.parquet.sdmx.tmp 1,234 bytes" in note
    assert "1,234 bytes, wait until a person deletes them" in note
    assert "; " not in note[note.index(LEFT_NOTE):], "health and the mail cut the note there"
    assert len(_aside(stage)) == 1


@pytest.mark.parametrize("end", ["parsed", "empty", "broken"])
def test_the_document_of_a_slice_goes_when_the_slice_ends(tmp_path, monkeypatch, end):
    monkeypatch.setattr(ing, "_slice_windows", lambda first=1950: [("2000", "2009"), ("2010", "2019")])
    xml = {"parsed": b'<r><Series A="1"><Obs TIME_PERIOD="2026-01" OBS_VALUE="1"/></Series></r>', "empty": b"<r></r>", "broken": b"<r><Se"}[end]
    monkeypatch.setattr(ing, "pinned_key_dims", lambda *a: ["A"])
    base, seen = str(tmp_path / "x.stage"), []

    def get(url, p):
        seen.append([n for n in os.listdir(tmp_path) if n.endswith(".tmp")])
        return open(p, "wb").write(xml)
    monkeypatch.setattr(ing, "http_get_to_file", get)
    if end == "broken":
        with pytest.raises(ing.ET.ParseError):
            ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    else:
        assert ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1") == (2 if end == "parsed" else 0)
    assert seen == [[]] * (1 if end == "broken" else 2), "the document of the slice before is still there"
    assert not [n for n in os.listdir(tmp_path) if n.endswith(".tmp")]


OLD_RECORD = b'{"flow": "EER", "key_dims": ["OLD", "OTHER"]}'


@pytest.mark.parametrize("sliced", [False, True])
@pytest.mark.parametrize("where", ["stage", "store"])
def test_an_old_key_record_beside_a_good_download_is_never_used(imf, monkeypatch, sliced, where):
    """A pull in period slices writes no record for the whole, so the old one stood there after the pull and was
    published as the order of the new keys (and part 2 of the train would refuse good data because of it)."""
    store, stage = imf
    stage.mkdir(parents=True)
    old = stage / f"{SRC}.stage.dims.json" if where == "stage" else store / f"_staging_{SRC}.parquet.dims.json"
    old.write_bytes(OLD_RECORD)
    here = []

    def pull(flow, agency, sid, out_path=None, min_obs=0, resume_token=None):
        here.extend(n for n in os.listdir(stage) if n.endswith(".dims.json"))
        pq.write_table(_table([4, 5, 6, 7, 8]), out_path)
        if not sliced:
            with open(out_path + ".dims.json", "w", encoding="utf-8") as fh:
                json.dump({"key_dims": ["A"]}, fh)
        return 5
    monkeypatch.setattr(M.ing, "pull", pull)
    res = _run()
    assert here == [], "the old record is there when the pull starts"
    assert res.status == "ok" and _values(store) == [4.0, 5.0, 6.0, 7.0, 8.0]
    record = store / f"{SRC}.parquet.dims.json"
    assert record.exists() is not sliced
    assert sliced or json.loads(record.read_text())["key_dims"] == ["A"]
    assert _aside(stage) == {old.name: OLD_RECORD} and old.name in res.error


def test_an_old_key_record_on_r2_is_not_read_as_the_record_of_this_run(imf, monkeypatch):
    asked = []
    monkeypatch.setattr(M.blob, "read_bytes", lambda p: asked.append(p) or OLD_RECORD)
    put = {}
    monkeypatch.setattr(M.blob, "write_bytes_atomic", lambda p, d: put.update({p: d}))
    _store_dir, stage = imf
    assert M._carry_dims_sidecar(str(stage / "x.stage"), "p") is False and not put and not asked


@pytest.mark.parametrize("in_store", [False, True])
def test_a_left_file_that_cannot_be_moved(imf, monkeypatch, in_store):
    """In the stage folder the run stops before the pull: it could take the file for its own. In the store it is named."""
    store, stage = imf
    stage.mkdir(parents=True)
    p = store / f"_staging_{SRC}.parquet" if in_store else stage / f"{SRC}.stage.dims.json"
    p.write_bytes(b"12345")
    real = os.rename
    monkeypatch.setattr(M.os, "rename", lambda a, b: (_ for _ in ()).throw(PermissionError(13, "open"))
                        if a == str(p) else real(a, b))
    M.asked.clear()
    if in_store:
        note = _run().error
        assert "STILL in the STORE" in note and f"{p.name} 5 bytes" in note and "wait until" not in note
        (store / f"_staging_{SRC}.parquet.old").write_bytes(b"1")          # and one that can be moved: both in one segment
        note = _run().error
        note = note[note.index(LEFT_NOTE):]
        assert "STILL in the STORE" in note and "1 file(s) of earlier runs" in note and "; " not in note
    else:
        with pytest.raises(TransientError, match="cannot be set aside, so nothing was pulled"):
            _run()
        assert M.asked == []
    assert p.exists()


@pytest.mark.parametrize("how, kind", [("raise", TransientError), ("none", DefinitiveError)])
def test_a_run_that_fails_names_the_left_files_too(imf, monkeypatch, how, kind):
    store, _stage = imf
    _old(store)

    def pull(*a, **k):
        if how == "raise":
            raise OSError("no answer")
        return 0
    monkeypatch.setattr(M.ing, "pull", pull)
    with pytest.raises(kind) as e:
        _run()
    assert LEFT_NOTE in str(e.value) and "5 file(s) of earlier runs" in str(e.value)
    assert ("no answer" if how == "raise" else "schema/structural") in str(e.value), "the cause is lost"


def test_the_note_on_a_partial_result_is_no_failure(imf):
    store, _stage = imf
    _old(store)
    clean = "3 sub-unit(s) attempted, none failed; 2 deferred by budget, not reached in this pass [x, y]"
    res = M.with_left_files(SRC, lambda: Result(status="partial", error=clean))
    assert res.error.startswith(clean) and LEFT_NOTE in res.error
    assert LEFT_NOTE in NON_FAILURE_NOTES and health._is_clean_deferral_note(res.error)
    assert not health._is_clean_deferral_note(res.error + "; csv_derive failed 3/10 series [x]")


def test_a_folder_that_cannot_be_listed_stops_the_run(imf, monkeypatch):
    monkeypatch.setattr(M, "_left_files", lambda s: (_ for _ in ()).throw(PermissionError(13, "no")))
    M.asked.clear()
    with pytest.raises(TransientError, match="could not be set aside .PermissionError., so nothing was pulled"):
        _run()
    assert M.asked == []


def test_the_largest_file_is_named_first_and_also_when_there_are_many(imf):
    store, stage = imf
    stage.mkdir(parents=True)
    for i in range(9):
        (store / f"_staging_{SRC}.parquet.{i}").write_bytes(b"1")
    (store / f"_staging_{SRC}.parquet.zzz").write_bytes(b"x" * 5000)
    note = _run().error
    assert f"(10 set aside now): _staging_{SRC}.parquet.zzz 5,000 bytes, " in note and " and 4 more, in " in note


def test_two_left_files_of_one_name_are_both_kept(imf):
    store, stage = imf
    a = _put(store, f"{SRC}.parquet.slice00.parquet", _table([4]))
    b = _put(store.parent, f"{SRC}.parquet.slice00.parquet", _table([4, 5]))
    was = sorted(open(p, "rb").read() for p in (a, b))
    assert "2 file(s) of earlier runs" in _run().error
    assert sorted(_aside(stage).values()) == was


@pytest.mark.parametrize("measured", [False, True])
def test_no_file_of_the_stage_is_read_through_blob(imf, monkeypatch, measured):
    """The comparison of the key dimensions (_refuse_moved_dims, a measured pass) must read the LOCAL record of the
    stage. The stage is local scratch on each backend. Through blob, a run on R2 finds no record, and the check for changed key
    dimensions is then weaker without a word; or it finds the record of an earlier run."""
    from updater import blob
    _store_dir, stage = imf
    root = os.path.normcase(str(stage.parent))
    _run()                                                                     # the store has its key record now
    seen, read, dims = [], [], M._dims
    monkeypatch.setattr(M, "_dims", lambda *a, **k: read.append(dims(*a, **k)) or read[-1])

    def watch(name, real):
        def f(path, *a, **k):
            if os.path.normcase(os.path.abspath(str(path))).startswith(root):
                seen.append((name, os.path.basename(str(path))))
            return real(path, *a, **k)
        return f
    for name in ("read_bytes", "read_table", "read_schema", "read_metadata", "iter_batches", "exists", "row_count",
                 "write_bytes_atomic", "write_table_atomic"):
        monkeypatch.setattr(blob, name, watch(name, getattr(blob, name)))
    M.run("EER", "IMF.STA", SRC, measured=measured)
    assert read == ([["A"], ["A"]] if measured else []), "the record of the store, then the one of this pull"
    assert seen == [], "the stage is read or written through blob"


# ---- the mail

T1, T2 = "2026-12-24T06:10:00+00:00", "2026-12-25T06:10:00+00:00"
SAID = (f"{LEFT_NOTE} 2 file(s) of earlier runs, 5,036,310,672 bytes, wait until a person deletes them (0 set aside now): "
        f"_staging_imf_imts_direct.parquet.sdmx.tmp 5,036,310,528 bytes, in E:\\x")


def _row(ts, status="ok", note=SAID):
    return {"id": None, "ts_utc": ts, "source_id": SRC, "unit_id": "_all", "status": status, "note": note}


def _mail(rows, shown=((SRC, "_all"),)):
    return sd.left_file_lines(rows, set(shown), LEFT_NOTE)


def test_the_mail_names_the_files_and_their_sizes_whatever_the_status():
    for status in ("ok", "no_change", "partial", "transient_fail"):
        got = _mail([_row(T1, status, f"+3 new rows; {SAID}")])
        assert got[0] == sd.LEFT_HEAD and got[-1] == "" and len(got) == 3
        assert got[1].split()[:3] == [SRC, "recorded", T1]
        assert "_staging_imf_imts_direct.parquet.sdmx.tmp 5,036,310,528 bytes" in got[1]
    assert _mail([_row(T1)], shown=()) == [] and _mail([]) == []


def test_only_a_complete_run_without_the_note_takes_the_line_out():
    for status in ("locked", "window_stopped", "running", "transient_fail", "definitive_fail", "killed_external"):
        assert T1 in _mail([_row(T1), _row(T2, status, "x")])[1], status
    for status in ("ok", "no_change", "partial"):
        assert _mail([_row(T1), _row(T2, status, "+3 new rows")]) == [], status


def test_the_line_is_in_both_bodies_and_a_fault_of_it_is_said(tmp_path, monkeypatch, capsys):
    from test_digest_fallback_route import MAIL_CASES, _add_run, _gate, _send, _write_state
    _write_state(tmp_path, MAIL_CASES)
    _add_run(tmp_path, T1, "ok", "+3 new rows")
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys)
    assert "left files - " not in sent["body"] + sent["html"]
    subject = sent["subject"]
    _add_run(tmp_path, T2, "ok", f"+3 new rows; {SAID}")
    sent = _send(tmp_path, monkeypatch, capsys)
    assert all("5,036,310,528 bytes" in sent[b] and "left files - " in sent[b] for b in ("body", "html"))
    assert sent["subject"] == subject

    def fault(*a):
        raise RuntimeError("x")
    monkeypatch.setattr(sd, "left_file_lines", fault)
    sent = _send(tmp_path, monkeypatch, capsys)
    assert all("left files: could not be read (RuntimeError)" in sent[b] for b in ("body", "html"))


def test_finished_slices_and_their_marker_are_not_set_aside(imf):
    _store_dir, stage = imf
    stage.mkdir(parents=True)
    ready = [f"{SRC}.stage.slices.json", f"{SRC}.stage.slice00.part", f"{SRC}.stage.slice00.part.dims.json"]
    torn = [f"{SRC}.stage.slice01.part.tmp", f"{SRC}.stage.slice01.part.sdmx.tmp", f"{SRC}.stage.tmp"]
    whole = [f"{SRC}.stage", f"{SRC}.stage.dims.json", f"{SRC}.stage.slice02.part.old"]
    for n in ready + torn + whole:
        (stage / n).write_bytes(b"1")
    M._set_aside(SRC)
    assert sorted(os.listdir(stage)) == sorted(ready), "a cut write stays, or a finished slice is gone"
    assert sorted(_aside(stage)) == whole, "a complete file is lost, or a cut write was kept"


def test_the_sliced_trade_source_names_them_too(imf, monkeypatch):
    from updater.strategies.fetchers import imf_imts_direct as F
    store, _stage = imf
    left = _put(store.parent / F.SOURCE, f"_staging_{F.SOURCE}.parquet", _table([4]))
    monkeypatch.setattr(F, "run_sliced", lambda *a: Result(status="ok"))
    res = F.update(None, None)
    assert os.path.basename(left) in res.error and not os.path.exists(left)


# ---- the period slices

@pytest.fixture
def two_slices(monkeypatch):
    monkeypatch.setattr(ing, "_slice_windows", lambda first=1950: [("2000", "2009"), ("2010", "2019")])
    asked = []

    def streamed(url, flow, agency, sid, part, floor):
        asked.append(os.path.basename(part))
        pq.write_table(_table([len(asked)]), part)
        open(part + ".dims.json", "w", encoding="utf-8").close()            # as the real one does
        return 1
    monkeypatch.setattr(ing, "_pull_streamed", streamed)
    return asked


def test_no_slice_has_a_parquet_name_also_in_a_run_by_hand(tmp_path, monkeypatch, two_slices):
    monkeypatch.setattr(ing, "OUT", str(tmp_path))
    before = []
    real = pq.write_table
    monkeypatch.setattr(ing.pq, "write_table", lambda t, p, **k: (before.extend(os.listdir(tmp_path)), real(t, p, **k)))
    assert ing._pull_sliced("EER", "IMF.STA", SRC, None, 0) == 2
    assert two_slices == [f"{SRC}.parquet.slice00.part", f"{SRC}.parquet.slice01.part"]
    assert not [n for n in before if n.endswith(".parquet")], before
    assert sorted(os.listdir(tmp_path)) == [f"{SRC}.parquet", f"{SRC}.parquet.slices.json"], "a slice is left"


def test_an_old_slice_is_removed_and_never_reused(tmp_path, two_slices):
    base = str(tmp_path / "x.stage")
    _put(tmp_path, "x.stage.slice00.parquet", _table([9]))
    with open(base + ".slices.json", "w", encoding="utf-8") as fh:
        json.dump({"token": "v1", "pin": ing.pin_signature(SRC), "windows": 2}, fh)
    ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    assert len(two_slices) == 2 and not os.path.exists(base + ".slice00.parquet")


def test_a_stop_in_the_assembled_write_leaves_no_torn_file_and_the_slices(tmp_path, monkeypatch, two_slices):
    base = str(tmp_path / "new" / "x.stage")            # the folder is not there yet: the marker needs it
    real = pq.write_table

    def torn(t, p, **k):
        if ".slice" in os.path.basename(p):
            return real(t, p, **k)
        with open(p, "wb") as fh:
            fh.write(b"PAR1 torn")
        raise Cut()
    with monkeypatch.context() as m:
        m.setattr(pq, "write_table", torn)
        with pytest.raises(Cut):
            ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    assert not os.path.exists(base)
    assert ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1") == 2
    assert len(two_slices) == 2, "the finished slices were pulled again"
    assert pq.read_metadata(base).num_rows == 2


def test_a_first_slice_that_is_cut_leaves_a_marker_for_the_resume(tmp_path, monkeypatch, two_slices):
    base = str(tmp_path / "new" / "x.stage")
    real = ing._pull_streamed

    def cut_at_second(url, flow, agency, sid, part, floor):
        if part.endswith("slice01.part") and len(two_slices) == 1:
            two_slices.append("cut")
            raise Cut()
        return real(url, flow, agency, sid, part, floor)
    monkeypatch.setattr(ing, "_pull_streamed", cut_at_second)
    with pytest.raises(Cut):
        ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    assert two_slices == ["x.stage.slice00.part", "cut", "x.stage.slice01.part"]


@pytest.mark.parametrize("pin", ["old", "new"])
def test_slices_of_another_key_pin_are_pulled_again(tmp_path, monkeypatch, two_slices, pin):
    """Slice 1 is refused, a person changes the pin, and the flow version is the same: slice 0 has the old key form."""
    base, real = str(tmp_path / "x.stage"), ing._pull_streamed
    monkeypatch.setattr(ing, "pin_signature", lambda sid: "old")
    with monkeypatch.context() as m:
        m.setattr(ing, "_pull_streamed", lambda u, f, a, s, part, n: real(u, f, a, s, part, n) if "slice00" in part
                  else (_ for _ in ()).throw(ing.KeyFormRefused("x")))
        with pytest.raises(ing.KeyFormRefused):
            ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    monkeypatch.setattr(ing, "pin_signature", lambda sid: pin)
    ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v1")
    assert two_slices.count("x.stage.slice00.part") == (1 if pin == "old" else 2)


def test_a_slice_of_another_version_cannot_be_reused_by_the_second_run_of_this_version(tmp_path, monkeypatch, two_slices):
    """A run of v2 that is cut after slice 0 writes the v2 marker. A v1 slice 1 that still lies there would then count."""
    base = str(tmp_path / "x.stage")
    pq.write_table(_table([9]), base + ".slice01.part")
    with open(base + ".slices.json", "w", encoding="utf-8") as fh:
        json.dump({"token": "v1", "pin": ing.pin_signature(SRC), "windows": 2}, fh)
    real = ing._pull_streamed
    with monkeypatch.context() as m:
        m.setattr(ing, "_pull_streamed", lambda u, f, a, s, part, n: real(u, f, a, s, part, n) if "slice00" in part
                  else (_ for _ in ()).throw(Cut()))
        with pytest.raises(Cut):
            ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v2")
    ing._pull_sliced("EER", "IMF.STA", SRC, base, 0, resume_token="v2")
    assert two_slices == ["x.stage.slice00.part", "x.stage.slice01.part"], "the v1 slice was taken for v2"


def test_the_record_of_a_stage_is_written_locally_also_when_the_store_is_r2(tmp_path, monkeypatch):
    from updater import blob
    xml = b"""<r><Series A="1" B="2"><Obs TIME_PERIOD="2026-01" OBS_VALUE="1"/></Series></r>"""
    monkeypatch.setattr(ing, "http_get_to_file", lambda url, p: open(p, "wb").write(xml))
    monkeypatch.setattr(ing, "pinned_key_dims", lambda *a: ["A", "B"])
    sent = []
    monkeypatch.setattr(blob, "write_bytes_atomic", lambda p, d: sent.append(p))
    base = str(tmp_path / "x.stage")
    assert ing._pull_streamed("u", "EER", "IMF.STA", SRC, base, 0) == 1
    assert json.load(open(base + ".dims.json", encoding="utf-8"))["key_dims"] == ["A", "B"] and sent == []
    assert not os.path.exists(base + ".dims.json.tmp")
    monkeypatch.setattr(ing, "OUT", str(tmp_path / "store"))
    assert ing._pull_streamed("u", "EER", "IMF.STA", SRC, None, 0) == 1
    assert [os.path.basename(p) for p in sent] == [f"{SRC}.parquet.dims.json"], "control: the store's own goes through blob"


def test_a_slice_that_stays_after_the_merge_is_not_reused_by_the_next_pull(imf, monkeypatch, two_slices):
    """The flow version does not move when IMF adds months, so a kept marker would make an old slice "finished"."""
    _store_dir, stage = imf
    monkeypatch.setattr(M.ing, "pull", lambda f, a, s, out_path=None, min_obs=0, resume_token=None:
                        ing._pull_sliced(f, a, s, out_path, 0, resume_token))
    real, stuck = os.remove, f"{SRC}.stage.slice00.part"
    with monkeypatch.context() as m:
        m.setattr(ing.os, "remove", lambda p: (_ for _ in ()).throw(PermissionError(13, "open"))
                  if p.endswith(stuck) else real(p))
        _run()
    assert os.listdir(stage) == [stuck]
    _run()
    assert two_slices.count(stuck) == 2, two_slices
