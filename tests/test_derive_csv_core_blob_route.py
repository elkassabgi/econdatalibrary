"""core/derive_csv.py and the two bulk tools that write through its PUT helper (derive_eia_tables,
derive_usda_bulk) use the CSV store (plan step 1 batch 4): R2 before T0, the self-hosted blob store after it,
never a raw client. Run END TO END on fakes, with the backend variable DELETED and no cutover flag (the
documented command), and every path the tools write pointed at tmp_path."""
import datetime as dt

import importlib
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from core import csv_proof, derive_csv as dc  # noqa: E402
from updater import blob  # noqa: E402

UTC = dt.timezone.utc


class Store:
    """A recording CSV store: what R2Blob / SelfhostBlob are to these tools."""
    bucket = "econ-data"

    def __init__(self, held=None):
        self.held = dict(held or {})               # key -> last-modified (UTC datetime)
        self.put = {}

    def list_keys(self, prefix):
        return sorted(k for k in self.held if k.startswith(prefix))

    def list_modified(self, prefix):
        return sorted((k, t) for k, t in self.held.items() if k.startswith(prefix))

    def put_atomic(self, key, data, plain=False):
        assert not plain, "these tools always gzipped: the default route"
        self.put[key] = data


@pytest.fixture
def pre_t0(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "x")
    monkeypatch.delenv("AQUEDUCT_BACKEND")
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
    from updater import writer_lock
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path / "logs"))
    return tmp_path


def _route(monkeypatch, store, seen=None):
    def make(*a, **k):
        if seen is not None:
            seen.append(k)
        return store
    monkeypatch.setattr(blob, "R2Blob", make)


BODY = b"series_id,obs_date,value\nk,2024-01-01,1\n"


@pytest.fixture
def core_run(pre_t0, monkeypatch):
    monkeypatch.setattr(dc, "_catalog_ids", lambda limit, source: [("zz:a", "zz"), ("zz:b", "zz")])
    monkeypatch.setattr(dc, "_series_csv_bytes", lambda sid: BODY)
    monkeypatch.setattr(dc, "_mirror_behind_store", lambda sources, sample=0: [])
    monkeypatch.setattr(dc, "_only_r2_gate", lambda a, rows, store: (rows, None))     # tests/test_derive_only_r2_check.py
    monkeypatch.setattr(csv_proof, "refuse_missing", lambda *a, **k: [])      # the same file

    def go(store, *extra, seen=None):
        _route(monkeypatch, store, seen)
        monkeypatch.setattr(sys, "argv", ["derive_csv.py", "--bucket", "econ-data", "--source", "zz", *extra])
        return dc.main()
    return go


def test_every_series_reaches_the_csv_store(core_run):
    store = Store()
    core_run(store)
    assert sorted(store.put) == ["series/zz%3Aa.csv", "series/zz%3Ab.csv"]
    assert store.put["series/zz%3Aa.csv"] == BODY, "the plain CSV: put_atomic gzips it (series_csv_put_args)"


def test_no_eia_csv_is_derived_while_another_process_writes_them(core_run, pre_t0):
    from updater import writer_lock
    os.makedirs(pre_t0 / "logs")
    (pre_t0 / "logs" / "eia_writer.lock").write_text(json.dumps(
        {"pid": os.getppid(), "started": writer_lock._start_time(os.getppid())}), encoding="utf-8")
    store = Store()
    with pytest.raises(SystemExit, match="REFUSING core.derive_csv with eia in scope"):
        core_run(store, "--source", "eia")
    assert store.put == {}


def test_a_wide_worker_pool_reaches_the_store_client(core_run):
    seen = []
    core_run(Store(), "--workers", "16", seen=seen)
    assert seen == [{"pool": 20}], seen
    seen.clear()
    core_run(Store(), seen=seen)
    assert seen == [{}], "the default worker count keeps botocore's default pool"


EARLY, NOW = "2026-08-31T00:00:00+00:00", "2026-09-03T00:00:00+00:00"


@pytest.mark.parametrize("workers", ["1", "4"])
def test_a_complete_run_leaves_the_proof_and_a_later_one_replaces_it(core_run, monkeypatch, workers):
    from updater import state
    monkeypatch.setattr(state, "now_utc", lambda: NOW)
    core_run(Store(), "--only", "all", "--workers", workers)
    assert csv_proof.started_of("zz") == NOW and csv_proof.started_of("other") is None
    monkeypatch.setattr(dc, "_series_csv_bytes", lambda sid: BODY if sid == "zz:a" else 1 / 0)
    with pytest.raises(SystemExit, match="NOT COMPLETE"):
        core_run(Store(), "--only", "all", "--workers", workers)
    assert csv_proof.started_of("zz") is None, "the proof of the earlier run does not speak for this one"


def _no_number(sid):
    from econdl import _resolve
    raise _resolve.NoNumbers(f"{sid}: no number", periods=2)


@pytest.mark.parametrize("workers", ["1", "4"])
def test_a_series_without_a_number_is_no_error_and_the_proof_names_it(core_run, monkeypatch, capsys, workers):
    """Its debt could never be cleared: the id counted as an error, so no whole run made a proof."""
    monkeypatch.setattr(dc, "_series_csv_bytes", lambda sid: BODY if sid == "zz:a" else _no_number(sid))
    store = Store()
    core_run(store, "--only", "all", "--workers", workers)
    assert list(store.put) == ["series/zz%3Aa.csv"], "no CSV without a number"
    assert csv_proof.started_of("zz") and csv_proof.no_number_of("zz") == ["zz:b"]
    assert "written 1, left alone as told 0, not written 0, without a published number 1" in capsys.readouterr().out
    core_run(Store(), "--dry-run")
    assert "derived 1, unresolvable 0" in capsys.readouterr().out


@pytest.mark.parametrize("workers", ["1", "4"])
def test_a_real_error_beside_it_still_gives_no_proof(core_run, monkeypatch, workers):
    monkeypatch.setattr(dc, "_catalog_ids", lambda limit, source: [(f"zz:{k}", "zz") for k in "abc"])
    monkeypatch.setattr(dc, "_series_csv_bytes", lambda sid: {"zz:a": lambda s: BODY, "zz:b": _no_number}.get(
        sid, lambda s: 1 / 0)(sid))
    with pytest.raises(SystemExit, match="NOT COMPLETE"):
        core_run(Store(), "--only", "all", "--workers", workers)
    assert csv_proof.started_of("zz") is None
    with open(csv_proof.missing_path("zz"), encoding="utf-8") as f:
        assert f.read() == "zz:c\n"


def test_a_source_that_shows_no_number_at_all_gives_no_proof(core_run, monkeypatch, capsys):
    monkeypatch.setattr(dc, "_series_csv_bytes", _no_number)
    core_run(Store(), "--only", "all")
    assert csv_proof.started_of("zz") is None, "nothing was written: a fault of the reader looks the same"
    assert "NO PROOF" in capsys.readouterr().out
    assert not os.path.exists(csv_proof.proof_path("zz")), "and no file says so"
    with open(csv_proof.proof_path("zz"), "w", encoding="utf-8") as f:
        json.dump({"source": "zz", "started": EARLY, "owed": 2, "written": 0, "no_number": ["zz:a", "zz:b"]}, f)
    assert csv_proof.started_of("zz") is None, "a file that shows no written CSV is no proof either"


@pytest.mark.parametrize("part", [(), ("--allow-stale-mirror",), ("--only", "all", "--shard", "0/1"),
                                  ("--only", "all", "--skip-existing")])
def test_a_part_of_the_source_or_a_sample_of_the_files_leaves_no_proof(core_run, part):
    core_run(Store(held={"series/zz%3Aa.csv": dt.datetime(2026, 9, 2, tzinfo=UTC)}), *part)
    assert csv_proof.started_of("zz") is None


def test_a_campaign_that_goes_on_counts_from_its_first_start(core_run):
    """--skip-newer-than leaves alone what the same campaign wrote: the proof then starts at the cutoff, not now."""
    held = {"series/zz%3Aa.csv": dt.datetime(2026, 9, 2, tzinfo=UTC)}
    core_run(Store(held=held), "--only", "all", "--skip-newer-than", "2026-08-31T02:00:00+02:00")
    assert csv_proof.started_of("zz") == EARLY


def test_a_run_that_is_killed_leaves_no_older_proof(core_run):
    """It wrote CSVs, perhaps from an older file, and never reached the count."""
    csv_proof.finish("zz", "an earlier run", "2026-01-01T00:00:00+00:00", {"x"}, {"x"}, whole=True)
    assert csv_proof.started_of("zz")

    class Killed(Store):
        def put_atomic(self, key, data, plain=False):
            raise KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        core_run(Killed())
    assert csv_proof.started_of("zz") is None


def test_a_run_over_eia_takes_the_receipt_of_its_own_tool(core_run, pre_t0, monkeypatch):
    """tools/derive_eia_tables.py --clear-only trusts it, and this run writes CSVs of the same source."""
    from tools import derive_eia_tables
    from updater import writer_lock
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(pre_t0 / "locks"))
    os.makedirs(csv_proof.PROOF_DIR, exist_ok=True)

    def receipt():
        with open(derive_eia_tables._receipt_path(), "w", encoding="utf-8") as f:
            json.dump({"started": NOW, "owed": 1, "written": 1}, f)
    receipt()
    core_run(Store())
    assert os.path.exists(derive_eia_tables._receipt_path()), "another source"
    monkeypatch.setattr(dc, "_catalog_ids", lambda limit, source: [("eia:A.x", "eia")])
    core_run(Store(), "--source", "eia")
    assert not os.path.exists(derive_eia_tables._receipt_path())
    assert derive_eia_tables._clear() == 2


def test_a_cutoff_in_the_future_is_refused(core_run):
    """It skips nothing, and the proof would pay a debt that is booked during the run."""
    store = Store()
    with pytest.raises(SystemExit, match="later than now"):
        core_run(store, "--only", "all", "--skip-newer-than", "2999-01-01T00:00:00Z")
    assert store.put == {} and csv_proof.started_of("zz") is None


def test_the_run_starts_before_it_looks_at_the_store(core_run, monkeypatch):
    """A pass can publish and book between the check and the first read."""
    from updater import state
    clock = [NOW]
    monkeypatch.setattr(state, "now_utc", lambda: clock[0])
    monkeypatch.setattr(dc, "_only_r2_gate", lambda a, rows, store: clock.__setitem__(0, "2026-09-04") or (rows, None))
    core_run(Store(), "--only", "all")
    assert csv_proof.started_of("zz") == NOW
    seen = []
    monkeypatch.setattr(csv_proof, "begin", lambda: seen.append("begin") or NOW)
    monkeypatch.setattr(dc, "_mirror_behind_store", lambda sources, sample=0: seen.append("check") or [])
    core_run(Store())
    assert seen == ["begin", "check"]


def test_only_all_needs_a_source_and_no_limit(core_run, monkeypatch):
    with pytest.raises(SystemExit, match="REFUSING: --only all"):
        core_run(Store(), "--only", "all", "--limit", "1")


def test_skip_existing_lists_the_store(core_run):
    store = Store(held={"series/zz%3Aa.csv": dt.datetime(2026, 1, 1, tzinfo=UTC)})
    core_run(store, "--skip-existing")
    assert list(store.put) == ["series/zz%3Ab.csv"]


def test_skip_newer_than_reads_the_store_s_times(core_run):
    cutoff = "2026-09-01T00:00:00Z"
    store = Store(held={"series/zz%3Aa.csv": dt.datetime(2026, 9, 2, tzinfo=UTC),      # done this campaign
                        "series/zz%3Ab.csv": dt.datetime(2026, 8, 1, tzinfo=UTC)})     # still old
    core_run(store, "--skip-newer-than", cutoff)
    assert list(store.put) == ["series/zz%3Ab.csv"]


def test_a_failed_put_is_counted_not_hidden(core_run, capsys, monkeypatch):
    class Refusing(Store):
        def put_atomic(self, key, data, plain=False):
            raise OSError("refused")
    import time as _t
    monkeypatch.setattr(_t, "sleep", lambda s: None)          # the helper's 7 tries, without the waits
    with pytest.raises(SystemExit, match="could not be written"):
        core_run(Refusing())
    out = capsys.readouterr().out
    # R1211: an upload failure is its own count and fails the run - not a "store-coverage gap"
    assert "put 0 series CSVs" in out and "0 unresolvable" in out and "2 PUT FAILED" in out, out


def test_a_prefix_other_than_series_is_refused(core_run):
    with pytest.raises(SystemExit):
        core_run(Store(), "--prefix", "other")


def test_put_with_backoff_refuses_a_key_it_would_store_plain():
    """It always gzipped; put_atomic gzips only series/*.csv - any other key is refused, not stored plain."""
    with pytest.raises(dc._PutFailed, match="series CSVs"):
        dc._put_with_backoff(Store(), "other/x.csv", BODY)


def _refusal(kind):
    from core import cutover
    return {"ValueError": ValueError("Invalid endpoint: r2.example"),
            "CutoverRefused": cutover.CutoverRefused("refused: another process holds the lock")}[kind]


@pytest.mark.parametrize("workers", ["1", "4"])
@pytest.mark.parametrize("kind", ["ValueError", "CutoverRefused"])
def test_a_refusing_store_fails_the_run_at_once(core_run, capsys, monkeypatch, kind, workers):
    """R1218 finding 1 / R1220 finding 4: a ValueError was counted "unresolvable" (exit 0), and a
    CutoverRefused was retried 7 times per key (~2 min) for the same answer. Both are refusals: one try, a
    PUT FAILED, a failed run - on the serial path and on the worker pool."""
    calls = []

    class Refusing(Store):
        def put_atomic(self, key, data, plain=False):
            calls.append(key)
            raise _refusal(kind)
    import time as _t
    monkeypatch.setattr(_t, "sleep", lambda s: pytest.fail("a refusal is not retried"))
    with pytest.raises(SystemExit, match="could not be written"):
        core_run(Refusing(), "--workers", workers)
    out = capsys.readouterr().out
    assert "0 unresolvable" in out and "2 PUT FAILED" in out, out
    assert sorted(calls) == ["series/zz%3Aa.csv", "series/zz%3Ab.csv"], "one try per key"


@pytest.mark.parametrize("error,tries", [(OSError("reset"), 7), (_refusal("ValueError"), 1),
                                         (_refusal("CutoverRefused"), 1)])
def test_the_streamed_put_raises_put_failed(tmp_path, monkeypatch, error, tries):
    """The streamed path (put_gzip_file) ends in _PutFailed too - raising the raw error survived as a mutant
    (R1218) - after 7 tries for a transient error and 1 for a refusal."""
    import time as _t
    monkeypatch.setattr(_t, "sleep", lambda s: None)
    calls = []

    class S:
        def put_gzip_file(self, key, path, metadata=None):
            calls.append(key)
            raise error
    p = tmp_path / "x.csv.gz"
    p.write_bytes(b"\x1f\x8b")
    with pytest.raises(dc._PutFailed):
        dc._put_gzip_file_with_backoff(S(), "series/x.csv", str(p), {}, skip_identical=False)
    assert len(calls) == tries


def test_the_mirror_check_stops_at_t0(tmp_path, monkeypatch, capsys):
    """After T0 the local store IS the published store; the check says so and asks R2 nothing."""
    from core import cutover, r2_util
    flag = tmp_path / "CUTOVER"
    flag.write_text("t0")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: pytest.fail("R2 asked after T0"))
    assert dc._mirror_behind_store(["zz"]) == []
    assert "mirror check not run" in capsys.readouterr().out


# ---- derive_eia_tables / derive_usda_bulk ------------------------------------------------------------------------
def _bulk(name, tmp_path, monkeypatch):
    m = importlib.import_module(f"tools.{name}")
    monkeypatch.setattr(m, "ROOT", str(tmp_path))                  # its DuckDB spill folder lives under ROOT
    monkeypatch.setattr(csv_proof, "checked", lambda paths, *a, **k: {})        # tests/test_csv_proof.py
    monkeypatch.setattr(csv_proof, "refuse_missing", lambda *a, **k: [])
    return m


def test_eia_tables_write_through_the_csv_store(pre_t0, monkeypatch):
    m = _bulk("derive_eia_tables", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_dataset_files", lambda: [("AEO.2025", "unused.parquet", 1)])
    monkeypatch.setattr(m, "_catalogued", lambda: {"eia:AEO", "eia:COAL"})
    monkeypatch.setattr(m, "_stream", lambda q, path, depth: iter([
        ("eia:AEO", [("AEO.x", "2024-01-01", 1.0)]), ("eia:COAL", [("COAL.y", "2024-01-01", 2.0)])]))
    store = Store(held={"series/eia%3ACOAL.csv": dt.datetime(2026, 1, 1, tzinfo=UTC)})
    _route(monkeypatch, store)
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == 0
    assert list(store.put) == ["series/eia%3AAEO.csv"], "the held table is resumed, the other written"
    body = store.put["series/eia%3AAEO.csv"]
    assert body[:2] != b"\x1f\x8b" and body.startswith(b"series_id,obs_date,value"), \
        "the plain CSV reaches put_atomic, which gzips it (series_csv_put_args)"


def test_usda_bulk_writes_through_the_csv_store(pre_t0, monkeypatch):
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: {"usda:CENSUS|STATE|HOGS"})
    monkeypatch.setattr(m, "_stream", lambda q, files: iter([
        ("usda:CENSUS|STATE|HOGS", [("k", "2024-01-01", 1.0)]), ("usda:NOT|IN|CAT", [("k", "2024-01-01", 1.0)])]))
    store = Store()
    _route(monkeypatch, store)
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == 0
    assert list(store.put) == ["series/usda%3ACENSUS%7CSTATE%7CHOGS.csv"]


@pytest.mark.parametrize("fault", [None, "no row", "PUT"])
def test_usda_is_complete_only_when_each_catalogued_table_is_written(pre_t0, monkeypatch, fault):
    """It counted what it wrote and ended with exit 0, whatever the catalogue holds."""
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: {"usda:A|B|C", "usda:A|B|D"})
    monkeypatch.setattr(m, "_stream", lambda q, files: iter([(i, [("k", "2024-01-01", 1.0)]) for i in (
        ["usda:A|B|C"] if fault == "no row" else ["usda:A|B|D", "usda:A|B|C"])]))

    def put(store, key, body):
        if fault == "PUT" and "D" in key.split("%7C")[-1]:
            raise dc._PutFailed("planted")
        store.put_atomic(key, body)
    monkeypatch.setattr(dc, "_put_with_backoff", put)
    store = Store()
    _route(monkeypatch, store)
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == (1 if fault else 0)
    assert "series/usda%3AA%7CB%7CC.csv" in store.put, "the others are written"
    assert bool(csv_proof.started_of("usda")) is not bool(fault)
    if fault:
        with open(csv_proof.missing_path("usda"), encoding="utf-8") as f:
            assert f.read() == "usda:A|B|D\n"


def test_usda_a_run_that_is_killed_leaves_no_older_proof(pre_t0, monkeypatch):
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: {"usda:A|B|C"})
    monkeypatch.setattr(m, "_stream", lambda q, files: iter([("usda:A|B|C", [("k", "2024-01-01", 1.0)])]))
    csv_proof.finish("usda", "an earlier run", "2026-01-01T00:00:00+00:00", {"x"}, {"x"}, whole=True)
    assert csv_proof.started_of("usda")

    def killed(store, key, body):
        raise KeyboardInterrupt
    monkeypatch.setattr(dc, "_put_with_backoff", killed)
    _route(monkeypatch, Store())
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    with pytest.raises(KeyboardInterrupt):
        m.main()
    assert csv_proof.started_of("usda") is None


def test_usda_refuses_when_a_store_file_is_only_on_r2(pre_t0, monkeypatch):
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: {"usda:A|B|C"})
    monkeypatch.setattr(m, "_stream", lambda q, files: iter([("usda:A|B|C", [("k", "2024-01-01", 1.0)])]))
    asked = []

    def refuse(names, bucket, root, permitted):
        asked.append((names, permitted))
        raise SystemExit(2)
    monkeypatch.setattr(csv_proof, "refuse_missing", refuse)
    store = Store()
    _route(monkeypatch, store)
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0", csv_proof.MISSING_OK, "k"])
    with pytest.raises(SystemExit):
        m.main()
    assert store.put == {} and asked == [(["usda"], ["k"])]


def test_usda_stops_when_the_store_does_not_answer(pre_t0, monkeypatch, capsys):
    """Each failed upload takes minutes of tries, and there are 69,704. One success sets the count to 0."""
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    ids = [f"usda:A|B|{i:02d}" for i in range(20)]
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: set(ids))
    monkeypatch.setattr(m, "_stream", lambda q, files: iter([(i, [("k", "2024-01-01", 1.0)]) for i in ids]))
    tried = []

    def put(store, key, body):
        tried.append(key)
        if len(tried) != 4:
            raise dc._PutFailed("planted")
    monkeypatch.setattr(dc, "_put_with_backoff", put)
    _route(monkeypatch, Store())
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == 1 and len(tried) == 4 + m.MAX_FAILED_IN_A_ROW
    with open(csv_proof.missing_path("usda"), encoding="utf-8") as f:
        assert len(f.read().split("\n")) == 20, "19 ids and the end of the last line"


@pytest.mark.parametrize("files", ["not stored", "moved"])
def test_usda_makes_no_proof_from_files_that_are_not_the_stored_ones(pre_t0, monkeypatch, files):
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
    monkeypatch.setattr(m, "_catalogued", lambda: {"usda:A|B|C"})
    monkeypatch.setattr(m, "_stream", lambda q, f: iter([("usda:A|B|C", [("k", "2024-01-01", 1.0)])]))
    monkeypatch.setattr(csv_proof, "checked", lambda *a, **k: None if files == "not stored" else {})
    monkeypatch.setattr(csv_proof, "moved", lambda *a: ["x.parquet"] if files == "moved" else [])
    _route(monkeypatch, Store())
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == (1 if files == "moved" else 0) and csv_proof.started_of("usda") is None


def test_usda_refuses_another_prefix(pre_t0, monkeypatch):
    m = _bulk("derive_usda_bulk", pre_t0, monkeypatch)
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--prefix", "series/x"])
    monkeypatch.setattr(m, "_files", lambda: pytest.fail("refused before any work"))
    assert m.main() == 2


@pytest.mark.parametrize("name", ["derive_eia_tables", "derive_usda_bulk"])
def test_the_bulk_tools_take_their_store_from_csv_store(pre_t0, monkeypatch, name):
    """R1211: building R2Blob() directly survived the route tests (which fake R2Blob itself). csv_store is the
    only door: it is recorded, and an R2Blob built any other way fails the test."""
    m = _bulk(name, pre_t0, monkeypatch)
    if name == "derive_eia_tables":
        monkeypatch.setattr(m, "_dataset_files", lambda: [("AEO.2025", "unused.parquet", 1)])
        monkeypatch.setattr(m, "_catalogued", lambda: {"eia:AEO"})
        monkeypatch.setattr(m, "_stream", lambda q, path, depth: iter([("eia:AEO", [("AEO.x", "2024-01-01", 1.0)])]))
    else:
        monkeypatch.setattr(m, "_files", lambda: ["unused.parquet"])
        monkeypatch.setattr(m, "_catalogued", lambda: {"usda:A|B|C"})
        monkeypatch.setattr(m, "_stream", lambda q, files: iter([("usda:A|B|C", [("k", "2024-01-01", 1.0)])]))
    store, calls = Store(), []
    monkeypatch.setattr(blob, "csv_store", lambda bucket=None, **k: calls.append(bucket) or store)
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: pytest.fail("an R2Blob built outside csv_store"))
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", "--verify", "0"])
    assert m.main() == 0
    assert calls == ["econ-data"] and len(store.put) == 1
