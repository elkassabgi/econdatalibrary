"""usda's CSVs are rendered by ONE batch, never by ~69,000 per-id derives (updater/usda_csv_batch.py, PR #346).

Pinned, offline, everything in tmp_path:
  (a) a complete derive writes the receipt; a failed, limited, skip-existing or dry one does not, and a store that
      changes during the run gets none;
  (b) the receipt is current only for the same parts AND the same object store;
  (c) the batch does not start on a cloud runner, or with too little time or memory, and a child past either limit
      is ended with its whole process tree;
  (d) through the REAL run_once: a finished batch seals the vintage and queues nothing; a batch that did not run
      books `partial`, keeps the vintage, queues nothing, and the next pass runs only the batch.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import time

import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "tools"), os.path.join(ROOT, "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from updater import orchestrate, usda_csv_batch as B, writer_lock              # noqa: E402
from test_usda_atomic_reingest import (                                         # noqa: E402,F401 - env, orch: fixtures
    V2, _entry, _fetcher_rig, env, orch, write_dump)

REAL_CSV_PHASE = orchestrate._derive_changed_csvs


@pytest.fixture(autouse=True)
def _no_flag(tmp_path, monkeypatch):
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
    for k in ("GITHUB_ACTIONS", "AQUEDUCT_BACKEND"):
        monkeypatch.delenv(k, raising=False)


# ------------------------------------------------------------------ (a) (b) the derive and its receipt
class Store:
    bucket = "econ-data"

    def __init__(self):
        self.put = {}

    def list_keys(self, prefix):
        return []

    def put_atomic(self, key, data, plain=False):
        assert plain, "usda objects are stored plain (R1206)"
        self.put[key] = data


def _part(path, rows):
    """rows: (SHORT_DESC, series_key, reference period, date, value)"""
    pq.write_table(pa.table({
        "SOURCE_DESC": ["SURVEY"] * len(rows), "AGG_LEVEL_DESC": ["STATE"] * len(rows),
        "SHORT_DESC": [r[0] for r in rows], "series_key": [r[1] for r in rows],
        "REFERENCE_PERIOD_DESC": pa.array([r[2] for r in rows], pa.string()),
        "obs_date": pa.array([r[3] for r in rows], pa.date32()),
        "value": pa.array([r[4] for r in rows], pa.float64())}), str(path))


D1, D2 = dt.date(2025, 12, 31), dt.date(2026, 11, 30)


@pytest.fixture
def derive(tmp_path, monkeypatch):
    import derive_usda_tables as D
    from updater import blob
    store_dir = tmp_path / "data" / "clean_full" / "usda"
    (store_dir / "crops").mkdir(parents=True)
    (store_dir / "economics").mkdir()
    # table CORN spans both cubes; its (k1, YEAR, D1) row is there twice; HAY has one NULL value; OATS only NULLs
    _part(store_dir / "crops" / "part_000.parquet",
          [("CORN", "k1", "YEAR", D1, 3.0), ("CORN", "k1", "YEAR", D2, 4.0), ("OATS", "k9", "YEAR", D1, None)])
    _part(store_dir / "economics" / "part_000.parquet",
          [("CORN", "k1", "YEAR", D1, 2.0), ("CORN", "k1", None, D1, 7.0), ("HAY", "k2", "YEAR", D1, None),
           ("HAY", "k2", "YEAR", D2, 5.0)])
    (tmp_path / "logs").mkdir(exist_ok=True)
    (tmp_path / "spill").mkdir()
    monkeypatch.setattr(D, "STORE", str(store_dir))
    monkeypatch.setattr(D, "ROOT", str(tmp_path))
    monkeypatch.setattr(D.duck_spill, "ensure_spill", lambda tag, sweep=True: str(tmp_path / "spill"))
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path / "logs"))
    s = Store()
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: s)

    def go(*extra):
        monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", *extra])
        return D.main()
    go.store, go.dir, go.D = s, str(store_dir), D
    return go


def test_the_batch_bytes_and_the_receipt(derive):
    assert derive() == 0
    k = {sid.split("|")[-1]: derive.store.put[derive.D.csv_key("series", sid)].decode() for sid in
         ("usda:SURVEY|STATE|CORN", "usda:SURVEY|STATE|HAY")}
    assert len(derive.store.put) == 2, "OATS has no usable row"
    assert k["CORN"] == ("series_id,obs_date,value\n"
                         "k1|REFERENCE_PERIOD_DESC=,2025-12-31,7.0\n"
                         "k1|REFERENCE_PERIOD_DESC=YEAR,2025-12-31,3.0\n"          # the maximum of 2.0 and 3.0
                         "k1|REFERENCE_PERIOD_DESC=YEAR,2026-11-30,4.0\n")
    assert k["HAY"] == "series_id,obs_date,value\nk2|REFERENCE_PERIOD_DESC=YEAR,2026-11-30,5.0\n"
    r = B.read_receipt(derive.dir)
    assert r["tables"] == 2 and r["rows_written"] == 4 and r["target"] == "r2:econ-data"
    assert B.is_current(derive.dir, "r2:econ-data")
    assert not B.is_current(derive.dir, "selfhost"), "a receipt for R2 says nothing about the self-hosted store"
    os.utime(os.path.join(derive.dir, "crops", "part_000.parquet"), ns=(1, 1))
    assert not B.is_current(derive.dir, "r2:econ-data"), "a rebuilt part makes the CSVs owed"


@pytest.mark.parametrize("extra", [["--limit", "1"], ["--skip-existing"], ["--prefix", "other"], ["--dry-run"]])
def test_a_run_that_is_not_whole_writes_no_receipt(derive, extra):
    assert derive(*extra) == 0
    assert B.read_receipt(derive.dir) is None


def test_a_failed_put_writes_no_receipt(derive, monkeypatch):
    from updater import derive as U
    monkeypatch.setattr(U, "_put_with_retry", lambda *a, **k: False)
    assert derive() == 1
    assert B.read_receipt(derive.dir) is None


def test_parts_that_change_during_the_run_get_no_receipt(derive, monkeypatch):
    real = derive.D.iter_tables

    def changing(con, files, stats):
        yield from real(con, files, stats)
        _part(os.path.join(derive.dir, "crops", "part_001.parquet"), [("RYE", "k3", "YEAR", D1, 1.0)])
    monkeypatch.setattr(derive.D, "iter_tables", changing)
    assert derive() == 1
    assert B.read_receipt(derive.dir) is None


def test_the_derive_refuses_while_another_writer_holds_the_region(derive, monkeypatch):
    monkeypatch.setattr(writer_lock, "owner", lambda name: {"pid": -1, "what": "a rebuild", "since_utc": "x"})
    monkeypatch.setattr(writer_lock, "acquire", lambda name, what="": False)
    with pytest.raises(SystemExit, match="REFUSING"):
        derive()
    assert derive.store.put == {} and B.read_receipt(derive.dir) is None


def test_an_unreadable_receipt_is_no_receipt(tmp_path):
    (tmp_path / B.RECEIPT).write_text("{", encoding="utf-8")
    assert B.read_receipt(str(tmp_path)) is None and not B.is_current(str(tmp_path), "r2:econ-data")


# ------------------------------------------------------------------ the served store
def test_served_target(monkeypatch):
    from core import cutover
    assert B.served_target() is None, "no backend: a local run serves nobody"
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    assert B.served_target() == "r2:econ-data"
    monkeypatch.setenv("AQUEDUCT_BACKEND", "selfhost")
    assert B.served_target() == "selfhost"
    monkeypatch.delenv("AQUEDUCT_BACKEND")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    assert B.served_target() == "selfhost", "after T0 a forgotten backend variable changes nothing"


# ------------------------------------------------------------------ (c) limits
@pytest.fixture
def batch(tmp_path, monkeypatch):
    d = tmp_path / "data" / "clean_full" / "usda"
    d.mkdir(parents=True)
    _part(d / "part_000.parquet", [("CORN", "k1", "YEAR", D1, 3.0)])
    monkeypatch.setattr(B, "ROOT", str(tmp_path))
    monkeypatch.setattr(B, "_available_gb", lambda: 300.0)
    calls = []

    def child(cmd, limit):
        calls.append(limit)
        B.write_receipt(str(d), B.fingerprint(str(d)), "r2:econ-data")
        return None
    monkeypatch.setattr(B, "_run_child", child)
    return str(d), calls


def test_a_batch_runs_once_for_one_store(batch):
    d, calls = batch
    o = B.ensure_current(d, "r2:econ-data", None)
    assert (o.ok, o.ran) == (True, True) and calls == [B.LIMIT_MIN]
    o = B.ensure_current(d, "r2:econ-data", 0.0)
    assert (o.ok, o.ran) == (True, False) and len(calls) == 1, "current CSVs need no batch and no time"


def test_the_limit_ends_before_the_run_ceiling(batch):
    d, calls = batch
    assert B.ensure_current(d, "r2:econ-data", 60.0).ok
    assert calls == [60.0 - B.END_MARGIN_MIN]


@pytest.mark.parametrize("remaining, free, ci, word", [
    (B.START_MIN + B.END_MARGIN_MIN - 0.1, 300.0, "", "remain in this pass"),
    (None, B.FREE_MIN_GB - 1, "", "memory"),
    (None, 300.0, "true", "cloud runner")])
def test_it_does_not_start(batch, monkeypatch, remaining, free, ci, word):
    d, calls = batch
    monkeypatch.setattr(B, "_available_gb", lambda: free)
    monkeypatch.setenv("GITHUB_ACTIONS", ci)
    o = B.ensure_current(d, "r2:econ-data", remaining)
    assert (o.ok, o.ran) == (False, False) and word in o.why and calls == []


def test_it_does_not_start_for_another_store_than_the_derive_reads(batch, tmp_path):
    other = tmp_path / "elsewhere"
    other.mkdir()
    _part(other / "p.parquet", [("CORN", "k1", "YEAR", D1, 3.0)])
    assert not B.ensure_current(str(other), "r2:econ-data", None).ok and batch[1] == []


def test_exit_0_without_a_receipt_is_not_done(batch, monkeypatch):
    monkeypatch.setattr(B, "_run_child", lambda cmd, limit: None)
    o = B.ensure_current(batch[0], "r2:econ-data", None)
    assert (o.ok, o.ran) == (False, True) and B.RECEIPT in o.why


def test_the_command_is_the_whole_derive():
    c = B._command()
    assert os.path.isfile(c[1]) and os.path.basename(c[1]) == "derive_usda_tables.py"
    assert not {"--skip-existing", "--limit", "--dry-run", "--prefix"} & set(c), "each of them voids the receipt"
    assert c[c.index("--memory-limit") + 1] == B.DUCKDB_MEMORY


def test_the_child_exit_code_is_read(monkeypatch):
    monkeypatch.setattr(B, "POLL_S", 0.05)
    assert B._run_child([sys.executable, "-c", "pass"], 1.0) is None
    assert B._run_child([sys.executable, "-c", "import sys; sys.exit(3)"], 1.0) == "exit code 3"


# a child that starts its own child, then both sleep: what a venv launcher looks like
_TREE = ("import subprocess, sys, time; "
         "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)']); "
         "open(sys.argv[1], 'w').write(str(p.pid)); time.sleep(120)")


@pytest.mark.parametrize("which", ["time", "memory"])
def test_a_child_past_a_limit_is_ended_with_its_tree(tmp_path, monkeypatch, which):
    pidfile = tmp_path / "pid"
    monkeypatch.setattr(B, "POLL_S", 0.05)
    real = B._tree_rss_gb

    def rss(pid):                                   # the limit bites only once the grandchild is there
        n = real(pid)
        assert 0.0 <= n < 5.0
        return 99.0 if which == "memory" and pidfile.exists() and pidfile.read_text() else n
    monkeypatch.setattr(B, "_tree_rss_gb", rss)
    t0 = time.monotonic()
    why = B._run_child([sys.executable, "-c", _TREE, str(pidfile)], 0.1 if which == "time" else 5.0)
    assert ("limit" in why) and (which == "memory") == ("memory" in why), why
    assert time.monotonic() - t0 < 60
    grandchild = int(pidfile.read_text())
    assert not psutil.pid_exists(grandchild) or psutil.Process(grandchild).status() == psutil.STATUS_ZOMBIE


# ------------------------------------------------------------------ (d) the fetcher through the real run_once
@pytest.fixture
def through(env, orch, monkeypatch):                                            # noqa: F811
    """A served store, the REAL csv phase, a batch whose outcome the test picks. The backend variable stays unset
    (r2 would make the fetcher's store listing call the network); test_served_target covers the variable."""
    F, upstream, listing = _fetcher_rig(env, monkeypatch)
    monkeypatch.setattr(B, "served_target", lambda: "r2:econ-data")
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", "local")
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", REAL_CSV_PHASE)
    monkeypatch.setattr(orchestrate, "_resolve_blob", lambda *a, **k: pytest.fail("a per-id usda derive"))
    monkeypatch.setattr(B, "ROOT", os.path.dirname(env.data))
    monkeypatch.setattr(B, "_available_gb", lambda: 300.0)

    class T:
        fail, batches = None, 0
    t = T()

    def child(cmd, limit):
        t.batches += 1
        if t.fail:
            return t.fail
        B.write_receipt(env.out, B.fingerprint(env.out), "r2:econ-data")
        return None
    monkeypatch.setattr(B, "_run_child", child)

    def run(stored):
        from updater.state import StateStore
        from updater import config
        results, row = orch(stored)
        st = StateStore(config.STATE_DB)
        try:
            return results, row, len(st.csv_retries("usda"))
        finally:
            st.close()
    t.run, t.F, t.upstream, t.listing, t.env = run, F, upstream, listing, env
    return t


def test_a_finished_batch_seals_the_vintage_and_queues_nothing(through):
    res, (status, stored), queued = through.run("usda:previous")
    assert status == "ok" and stored == through.F._vintage_of(through.listing), res
    assert through.batches == 1 and queued == 0


def test_an_unfinished_batch_is_owed_and_paid_by_the_next_pass(through, monkeypatch):
    from jobs import ingest_usda as J
    through.fail = "ended: it passed its 90-min limit"
    res, (status, stored), queued = through.run("usda:previous")
    assert status == "partial" and stored == "usda:previous" and queued == 0, res
    from updater import config
    from updater.state import StateStore
    st = StateStore(config.STATE_DB)
    err = st.db.execute("SELECT last_error FROM unit_state WHERE source_id='usda'").fetchone()[0]
    st.close()
    assert "csv_batch" in err and "90-min limit" in err, "the debt is named where health and the digest read it"

    through.fail = None
    monkeypatch.setattr(J, "_build_cube", lambda *a, **k: pytest.fail("the cubes were built already"))
    res, (status, stored), queued = through.run("usda:previous")
    assert status == "ok" and stored == through.F._vintage_of(through.listing) and queued == 0, res
    assert through.batches == 2


def test_the_run_ceiling_reaches_the_batch(through, monkeypatch):
    monkeypatch.setattr(orchestrate, "_remaining_run_min", lambda: 12.0)
    res, (status, _stored), queued = through.run("usda:previous")
    assert status == "partial" and through.batches == 0 and queued == 0, res


def test_one_failed_download_still_renders_what_changed(through):
    """crops cannot be downloaded, demographics is new and published: its CSVs must follow it in this pass."""
    through.run("usda:previous")
    env_, up = through.env, through.upstream
    through.listing["demographics"] = _entry(write_dump(up, "demographics", "20261223", V2), "20261223")
    through.listing["crops"] = ("qs.crops_20261223.txt.gz", "20261223", "https://x/qs.crops_20261223.txt.gz")
    res, (status, stored), queued = through.run("usda:previous")
    assert status == "partial" and stored == "usda:previous" and queued == 0, res
    assert through.batches == 2 and B.is_current(env_.out, "r2:econ-data")
