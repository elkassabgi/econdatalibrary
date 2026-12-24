"""usda's CSVs are rendered by ONE batch, never by ~69,000 per-id derives (updater/usda_csv_batch.py, PR #346).

Offline, everything in tmp_path. The render is the REAL child process (tools/derive_usda_tables.py --render-to) in
every test of (b) to (e); only the object store is a stand-in, and in (b) even that is the real self-hosted store.
  (a) a complete derive by hand writes the receipt and the list of tables; any other run writes none;
  (b) AFTER T0, with the single-writer lock HELD BY THIS PROCESS as in a pass, a real child renders and every CSV is
      stored (review VERDICT_USDA_1, B1);
  (c) a batch that ends early keeps the finished tables and the next one stores only the others (M1); an error of
      any kind is an Outcome, never an exception (M3); the limits;
  (d) served CSVs with no table are counted and named (M5); the dates go to core.coverage_dates before a table counts
      as finished;
  (e) through the REAL run_once: each table that is owed is in csv_retry_queue and has no new cursor; the next pass
      pays it (M2).
A test that can start a child has a time limit of its own: `child_limit` ends every child after CHILD_LIMIT_S and
fails the test."""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import threading
import time
import types

import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "tools"), os.path.join(ROOT, "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core import catalog_path, cutover                                         # noqa: E402
from updater import blob, derive as U, orchestrate, usda_csv_batch as B, writer_lock   # noqa: E402
from updater.notes import TABLES_GONE_NOTE                                      # noqa: E402
from test_usda_atomic_reingest import (                                         # noqa: E402,F401 - env, orch: fixtures
    V2, _entry, _fetcher_rig, env, orch, write_dump)

REAL_CSV_PHASE = orchestrate._derive_changed_csvs
CHILD_LIMIT_S = 90
R2 = "r2:econ-data"
D1, D2 = dt.date(2025, 12, 31), dt.date(2026, 11, 30)
CORN, HAY, OATS, RYE = (f"usda:SURVEY|STATE|{s}" for s in ("CORN", "HAY", "OATS", "RYE"))
CORN_CSV = (b"series_id,obs_date,value\n"
            b"k1|REFERENCE_PERIOD_DESC=,2025-12-31,7.0\n"
            b"k1|REFERENCE_PERIOD_DESC=YEAR,2025-12-31,3.0\n"                    # the maximum of 2.0 and 3.0
            b"k1|REFERENCE_PERIOD_DESC=YEAR,2026-11-30,4.0\n")
HAY_CSV = b"series_id,obs_date,value\nk2|REFERENCE_PERIOD_DESC=YEAR,2026-11-30,5.0\n"


class Store:
    """Stands for R2. `served`: keys that are there already."""
    bucket = "econ-data"

    def __init__(self):
        self.put, self.order, self.served = {}, [], set()

    def list_keys(self, prefix):
        return sorted(k for k in self.served | set(self.put) if k.startswith(prefix))

    def put_atomic(self, key, data, plain=False):
        assert plain, "usda objects are stored plain (R1206)"
        self.put[key] = data
        self.order.append(key)


def _part(path, rows):
    """rows: (SHORT_DESC, series_key, reference period, date, value)"""
    pq.write_table(pa.table({
        "SOURCE_DESC": ["SURVEY"] * len(rows), "AGG_LEVEL_DESC": ["STATE"] * len(rows),
        "SHORT_DESC": [r[0] for r in rows], "series_key": [r[1] for r in rows],
        "REFERENCE_PERIOD_DESC": pa.array([r[2] for r in rows], pa.string()),
        "obs_date": pa.array([r[3] for r in rows], pa.date32()),
        "value": pa.array([r[4] for r in rows], pa.float64())}), str(path))


def _fill(store_dir):
    (store_dir / "crops").mkdir(parents=True)
    (store_dir / "economics").mkdir()
    # CORN spans both cubes; its (k1, YEAR, D1) row is there twice; HAY has one NULL value; OATS only NULLs
    _part(store_dir / "crops" / "part_000.parquet",
          [("CORN", "k1", "YEAR", D1, 3.0), ("CORN", "k1", "YEAR", D2, 4.0), ("OATS", "k9", "YEAR", D1, None)])
    _part(store_dir / "economics" / "part_000.parquet",
          [("CORN", "k1", "YEAR", D1, 2.0), ("CORN", "k1", None, D1, 7.0), ("HAY", "k2", "YEAR", D1, None),
           ("HAY", "k2", "YEAR", D2, 5.0)])


@pytest.fixture(autouse=True)
def _private(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag" / "CUTOVER"))
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "duck"))
    (tmp_path / "logs").mkdir(exist_ok=True)
    for k in ("GITHUB_ACTIONS", "AQUEDUCT_BACKEND"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(B, "_available_gb", lambda: 300.0)
    monkeypatch.setattr(B, "_free_disk_gb", lambda p: 300.0)
    monkeypatch.setattr(B, "POLL_S", 0.05)
    monkeypatch.setattr(B, "DUCKDB_MEMORY", "1GB")


@pytest.fixture
def child_limit():
    """This test's own time limit: past it every child process is ended, so nothing here can wait for ever."""
    hit = []

    def end():
        hit.append(True)
        for p in psutil.Process().children(recursive=True):
            try:
                p.kill()
            except psutil.Error:
                pass
    t = threading.Timer(CHILD_LIMIT_S, end)
    t.daemon = True
    t.start()
    yield
    t.cancel()
    assert not hit, f"a child process ran past this test's {CHILD_LIMIT_S} s"


# ------------------------------------------------------------------ (a) the derive by hand
@pytest.fixture
def derive(tmp_path, monkeypatch):
    import derive_usda_tables as D
    store_dir = tmp_path / "data" / "clean_full" / "usda"
    _fill(store_dir)
    monkeypatch.setattr(D, "STORE", str(store_dir))
    monkeypatch.setattr(D, "ROOT", str(tmp_path))
    s = Store()
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: s)
    from core import r2_util
    from tests.test_derive_csv_bulk_blob_route import R2 as Listing
    listing = Listing(tmp_path)                                                # it lists the files that are here
    monkeypatch.setattr(r2_util, "client", lambda *a, **k: listing)

    def go(*extra):
        monkeypatch.setattr(sys, "argv", ["x", "--bucket", "econ-data", *extra])
        return D.main()
    go.store, go.dir, go.D, go.listing = s, str(store_dir), D, listing
    go.summary = lambda: json.load(open(tmp_path / "logs" / "usda_tables_summary.json", encoding="utf-8"))
    return go


def test_the_bytes_the_receipt_and_the_list(derive):
    assert derive() == 0
    assert derive.store.put == {U.r2_key(CORN): CORN_CSV, U.r2_key(HAY): HAY_CSV}, "OATS has no usable row"
    assert derive.summary()["tables_with_no_usable_row"] == 1, "OATS is counted (the old counter was always 0)"
    r = B.read_receipt(derive.dir)
    assert r["tables"] == 2 and r["rows_written"] == 4 and r["target"] == R2
    assert B.read_done(derive.dir, r["fingerprint"], R2) == [CORN, HAY]
    assert B.is_current(derive.dir, R2)
    assert not B.is_current(derive.dir, "selfhost"), "a receipt for R2 says nothing about the self-hosted store"
    assert B.read_done(derive.dir, r["fingerprint"], "selfhost") == []
    os.utime(os.path.join(derive.dir, "crops", "part_000.parquet"), ns=(1, 1))
    assert not B.is_current(derive.dir, R2), "a rebuilt part makes the CSVs owed"
    assert B.read_done(derive.dir, B.fingerprint(derive.dir), R2) == [], "and the list is of other parts"


@pytest.mark.parametrize("extra", [["--limit", "1"], ["--skip-existing"], ["--prefix", "other"], ["--dry-run"]])
def test_a_run_that_is_not_whole_writes_no_receipt(derive, extra):
    assert derive(*extra) == 0
    assert B.read_receipt(derive.dir) is None and not os.path.exists(os.path.join(derive.dir, B.DONE))


def test_a_failed_put_writes_no_receipt(derive, monkeypatch):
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


def test_the_derive_refuses_when_a_store_file_is_only_on_r2(derive):
    derive.listing.extra = ["clean_full/usda/crops/part_009.parquet"]
    with pytest.raises(SystemExit) as e:
        derive()
    assert e.value.code == 2
    assert derive.store.put == {} and B.read_receipt(derive.dir) is None


def test_the_derive_refuses_while_another_writer_holds_the_region(derive, monkeypatch):
    monkeypatch.setattr(writer_lock, "owner", lambda name: {"pid": -1, "what": "a rebuild", "since_utc": "x"})
    monkeypatch.setattr(writer_lock, "acquire", lambda name, what="": False)
    with pytest.raises(SystemExit, match="REFUSING"):
        derive()
    assert derive.store.put == {} and B.read_receipt(derive.dir) is None


# ------------------------------------------------------------------ the real child
def _child_with(prelude, real=B._command):
    """The real command, with `prelude` run in the child before the tool: a test's patches do not reach a new process."""
    code = ("import sys, runpy; sys.path.insert(0, sys.argv.pop(1)); tool = sys.argv.pop(1); " + prelude
            + "; runpy.run_path(tool, run_name='__main__')")
    return lambda *a: [sys.executable, "-c", code, ROOT, *real(*a)[1:]]


@pytest.fixture
def batch(tmp_path, monkeypatch, child_limit):
    d = tmp_path / "data" / "clean_full" / "usda"
    _fill(d)
    s = Store()
    monkeypatch.setattr(blob, "csv_store", lambda bucket=None, pool=None: s)
    monkeypatch.setattr(B, "LIMIT_MIN", 1.0)

    def go(remaining=None):
        return B.ensure_current(str(d), R2, remaining)
    go.store, go.dir, go.path = s, str(d), d
    return go


def test_after_t0_the_pass_holds_the_lock_and_a_real_child_renders(tmp_path, monkeypatch, child_limit):
    """B1. A pass after T0 is inside catalog_path.writer_lock() from start to end. The child runs with the same flag and
    the same lock file as the parent. The state is this test's own, opened under the lock and bound as run_once does it:
    an earlier test can leave its closed store bound, and with no store book() says True and keeps nothing."""
    sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
    from blobstore import BlobStore
    from core import coverage_dates
    from updater import config
    from updater.state import StateStore
    root = tmp_path / "live"
    d = root / "data" / "clean_full" / "usda"
    _fill(d)
    BlobStore(str(tmp_path / "blobs"), create=True)
    flag, lock = tmp_path / "CUTOVER", str(tmp_path / "lock" / "writer.lock")
    flag.write_text("")
    for obj, name, val in (
            (blob, "SELFHOST_BLOB_ROOT", str(tmp_path / "blobs")), (cutover, "FLAG_PATH", str(flag)),
            (catalog_path, "LIVE_STORE_ROOT", str(root)), (catalog_path, "BUILD_PATH", str(root / "data" / "catalog.db")),
            (catalog_path, "LOCK_PATH", lock), (blob, "_code_root", lambda: str(root)), (config, "ROOT", str(root)),
            (config, "DATA_ROOT", str(root / "data" / "clean_full")), (config, "STATE_DIR", str(tmp_path / "state")),
            (config, "STATE_DB", str(tmp_path / "state" / "state.db")), (B, "LIMIT_MIN", 1.0),
            (coverage_dates, "_store", None), (coverage_dates, "_noted", {})):
        monkeypatch.setattr(obj, name, val)
    for k in ("ECONDL_DATA", "ECONDL_CATALOG"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: pytest.fail("R2 used after T0"))
    plant = (f"import core.cutover as c, core.catalog_path as p; c.FLAG_PATH = {str(flag)!r}; p.LOCK_PATH = {lock!r}; "
             f"p.BUILD_PATH = {catalog_path.BUILD_PATH!r}; assert c.is_cut_over()")
    # The real start command, in a checkout that is NOT the live one (only the flag and the paths of the lock are planted).
    # The render writes no store, so it must not ask for the lock or for the live checkout: this pass does both.
    asks = ("from updater import blob; p.writer_lock = lambda: sys.exit('THE RENDER ASKED FOR THE LOCK'); "
            "blob.refuse_unless_live_checkout = lambda what: sys.exit('THE RENDER ASKED FOR THE LIVE CHECKOUT')")
    monkeypatch.setattr(B, "_command", _child_with(f"{plant}; {asks}"))
    assert B.served_target() == "selfhost"
    with catalog_path.writer_lock():
        # the control: the lock is REALLY held, so a second process that wants to write is refused
        # (it stands for the live checkout too: any other one is refused before it looks at the lock, R1253). And the
        # planted fault: the same process with another store folder is refused for that folder, not for the lock.
        for folder, why, not_why in ((config.DATA_ROOT, "WriterLockHeld", "NotLiveCheckout"),
                                     (str(tmp_path / "wrong"), "NotLiveCheckout", "WriterLockHeld")):
            live = (f"from updater import blob, config; p.LIVE_STORE_ROOT = config.ROOT = {str(root)!r}; "
                    f"config.DATA_ROOT = {folder!r}; blob._code_root = lambda: {str(root)!r}")
            other = subprocess.run(
                [sys.executable, "-c", f"import sys; sys.path.insert(0, {ROOT!r}); {plant}; {live}\n"
                 "with p.writer_lock():\n    print('GOT IT')"], capture_output=True, text=True, timeout=60)
            assert other.returncode != 0 and "GOT IT" not in other.stdout
            assert why in other.stderr and not_why not in other.stderr, other.stderr
            assert ("config.DATA_ROOT" in other.stderr) is (why == "NotLiveCheckout"), other.stderr
        state = StateStore()
        coverage_dates.bind(state)
        try:
            o = B.ensure_current(str(d), "selfhost", None)
            owed = state.coverage_owed()
        finally:
            state.close()
    assert (o.ok, o.ran, sorted(o.written)) == (True, True, [CORN, HAY]), o
    assert owed == {CORN: ("2025-12-31", "2026-11-30"), HAY: ("2026-11-30", "2026-11-30")}, "for the catalogue rows"
    s = blob.SelfhostBlob()
    assert s.get(U.r2_key(CORN)) == CORN_CSV and s.get(U.r2_key(HAY)) == HAY_CSV
    assert s.head_meta(U.r2_key(CORN))["ContentEncoding"] is None, "plain at rest (R1206)"
    assert B.is_current(str(d), "selfhost")


def test_a_batch_runs_once_for_one_store(batch, tmp_path):
    o = batch()
    assert (o.ok, o.ran, sorted(o.written), o.failed) == (True, True, [CORN, HAY], {}), o
    assert batch.store.put == {U.r2_key(CORN): CORN_CSV, U.r2_key(HAY): HAY_CSV}
    assert B.read_receipt(batch.dir)["tables"] == 2
    assert writer_lock.owner("usda_writer") is None, "the region lock is let go"
    assert os.listdir(tmp_path / "duck" / "_duckspill") == [], "the work folder is removed"
    batch.store.order.clear()
    o = batch(0.0)
    assert (o.ok, o.ran, sorted(o.written)) == (True, False, [CORN, HAY]) and batch.store.order == [], \
        "current CSVs need no batch and no time"


# ------------------------------------------------------------------ (c) an early end, and going on
ONE_BY_ONE = "import updater.usda_csv_batch as b; b.SEG_TABLES = 1; b.SEG_WAITING = 1"


def test_a_batch_that_is_ended_goes_on_with_the_other_tables(batch, monkeypatch, capsys):
    """M1. One table for each segment; the memory limit bites after the first one is stored."""
    monkeypatch.setattr(B, "_command", _child_with(ONE_BY_ONE))
    real = B._put_segment

    def then_too_big(*a):
        out = real(*a)
        monkeypatch.setattr(B, "RSS_LIMIT_GB", -1.0)
        return out
    monkeypatch.setattr(B, "_put_segment", then_too_big)
    o = batch()
    assert (o.ok, o.ran, o.written) == (False, True, [CORN]) and "memory" in o.why, o
    assert B.read_receipt(batch.dir) is None
    assert f"last finished table: {CORN}" in capsys.readouterr().out

    monkeypatch.setattr(B, "RSS_LIMIT_GB", 32.0)
    monkeypatch.setattr(B, "_put_segment", real)
    batch.store.order.clear()
    o = batch()
    assert (o.ok, sorted(o.written)) == (True, [CORN, HAY]), o
    assert batch.store.order == [U.r2_key(HAY)], "only the unfinished table"
    assert batch.store.put[U.r2_key(HAY)] == HAY_CSV


def test_new_parts_start_the_list_again(batch, monkeypatch):
    assert batch().ok
    _part(batch.path / "crops" / "part_001.parquet", [("RYE", "k3", "YEAR", D1, 1.0)])
    batch.store.order.clear()
    o = batch()
    assert o.ok and sorted(o.written) == [CORN, HAY, RYE] and len(batch.store.order) == 3, o


def test_one_failed_put_is_named_and_is_the_only_one_tried_again(batch, monkeypatch):
    real = U._put_with_retry
    monkeypatch.setattr(U, "_put_with_retry", lambda s, k, b, plain=False: k != U.r2_key(CORN) and real(s, k, b, plain))
    o = batch()
    assert (o.ok, o.written, list(o.failed)) == (False, [HAY], [CORN]) and "PUT" in o.why, o
    monkeypatch.setattr(U, "_put_with_retry", real)
    batch.store.order.clear()
    assert batch().ok and batch.store.order == [U.r2_key(CORN)]


def test_a_store_that_refuses_everything_ends_the_batch(batch, monkeypatch):
    monkeypatch.setattr(U, "_put_with_retry", lambda *a, **k: False)
    monkeypatch.setattr(B, "MAX_FAILED", 1)
    o = batch()
    assert not o.ok and o.written == [] and "PUTs failed" in o.why, o


def test_a_list_that_a_kill_cut_short_loses_only_the_last_line(tmp_path):
    d = str(tmp_path)
    B.write_done(d, "fp", R2, [CORN, HAY])
    with open(os.path.join(d, B.DONE), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(OATS)[:-3])
    assert B.read_done(d, "fp", R2) == [CORN, HAY]
    (tmp_path / B.RECEIPT).write_text("{", encoding="utf-8")
    assert B.read_receipt(d) is None and not B.is_current(d, R2)


def test_segments_keep_every_byte_and_the_render_ends_with_its_pass(tmp_path):
    tables = [("usda:Ä|b", b"x" * 10), ("usda:c", b""), ("usda:d", b"\r\n\x00")]
    B.write_segments(str(tmp_path), iter(tables), {"rows": 1}, lambda: True)
    assert B.read_segment(B.seg_path(str(tmp_path), 0)) == tables
    assert json.load(open(tmp_path / "end.json")) == {"segments": 1, "tables": 3, "rows": 1}
    raw = open(B.seg_path(str(tmp_path), 0), "rb").read()
    (tmp_path / "cut.bin").write_bytes(raw[:-1])
    with pytest.raises(ValueError, match="cut short"):
        B.read_segment(str(tmp_path / "cut.bin"))
    with pytest.raises(SystemExit, match="gone"):
        B.write_segments(str(tmp_path), iter(tables), {}, lambda: False)


# a child that starts its own child, then both sleep: what a venv launcher looks like
_TREE = ("import subprocess, sys, time; "
         "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)']); "
         "open(sys.argv[1], 'w').write(str(p.pid)); time.sleep(120)")


@pytest.mark.parametrize("which", ["time", "memory"])
def test_a_child_past_a_limit_is_ended_with_its_tree(batch, tmp_path, monkeypatch, which):
    pidfile = tmp_path / "pid"
    monkeypatch.setattr(B, "_command", lambda *a: [sys.executable, "-c", _TREE, str(pidfile)])
    monkeypatch.setattr(B, "LIMIT_MIN", 0.15 if which == "time" else 1.0)
    real = B._tree_rss_gb

    def rss(pid):                                   # the memory limit bites only once the grandchild is there
        n = real(pid)
        assert n is None or 0.0 <= n < 5.0
        return 99.0 if which == "memory" and pidfile.exists() and pidfile.read_text() else n
    monkeypatch.setattr(B, "_tree_rss_gb", rss)
    o = batch()
    assert not o.ok and "limit" in o.why and (which == "memory") == ("memory" in o.why), o
    grandchild = int(pidfile.read_text())
    assert not psutil.pid_exists(grandchild) or psutil.Process(grandchild).status() == psutil.STATUS_ZOMBIE


def test_a_child_that_fails_is_not_done(batch, monkeypatch):
    monkeypatch.setattr(B, "_command", lambda *a: [sys.executable, "-c", "import sys; sys.exit(3)"])
    o = batch()
    assert (o.ok, o.ran) == (False, True) and "exit code 3" in o.why
    monkeypatch.setattr(B, "_command", lambda *a: [sys.executable, "-c", "pass"])
    assert not batch().ok, "exit 0 with no result is not done"


@pytest.mark.parametrize("held", ["open", "replace", "remove"])
def test_a_file_that_another_program_holds_for_a_moment_is_tried_again(tmp_path, monkeypatch, held):
    """Windows: a scan of a just-written file makes open(), os.replace() and os.remove() raise PermissionError."""
    import builtins
    owner, waits, left = (builtins if held == "open" else os), [], {}
    real = getattr(owner, held)

    def twice(path, *a, **k):
        name = os.path.basename(str(path)).split(".")[0]
        if name.startswith(("seg_", "end", "_csv_build")) and (held != "open" or a[:1] in (("rb",), ("a",), ())):
            left[name, a[:1]] = left.get((name, a[:1]), 2) - 1                 # the first two tries of each use
            if left[name, a[:1]] >= 0:
                raise PermissionError(13, "held", str(path))
        return real(path, *a, **k)
    monkeypatch.setattr(B.time, "sleep", waits.append)
    monkeypatch.setattr(owner, held, twice)
    d, seg = str(tmp_path), B.seg_path(str(tmp_path), 0)
    B.write_segments(d, iter([(CORN, b"x")]), {}, lambda: True)
    assert B.read_segment(seg) == [(CORN, b"x")]
    B.write_done(d, "fp", R2, [CORN])
    B._append_done(d, [HAY])
    B.write_receipt(d, "fp", R2)
    assert B.read_done(d, "fp", R2) == [CORN, HAY], "a held list is not an empty list: every table would be rendered again"
    assert B.read_receipt(d)["fingerprint"] == "fp"
    B._when_free(os.remove, seg)
    assert not os.path.exists(seg) and waits and set(waits) == set(B.HELD_WAITS_S[:2])


def test_a_file_that_stays_held_ends_in_an_error(monkeypatch):
    waits = []
    monkeypatch.setattr(B.time, "sleep", waits.append)

    def held():
        raise PermissionError(13, "held")
    with pytest.raises(PermissionError):
        B._when_free(held)
    assert tuple(waits) == B.HELD_WAITS_S


def test_the_batch_goes_on_when_its_files_are_held_for_a_moment(batch, monkeypatch):
    """Here in the pass, not in the render: the segment as it is opened and removed, and the count of the render."""
    import builtins
    seen = set()

    def once(owner, name):
        real = getattr(owner, name)

        def f(path, *a, **k):
            what = name, os.path.basename(str(path))
            if what[1] in ("seg_000000.bin", "end.json") and what not in seen:
                seen.add(what)
                raise PermissionError(13, "held", str(path))
            return real(path, *a, **k)
        monkeypatch.setattr(owner, name, f)
    once(builtins, "open")
    once(os, "remove")
    o = batch()
    assert (o.ok, sorted(o.written)) == (True, [CORN, HAY]), o
    assert seen == {("open", "seg_000000.bin"), ("remove", "seg_000000.bin"), ("open", "end.json")}


def test_the_waits_for_held_files_stay_inside_the_margin_of_the_pass():
    """The limit is looked at once for each segment. Between two looks: its open, the list, its removal; then the end
    writes one more file. A file that stays held ends the batch, so a longer wait than these four cannot occur."""
    assert 4 * sum(B.HELD_WAITS_S) < B.END_MARGIN_MIN * 60 / 2


@pytest.mark.parametrize("where", ["popen", "rss", "store", "exit", "receipt", "read"])
def test_no_error_leaves_the_batch_as_an_exception(batch, monkeypatch, where):
    """M3. AccessDenied, a process that does not start, a store that does not open: all are an Outcome."""
    def boom(*a, **k):
        raise {"popen": OSError("no such program"), "rss": psutil.AccessDenied(1),
               "exit": SystemExit("--bucket x is not the CSV store's bucket")}.get(where, PermissionError(where))
    obj, name = {"popen": (B.subprocess, "Popen"), "rss": (B, "_tree_rss_gb"), "store": (blob, "csv_store"),
                 "exit": (blob, "csv_store"), "receipt": (B, "write_receipt"), "read": (B, "read_segment")}[where]
    monkeypatch.setattr(obj, name, boom)
    o = batch()
    assert not o.ok and o.why and B.read_receipt(batch.dir) is None, o
    assert writer_lock.owner("usda_writer") is None
    assert sorted(o.written) == ([CORN, HAY] if where == "receipt" else []), "what is stored is still said"


def test_a_process_that_cannot_be_ended_does_not_stop_the_kill(monkeypatch, capsys):
    ended = []

    class P:
        def __init__(self, pid):
            self.pid = pid

        def kill(self):
            if self.pid == 2:
                raise psutil.AccessDenied(2)
            ended.append(self.pid)

        def wait(self, timeout=None):
            raise subprocess.TimeoutExpired("x", timeout)
    monkeypatch.setattr(B, "_tree", lambda pid: [P(1), P(2), P(3)])
    B._kill_tree(P(1))
    assert ended == [3, 1] and "could not end process 2" in capsys.readouterr().out


@pytest.mark.parametrize("remaining, gate, word", [
    (B.START_MIN + B.END_MARGIN_MIN - 0.1, None, "remain in this pass"), (None, "_available_gb", "memory"),
    (None, "_free_disk_gb", "disk"), (None, "ci", "cloud runner"), (None, "lock", "holds the usda store")])
def test_it_does_not_start(batch, monkeypatch, remaining, gate, word):
    monkeypatch.setattr(B, "_run", lambda *a: pytest.fail("a batch was started"))
    if gate == "ci":
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
    elif gate == "lock":
        monkeypatch.setattr(writer_lock, "acquire", lambda name, what="": False)
    elif gate:
        monkeypatch.setattr(B, gate, lambda *a: 1.0)
    o = batch(remaining)
    assert (o.ok, o.ran, o.written) == (False, False, []) and word in o.why, o


def test_the_start_needs_more_than_the_measured_render():
    assert B.START_MIN >= 54 + 15, "3,238 s measured on a busy computer on 2026-12-23, without uploads"
    assert B.LIMIT_MIN > B.START_MIN


def test_the_limit_ends_before_the_run_ceiling(batch, monkeypatch):
    seen = []
    monkeypatch.setattr(B, "LIMIT_MIN", 150.0)
    monkeypatch.setattr(B, "_run", lambda *a: seen.append(a[-1]) or ("stop", {}))
    batch(100.0)
    batch(None)
    assert seen == [100.0 - B.END_MARGIN_MIN, 150.0]


def test_served_target(monkeypatch):
    assert B.served_target() is None, "no backend: a local run serves nobody"
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    assert B.served_target() == R2
    monkeypatch.setenv("AQUEDUCT_BACKEND", "selfhost")
    assert B.served_target() == "selfhost"
    monkeypatch.delenv("AQUEDUCT_BACKEND")
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    assert B.served_target() == "selfhost", "after T0 a forgotten backend variable changes nothing"


# ------------------------------------------------------------------ (d) what disappeared, and the dates
def _gone_file(batch):
    with open(os.path.join(batch.dir, B.GONE), encoding="utf-8") as fh:
        return json.load(fh)


def _baseline(store_dir, known=()):
    with open(os.path.join(store_dir, B.GONE), "w", encoding="utf-8") as fh:
        json.dump({"fingerprint": None, "new": [], "known": list(known)}, fh)


def _census(path, served, ids, absent=0):
    """What tools/r2_object_census.py `list --ids-file` writes."""
    rows = [f"{U.r2_key(s)}\t1\t2026-12-01T00:00:00Z\tetag\t{int(s in ids)}\n" for s in served]
    path.write_text("".join(rows) + f"# total\tpages=1\tobjects={len(rows)}\tbytes=1\n"
                    f"# ids\tgiven={len(ids)}\tlisted={len(ids) - absent}\tabsent={absent}\n", encoding="utf-8")
    return str(path)


def test_the_baseline_holds_the_names_and_refuses_what_it_cannot_prove(tmp_path, capsys):
    store = tmp_path / "store"
    store.mkdir()
    whole = _census(tmp_path / "a.tsv", [CORN, HAY, RYE], {CORN, HAY})
    with pytest.raises(SystemExit, match="look first"):
        B.make_gone_baseline(str(store), whole, 2)
    assert RYE in capsys.readouterr().out, "the names are printed also when the count is another one"
    cut = tmp_path / "cut.tsv"
    cut.write_text("".join(open(whole, encoding="utf-8").readlines()[1:]), encoding="utf-8")
    for bad in (str(cut), _census(tmp_path / "b.tsv", [CORN, RYE], {CORN, HAY}, absent=1),
                _census(tmp_path / "c.tsv", [RYE], set())):
        with pytest.raises(SystemExit, match="not a whole usda listing"):
            B.make_gone_baseline(str(store), bad, 1)
    assert not os.listdir(store)
    assert B.make_gone_baseline(str(store), whole, 1) == [RYE]
    with pytest.raises(SystemExit, match="there already"):
        B.make_gone_baseline(str(store), whole, 1)
    writer_lock.release("usda_writer")


def test_the_census_tool_writes_what_the_baseline_reads(tmp_path):
    from tools import r2_object_census as C

    class S3:
        def list_objects_v2(self, **kw):
            return {"Contents": [{"Key": U.r2_key(s), "Size": 1, "ETag": '"e"', "LastModified": None}
                                 for s in (CORN, RYE)], "IsTruncated": False}
    lines, _summary = C.run_list(S3(), "econ-data", "series/usda%3A", max_ops=5, ids=[CORN])
    (tmp_path / "census.tsv").write_text("".join(lines), encoding="utf-8")
    assert B.make_gone_baseline(str(tmp_path), str(tmp_path / "census.tsv"), 1) == [RYE]
    writer_lock.release("usda_writer")


@pytest.mark.parametrize("state", ["none", "damaged", "listing fails"])
def test_a_count_that_failed_reaches_the_mail(batch, monkeypatch, state):
    from updater import send_digest as sd
    if state == "damaged":
        with open(os.path.join(batch.dir, B.GONE), "w", encoding="utf-8") as fh:
            fh.write("{")
    elif state == "listing fails":
        _baseline(batch.dir)
        monkeypatch.setattr(batch.store, "list_keys", lambda p: 1 / 0)
    o = batch()
    assert o.ok and not o.many_gone and "NOT COUNTED" in o.note, o
    now = dt.datetime(2026, 12, 24, 12, tzinfo=dt.timezone.utc)
    run = {"source_id": "usda", "unit_id": "_all", "status": "ok", "ts_utc": "2026-12-24T02:00:00+00:00",
           "note": f"+5 new rows; csv coverage note: {o.note}"}
    lines = sd.tables_gone_lines([run], {("usda", "_all")}, TABLES_GONE_NOTE, now)
    assert len(lines) == 3 and "NOT COUNTED" in lines[1], lines


def test_a_table_that_left_the_dump_is_new_in_one_dump_and_known_after_it(batch, monkeypatch):
    old, other = "usda:GONE, 1|B|C", "series/usdaX%3Aother.csv"
    _baseline(batch.dir, [old])
    batch.store.served = {U.r2_key(old), other}
    o = batch()
    assert o.ok and o.note.startswith("1 served CSV(s) have no table") and "none is new" in o.note, o
    batch.store.served |= {U.r2_key(RYE)}
    for _ in range(2):                                    # the same dump again: a killed pass must not lose the news
        o = batch()
        assert o.ok and not o.many_gone and TABLES_GONE_NOTE in o.note and RYE in o.note, o
        assert ": 1 new, all in" in o.note and old not in o.note, o.note
    _part(batch.path / "crops" / "part_001.parquet", [("BARLEY", "k5", "YEAR", D1, 1.0)])      # the next dump
    batch.store.served |= {U.r2_key(OATS)}
    o = batch()
    assert ": 1 new, all in" in o.note and OATS in o.note and RYE not in o.note, o.note
    assert _gone_file(batch)["known"] == sorted([old, RYE]) and _gone_file(batch)["new"] == [OATS]
    monkeypatch.setattr(batch.store, "list_keys", lambda p: 1 / 0)
    assert "NOT COUNTED" in batch().note, "a listing that fails is not `none`"
    assert _gone_file(batch)["new"] == [OATS]


def test_too_many_new_ones_stay_new_until_a_person_accepts_them(batch, monkeypatch):
    _baseline(batch.dir)
    monkeypatch.setattr(B, "MANY_GONE", 2)
    batch.store.served = {U.r2_key(RYE), U.r2_key(OATS)}
    assert batch().many_gone
    _part(batch.path / "crops" / "part_001.parquet", [("BARLEY", "k5", "YEAR", D1, 1.0)])
    o = batch()
    assert o.ok and o.many_gone, "a new dump does not hide them"
    with pytest.raises(SystemExit, match="refused"):
        B.accept_gone(batch.dir, 1)
    B.accept_gone(batch.dir, 2)
    writer_lock.release("usda_writer")
    o = batch()
    assert not o.many_gone and "none is new" in o.note, o


def test_the_mail_names_new_gone_tables_for_a_short_time():
    from updater import send_digest as sd
    now = dt.datetime(2026, 12, 24, 12, tzinfo=dt.timezone.utc)
    note = f"+5 new rows; csv coverage note: {TABLES_GONE_NOTE}: 1 new, all in x, some: '{RYE}'"

    def lines(ts, text=note):
        run = {"source_id": "usda", "unit_id": "_all", "status": "ok", "ts_utc": ts, "note": text}
        return sd.tables_gone_lines([run], {("usda", "_all")}, TABLES_GONE_NOTE, now)
    out = lines("2026-12-24T02:00:00+00:00")
    assert out[0] == sd.TABLES_GONE_HEAD and RYE in out[1] and "1 new" in out[1]
    assert lines("2026-12-22T02:00:00+00:00") == [] and lines("2026-12-24T02:00:00+00:00", "+5 new rows") == []


def test_the_dates_of_a_csv_are_kept_before_its_table_counts_as_finished(batch, monkeypatch):
    """PR 396 (core/coverage_dates.py): note() each stored body, book() in this thread before the list grows."""
    import core
    log = []
    fake = types.SimpleNamespace(keeping=lambda: True, note=lambda sid, body: log.append(("note", sid, body)),
                                 book=lambda: log.append(("book", threading.current_thread().name)) or True)
    monkeypatch.setitem(sys.modules, "core.coverage_dates", fake)
    monkeypatch.setattr(core, "coverage_dates", fake, raising=False)
    real = B._append_done
    monkeypatch.setattr(B, "_append_done", lambda d, ids: log.append(("done", sorted(ids))) or real(d, ids))
    assert batch().ok
    assert sorted(x for x in log if x[0] == "note") == [("note", CORN, CORN_CSV), ("note", HAY, HAY_CSV)]
    assert log[-2:] == [("book", threading.current_thread().name), ("done", [CORN, HAY])]
    fake.keeping = lambda: False
    assert B._dates() is None, "before T0 nothing is kept"


def test_after_t0_a_batch_without_a_state_store_ends_before_the_render(batch, monkeypatch):
    from core import coverage_dates
    monkeypatch.setattr(coverage_dates, "active", lambda: True)
    monkeypatch.setattr(coverage_dates, "_store", None)
    monkeypatch.setattr(B, "_command", lambda *a: pytest.fail("a render started"))
    o = batch()
    assert not o.ok and "no state store is bound" in o.why and batch.store.put == {}, o


@pytest.mark.parametrize("answers, ok", [([False, True], True), ([False, False], False)])
def test_a_table_whose_dates_are_not_booked_is_not_finished(batch, monkeypatch, answers, ok):
    """m1. Two segments. The next book() writes the dates of both; without it the tables are rendered again."""
    left, answers = list(answers), list(answers)
    fake = types.SimpleNamespace(note=lambda sid, body: None, book=lambda: left.pop(0))
    monkeypatch.setattr(B, "_dates", lambda: fake)
    monkeypatch.setattr(B, "_command", _child_with(ONE_BY_ONE))
    o = batch()
    assert left == [] and o.ok == ok and sorted(o.written) == ([CORN, HAY] if ok else []), o
    assert ok or "dates of 2 stored table(s) could not be booked" in o.why
    assert (B.read_receipt(batch.dir) is not None) == ok


def test_the_memory_limit_is_read_while_a_segment_uploads(batch, monkeypatch):
    """m3. One slow PUT at a time: the limit passes during the first, so the second does not start."""
    def slow(store, key, body, plain=False):
        monkeypatch.setattr(B, "RSS_LIMIT_GB", -1.0)
        time.sleep(3)
        store.put_atomic(key, body, plain=plain)
        return True
    monkeypatch.setattr(U, "_put_with_retry", slow)
    monkeypatch.setattr(B, "WORKERS", 1)
    o = batch()
    assert not o.ok and "memory" in o.why and o.written == [CORN] and batch.store.order == [U.r2_key(CORN)], o


# ------------------------------------------------------------------ (e) the fetcher through the real run_once
@pytest.fixture
def through(env, orch, monkeypatch, child_limit):                               # noqa: F811
    """The real ingest, the real fetcher, the real child and the real CSV phase. The backend variable stays unset (r2
    would make the fetcher's store listing call the network); test_served_target covers the variable."""
    F, upstream, listing = _fetcher_rig(env, monkeypatch)
    s = Store()
    monkeypatch.setattr(B, "served_target", lambda: R2)
    monkeypatch.setattr(blob, "csv_store", lambda bucket=None, pool=None: s)
    monkeypatch.setattr(B, "LIMIT_MIN", 1.0)
    monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", "local")
    monkeypatch.setattr(orchestrate, "_derive_changed_csvs", REAL_CSV_PHASE)
    monkeypatch.setattr(orchestrate, "_resolve_blob", lambda *a, **k: pytest.fail("a per-id usda derive"))
    from updater import config
    from updater.state import StateStore

    def state(fn):
        st = StateStore(config.STATE_DB)
        try:
            return fn(st)
        finally:
            st.close()

    def run():
        _res, row = orch("usda:previous")
        return (*row, {r["series_id"]: r["last_error"] for r in state(lambda st: st.csv_retries("usda"))},
                state(lambda st: st.series_cursors("usda")))
    run.state, run.F, run.upstream, run.listing, run.env, run.store = state, F, upstream, listing, env, s
    run.error = lambda: state(lambda st: st.get_unit("usda", "_all"))["last_error"]
    return run


def test_a_finished_batch_seals_the_vintage_and_pays_the_queue(through):
    old = "usda:SURVEY|STATE|NOT IN THIS DUMP"
    status, stored, queue, cursors = through()
    assert (status, stored, queue) == ("ok", through.F._vintage_of(through.listing), {}), through.error()
    ids = {f"usda:{k}" for k in cursors}
    assert ids and {U.r2_key(s) for s in ids} == set(through.store.put), "a cursor for each stored table, no other"
    # rows of an earlier pass: those of stored tables leave, the one with no table stands
    through.state(lambda st: st.enqueue_csv_retry("usda", [*ids, old], "derive budget spent"))
    status, _stored, queue, _c = through()
    assert status == "ok" and set(queue) == {old}


def test_each_table_that_is_owed_is_booked_and_the_next_pass_pays_it(through, monkeypatch):
    """M2: which tables are old is in the state, per table, and their freshness does not move."""
    from jobs import ingest_usda as J
    from test_usda_atomic_reingest import V1
    status, _v, _q, cursors = through()
    every, bad = sorted(cursors), sorted(cursors)[0]
    through.state(lambda st: (st.db.execute("DELETE FROM series_cursor"), st.db.commit()))
    for s in list(J.SECTOR_FILES):
        through.listing[s] = _entry(write_dump(through.upstream, s, "20261223", V1), "20261223")
    real = U._put_with_retry
    monkeypatch.setattr(U, "_put_with_retry",
                        lambda s, k, b, plain=False: k != U.r2_key(f"usda:{bad}") and real(s, k, b, plain))
    status, stored, queue, cursors = through()
    assert (status, stored) == ("partial", "usda:previous") and "csv_batch (1 tables owed" in through.error()
    assert list(queue) == [f"usda:{bad}"] and "PUT" in queue[f"usda:{bad}"]
    assert sorted(cursors) == every[1:], "no cursor for the table whose CSV is old"

    monkeypatch.setattr(U, "_put_with_retry", real)
    monkeypatch.setattr(J, "_build_cube", lambda *a, **k: pytest.fail("the cubes were built already"))
    through.store.order.clear()
    status, stored, queue, cursors = through()
    assert (status, stored, queue) == ("ok", through.F._vintage_of(through.listing), {}), through.error()
    assert sorted(cursors) == every and through.store.order == [U.r2_key(f"usda:{bad}")]


@pytest.mark.parametrize("how", ["no time", "an error"])
def test_a_batch_that_did_not_run_owes_every_table(through, monkeypatch, how):
    if how == "no time":
        monkeypatch.setattr(orchestrate, "_remaining_run_min", lambda: 12.0)
    else:
        def boom(*a):
            raise PermissionError("planted")
        monkeypatch.setattr(B, "_run", boom)
    status, stored, queue, cursors = through()
    assert (status, stored, cursors) == ("partial", "usda:previous", {}), "a recorded partial, not transient_fail"
    assert queue and set(queue) == {f"usda:{k}" for k in through.F._table_dates(through.env.out)}
    assert all(("12 min remain" if how == "no time" else "PermissionError: planted") in w for w in queue.values())
    assert through.store.put == {}


def test_one_failed_download_still_renders_what_changed(through):
    """crops cannot be downloaded, demographics is new and published: its CSVs must follow it in this pass."""
    through()
    through.listing["demographics"] = _entry(write_dump(through.upstream, "demographics", "20261223", V2), "20261223")
    through.listing["crops"] = ("qs.crops_20261223.txt.gz", "20261223", "https://x/qs.crops_20261223.txt.gz")
    through.store.order.clear()
    status, stored, queue, _c = through()
    assert (status, stored, queue) == ("partial", "usda:previous", {}), through.error()
    assert through.store.order and B.is_current(through.env.out, R2)


@pytest.mark.parametrize("limit, want", [(2, "ok"), (1, "partial")])
def test_a_disappeared_table_is_on_the_unit_and_many_make_it_partial(through, monkeypatch, capsys, limit, want):
    os.makedirs(through.env.out, exist_ok=True)
    _baseline(through.env.out)
    monkeypatch.setattr(B, "MANY_GONE", limit)
    through.store.served = {U.r2_key(RYE)}
    status, stored, queue, _c = through()
    assert status == want and queue == {}, through.error()
    assert stored == (through.F._vintage_of(through.listing) if want == "ok" else "usda:previous")
    assert f"csv coverage note: {TABLES_GONE_NOTE}: 1 new" in through.error() and RYE in through.error()
    assert ("csv_tables_gone" in through.error()) == (want == "partial")
    run_note = through.state(lambda st: st.db.execute(
        "SELECT note FROM runs WHERE source_id='usda' ORDER BY id DESC").fetchone()[0])
    assert TABLES_GONE_NOTE in run_note, "the mail reads the runs row"
    steps = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("[orchestrator] STEP usda/_all ")]
    for word in ("download crops", "ingest crops", "publish part 1 of", "read the last date", "csv batch starts",
                 "csv batch part 1:"):
        assert any(word in s for s in steps), f"no step line for the watchdog: {word}"


@pytest.fixture
def queue(tmp_path):
    """CORN, OATS and RYE are queued since August, as _batch_rows sees them before the batch."""
    from updater.state import StateStore
    st = StateStore(str(tmp_path / "state.db"))
    st.enqueue_csv_retry("usda", [CORN, OATS, RYE], "old")
    st.db.execute("UPDATE csv_retry_queue SET enqueued_utc='2026-08-23T00:00:00+00:00'")
    st.db.commit()
    unit = types.SimpleNamespace(source_id="usda", key="usda/_all")
    before = orchestrate._batch_rows(unit, st)
    assert set(before) == {CORN, OATS, RYE}
    assert orchestrate._batch_rows(types.SimpleNamespace(source_id="bls", key="bls/_all"), st) == {}

    def settle(written, owed=None):
        res = types.SimpleNamespace(csv_batch={"written": written, "owed": owed or {}})
        orchestrate._settle_csv_batch(unit, res, st, before)
        return {r["series_id"]: (r["enqueued_utc"][:10], r["last_error"]) for r in st.csv_retries("usda")}
    settle.st = st
    yield settle
    st.close()


def test_the_settlement_pays_and_books_and_names_what_nobody_can_pay(queue, capsys):
    rows = queue([CORN], {OATS: "new", HAY: "why"})
    assert set(rows) == {OATS, HAY, RYE} and rows[HAY][1] == "why"
    assert rows[OATS] == ("2026-08-23", "old"), "a debt keeps its age"
    assert f"1 queued id(s) were not seen in this dump and stand (first: {RYE})" in capsys.readouterr().out
    unit = types.SimpleNamespace(source_id="usda", key="usda/_all")
    orchestrate._settle_csv_batch(unit, types.SimpleNamespace(csv_batch=None), queue.st, {})
    assert len(queue.st.csv_retries("usda")) == 3


def test_a_row_booked_during_the_batch_stands(queue):
    queue.st.enqueue_csv_retry("usda", [HAY], "booked during the batch")
    assert set(queue([CORN, HAY, OATS, RYE])) == {HAY}


def test_a_second_booking_during_the_batch_stands_although_it_keeps_the_first_time(queue):
    """PR 384: a row that is booked again keeps its first enqueued_utc; only `attempts` moves."""
    queue.st.db.execute("UPDATE csv_retry_queue SET attempts=attempts+1 WHERE series_id=?", (CORN,))
    queue.st.db.commit()
    assert set(queue([CORN, OATS, RYE])) == {CORN}
