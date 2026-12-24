"""Bounded-memory merge for giant flows — the updater-daily kills of 2026-09-13 and 2026-09-14.

WHAT BROKE. updater-daily 34780466566 and 34841580535 were destroyed inside eurostat's flows
26-50 ("The runner has received a shutdown signal"; the first run's last two [mem] samples read
used=15737MB avail=252MB and used=15732MB avail=257MB). The flow is demo_r_mweek3:
merge.merge_and_write materialises its whole stored parquet (83,287,439 rows) to merge a
1,656,986-row tail. Reproduced on the desktop under Python 3.11 / pyarrow 25.0.1: 21,057 MB
peak RSS uncapped, ArrowMemoryError under a 14,000 MB and a 16,000 MB cap. Nothing was saved,
so every run re-selected the same flows and died at the same one.

WHAT THESE TESTS PIN — every one of them fails on the pre-fix code:
  1. eurostat's production wiring (eurostat.update -> _giant.run_giant) merges a large stored
     flow with BOUNDED memory: a child process, peak RSS measured. The in-memory merge of the
     same inputs grows far past the bound.
  2. merge_and_write_bounded writes exactly what merge_and_write writes — rows, order, keep-last
     winner, changed-key report and return values — on randomized inputs with duplicates in both
     inputs, an UNSORTED stored file, null keys/dates/values, NaN, revisions, new keys and key
     runs that straddle stream chunks, for date32 and string obs_date.
  3. Its refusals leave the published object untouched and leave no temp or spill files.
  4. Under AQUEDUCT_BACKEND=r2 it reads and publishes THROUGH blob, never the local path (R36).
  5. run_giant's defaults stay on merge_and_write, so its other callers are unchanged.
  6. A sweep that is killed mid-loop keeps its checkpointed per-flow state (eurostat opts in).
  7. eurostat's row ceiling also applies to a PLAIN (non-gzip) body.
Hermetic: tmp dirs, the local backend (a fake R2 client for 4), no network.
"""
import datetime as dt
import io
import json
import math
import os
import random
import subprocess
import sys
import textwrap

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater import blob, merge  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import _giant, eurostat  # noqa: E402

# Thresholds that send EVERY input down the external-sort path, however small.
FORCE_BOUNDED = dict(in_memory_max_bytes=-1, in_memory_max_new_rows=-1)
EPOCH = dt.date(1970, 1, 1)


@pytest.fixture(autouse=True)
def _hermetic(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.delenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", raising=False)
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "_spill"))


def _tbl(rows, date_kind="date32"):
    """rows: (series_key, day-number or None, value). date_kind: date32 or string obs_date."""
    if date_kind == "date32":
        dates = pa.array([r[1] for r in rows], pa.int32()).cast(pa.date32())
    else:
        dates = pa.array([None if r[1] is None else f"2024-{r[1] % 12 + 1:02d}-{r[1] % 28 + 1:02d}"
                          for r in rows], pa.string())
    return pa.table({"series_key": pa.array([r[0] for r in rows], pa.string()),
                     "obs_date": dates,
                     "value": pa.array([r[2] for r in rows], pa.float64())})


def _rows(path):
    t = pq.read_table(path)
    out = []
    for r in t.to_pylist():
        v = r["value"]
        out.append((r["series_key"], r["obs_date"],
                    "NaN" if isinstance(v, float) and math.isnan(v) else v))
    return out


def _random_case(seed):
    rng = random.Random(seed)
    keys = [f"freq=M:geo=G{i:02d}" for i in range(7)] + [None]
    days = list(range(19000, 19012)) + [None]

    def val():
        r = rng.random()
        if r < 0.08:
            return None
        if r < 0.14:
            return float("nan")
        return float(rng.randrange(5))          # few values -> real idempotent re-fetches

    existing = [(rng.choice(keys), rng.choice(days), val()) for _ in range(rng.randrange(0, 150))]
    new = []
    for _ in range(rng.randrange(0, 80)):
        if existing and rng.random() < 0.5:
            k, d, v = rng.choice(existing)
            new.append((k, d, v if rng.random() < 0.5 else val()))
        else:
            new.append((rng.choice(keys), rng.choice(days), val()))
    if new and rng.random() < 0.5:
        new.append(new[0])                      # a duplicate INSIDE the new rows
    return existing, new


# ---- 2. equivalence -------------------------------------------------------------------------

@pytest.mark.parametrize("date_kind", ["date32", "string"])
@pytest.mark.parametrize("seed", range(30))
def test_bounded_merge_writes_exactly_what_the_in_memory_merge_writes(tmp_path, seed, date_kind):
    existing, new = _random_case(seed)
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    if existing:
        for p in (a, b):
            # written in raw random order with tiny row groups: an UNSORTED stored file whose
            # duplicate runs straddle both row groups and (batch_rows=3) stream chunks
            pq.write_table(_tbl(existing, date_kind), p, row_group_size=5)
    new_t = _tbl(new, date_kind)
    try:
        want = merge.merge_and_write(str(a), new_t, report_changed_keys=True)
    except DefinitiveError as e:
        with pytest.raises(DefinitiveError, match=str(e).split(" ")[0]):
            merge.merge_and_write_bounded(str(b), new_t, report_changed_keys=True, batch_rows=3,
                                          **FORCE_BOUNDED)
        return
    got = merge.merge_and_write_bounded(str(b), new_t, report_changed_keys=True, batch_rows=3,
                                        **FORCE_BOUNDED)
    assert got == want
    assert _rows(b) == _rows(a)


@pytest.mark.parametrize("force", [True, False], ids=["external-sort", "small-path"])
@pytest.mark.parametrize("date_kind", ["date32", "string"])
@pytest.mark.parametrize("seed", range(30))
def test_new_rows_from_a_file_write_exactly_what_the_table_form_writes(tmp_path, seed, date_kind,
                                                                       force):
    """new_path= (statcan's whole-table refresh) is the SAME merge as new_table=: same rows, same
    order, same return value and changed-key report, same refusals. The new file is written with
    tiny row groups so file_row_number crosses row groups, and it is left in place afterwards."""
    existing, new = _random_case(seed)
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    if existing:
        for p in (a, b):
            pq.write_table(_tbl(existing, date_kind), p, row_group_size=5)
    new_t = _tbl(new, date_kind)
    newf = tmp_path / "new_rows.parquet"
    pq.write_table(new_t, newf, row_group_size=4)
    kw = dict(report_changed_keys=True, batch_rows=3, **(FORCE_BOUNDED if force else {}))
    try:
        want = merge.merge_and_write_bounded(str(a), new_t, **kw)
    except DefinitiveError as e:
        with pytest.raises(DefinitiveError, match=str(e).split(" ")[0]):
            merge.merge_and_write_bounded(str(b), new_path=str(newf), **kw)
        assert newf.exists()
        return
    got = merge.merge_and_write_bounded(str(b), new_path=str(newf), **kw)
    assert got == want
    assert _rows(b) == _rows(a)
    assert pq.read_schema(b) == pq.read_schema(a)
    assert newf.exists(), "the caller's new-rows file must not be consumed"


def test_a_stored_copy_the_caller_holds_is_used_and_left_alone(tmp_path, monkeypatch):
    """statcan already downloaded the stored cube for its key gate; the merge must not fetch it a
    second time, must write the same rows as without it, and must not delete the caller's file."""
    existing, new = _random_case(3)
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    for p in (a, b):
        pq.write_table(_tbl(existing), p, row_group_size=5)
    held = tmp_path / "held_copy.parquet"
    pq.write_table(_tbl(existing), held, row_group_size=5)
    want = merge.merge_and_write_bounded(str(a), _tbl(new), report_changed_keys=True, batch_rows=3,
                                         min_ratio=0.0, **FORCE_BOUNDED)
    calls = []
    real = blob.local_copy
    monkeypatch.setattr(blob, "local_copy", lambda p: calls.append(p) or real(p))
    got = merge.merge_and_write_bounded(str(b), _tbl(new), report_changed_keys=True, batch_rows=3,
                                        min_ratio=0.0, stored_copy=str(held), **FORCE_BOUNDED)
    assert got == want and _rows(b) == _rows(a)
    assert calls == [], "the stored object was fetched again"
    assert held.exists(), "the caller's copy was deleted"


def test_new_table_and_new_path_are_exclusive(tmp_path):
    p = tmp_path / "x.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)]), p)
    with pytest.raises(ValueError, match="exactly one"):
        merge.merge_and_write_bounded(str(tmp_path / "o.parquet"))
    with pytest.raises(ValueError, match="exactly one"):
        merge.merge_and_write_bounded(str(tmp_path / "o.parquet"), _tbl([("A", 19000, 1.0)]),
                                      new_path=str(p))


def test_new_path_report_cap_is_judged_before_any_io(tmp_path):
    p = tmp_path / "n.parquet"
    pq.write_table(_tbl([("A", 19000 + i, 1.0) for i in range(5)]), p)
    out = tmp_path / "o.parquet"
    with pytest.raises(ValueError, match="report_changed_keys refused"):
        merge.merge_and_write_bounded(str(out), new_path=str(p), report_changed_keys=True,
                                      changed_keys_cap=4)
    assert not out.exists()


def test_a_long_duplicate_run_across_many_chunks_keeps_the_last_row(tmp_path):
    existing = [("A", 19000, float(i)) for i in range(20)] + [("B", 19000, 7.0)]
    new = [("A", 19000, 5.0), ("C", 19001, 1.0)]
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    for p in (a, b):
        pq.write_table(_tbl(existing), p, row_group_size=4)
    want = merge.merge_and_write(str(a), _tbl(new), min_ratio=0.0, report_changed_keys=True)
    got = merge.merge_and_write_bounded(str(b), _tbl(new), min_ratio=0.0,
                                        report_changed_keys=True, batch_rows=3, **FORCE_BOUNDED)
    assert got == want
    assert _rows(b) == _rows(a) == [("A", EPOCH + dt.timedelta(19000), 5.0),
                                    ("B", EPOCH + dt.timedelta(19000), 7.0),
                                    ("C", EPOCH + dt.timedelta(19001), 1.0)]


def test_small_inputs_are_handed_to_merge_and_write_unchanged(tmp_path, monkeypatch):
    p = tmp_path / "s.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)]), p)
    seen = []
    real = merge.merge_and_write
    monkeypatch.setattr(merge, "merge_and_write", lambda *a, **k: seen.append(k) or real(*a, **k))
    merge.merge_and_write_bounded(str(p), _tbl([("A", 19001, 2.0)]))
    assert len(seen) == 1 and seen[0]["mode"] == "merge"


# ---- 3. refusals ----------------------------------------------------------------------------

def test_refusals_leave_the_published_object_untouched_and_nothing_behind(tmp_path):
    shrink = tmp_path / "shrink.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)] * 50 + [("B", 19000, 2.0)]), shrink)
    before = shrink.read_bytes()
    with pytest.raises(DefinitiveError, match="refusing shrink"):
        merge.merge_and_write_bounded(str(shrink), _tbl([("C", 19001, 3.0)]), **FORCE_BOUNDED)
    assert shrink.read_bytes() == before

    drop = tmp_path / "drop.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)]).append_column("flag", pa.array(["e"])), drop)
    before = drop.read_bytes()
    with pytest.raises(DefinitiveError, match="missing column"):
        merge.merge_and_write_bounded(str(drop), _tbl([("A", 19001, 3.0)]), **FORCE_BOUNDED)
    assert drop.read_bytes() == before

    empty = tmp_path / "empty.parquet"
    with pytest.raises(DefinitiveError, match="0 rows"):
        merge.merge_and_write_bounded(str(empty), _tbl([]), **FORCE_BOUNDED)
    assert not empty.exists()

    with pytest.raises(ValueError, match="report_changed_keys refused"):
        merge.merge_and_write_bounded(str(tmp_path / "cap.parquet"), _tbl([("A", 19000, 1.0)] * 3),
                                      report_changed_keys=True, changed_keys_cap=2,
                                      **FORCE_BOUNDED)

    left = sorted(os.listdir(tmp_path))
    assert left == ["_spill", "drop.parquet", "shrink.parquet"], left
    assert os.listdir(tmp_path / "_spill") == []


# ---- 4. R2 routing --------------------------------------------------------------------------

class _FakeR2:
    """Just the R2Blob surface the bounded merge touches, over a dict."""
    bucket = "econ-data"

    def __init__(self):
        self.objects, self.puts, self.downloads = {}, [], []
        self.client = self

    def size(self, key):
        return len(self.objects[key]) if key in self.objects else None

    def exists(self, key):
        return key in self.objects

    def get(self, key):
        return self.objects.get(key)

    def get_range(self, key, byte_range, *, if_match=None):   # blob footer reads (ranged GETs)
        from updater.blob import bytes_range
        data = self.get(key)
        return None if data is None else bytes_range(data, byte_range)

    def download_file(self, bucket, key, dst):
        from botocore.exceptions import ClientError
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        with open(dst, "wb") as fh:
            fh.write(self.objects[key])
        self.downloads.append(key)

    def put_atomic(self, key, data):
        self.objects[key] = bytes(data)
        self.puts.append(key)

    def put_file(self, key, path):
        with open(path, "rb") as fh:
            self.objects[key] = fh.read()
        self.puts.append(key)


def test_under_r2_the_stored_object_is_read_and_published_through_blob(tmp_path, monkeypatch):
    existing = [("A", 19000 + i, float(i)) for i in range(40)]
    new = [("A", 19039, 99.0), ("B", 19000, 1.0)]
    ref = tmp_path / "ref.parquet"
    pq.write_table(_tbl(existing), ref)
    want = merge.merge_and_write(str(ref), _tbl(new), report_changed_keys=True)

    fake = _FakeR2()
    buf = io.BytesIO()
    pq.write_table(_tbl(existing), buf)
    key = "clean_full/eurostat/ZZ.parquet"
    fake.objects[key] = buf.getvalue()
    monkeypatch.setattr(blob, "_r2_routed", lambda: fake)
    store = tmp_path / "data" / "clean_full" / "eurostat"
    out = store / "ZZ.parquet"                  # absent locally: only R2 holds the stored rows
    got = merge.merge_and_write_bounded(str(out), _tbl(new), report_changed_keys=True,
                                        **FORCE_BOUNDED)
    assert got == want
    assert fake.downloads == [key] and fake.puts == [key]
    published = tmp_path / "published.parquet"
    published.write_bytes(fake.objects[key])
    assert _rows(published) == _rows(ref)
    assert [f for f in os.listdir(store) if f != "ZZ.parquet"] == []   # no .src/.tmp residue


# ---- 5. run_giant defaults ------------------------------------------------------------------

class _Unit:
    def __init__(self, d):
        self.out_paths = [d]


def _giant_run(tmp_path, monkeypatch, **kw):
    monkeypatch.setattr(_giant.time, "sleep", lambda *_a, **_k: None)
    cat = {"aa": {"vintage": "v1", "filename": "AA.parquet"},
           "bb": {"vintage": "v1", "filename": "BB.parquet"}}
    return _giant.run_giant(_Unit(str(tmp_path)), source="zzgiant", fetch_catalog=lambda: cat,
                            fetch_flow=lambda fid, meta, since, s: (_tbl([(fid, 19000, 1.0)]), "ok"),
                            csv_accept="text/csv", rate=0, timeout=1, **kw)


def test_run_giant_uses_the_bounded_merge_only_when_asked(tmp_path, monkeypatch):
    real = merge.merge_and_write_bounded
    calls = []

    def boom(*_a, **_k):
        raise AssertionError("bounded merge used without opt-in")

    monkeypatch.setattr(merge, "merge_and_write_bounded", boom)
    assert _giant_run(tmp_path / "plain", monkeypatch).status == "ok"
    assert _giant_run(tmp_path / "plain_rep", monkeypatch, report_changed_flows=True).status == "ok"

    monkeypatch.setattr(merge, "merge_and_write_bounded",
                        lambda *a, **k: calls.append(1) or real(*a, **k))
    assert _giant_run(tmp_path / "bounded", monkeypatch, bounded_merge=True, checkpoint_every=10,
                      report_changed_flows=True).status == "ok"
    assert len(calls) == 2


# ---- 6. checkpoint --------------------------------------------------------------------------

class _Killed(BaseException):
    """Stands in for what ends a sweep without passing through `except Exception`: the runner's
    kill, the orchestrator's SIGALRM UnitTimeout escaping, a job timeout."""


def test_a_sweep_killed_mid_loop_keeps_its_checkpointed_progress(tmp_path, monkeypatch):
    monkeypatch.setattr(_giant.time, "sleep", lambda *_a, **_k: None)
    flows = [f"zz{i:02d}" for i in range(25)]
    cat = {f: {"vintage": "v1", "filename": f.upper() + ".parquet"} for f in flows}

    def fetch_flow(fid, meta, since, session):
        if fid == "zz22":
            raise _Killed("runner shutdown signal")
        return _tbl([("k", 19000, 1.0)]), "ok"

    monkeypatch.setattr(eurostat, "fetch_catalog", lambda: cat)
    monkeypatch.setattr(eurostat, "_require_rekeyed", lambda: None)
    monkeypatch.setattr(eurostat, "fetch_flow", fetch_flow)
    with pytest.raises(_Killed):
        eurostat.update(_Unit(str(tmp_path)), None)
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    done = {f for f, s in state.items() if s.get("status") == "ok"}
    assert set(flows[:20]) <= done and "zz22" not in done


class UnitTimeout(Exception):
    """Same NAME and base as updater/orchestrate.py's SIGALRM exception, which _giant matches
    by class name."""


def _eurostat_sweep(tmp_path, monkeypatch, fetch_flow, n=25):
    monkeypatch.setattr(_giant.time, "sleep", lambda *_a, **_k: None)
    flows = [f"zz{i:02d}" for i in range(n)]
    cat = {f: {"vintage": "v1", "filename": f.upper() + ".parquet"} for f in flows}
    monkeypatch.setattr(eurostat, "fetch_catalog", lambda: cat)
    monkeypatch.setattr(eurostat, "_require_rekeyed", lambda: None)
    monkeypatch.setattr(eurostat, "fetch_flow", fetch_flow)
    return flows


def _stopped_at_the_limit(res, changed, at):
    """The sweep ended AT the hard limit and handed its changed flows over. With a changed set in
    hand run_giant returns transient_fail with it (tests/test_giant_hard_limit_hands_over.py); these
    tests held a raised limit before that change. What they are about - the sweep ends, and what
    is done is saved - is asserted by each test as before."""
    assert res.status == "transient_fail", (res.status, res.error)
    assert f"hard limit reached in flow {at}" in (res.error or ""), res.error
    assert sorted(res.changed_keys) == sorted(changed)


def test_a_unit_timeout_ends_the_sweep_after_saving_what_is_done(tmp_path, monkeypatch):
    def fetch_flow(fid, meta, since, session):
        if fid == "zz13":
            raise UnitTimeout("unit exceeded 45 min (SIGALRM)")
        return _tbl([("k", 19000, 1.0)]), "ok"

    flows = _eurostat_sweep(tmp_path, monkeypatch, fetch_flow)
    _stopped_at_the_limit(eurostat.update(_Unit(str(tmp_path)), None), flows[:13], "14 of 25 (UnitTimeout)")
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    done = {f for f, s in state.items() if s.get("status") == "ok"}
    assert done == set(flows[:13]), sorted(done)       # every finished flow, none after


def test_an_unexpected_merge_error_fails_one_flow_not_the_sweep(tmp_path, monkeypatch):
    flows = _eurostat_sweep(tmp_path, monkeypatch,
                            lambda fid, meta, since, s: (_tbl([("k", 19000, 1.0)]), "ok"), n=6)
    real = merge.merge_and_write_bounded

    def flaky(out_path, table, **kw):
        if out_path.endswith("ZZ03.parquet"):
            raise RuntimeError("botocore: connection reset during download_file")
        return real(out_path, table, **kw)

    monkeypatch.setattr(merge, "merge_and_write_bounded", flaky)
    res = eurostat.update(_Unit(str(tmp_path)), None)
    assert res.status == "partial" and "zz03" in (res.error or ""), (res.status, res.error)
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    assert state["zz03"]["status"] == "transient_fail"
    assert all(state[f]["status"] == "ok" for f in flows if f != "zz03")


def test_duckdb_reporting_the_timeout_as_query_interrupted_still_ends_the_sweep(tmp_path,
                                                                               monkeypatch):
    """The review's round-2 blocker. The orchestrator's alarm handler raises UnitTimeout, but
    when it fires inside a DuckDB query DuckDB hands back RuntimeError('Query interrupted'),
    and a catch-all that trusts the exception TYPE books it as one failed flow while the
    one-shot timer is already spent. The sweep must end regardless of which exception
    surfaces. POSIX drives the orchestrator's real SIGALRM handler; Windows (no setitimer)
    mirrors it with interrupt_main.

    The alarm must arrive WHILE a query runs. A timer started before a real merge did not ensure
    that: on a fast machine the merge had published first, and then the sweep correctly returns
    its changed flow and raises nothing. So the merge's own SELECT is replaced by a query that
    cannot end by itself, and the alarm is armed just before it."""
    import signal
    import threading
    import _thread
    import duckdb
    from updater import orchestrate

    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_FIRED", False)
    stored = tmp_path / "BIG.parquet"
    pq.write_table(_tbl([("freq=W:geo=REG0000000", 19000, 1.0)]), stored)
    before = stored.read_bytes()
    fetched = []

    def fetch_flow(fid, meta, since, session):
        fetched.append(fid)
        return _tbl([("freq=W:geo=REG0000000", 19000 + 50 * 7, 1.0)]), "ok"

    flows = ["big", "s1", "s2"]
    cat = {f: {"vintage": "v1", "filename": f.upper() + ".parquet"} for f in flows}
    monkeypatch.setattr(_giant.time, "sleep", lambda *_a, **_k: None)
    monkeypatch.setattr(eurostat, "fetch_catalog", lambda: cat)
    monkeypatch.setattr(eurostat, "_require_rekeyed", lambda: None)
    monkeypatch.setattr(eurostat, "fetch_flow", fetch_flow)
    real_merge = merge.merge_and_write_bounded
    monkeypatch.setattr(merge, "merge_and_write_bounded",
                        lambda out_path, table, **kw: real_merge(out_path, table, **{**kw, **FORCE_BOUNDED}))
    posix = hasattr(signal, "setitimer")
    timers = []
    ended = []                      # per endless query: was the alarm's flag set when it stopped?
    lost = threading.Event()        # the safety limit stopped it, not the alarm
    order = []                      # what the merge does with the connection after the alarm

    def _later(seconds, fn, *args):
        t = threading.Timer(seconds, fn, args)
        t.daemon = True
        timers.append(t)
        t.start()

    def _arm():
        if posix:
            signal.setitimer(signal.ITIMER_REAL, 0.3)     # re-aim the armed deadline's timer
            return

        def _fire(signum, frame):                         # mirrors orchestrate._unit_deadline
            orchestrate.UNIT_TIMEOUT_FIRED = True
            raise orchestrate.UnitTimeout("zz/_all exceeded its hard limit")
        signal.signal(signal.SIGINT, _fire)
        _later(0.3, _thread.interrupt_main, signal.SIGINT)

    class _Con:
        """The merge's connection; only its SELECT is replaced."""

        def __init__(self, con):
            self._con = con

        def __getattr__(self, name):
            return getattr(self._con, name)

        def execute(self, sql, *args):
            if not sql.startswith("SELECT * FROM ("):
                return self._con.execute(sql, *args)

            def _give_up():
                lost.set()
                self._con.interrupt()

            _later(60.0, _give_up)                        # a lost alarm fails the test, it does not hang it
            try:
                _arm()
                self._con.execute("SELECT sum(range % 7) FROM range(9000000000000000000)").fetchall()
            finally:
                # read here: _unit_deadline clears the flag when it exits
                ended.append(orchestrate.UNIT_TIMEOUT_FIRED)
            raise AssertionError("the endless query ended by itself")

        def interrupt(self):
            order.append("interrupt")
            self._con.interrupt()

        def close(self):
            order.append("close")
            self._con.interrupt()                         # a merge that forgets it fails below; it does not hang here
            self._con.close()

    real_connect = duckdb.connect
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: _Con(real_connect(*a, **k)))
    try:
        with pytest.raises((orchestrate.UnitTimeout, RuntimeError)):
            if posix:
                with orchestrate._unit_deadline("zz/_all", 10.0):
                    eurostat.update(_Unit(str(tmp_path)), None)
            else:
                eurostat.update(_Unit(str(tmp_path)), None)
    finally:
        for t in timers:
            t.cancel()
        if not posix:
            signal.signal(signal.SIGINT, signal.default_int_handler)
    assert not lost.is_set(), "the alarm did not stop the query; the safety limit did"
    assert ended == [True], f"the alarm must fire inside the merge's query, once: {ended}"
    assert order == ["interrupt", "close"], "close() alone waits for the threads of a query that never ends"
    assert fetched == ["big"], f"the sweep ran on after the timeout: {fetched}"
    assert stored.read_bytes() == before, "the interrupted merge changed the stored file"


def test_a_timeout_in_the_footer_read_ends_the_sweep_after_saving(tmp_path, monkeypatch):
    flows = _eurostat_sweep(tmp_path, monkeypatch,
                            lambda fid, meta, since, s: (_tbl([("k", 19100, 1.0)]), "ok"), n=12)
    for f in flows:
        pq.write_table(_tbl([("k", 19000, 1.0)]), tmp_path / (f.upper() + ".parquet"))
    real = blob.read_metadata

    def read_metadata(path):
        if path.endswith("ZZ07.parquet"):
            raise UnitTimeout("alarm during the footer GET")
        return real(path)

    monkeypatch.setattr(blob, "read_metadata", read_metadata)
    _stopped_at_the_limit(eurostat.update(_Unit(str(tmp_path)), None), flows[:7], "8 of 12 (UnitTimeout)")
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    assert {f for f, s in state.items() if s.get("status") == "ok"} == set(flows[:7])


def test_a_timeout_during_the_rate_sleep_ends_the_sweep_after_saving(tmp_path, monkeypatch):
    flows = _eurostat_sweep(tmp_path, monkeypatch,
                            lambda fid, meta, since, s: (_tbl([("k", 19000, 1.0)]), "ok"))
    calls = []

    def sleep(*_a, **_k):
        calls.append(1)
        if len(calls) == 15:                 # the pause after flow zz14 has been recorded
            raise UnitTimeout("alarm during the per-flow pause")

    monkeypatch.setattr(_giant.time, "sleep", sleep)
    _stopped_at_the_limit(eurostat.update(_Unit(str(tmp_path)), None), flows[:15], "15 of 25 (UnitTimeout)")
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    assert {f for f, s in state.items() if s.get("status") == "ok"} == set(flows[:15])


def test_a_lone_carriage_return_is_refused_not_silently_dropped(monkeypatch):
    head = "DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE\n"
    rows = [f"ESTAT:ZZ(1.0),01/01/26 11:00:00,A,G{i},2024,{i}\n" for i in range(4)]
    lf = (head + "".join(rows)).encode()
    keys, _d, _v = eurostat._parse_csv(lf)
    assert len(keys) == 4
    crlf = lf.replace(b"\n", b"\r\n")
    assert eurostat._parse_csv(crlf)[0] == keys                     # CRLF: same rows
    lone = (head + rows[0] + rows[1].replace(",G1,", ",G\r1,") + rows[2] + rows[3]).encode()
    with pytest.raises(eurostat.csv.Error):
        eurostat._parse_csv(lone)                                   # was: 3 of 4, silently
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 2)
    with pytest.raises(eurostat.csv.Error):
        eurostat._parse_csv(lf.replace(b"\n", b"\r"))               # CR-only: no LF to count


# ---- 8. timeout and disk guards (DeepSeek advisory review, 2026-09-15) --------------------

def test_bounded_merge_without_checkpointing_is_refused(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="checkpoint_every"):
        _giant_run(tmp_path / "nockpt", monkeypatch, bounded_merge=True)


@pytest.mark.parametrize("where", ["fetch_transient", "fetch_definitive", "merge_guard"])
def test_an_error_raised_after_the_unit_alarm_fired_ends_the_sweep(tmp_path, monkeypatch, where):
    """The alarm handler sets UNIT_TIMEOUT_FIRED, but what surfaces can be any error type: a
    TransientError from the fetch's HTTP layer, a DefinitiveError from the bounded merge's spill.
    Booking it as one flow's failure let the sweep run on past the hard limit."""
    from updater import orchestrate
    from updater.errors import TransientError
    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_FIRED", False)
    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_ANSWERED", False)
    fetched = []

    def fetch_flow(fid, meta, since, session):
        fetched.append(fid)
        if fid == "zz03" and where.startswith("fetch"):
            orchestrate.UNIT_TIMEOUT_FIRED = True
            raise (TransientError if where == "fetch_transient" else DefinitiveError)("after the alarm")
        return _tbl([("k", 19000, 1.0)]), "ok"

    flows = _eurostat_sweep(tmp_path, monkeypatch, fetch_flow, n=8)
    if where == "merge_guard":
        real = merge.merge_and_write_bounded

        def merge_after_alarm(out_path, table, **kw):
            if out_path.endswith("ZZ03.parquet"):
                orchestrate.UNIT_TIMEOUT_FIRED = True
                raise DefinitiveError("bounded merge failed before publishing (OSError: no space)")
            return real(out_path, table, **kw)

        monkeypatch.setattr(merge, "merge_and_write_bounded", merge_after_alarm)
    _stopped_at_the_limit(eurostat.update(_Unit(str(tmp_path)), None), flows[:3], "4 of 8 (")
    assert fetched == flows[:4], fetched
    state = json.loads((tmp_path / "_giant_state.json").read_text(encoding="utf-8"))
    assert {f for f, s in state.items() if s.get("status") == "ok"} == set(flows[:3])


def test_the_bounded_merge_reraises_instead_of_wrapping_once_the_alarm_fired(tmp_path, monkeypatch):
    from updater import orchestrate
    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_FIRED", False)
    store = tmp_path / "S.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)]), store)
    before = store.read_bytes()

    def no_space(*_a, **_k):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(blob, "commit_local_file", no_space)
    with pytest.raises(DefinitiveError, match="failed before publishing"):
        merge.merge_and_write_bounded(str(store), _tbl([("A", 19001, 2.0)]), **FORCE_BOUNDED)
    monkeypatch.setattr(orchestrate, "UNIT_TIMEOUT_FIRED", True)
    with pytest.raises(OSError):
        merge.merge_and_write_bounded(str(store), _tbl([("A", 19001, 2.0)]), **FORCE_BOUNDED)
    assert store.read_bytes() == before


def test_the_bounded_merge_refuses_before_any_query_when_the_spill_disk_is_short(tmp_path,
                                                                               monkeypatch):
    import shutil
    from collections import namedtuple
    usage = namedtuple("usage", "total used free")
    store = tmp_path / "S.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)] * 10), store)
    before = store.read_bytes()
    monkeypatch.setattr(shutil, "disk_usage", lambda p: usage(10 * 2**30, 9 * 2**30, 2**30))
    with pytest.raises(DefinitiveError, match="spill disk"):
        merge.merge_and_write_bounded(str(store), _tbl([("A", 19001, 2.0)]), **FORCE_BOUNDED)
    assert store.read_bytes() == before
    assert os.listdir(tmp_path / "_spill") == []
    monkeypatch.setattr(shutil, "disk_usage", lambda p: usage(100 * 2**30, 50 * 2**30, 50 * 2**30))
    assert merge._bounded_temp_cap(str(tmp_path), 1000) == (
        50 * 2**30 - merge.BOUNDED_DISK_RESERVE_BYTES - 1000)


def test_the_bounded_merge_keeps_a_published_large_string_column_large_string(tmp_path):
    store = tmp_path / "L.parquet"
    t = _tbl([("A", 19000, 1.0), ("B", 19000, 2.0)])
    pq.write_table(t.cast(pa.schema([pa.field("series_key", pa.large_string()),
                                     t.schema.field("obs_date"), t.schema.field("value")])), store)
    merge.merge_and_write_bounded(str(store), _tbl([("A", 19001, 3.0)]), **FORCE_BOUNDED)
    assert pq.read_schema(store).field("series_key").type == pa.large_string()
    small = tmp_path / "S.parquet"
    pq.write_table(_tbl([("A", 19000, 1.0)]), small)
    merge.merge_and_write_bounded(str(small), _tbl([("A", 19001, 3.0)]), **FORCE_BOUNDED)
    assert pq.read_schema(small).field("series_key").type == pa.string()


def test_the_bounded_merge_promotes_string_columns_exactly_when_merge_and_write_does(tmp_path,
                                                                                   monkeypatch):
    monkeypatch.setattr(merge, "_LARGE_STRING_TRIGGER", 64)
    rows = [(f"key{i:04d}", 19000, float(i)) for i in range(40)]
    for name, fn in (("mem", lambda p, t: merge.merge_and_write(p, t, mode="merge")),
                     ("bounded", lambda p, t: merge.merge_and_write_bounded(p, t, **FORCE_BOUNDED))):
        p = tmp_path / f"{name}.parquet"
        pq.write_table(_tbl(rows), p)
        fn(str(p), _tbl([("key0000", 19001, 9.0)]))
    mem, bounded = pq.read_schema(tmp_path / "mem.parquet"), pq.read_schema(tmp_path / "bounded.parquet")
    assert mem.field("series_key").type == pa.large_string()
    assert [(f.name, f.type) for f in bounded] == [(f.name, f.type) for f in mem]


def test_only_duckdbs_query_interruption_counts_as_the_timeout():
    assert merge._interrupted(RuntimeError("Query interrupted"))
    assert not merge._interrupted(RuntimeError("read interrupted by the peer"))


# ---- 7. plain-body ceiling ------------------------------------------------------------------

def test_a_plain_csv_body_over_the_row_ceiling_is_deferred_not_parsed(monkeypatch):
    body = ("DATAFLOW,LAST UPDATE,freq,geo,TIME_PERIOD,OBS_VALUE\n"
            + "".join(f"ESTAT:ZZ(1.0),01/01/26 11:00:00,A,G{i},2024,{i}\n" for i in range(5))
            ).encode()
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 4)
    with pytest.raises(eurostat.TooBigForRunner):
        eurostat._parse_csv(body)
    monkeypatch.setattr(eurostat, "MAX_FLOW_ROWS", 5)
    keys, _dates, _vals = eurostat._parse_csv(body)
    assert len(keys) == 5                       # at the ceiling it still parses


N_PLAIN = 2_000_000
# Measured 2026-09-14 on this fixture (Windows, Python 3.11.9): 542 B/row with the StringIO copy,
# 283 B/row streamed. The bound sits between them.
PARSE_BYTES_PER_ROW_BOUND = 410

_PARSE_CHILD = textwrap.dedent(r'''
    import json, sys, threading, time
    root, body_path = sys.argv[1], sys.argv[2]
    sys.path.insert(0, root)
    from updater.strategies.fetchers import eurostat
    try:
        import resource
        scale = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
        def peak_b():
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / scale * 1048576.0
    except ImportError:
        import psutil
        _p, _box = psutil.Process(), [0]
        def _loop():
            while True:
                _box[0] = max(_box[0], _p.memory_info().rss)
                time.sleep(0.02)
        threading.Thread(target=_loop, daemon=True).start()
        def peak_b():
            return float(_box[0])
    body = open(body_path, "rb").read()
    time.sleep(0.2)
    before = peak_b()
    keys, dates, vals = eurostat._parse_csv(body)
    time.sleep(0.2)
    print(json.dumps({"rows": len(keys), "growth_b": peak_b() - before}))
''')


def test_a_plain_body_parses_without_a_second_decoded_copy(tmp_path):
    """The plain branch used io.StringIO(content.decode(...)): a decoded copy of the whole body
    for the whole parse. Measured on demo_r_mweek3's real 128,392,331-byte body: 600 B/row
    before, 290 B/row streamed, identical rows (same SHA-256 over every key/date/value)."""
    hdr = "DATAFLOW,LAST UPDATE,freq,unit,sex,age,geo,TIME_PERIOD,OBS_VALUE,OBS_FLAG,CONF_STATUS\n"
    body = tmp_path / "plain.csv"
    with open(body, "w", encoding="utf-8", newline="") as fh:
        fh.write(hdr)
        for i in range(N_PLAIN):
            fh.write(f"ESTAT:ZZ(1.0),27/08/26 23:00:00,W,NR,{'FMT'[i % 3]},Y{(i // 52) % 90},"
                     f"G{i // 4680:05d},2026-W{(i % 52) + 1:02d},{i % 997},,\n")
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    proc = subprocess.run([sys.executable, "-c", _PARSE_CHILD, ROOT, str(body)], env=env,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=900)
    assert proc.returncode == 0, proc.stderr[-3000:]
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    per_row = out["growth_b"] / out["rows"]
    print(f"plain parse: {out['rows']:,} rows, {per_row:,.0f} B/row "
          f"(bound {PARSE_BYTES_PER_ROW_BOUND})")
    assert out["rows"] == N_PLAIN
    assert per_row < PARSE_BYTES_PER_ROW_BOUND, (
        f"plain-body parse cost {per_row:,.0f} B/row (bound {PARSE_BYTES_PER_ROW_BOUND}): a "
        f"decoded copy of the body is being held again")


# ---- 1. memory through the production wiring ------------------------------------------------

N_STORED = 6_000_000
# Measured 2026-09-14 on this fixture (Windows, Python 3.11.9, pyarrow 25.0.1, duckdb 1.5.5):
# pre-fix merge_and_write grew peak RSS by 1,550 MB; the bounded merge (DuckDB limit 256MB) by
# 491 MB. The bound sits between them with ~500 MB of margin on each side.
GROWTH_BOUND_MB = 1000

_CHILD = textwrap.dedent(r'''
    import json, os, sys, threading, time
    root, src_dir = sys.argv[1], sys.argv[2]
    sys.path.insert(0, root)
    import duckdb, pyarrow as pa, pyarrow.compute  # noqa: F401  (imports belong to the baseline)
    from updater.strategies.fetchers import _giant, eurostat

    try:
        import resource
        scale = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
        def peak_mb():
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / scale
    except ImportError:
        import psutil
        _p, _box = psutil.Process(), [0]
        def _loop():
            while True:
                _box[0] = max(_box[0], _p.memory_info().rss)
                time.sleep(0.02)
        threading.Thread(target=_loop, daemon=True).start()
        time.sleep(0.1)
        def peak_mb():
            return _box[0] / 1048576.0

    tail = pa.table({
        "series_key": pa.array([f"freq=W:age=Y_LT5:sex=F:unit=NR:geo=REG{k:07d}" for k in range(2000)]),
        "obs_date": pa.array([19000 + 50 * 7] * 1000 + [19000] * 1000, pa.int32()).cast(pa.date32()),
        "value": pa.array([-1.0] * 2000, pa.float64())})
    eurostat.fetch_catalog = lambda: {"zz_big": {"vintage": "v1", "filename": "ZZ_BIG.parquet"}}
    eurostat._require_rekeyed = lambda: None
    eurostat.fetch_flow = lambda fid, meta, since, session: (tail, "ok")
    _giant.time.sleep = lambda *_a, **_k: None

    class U:
        out_paths = [src_dir]

    before = peak_mb()
    res = eurostat.update(U(), None)
    after = peak_mb()
    print(json.dumps({"growth_mb": after - before, "before_mb": before, "status": res.status,
                      "obs": res.obs}))
''')


def _have_rss_instrument():
    try:
        import resource  # noqa: F401
        return True
    except ImportError:
        try:
            import psutil  # noqa: F401
            return True
        except ImportError:
            return False


@pytest.mark.skipif(not _have_rss_instrument(), reason="no RSS instrument (resource or psutil)")
def test_eurostat_merges_a_large_stored_flow_with_bounded_memory(tmp_path):
    import numpy as np
    src = tmp_path / "eurostat"
    src.mkdir()
    i = np.arange(N_STORED)
    key_pool = pa.array([f"freq=W:age=Y_LT5:sex=F:unit=NR:geo=REG{k:07d}"
                         for k in range(N_STORED // 50)])
    stored = pa.table({
        "series_key": key_pool.take(pa.array(i // 50)),
        "obs_date": pa.array((19000 + (i % 50) * 7).astype(np.int32)).cast(pa.date32()),
        "value": pa.array(np.random.default_rng(0).random(N_STORED))})
    path = src / "ZZ_BIG.parquet"
    pq.write_table(stored, path)
    del stored, key_pool, i
    floor = getattr(merge, "BOUNDED_IN_MEMORY_MAX_BYTES", 0)
    assert os.path.getsize(path) > floor, "fixture too small to reach the bounded path"

    env = dict(os.environ, AQUEDUCT_BACKEND="local", AQUEDUCT_BOUNDED_MERGE_MEMORY="256MB",
               ECONDL_DUCKDB_TMP=str(tmp_path / "_spill"), PYTHONIOENCODING="utf-8")
    proc = subprocess.run([sys.executable, "-c", _CHILD, ROOT, str(src)], env=env,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=900)
    assert proc.returncode == 0, proc.stderr[-3000:]
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    print(f"child peak RSS: {out['before_mb']:,.0f} MB before update(), "
          f"+{out['growth_mb']:,.0f} MB during it (bound {GROWTH_BOUND_MB} MB)")
    assert out["status"] == "ok" and out["obs"] == N_STORED + 1000, out
    assert out["growth_mb"] < GROWTH_BOUND_MB, (
        f"merging a 2,000-row tail into a {N_STORED:,}-row stored flow grew peak RSS by "
        f"{out['growth_mb']:,.0f} MB (bound {GROWTH_BOUND_MB} MB): the merge is materialising "
        f"the stored file again — the updater-daily 34780466566 / 34841580535 kill")
