"""tools/clear_usda_retries.py clears ONLY usda queue rows whose served object is proven to be the CSV the store
renders, and only through the guarded pull -> clear -> push. Offline: a fake R2, a fixture store in tmp_path."""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools"))

from jobs import ingest_usda as J                                    # noqa: E402
from tools import clear_usda_retries as T, derive_usda_tables as D   # noqa: E402
from tools import usda_r2_stale_parts as P                           # noqa: E402
from updater import config, writer_lock                              # noqa: E402
from updater.state import StateStore                                 # noqa: E402

EQ, DIFFER, GZIP, MISSING, NEW = (f"usda:SURVEY|STATE|{s}" for s in ("A, B - C", "DIFFER", "GZIP", "MISSING", "NEW"))
GONE = "usda:SURVEY|STATE|GONE"          # queued, the store has no such table
OLD = "2026-08-23T00:00:00+00:00"


class FakeS3:
    def __init__(self, objects):
        self.objects, self.lists = objects, 0

    def get_paginator(self, op):
        assert op == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix):
        self.lists += 1
        self.on_list(self.lists)
        return [{"Contents": [{"Key": k, "ETag": f'"{e}"'} for k, e in self.objects.items() if k.startswith(Prefix)]},
                {}]

    def on_list(self, n):
        pass


@pytest.fixture
def rig(tmp_path, monkeypatch):
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_cutover"))
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state" / "state.db"))
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "duck"))
    monkeypatch.setattr(T, "MIN_TABLES", 5)
    out = tmp_path / "data" / "clean_full" / "usda"
    monkeypatch.setattr(J, "OUT", str(out))
    (out / "crops").mkdir(parents=True)
    names = [s.split("|")[-1] for s in (EQ, DIFFER, GZIP, MISSING, NEW)]
    pq.write_table(pa.table({
        "SOURCE_DESC": ["SURVEY"] * 5, "AGG_LEVEL_DESC": ["STATE"] * 5, "SHORT_DESC": names,
        "series_key": [f"k{i}" for i in range(5)], "REFERENCE_PERIOD_DESC": ["YEAR"] * 5,
        "obs_date": pa.array([dt.date(2026, 11, 30)] * 5, pa.date32()), "value": [1.0, 2.0, 3.0, 4.0, 5.0]}),
        str(out / "crops" / "part_000.parquet"))
    monkeypatch.setattr(T, "store_not_proven", lambda: [])

    def body(i):
        return f"series_id,obs_date,value\nk{i}|REFERENCE_PERIOD_DESC=YEAR,2026-11-30,{i + 1}.0\n".encode()
    from core.r2_util import gzip_bytes
    md5 = lambda b: hashlib.md5(b).hexdigest()                          # noqa: E731
    s3 = FakeS3({D.csv_key("series", EQ): md5(body(0)), D.csv_key("series", DIFFER): md5(b"an old CSV"),
                 D.csv_key("series", GZIP): md5(gzip_bytes(body(2))), D.csv_key("series", NEW): md5(body(4)),
                 "series/usdaX%3Aother.csv": "0" * 32})
    st = StateStore()
    st.enqueue_csv_retry("usda", [EQ, DIFFER, GZIP, MISSING, GONE, NEW], "derive budget spent")
    st.enqueue_csv_retry("ilostat", ["ilostat:X"], "planted")
    st.db.execute("UPDATE csv_retry_queue SET enqueued_utc=?", (OLD,))
    st.db.execute("UPDATE csv_retry_queue SET enqueued_utc='2099-01-01T00:00:00+00:00' WHERE series_id=?", (NEW,))
    st.db.commit()
    st.db.close()

    class R:
        guard, rc, runs = [], {}, []
    r = R()
    r.guard, r.rc, r.runs, r.s3, r.out, r.tmp = [], {}, [], s3, out, tmp_path
    monkeypatch.setattr(T, "guards_ok", lambda window_min=None: r.guard.pop(0) if r.guard else True)

    def runner(arg):
        r.runs.append(arg)
        return r.rc.get(arg, 0)
    r.go = lambda *x, out="ev.tsv": T.main(["--out", str(tmp_path / out), *x], s3=s3, state_runner=runner)

    def queue():
        s = StateStore()
        try:
            return {x["series_id"] for x in s.csv_retries()}
        finally:
            s.db.close()
    r.queue, r.q0 = queue, queue()
    return r


def test_report_only_reads_no_state(rig):
    assert rig.go() == T.EXIT_OK
    assert rig.runs == [] and rig.queue() == rig.q0
    v = {ln.split("\t")[0]: ln.split("\t")[1] for ln in (rig.tmp / "ev.tsv").read_text("utf-8").splitlines()[1:]}
    assert v == {EQ: "equal", DIFFER: "differ", GZIP: "differ", MISSING: "missing", NEW: "equal"}


def test_apply_clears_only_equal_rows_older_than_the_evidence(rig):
    assert rig.go("--apply") == T.EXIT_STAND
    assert rig.runs == ["--pull-state", "--push-state"]
    assert rig.q0 - rig.queue() == {EQ}


def test_all_clear_is_exit_0(rig):
    s = StateStore()
    s.clear_csv_retries([DIFFER, GZIP, MISSING, GONE, NEW])
    s.db.close()
    assert rig.go("--apply") == T.EXIT_OK and rig.queue() == {"ilostat:X"}


@pytest.mark.parametrize("guard, runs, code", [
    ([False], [], T.EXIT_GUARD), ([True, False], [], T.EXIT_GUARD),
    ([True, True, False], ["--pull-state"], T.EXIT_GUARD)])
def test_a_writer_guard_stops_every_step(rig, guard, runs, code):
    rig.guard = guard
    assert rig.go("--apply") == code
    assert rig.runs == runs and rig.queue() == rig.q0


def test_a_served_object_that_moves_voids_the_evidence(rig):
    def move(n):
        if n == 2:
            rig.s3.objects[D.csv_key("series", EQ)] = "f" * 32
    rig.s3.on_list = move
    assert rig.go("--apply") == T.EXIT_MOVED
    assert rig.runs == ["--pull-state"] and rig.queue() == rig.q0


def test_a_store_that_is_rebuilt_voids_the_evidence(rig):
    rig.s3.on_list = lambda n: n == 2 and os.utime(rig.out / "crops" / "part_000.parquet", ns=(1, 1))
    assert rig.go("--apply") == T.EXIT_MOVED
    assert rig.queue() == rig.q0


def test_a_failed_pull_clears_nothing_and_a_failed_push_is_told(rig):
    rig.rc["--pull-state"] = 1
    assert rig.go("--apply") == T.EXIT_PULL and rig.queue() == rig.q0
    rig.rc = {"--push-state": 1}
    assert rig.go("--apply", out="b.tsv") == T.EXIT_PUSH


def test_an_unproven_store_a_short_render_and_a_bad_out_are_refused(rig, monkeypatch):
    monkeypatch.setattr(T, "MIN_TABLES", 6)
    assert rig.go("--apply", out="a.tsv") == T.EXIT_REFUSED
    monkeypatch.setattr(T, "MIN_TABLES", 5)
    monkeypatch.setattr(T, "store_not_proven", lambda: ["crops: rows"])
    assert rig.go("--apply", out="b.tsv") == T.EXIT_REFUSED
    (rig.tmp / "c.tsv").write_text("x")
    assert rig.go(out="c.tsv") == T.EXIT_REFUSED
    assert rig.runs == [] and rig.queue() == rig.q0


def test_refused_after_the_cutover(rig, monkeypatch):
    from core import cutover
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    assert rig.go("--apply") == T.EXIT_REFUSED and rig.runs == []


def test_the_r2_client_only_reads():
    class Raw:
        def head_object(self, **kw):
            return "head"

        def get_paginator(self, op):
            return op
    c = T._ReadOnlyClient(Raw())
    assert c.head_object(Key="k") == "head" and c.get_paginator("list_objects_v2") == "list_objects_v2"
    for bad in (lambda: c.put_object, lambda: c.delete_object, lambda: c.get_object,
                lambda: c.get_paginator("list_multipart_uploads")):
        with pytest.raises(RuntimeError, match="refused"):
            bad()


def test_the_store_proof_names_each_failure(monkeypatch):
    ok = {"v": True}
    monkeypatch.setattr(J, "verify_dir", lambda d, expect_input=None: (ok["v"], "why", 1))
    monkeypatch.setattr(P, "byte_mismatches", lambda keys: [])
    monkeypatch.setattr(P, "key_sets", lambda: ({"a"}, {"a"}, []))
    assert T.store_not_proven() == []
    monkeypatch.setattr(P, "byte_mismatches", lambda keys: ["a: R2 ETag"])
    assert T.store_not_proven() == ["a: R2 ETag"]
    for local, r2 in (({"a"}, {"a", "b"}), ({"a", "b"}, {"a"}), (set(), set())):
        monkeypatch.setattr(P, "key_sets", lambda local=local, r2=r2: (local, r2, []))
        assert any("part keys" in x for x in T.store_not_proven())
    ok["v"] = False
    assert len(T.store_not_proven()) >= len(J.SECTOR_FILES)
