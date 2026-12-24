"""The statcan lane (jobs/statcan_lane.py), its reporter, and the single-writer lock (2026-09-23).

These tests fake ONLY the network and the bucket. The store is a real directory (local backend), the
parse is the real jobs/ingest_statcan.parse_zip_to_parquet, the gates are the fetcher's own, the merge
is the real merge.merge_and_write_bounded and the serving scan is real DuckDB - a model of those would
not catch them drifting.
"""
from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import importlib.util
import io
import json
import os
import sqlite3
import subprocess
import sys
import time
import zipfile

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("duckdb")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import jobs.ingest_statcan as ing  # noqa: E402
import jobs.statcan_lane as lane  # noqa: E402
from updater import blob, orchestrate, registry, writer_lock  # noqa: E402
from updater.errors import DefinitiveError  # noqa: E402
from updater.strategies.fetchers import statcan as sc  # noqa: E402

PID = 24100058
REL = "2026-09-12T08:30"
HDR = ["REF_DATE", "GEO", "DGUID", "UOM", "UOM_ID", "SCALAR_FACTOR", "SCALAR_ID", "VECTOR",
       "COORDINATE", "VALUE", "STATUS", "SYMBOL", "TERMINATED", "DECIMALS"]


def _row(ref, geo, vec, coord, val):
    return [ref, geo, "", "Vehicles", "1", "units", "0", vec, coord, val, "", "", "", "0"]


def _zip(path, rows, pid=PID):
    buf = io.StringIO()
    buf.write(",".join(f'"{h}"' for h in HDR) + "\n")
    for r in rows:
        buf.write(",".join(f'"{c}"' for c in r) + "\n")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(f"{pid}.csv", buf.getvalue())
        z.writestr(f"{pid}_MetaData.csv", "meta\n")


def _stored(path, rows):
    """rows: (series_key, 'YYYY-MM-DD', value, geo, coordinate)"""
    t = pa.table({
        "series_key": [r[0] for r in rows],
        "obs_date": pa.array([dt.date.fromisoformat(r[1]) for r in rows], pa.date32()),
        "value": [r[2] for r in rows], "geo": [r[3] for r in rows],
        "uom": ["Vehicles"] * len(rows), "coordinate": [r[4] for r in rows],
        "status": [""] * len(rows)}, schema=ing.SCHEMA)
    pq.write_table(t, path)


# the refreshed table: Windsor relabelled, Aden revised, v1 extended by a month
NEW = [_row("2026-01", "Windsor - other locations", "v1", "1.1", "1"),
       _row("2026-02", "Windsor - other locations", "v1", "1.1", "2.5"),
       _row("2026-03", "Windsor - other locations", "v1", "1.1", "3"),
       _row("2026-01", "Windsor - other locations", "v2", "1.2", "5"),
       _row("2026-01", "Aden", "v3", "2.1", "7")]


class _Bucket:
    def __init__(self):
        self.put = {}

    def __call__(self, key, body):
        # the lane hands the store the PLAIN CSV; the store gzips it at rest and records its csvmd5
        # (test_the_store_put_goes_through_the_shared_csv_store). A pre-gzipped body would lose the csvmd5.
        assert body[:2] != b"\x1f\x8b", "the lane hands the store the plain CSV"
        self.put[key] = body.decode("utf-8")


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "_spill"))
    d = tmp_path / "data" / "clean_full" / "statcan"
    d.mkdir(parents=True)
    monkeypatch.setattr(sc, "OUT_DIR", str(d))
    monkeypatch.setattr(sc, "TMP_DIR", str(d / "_incr_tmp"))
    for name in ("STATE", "PROGRESS", "DEBT"):
        monkeypatch.setattr(lane, name, str(d / f"_lane_{name.lower()}.json"))
    monkeypatch.setattr(lane, "LOCAL_PROGRESS", str(tmp_path / "logs" / "statcan_lane.progress.json"))
    monkeypatch.setattr(lane, "SPLIT_MAP", str(d / "_split_map.json"))
    monkeypatch.setattr(lane, "CATALOGUE", str(tmp_path / "catalog.db"))
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path / "logs"))
    _stored(d / f"{PID}.parquet", [("v1", "2026-01-01", 1.0, "Windsor", "1.1"),
                                   ("v1", "2026-02-01", 2.0, "Windsor", "1.1"),
                                   ("v2", "2026-01-01", 5.0, "Windsor", "1.2"),
                                   ("v3", "2026-01-01", 6.0, "Aden", "2.1")])
    smap = {str(PID): {"dim": "geo", "parts": 2, "rows": 4},
            "33333333": {"dim": "uom", "parts": 4, "rows": 900}}
    (d / "_split_map.json").write_text(json.dumps(smap))
    con = sqlite3.connect(tmp_path / "catalog.db")
    con.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY)")
    con.executemany("INSERT INTO series VALUES (?)", [(f"statcan:{PID}#Windsor",),
                                                      (f"statcan:{PID}#Aden",)])
    con.commit()
    con.close()
    return d


class _NetworkCalled(RuntimeError):
    """Raised by the network guard. Not a requests exception, so statcan._call does not retry it."""


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    """NO TEST REACHES STATCAN (R1091). The lane's publisher-end read never raises (an unreadable end is
    'unmeasured'), so a forgotten fake would PASS quietly; this guard records every attempt and fails the
    test at teardown instead (design review R2010, F5)."""
    import requests
    calls = []

    def _refuse(url=None, *a, **k):
        calls.append(str(url))
        raise _NetworkCalled(f"a test reached the network: {url}")
    for name in ("get", "post", "head"):
        monkeypatch.setattr(requests, name, _refuse)
    yield calls
    assert not calls, f"tests must not reach the network; attempted: {calls}"


def _net(monkeypatch, rows, counts, *, corrupt=False, calls=None):
    monkeypatch.setattr(sc, "_cube_counts", lambda pid: counts)
    monkeypatch.setattr(sc, "_get", lambda ep, **k: {"status": "SUCCESS",
                                                     "object": "https://example.invalid/t.zip"})

    def _download(url, dest, tries=5, meta=None):
        if calls is not None:
            calls.append(url)
        _zip(dest, rows)
        if corrupt:
            with open(dest, "r+b") as f:
                f.truncate(os.path.getsize(dest) // 2)
        return os.path.getsize(dest)
    monkeypatch.setattr(sc, "_download", _download)


def _rows(path):
    t = pq.read_table(path).sort_by([("series_key", "ascending"), ("obs_date", "ascending")])
    return [(r["series_key"], r["obs_date"].isoformat(), r["value"], r["geo"]) for r in t.to_pylist()]


def _state(d):
    return json.loads((d / "_lane_state.json").read_text())


def _hours(h):
    """A clock h hours ahead: an idle lane re-enumerates only past ENUM_MIN_INTERVAL_MIN."""
    return lambda: lane._now() + dt.timedelta(hours=h)


def _rel(mapping):
    return lambda since: dict(mapping)


# --------------------------------------------------------------------------- #
# refresh, then serve
# --------------------------------------------------------------------------- #
def test_a_released_cube_is_merged_then_its_catalogued_parts_served(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b)
    assert _rows(world / f"{PID}.parquet") == [
        ("v1", "2026-01-01", 1.0, "Windsor - other locations"),
        ("v1", "2026-02-01", 2.5, "Windsor - other locations"),
        ("v1", "2026-03-01", 3.0, "Windsor - other locations"),
        ("v2", "2026-01-01", 5.0, "Windsor - other locations"),
        ("v3", "2026-01-01", 7.0, "Aden")]
    # ONLY a catalogued id is written; the relabelled part has no catalogue row yet
    assert b.put == {"series/statcan%3A24100058%23Aden.csv": "series_id,obs_date,value\nv3,2026-01-01,7.0\n"}
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == REL and c["served"] == REL and c["max_obs"] == "2026-03-01"
    debt = json.loads((world / "_lane_debt.json").read_text())["cubes"][str(PID)]
    assert debt["new"] == [f"statcan:{PID}#Windsor - other locations"]
    assert debt["vanished"] == [f"statcan:{PID}#Windsor"], "the stranded id is booked, never retired here"
    assert os.listdir(world / "_incr_tmp") == [], "scratch files must not outlive the cube"
    prog = json.loads((world / "_lane_progress.json").read_text())
    assert prog["state"] == "idle" and prog["counters"]["cubes_merged"] == 1
    assert prog["counters"]["cubes_served"] == 1 and prog["owed"]["merge"] == 0


class _R2:
    """The bucket behind updater.blob.R2Blob - put_object and head_object only, what put_atomic uses."""

    def __init__(self):
        self.objects = {}                                      # key -> (body, put_object kwargs)
        self.puts = 0

    def put_object(self, Bucket, Key, Body, **kw):
        assert Bucket == blob.R2_BUCKET, Bucket
        self.objects[Key] = (Body, kw)
        self.puts += 1

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)                                # r2_holds_csv: any error = not held
        body, kw = self.objects[Key]
        return {"Metadata": dict(kw.get("Metadata") or {}), "ETag": '"%s"' % hashlib.md5(body).hexdigest()}

    def served(self):
        out = {}
        for k, (body, kw) in self.objects.items():
            assert kw.get("ContentEncoding") == "gzip" and kw.get("ContentType") == "text/csv", (k, kw)
            out[k] = gzip.decompress(body).decode("utf-8")
        return out


def test_serving_is_byte_identical_to_the_derive_tool(world, monkeypatch, tmp_path):
    """Parity with tools/derive_statcan_tables.py's own writing path on the same cube and split - both
    through the REAL shared CSV store (blob.csv_store -> R2Blob.put_atomic), only the bucket faked."""
    _net(monkeypatch, NEW, (5, 3))
    con = sqlite3.connect(tmp_path / "catalog.db")               # catalogue the relabelled part too
    con.execute("INSERT INTO series VALUES (?)", (f"statcan:{PID}#Windsor - other locations",))
    con.commit()
    con.close()
    lane_r2, tool_r2 = _R2(), _R2()
    monkeypatch.setattr(blob.R2Blob, "client", property(lambda self: lane_r2))
    lane.run(enumerate_releases=_rel({PID: REL}))                  # production put: _store_put()

    spec = importlib.util.spec_from_file_location("_dst_parity", os.path.join(ROOT, "tools",
                                                                              "derive_statcan_tables.py"))
    t = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(t)
    (tmp_path / "logs").mkdir(exist_ok=True)
    monkeypatch.setattr(t, "STORE", str(world))
    monkeypatch.setattr(t, "ROOT", str(tmp_path))
    monkeypatch.setattr(t.csv_proof, "refuse_missing", lambda *a, **k: [])
    monkeypatch.setattr(blob.R2Blob, "client", property(lambda self: tool_r2))
    # PINNED, the production refresh path since #63 (writing runs keep the recorded split and the
    # catalogued ids): no --rekey, the same catalogue the lane read (review AR-162's advice).
    monkeypatch.setattr(sys, "argv", ["x", "--bucket", blob.R2_BUCKET, "--only", str(PID),
                                      "--max-rows", "4", "--catalog-db", str(tmp_path / "catalog.db")])
    t.main()
    assert len(lane_r2.served()) == 2 and lane_r2.served() == tool_r2.served(), (
        sorted(lane_r2.served()), sorted(tool_r2.served()))


def test_the_store_put_goes_through_the_shared_csv_store(world, monkeypatch):
    """_store_put is blob.csv_store + derive._put_with_retry: the store gzips the plain CSV at rest with
    its csvmd5, and an identical part is not uploaded twice (the ~71% PUT saving the lane's own client
    lost). A refusal is one try and a raise, never 7 retries."""
    r2 = _R2()
    monkeypatch.setattr(blob.R2Blob, "client", property(lambda self: r2))
    put = lane._store_put()
    body = b"series_id,obs_date,value\nv3,2026-01-01,7.0\n"
    put("series/statcan%3A1%23a.csv", body)
    stored, kw = r2.objects["series/statcan%3A1%23a.csv"]
    assert gzip.decompress(stored) == body and kw["ContentEncoding"] == "gzip"
    assert kw["Metadata"] == {"csvmd5": hashlib.md5(body).hexdigest()}, kw
    put("series/statcan%3A1%23a.csv", body)
    assert r2.puts == 1, "the store already holds these bytes: no second PUT"
    put("series/statcan%3A1%23a.csv", body + b"v3,2026-02-01,8.0\n")
    assert r2.puts == 2, "changed bytes are uploaded"
    tries = []

    def _refuse(**kw):
        tries.append(kw["Key"])
        raise ValueError("refused")                                # a refusal answers the same every try
    monkeypatch.setattr(r2, "put_object", _refuse)
    with pytest.raises(RuntimeError, match="PUT failed"):
        put("series/statcan%3A1%23b.csv", body)
    assert tries == ["series/statcan%3A1%23b.csv"], tries


def test_the_lane_refuses_after_t0(world, monkeypatch):
    """BEFORE T0 ONLY: after the cutover the lane would merge into and serve the frozen R2 copy. It refuses
    before it pins a backend or takes any lock."""
    from core import cutover
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    called = []
    monkeypatch.setattr(lane, "pin_backend", lambda *a, **k: called.append("pin"))
    monkeypatch.setattr(writer_lock, "acquire", lambda *a, **k: called.append("lock") or False)
    before = sorted(p.name for p in (world.parent.parent.parent / "logs").glob("*")) \
        if (world.parent.parent.parent / "logs").exists() else []

    def _no_sleep(s):
        raise AssertionError("--once must refuse at once; it slept (review round 3, mutant R5 hung the suite)")
    monkeypatch.setattr(lane.time, "sleep", _no_sleep)
    with pytest.raises(cutover.CutoverRefused, match="statcan_lane"):
        lane.main(["--once"])                                    # a hand trial sees the refusal at once
    assert called == [], called
    after = sorted(p.name for p in (world.parent.parent.parent / "logs").glob("*")) \
        if (world.parent.parent.parent / "logs").exists() else []
    assert after == before, "a refusal writes nothing (no .DONE: that would retire the lane for good)"
    assert not os.path.exists(os.path.join(lane.ROOT, "logs", "statcan_lane.DONE"))


class _Stop(BaseException):
    pass


def test_after_t0_the_resident_lane_waits_writes_nothing_and_resumes_when_the_flag_clears(world, monkeypatch):
    """The guard's view (port review round 2): the lane stays alive and refuses - no crash loop - writes no
    sentinel, logs about hourly, and resumes by itself when a fail-closed flag read clears."""
    from core import cutover
    flags = iter([True, True, True, False])
    monkeypatch.setattr(cutover, "is_cut_over", lambda: next(flags))
    events, clock = [], {"t": 0.0}
    monkeypatch.setattr(lane.time, "monotonic", lambda: clock["t"])

    def sleep(s):
        events.append("sleep")
        clock["t"] += 1000                                       # 3 refused iterations: 0, 1000, 2000 s
    monkeypatch.setattr(lane.time, "sleep", sleep)
    monkeypatch.setattr(lane, "pin_backend", lambda *a, **k: events.append("pin"))
    monkeypatch.setattr(writer_lock, "acquire", lambda *a, **k: True)
    monkeypatch.setattr(writer_lock, "release", lambda *a, **k: None)

    def run(**k):
        events.append("run")
        raise _Stop()
    monkeypatch.setattr(lane, "run", run)
    # "writes nothing" is ASSERTED, not just named (review round 3, mutant R9: a save_state in the refusal
    # branch passed every test - after T0 that write is refused, the lane exits, and the crash loop is back)
    writes = []
    monkeypatch.setattr(lane, "save_state", lambda *a, **k: writes.append("save_state"))
    monkeypatch.setattr(lane.blob, "write_bytes_atomic", lambda *a, **k: writes.append("write_bytes_atomic"))
    monkeypatch.setattr(lane.blob, "put_atomic", lambda *a, **k: writes.append("put_atomic"), raising=False)
    printed = []
    monkeypatch.setattr("builtins.print", lambda *a, **k: printed.append(" ".join(str(x) for x in a)))
    with pytest.raises(_Stop):
        lane.main([])
    assert events == ["sleep", "sleep", "sleep", "pin", "run"], events
    assert writes == [], writes
    refusals = [p for p in printed if "REFUSING after T0" in p]
    assert len(refusals) == 1, printed                           # 2,000 s of refusal: one line, not three
    assert any("flag cleared - resuming" in p for p in printed), printed


def test_the_refusal_is_logged_again_after_an_hour(world, monkeypatch):
    from core import cutover
    flags = iter([True, True, False])
    monkeypatch.setattr(cutover, "is_cut_over", lambda: next(flags))
    clock = {"t": 0.0}
    monkeypatch.setattr(lane.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(lane.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + lane.REFUSED_LOG_EVERY_S))
    monkeypatch.setattr(lane, "pin_backend", lambda *a, **k: None)
    monkeypatch.setattr(writer_lock, "acquire", lambda *a, **k: (_ for _ in ()).throw(_Stop()))
    printed = []
    monkeypatch.setattr("builtins.print", lambda *a, **k: printed.append(" ".join(str(x) for x in a)))
    with pytest.raises(_Stop):
        lane.main([])
    assert len([p for p in printed if "REFUSING after T0" in p]) == 2, printed


def test_the_catalogue_is_read_through_the_resolver(world, monkeypatch):
    """Behavioural, because the name ratchet cannot see a raw sqlite3 open once the constant is renamed
    (port review, mutation M1 survived 161 tests)."""
    from core import catalog_path
    seen = []
    real = catalog_path.connect_path

    def spy(path, *, write, **kw):
        seen.append((str(path), write))
        return real(path, write=write, **kw)
    monkeypatch.setattr(catalog_path, "connect_path", spy)
    got = lane.catalogued_ids(str(PID))
    assert got and seen == [(lane.CATALOGUE, False)], seen


def test_a_kill_between_merge_and_serve_leaves_the_serve_owed_and_nothing_is_refetched(world, monkeypatch):
    class _Kill(BaseException):
        pass
    _net(monkeypatch, NEW, (5, 3))
    real = lane.serve_cube

    def _die(*a, **k):
        raise _Kill()
    monkeypatch.setattr(lane, "serve_cube", _die)
    with pytest.raises(_Kill):
        lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == REL and c.get("served") is None, "merged is on record BEFORE serving"

    monkeypatch.setattr(lane, "serve_cube", real)
    fetched = []
    _net(monkeypatch, NEW, (5, 3), calls=fetched)
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b)
    assert fetched == [], "a merged cube is not downloaded again to be served"
    assert _state(world)["cubes"][str(PID)]["served"] == REL and b.put


SAME = [_row("2026-01", "Windsor", "v1", "1.1", "1"), _row("2026-02", "Windsor", "v1", "1.1", "2"),
        _row("2026-01", "Windsor", "v2", "1.2", "5"), _row("2026-01", "Aden", "v3", "2.1", "6")]


def test_a_first_visit_serves_even_an_identical_table_and_a_later_identical_one_does_not(world,
                                                                                         monkeypatch):
    """Review P1/(3): the served CSVs before the lane were built by whatever ran before - the old
    fetcher merged while the inline derive got ~0 minutes - so a first visit always serves."""
    _net(monkeypatch, SAME, (4, 3))
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b)
    assert b.put, "first visit: served although the table was identical"
    b2 = _Bucket()
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=b2, now_fn=_hours(2))
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == c["served"] == "2026-09-19T08:30" and b2.put == {}, \
        "identical to what this lane last served: settled without serving"


def test_a_kill_between_the_store_publish_and_the_state_record_still_serves(world, monkeypatch):
    """Review P1: the merge had published the new store, the state had not recorded it; the
    relaunch merged the identical table, saw no change and settled 'served' with zero PUTs."""
    _net(monkeypatch, SAME, (4, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())            # served once

    class _Kill(BaseException):
        pass
    real = lane.merge.merge_and_write_bounded

    def _publish_then_die(*a, **k):
        real(*a, **k)
        raise _Kill()
    monkeypatch.setattr(lane.merge, "merge_and_write_bounded", _publish_then_die)
    _net(monkeypatch, NEW, (5, 3))
    with pytest.raises(_Kill):
        lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), now_fn=_hours(2))
    c = _state(world)["cubes"][str(PID)]
    assert c["merge_in_flight"] == "2026-09-19T08:30" and c["merged"] == REL

    monkeypatch.setattr(lane.merge, "merge_and_write_bounded", real)
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=b, now_fn=_hours(4))
    assert b.put.get("series/statcan%3A24100058%23Aden.csv") == \
        "series_id,obs_date,value\nv3,2026-01-01,7.0\n", sorted(b.put)
    c = _state(world)["cubes"][str(PID)]
    assert c["served"] == "2026-09-19T08:30" and "merge_in_flight" not in c


def test_an_uncatalogued_cube_is_settled_with_its_ids_as_debt(world, monkeypatch, tmp_path):
    con = sqlite3.connect(tmp_path / "catalog.db")
    con.execute("DELETE FROM series")
    con.commit()
    con.close()
    _net(monkeypatch, NEW, (5, 3))
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b)
    c = _state(world)["cubes"][str(PID)]
    assert c["served"] == REL and b.put == {}, "nothing is written for an id no user can reach"
    debt = json.loads((world / "_lane_debt.json").read_text())["cubes"][str(PID)]
    assert set(debt["new"]) == {f"statcan:{PID}#Aden", f"statcan:{PID}#Windsor - other locations"}


# --------------------------------------------------------------------------- #
# refusals, quarantine, transient backoff
# --------------------------------------------------------------------------- #
def test_a_short_table_is_refused_three_times_then_quarantined_until_re_released(world, monkeypatch):
    before = (world / f"{PID}.parquet").read_bytes()
    _net(monkeypatch, NEW[:4], (5, 3))
    # THE STRIKES ARE SPACED (2026-11-22, R2026): 1 h after the first, then not before first + 12 h - three
    # consecutive 5-minute iterations no longer quarantine (tests/test_statcan_strike_rule.py pins that).
    for n, h in ((1, 0), (2, 1), (3, 12)):
        lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), now_fn=_hours(h))
        c = _state(world)["cubes"][str(PID)]
        assert c["fails"] == n and c.get("merged") is None
    assert c["quarantined"] is True
    assert (world / f"{PID}.parquet").read_bytes() == before, "the store is untouched"
    assert json.loads((world / "_lane_progress.json").read_text())["owed"]["quarantined"] == [str(PID)]
    _net(monkeypatch, NEW, (5, 3))
    # with only a quarantined cube on record the lane is IDLE, so it re-enumerates hourly, not on
    # every guard tick: the re-release is seen on the first launch past ENUM_MIN_INTERVAL_MIN
    assert lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(),
                    now_fn=_hours(12))["enumerated"] is False
    later = _hours(12 + (lane.ENUM_MIN_INTERVAL_MIN + 1) / 60.0)
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), now_fn=later)
    c = _state(world)["cubes"][str(PID)]
    assert not c.get("quarantined") and c["merged"] == "2026-09-19T08:30", "a new release retries it"


def test_a_corrupt_zip_is_transient_backs_off_and_never_counts_toward_quarantine(world, monkeypatch):
    before = (world / f"{PID}.parquet").read_bytes()
    _net(monkeypatch, NEW, (5, 3), corrupt=True)
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    c = _state(world)["cubes"][str(PID)]
    assert not c.get("fails") and c["transient_fails"] == 1 and c["retry_after"]
    assert (world / f"{PID}.parquet").read_bytes() == before

    def _no_enum(since):
        raise AssertionError("a launch with nothing DUE must not call StatCan")
    assert lane.run(enumerate_releases=_no_enum, put=_Bucket()) == {"enumerated": False, "worked": 0}


def test_a_re_keyed_table_is_refused(world, monkeypatch):
    rekeyed = [_row("2026-01", "Windsor", f"v9{i}", "1.1", "1") for i in range(4)]
    _net(monkeypatch, rekeyed, (4, 4))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    c = _state(world)["cubes"][str(PID)]
    assert c["fails"] == 1 and "re-keyed" in c["last_error"]


def test_a_vectorless_cube_is_floored_on_its_last_accepted_parse_not_the_growing_store(world,
                                                                                        monkeypatch):
    """Ported from the fetcher (probe E): release 1 swaps one member and merges (keep-old: the store
    grows to 11 rows); release 2 is the same 10-row table. Floored on the STORED rows it was refused
    for ever; floored on the last accepted parse it merges. A table short of THAT is refused."""
    coord = [_row("2026-01", "Windsor", "", f"1.{i}", str(i)) for i in range(1, 11)]
    _stored(world / f"{PID}.parquet", [(f"1.{i}", "2026-01-01", float(i), "Windsor", f"1.{i}")
                                       for i in range(1, 11)])
    release1 = coord[:9] + [_row("2026-01", "Windsor", "", "1.11", "11")]      # member 1.10 -> 1.11
    _net(monkeypatch, release1, (99, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    assert pq.read_metadata(world / f"{PID}.parquet").num_rows == 11, "keep-old: the store grew"
    assert _state(world)["parsed_rows"][str(PID)] == 10

    _net(monkeypatch, release1, (99, 1))                                       # release 2: same 10
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), now_fn=_hours(2))
    assert _state(world)["cubes"][str(PID)]["merged"] == "2026-09-19T08:30"

    _net(monkeypatch, release1[:8], (99, 1))                                   # release 3: 8 rows
    lane.run(enumerate_releases=_rel({PID: "2026-09-26T08:30"}), put=_Bucket(), now_fn=_hours(4))
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == "2026-09-19T08:30" and "vectorless" in c["last_error"]


def test_the_oldest_release_goes_first(world, monkeypatch):
    _stored(world / "10100001.parquet", [("v7", "2026-01-01", 1.0, "Aden", "2.1")])
    _net(monkeypatch, NEW, (5, 3))
    done = []
    real = lane.merge_cube

    def _spy(pid, *a, **k):
        done.append(pid)
        return real(pid, *a, **k)
    monkeypatch.setattr(lane, "merge_cube", _spy)
    lane.run(enumerate_releases=_rel({PID: "2026-08-01T08:30", 10100001: "2026-09-20T08:30"}),
             put=_Bucket(), max_cubes=1)
    assert done == [str(PID)], "the bigger cube, released first, goes first (R1092: never smallest-first)"


def test_size_breaks_a_tie_between_equal_releases(world, monkeypatch):
    _stored(world / "10100001.parquet", [("v7", "2026-01-01", 1.0, "Aden", "2.1")])
    assert os.path.getsize(world / "10100001.parquet") < os.path.getsize(world / f"{PID}.parquet")
    _net(monkeypatch, NEW, (5, 3))
    done = []
    real = lane.merge_cube

    def _spy(pid, *a, **k):
        done.append(pid)
        return real(pid, *a, **k)
    monkeypatch.setattr(lane, "merge_cube", _spy)
    lane.run(enumerate_releases=_rel({PID: REL, 10100001: REL}), put=_Bucket(), max_cubes=1)
    assert done == ["10100001"], "same release: the smaller cube first"


# --------------------------------------------------------------------------- #
# cubes we do not hold, and the store-absent guard
# --------------------------------------------------------------------------- #
def test_a_released_cube_we_do_not_hold_is_booked_as_debt(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL, 99999999: REL}), put=_Bucket())
    st = _state(world)
    assert st["new_cubes"] == {"99999999": REL}
    assert json.loads((world / "_lane_debt.json").read_text())["new_cubes"] == {"99999999": REL}
    assert st["cubes"]["99999999"]["not_held"] is True


def test_a_cube_the_ingest_record_says_we_hold_but_the_store_lacks_is_a_fault(world, monkeypatch):
    (world / "99999999.done").write_text("")
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL, 99999999: REL}), put=_Bucket())
    c = _state(world)["cubes"]["99999999"]
    assert c.get("merged") is None and "store fault" in c["last_error"]


def test_an_empty_store_is_unreachable_not_a_quiet_publisher(world, monkeypatch):
    os.remove(world / f"{PID}.parquet")
    _net(monkeypatch, NEW, (5, 3))
    with pytest.raises(SystemExit, match="ZERO cubes"):
        lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())


# --------------------------------------------------------------------------- #
# what may be served
# --------------------------------------------------------------------------- #
def test_serve_plan_rules():
    cat_parts = {f"statcan:{PID}#Aden"}
    cat_whole = {f"statcan:{PID}"}
    smap = {str(PID): {"dim": "geo"}}
    assert lane.serve_plan(str(PID), 10, ["geo"], smap, cat_parts) == ("geo", None, [])
    assert lane.serve_plan(str(PID), 10, ["geo"], {}, cat_parts)[1].startswith("served as parts")
    assert "lacks" in lane.serve_plan(str(PID), 10, ["uom"], smap, cat_parts)[1]
    dim, refusal, notes = lane.serve_plan(str(PID), 10, ["geo"], smap, set())
    assert (dim, refusal) == ("geo", None) and notes[0].startswith("not catalogued"), \
        "an uncatalogued cube is served (nothing written) plus debt, never refused (review P2)"
    assert lane.serve_plan(str(PID), 10, [], {}, cat_whole) == (None, None, [])
    dim, refusal, notes = lane.serve_plan(str(PID), lane.MAX_ROWS + 1, [], {}, cat_whole)
    assert dim is None and refusal is None and "over the" in notes[0], \
        "a whole cube past the cap is still served whole - a stale object is worse than a large one"


@pytest.mark.parametrize("n_rows", [10, 3_000_000, 3_000_001, 300_000_000])
@pytest.mark.parametrize("shape", ["whole", "parts_mapped", "parts_unmapped", "whole_and_parts",
                                   "whole_and_parts_unmapped"])
def test_the_lane_and_the_derive_tool_apply_ONE_rule(shape, n_rows):
    """Two writers of one key (found by AR-166, rule approved by AR-173, 2026-09-29): for every CATALOGUED
    shape, on both sides of the cap, jobs/statcan_lane.serve_plan and tools/derive_statcan_tables.pinned_split
    reach the SAME verdict - whole, parts under the same dim, or refuse. The lane served an over-cap whole
    cube whole while the tool refused it; a drift in either now fails here. The one shape where they differ
    by design - a cube with NO catalogued id - is pinned separately below."""
    pid = str(PID)
    cat = {"whole": {f"statcan:{pid}"}, "parts_mapped": {f"statcan:{pid}#Aden"},
           "parts_unmapped": {f"statcan:{pid}#Aden"},
           "whole_and_parts": {f"statcan:{pid}", f"statcan:{pid}#Aden"},
           "whole_and_parts_unmapped": {f"statcan:{pid}", f"statcan:{pid}#Aden"}}[shape]
    smap = ({} if shape in ("whole", "parts_unmapped", "whole_and_parts_unmapped")
            else {pid: {"dim": "geo", "parts": 2, "rows": 9}})
    dim, refusal, _notes = lane.serve_plan(pid, n_rows, ["geo"], smap, cat)
    lane_says = "refuse" if refusal else ("whole" if dim is None else f"parts:{dim}")
    t = lane._tool()
    tdim, _n = t.pinned_split(pid, n_rows, smap, lane.MAX_ROWS,
                              served_whole=f"statcan:{pid}" in cat,
                              served_parts=any("#" in s for s in cat))
    tool_says = "refuse" if tdim == "" else ("whole" if tdim is None else f"parts:{tdim}")
    assert lane_says == tool_says, (shape, n_rows, lane_says, tool_says)


def test_the_one_documented_divergence_a_cube_with_no_catalogued_id():
    """Not a conflict over a served key, because no key is served: the lane writes NOTHING for an uncatalogued cube
    (every id it would emit is catalogue debt, review P2), while the derive tool decides a split as a first derive
    does (CHOOSE). Pinned so a change to either is a deliberate edit here, never silent."""
    pid = str(PID)
    dim, refusal, notes = lane.serve_plan(pid, 3_000_001, ["geo"], {}, set())
    assert refusal is None and notes and notes[0].startswith("not catalogued")
    t = lane._tool()
    assert t.pinned_split(pid, 3_000_001, {}, lane.MAX_ROWS, served_whole=False, served_parts=False) == (t.CHOOSE, 0)


def test_a_parts_cube_with_no_recorded_split_stays_serve_owed(world, monkeypatch):
    smap = {"33333333": {"dim": "uom", "parts": 4, "rows": 900}}            # PID's entry is gone
    (world / "_split_map.json").write_text(json.dumps(smap))
    _net(monkeypatch, NEW, (5, 3))
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b)
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == REL and c.get("served") is None and b.put == {}
    assert "no split is recorded" in c["serve_refusal"]


def test_the_lane_never_writes_the_split_map(world, monkeypatch):
    before = (world / "_split_map.json").read_bytes()
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    assert (world / "_split_map.json").read_bytes() == before
    src = open(lane.__file__, encoding="utf-8").read()
    assert "open(SPLIT_MAP, encoding=\"utf-8\")" in src and "SPLIT_MAP, \"w\"" not in src


def test_an_unreadable_split_map_stops_the_launch(world, monkeypatch):
    (world / "_split_map.json").write_text("{not json")
    _net(monkeypatch, NEW, (5, 3))
    with pytest.raises(SystemExit, match="split map"):
        lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())


# --------------------------------------------------------------------------- #
# the reporter
# --------------------------------------------------------------------------- #
NOW = dt.datetime(2026, 9, 23, 12, 0, tzinfo=dt.timezone.utc)


def _prog(beat_h_ago, current=None, **owed):
    beat = (NOW - dt.timedelta(hours=beat_h_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
    o = {"merge": 0, "serve": 0, "quarantined": [], "new_cubes": 0, "oldest_owed_release": None}
    o.update(owed)
    return {"beat_utc": beat, "current": current, "state": "working" if current else "idle", "owed": o}


STATE = {"cubes": {"1": {"max_obs": "2026-08-01"}, "2": {"max_obs": "2026-09-01"}}}


def test_the_reporter_is_ok_when_current_and_passes_the_newest_obs():
    assert sc.verdict(STATE, _prog(0.5), NOW) == ("ok", sc.verdict(STATE, _prog(0.5), NOW)[1], "2026-09-01")


def test_the_reporter_is_red_without_any_record():
    with pytest.raises(DefinitiveError, match="no progress"):
        sc.verdict(None, None, NOW)


def test_the_reporter_allows_a_long_cube_its_estimate_but_no_more():
    cur = {"pid": "12100152", "phase": "merge", "est_min": 380}
    assert sc.verdict(STATE, _prog(9.0, current=cur), NOW)[0] == "ok", "380 min x 1.5 = 9.5 h"
    with pytest.raises(DefinitiveError, match="DEAD or wedged"):
        sc.verdict(STATE, _prog(10.0, current=cur), NOW)
    with pytest.raises(DefinitiveError, match="DEAD or wedged"):
        sc.verdict(STATE, _prog(3.5), NOW)              # idle: 3 h


def test_the_reporter_is_red_when_the_oldest_owed_release_is_past_the_sla():
    assert sc.verdict(STATE, _prog(0.1, merge=3, oldest_owed_release="2026-09-10T08:30"), NOW)[0] == "ok"
    with pytest.raises(DefinitiveError, match="BEHIND and NOT PROGRESSING"):
        sc.verdict(STATE, _prog(0.1, merge=3, oldest_owed_release="2026-09-08T08:30"), NOW)


def test_a_lane_behind_but_finishing_cubes_is_draining_not_red():
    """Round-2 advisory / design condition 7: the backlog is past the SLA on the first beat, so an
    age rule alone reads RED for the whole drain. Progress keeps it amber; no progress is red."""
    p = _prog(0.1, merge=300, oldest_owed_release="2026-07-29T08:30")
    p["last_progress_utc"] = (NOW - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    status, msg, _ = sc.verdict(STATE, p, NOW)
    assert status == "partial" and "DRAINING" in msg
    p["last_progress_utc"] = (NOW - dt.timedelta(hours=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with pytest.raises(DefinitiveError, match="NOT PROGRESSING"):
        sc.verdict(STATE, p, NOW)
    cur = {"pid": "12100152", "phase": "merge", "est_min": 380}                   # 9.5 h allowance
    p = dict(_prog(0.1, current=cur, merge=300, oldest_owed_release="2026-07-29T08:30"),
             last_progress_utc=(NOW - dt.timedelta(hours=8)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    assert sc.verdict(STATE, p, NOW)[0] == "partial", "a giant in flight earns its own allowance"


def test_the_draining_verdict_survives_idle_iterations_and_a_relaunch(world, monkeypatch):
    """Round 3, P8/P9: the stamp lived in the per-iteration Progress, so the idle iteration after a
    served cube - and every relaunch - published a beat without it, and a healthy drain read red."""
    _stored(world / "10100001.parquet", [("v7", "2026-01-01", 1.0, "Aden", "2.1")])
    monkeypatch.setattr(sc, "_cube_counts", lambda pid: (5, 3))
    monkeypatch.setattr(sc, "_get", lambda ep, **k: {"status": "SUCCESS",
                                                     "object": f"https://example.invalid/{ep}.zip"})

    def _download(url, dest, tries=5, meta=None):
        _zip(dest, NEW)
        if "10100001" in url:                     # this cube's transfer keeps breaking: owed, backing off
            with open(dest, "r+b") as f:
                f.truncate(os.path.getsize(dest) // 2)
        return os.path.getsize(dest)
    monkeypatch.setattr(sc, "_download", _download)
    rel = {PID: "2026-07-30T08:30", 10100001: "2026-07-30T08:30"}              # both past the SLA
    lane.run(enumerate_releases=_rel(rel), put=_Bucket())                       # iteration 1: serves PID
    now = dt.datetime.now(dt.timezone.utc)

    def _verdict():
        return sc.verdict(_state(world), json.loads((world / "_lane_progress.json").read_text()), now)
    assert _verdict()[0] == "partial" and "DRAINING" in _verdict()[1]
    lane.run(enumerate_releases=_rel(rel), put=_Bucket())                       # iteration 2: idle
    assert "DRAINING" in _verdict()[1], "an idle iteration must not erase the progress stamp"
    monkeypatch.setattr(lane, "_now", lambda: dt.datetime.now(dt.timezone.utc))  # a relaunch: new run()
    lane.run(enumerate_releases=_rel(rel), put=_Bucket())
    assert "DRAINING" in _verdict()[1]


def test_a_stamp_from_the_future_vouches_for_nothing():
    fut = (NOW + dt.timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%SZ")
    p = dict(_prog(0.1, merge=3, oldest_owed_release="2026-07-29T08:30"), last_progress_utc=fut)
    with pytest.raises(DefinitiveError, match="NOT PROGRESSING"):
        sc.verdict(STATE, p, NOW)
    with pytest.raises(DefinitiveError, match="DEAD or wedged"):
        sc.verdict(STATE, dict(_prog(0.1), beat_utc=fut), NOW)


def test_the_lane_records_progress_when_it_finishes_work(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    prog = json.loads((world / "_lane_progress.json").read_text())
    assert prog.get("last_progress_utc"), prog


def test_the_reporter_names_quarantined_cubes_as_partial():
    status, msg, _ = sc.verdict(STATE, _prog(0.1, quarantined=["24100058"]), NOW)
    assert status == "partial" and "24100058" in msg


def test_a_cube_failing_transiently_again_and_again_is_red_not_ok():
    """Review P3: 60 transient failures (a .done with no store object) read 'ok - lane current'."""
    st = {"cubes": {"24100058": {"release": "2026-09-20T08:30", "transient_fails": 6,
                                 "last_error": "the ingest record says it is held; the store does not"}}}
    owed = lane.summarise(st)
    assert owed["failing"] and "store does not" in owed["failing"][0]
    with pytest.raises(DefinitiveError, match="FAILING"):
        sc.verdict(STATE, dict(_prog(0.1), owed=owed), NOW)
    st["cubes"]["24100058"]["transient_fails"] = 5
    assert sc.verdict(STATE, dict(_prog(0.1), owed=lane.summarise(st)), NOW)[0] == "ok"


def test_a_serve_refusal_is_named_and_kept_off_the_age_clock():
    """Review P2: a refusal nothing can clear aged into a permanent RED."""
    st = {"cubes": {"24100058": {"release": "2026-08-01T08:30", "merged": "2026-08-01T08:30",
                                 "serve_refusal": "served as parts but no split is recorded"}}}
    owed = lane.summarise(st)
    assert owed["oldest_owed_release"] is None and owed["serve_refused"]
    status, msg, _ = sc.verdict(STATE, dict(_prog(0.1), owed=owed), NOW)
    assert status == "partial" and "cannot be reproduced" in msg


def test_old_new_cube_debt_turns_amber():
    st = {"cubes": {}, "new_cubes": {"99999999": "2026-08-01T08:30"}}
    status, msg, _ = sc.verdict(STATE, dict(_prog(0.1), owed=lane.summarise(st)), NOW)
    assert status == "partial" and "not held" in msg
    st["new_cubes"] = {"99999999": "2026-09-20T08:30"}
    assert sc.verdict(STATE, dict(_prog(0.1), owed=lane.summarise(st)), NOW)[0] == "ok"


def test_the_reporter_writes_nothing_and_changes_no_keys(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    monkeypatch.setattr(sc, "LANE_STATE", lane.STATE)
    monkeypatch.setattr(sc, "LANE_PROGRESS", lane.PROGRESS)
    before = {p: (world / p).read_bytes() for p in os.listdir(world) if os.path.isfile(world / p)}
    res = sc.update(None, None)
    assert res.status == "ok" and res.changed_keys == {} and res.last_obs_date == "2026-03-01"
    assert {p: (world / p).read_bytes() for p in os.listdir(world) if os.path.isfile(world / p)} == before


def _heartbeat():
    spec = importlib.util.spec_from_file_location("_gh_lane", os.path.join(ROOT, "tools",
                                                                           "guard_heartbeat.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_ci_sees_a_dead_or_lagging_lane_through_the_guard_heartbeat(monkeypatch):
    """statcan is run_location: local, so the cloud health gate does not judge it; the heartbeat CI
    already checks is where a dead lane must show (design review finding 8). Same predicate as the
    reporter."""
    gh = _heartbeat()
    now = dt.datetime.now(dt.timezone.utc)
    fresh = _prog(0.2)
    fresh["beat_utc"] = (now - dt.timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert gh._lane_problem(fresh, now) is None
    stale = dict(fresh, beat_utc=(now - dt.timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    assert "DEAD or wedged" in gh._lane_problem(stale, now)
    behind = dict(fresh, owed={"merge": 9, "oldest_owed_release": "2026-07-29T08:30"})
    assert "BEHIND" in gh._lane_problem(behind, now)
    quarantined = dict(fresh, owed={"quarantined": ["24100058"]})
    assert gh._lane_problem(quarantined, now) is None, "a quarantine needs a human, not a red run"
    assert "unreadable" in gh._lane_problem({"unreadable": "ValueError"}, now)
    monkeypatch.setattr(gh, "_lane_expected", lambda: True)
    assert "never run" in gh._lane_problem(None, now)
    monkeypatch.setattr(gh, "_lane_expected", lambda: False)
    assert gh._lane_problem(None, now) is None


def test_the_ci_check_fails_on_a_stale_lane_and_names_an_older_publisher(monkeypatch, capsys):
    gh = _heartbeat()
    now = dt.datetime.now(dt.timezone.utc)
    beat = {"utc": now.isoformat(), "host": "ws", "jobs_alive": [], "tracked": [], "table_ok": True,
            "emptiness": {"ran": True, "fetch_without_write": 0}}

    class _C:
        def __init__(self, body):
            self.body = body

        def get_object(self, Bucket=None, Key=None):             # noqa: N803
            return {"Body": io.BytesIO(json.dumps(self.body).encode("utf-8"))}
    stale = dict(_prog(0), beat_utc=(now - dt.timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    monkeypatch.setattr(gh.r2_util, "client", lambda write=False: _C(dict(beat, statcan_lane=stale)))
    assert gh.check(45.0) == 1 and "STATCAN LANE" in capsys.readouterr().out
    fresh = dict(_prog(0), beat_utc=now.strftime("%Y-%m-%dT%H:%M:%SZ"))
    monkeypatch.setattr(gh.r2_util, "client", lambda write=False: _C(dict(beat, statcan_lane=fresh)))
    assert gh.check(45.0) == 0
    monkeypatch.setattr(gh.r2_util, "client", lambda write=False: _C(beat))       # older publisher
    assert gh.check(45.0) == 0 and "predates the statcan lane" in capsys.readouterr().out


# --------------------------------------------------------------------------- #
# one writer
# --------------------------------------------------------------------------- #
_HOLDER = ("import sys, time; sys.path.insert(0, sys.argv[1]); from updater import writer_lock as w; "
           "w.LOCK_DIR = sys.argv[2]; assert w.acquire('statcan_writer', 'test holder'); "
           "print('held', flush=True); time.sleep(60)")


def test_a_live_holder_refuses_every_other_writer_and_a_dead_one_does_not(tmp_path, monkeypatch):
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path))
    p = subprocess.Popen([sys.executable, "-c", _HOLDER, ROOT, str(tmp_path)],
                         stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "held"
        assert writer_lock.owner("statcan_writer")["pid"] == p.pid
        with pytest.raises(SystemExit, match="REFUSING core.derive_csv"):
            writer_lock.refuse_if_held("statcan_writer", "core.derive_csv")
        assert writer_lock.acquire("statcan_writer") is False
    finally:
        p.kill()
        p.wait()
    assert writer_lock.owner("statcan_writer") is None, "a dead owner's file is stale"
    assert writer_lock.acquire("statcan_writer") is True
    writer_lock.refuse_if_held("statcan_writer", "self")          # the holder itself passes
    writer_lock.release("statcan_writer")
    assert not os.path.exists(writer_lock.lock_path("statcan_writer"))


def test_a_recycled_pid_is_not_the_owner(tmp_path, monkeypatch):
    """R600: this process's pid with another start time is a DIFFERENT process."""
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path))
    with open(writer_lock.lock_path("statcan_writer"), "w") as fh:
        json.dump({"pid": os.getpid(), "started": time.time() - 86400}, fh)
    assert writer_lock.owner("statcan_writer") is None


def test_an_unreadable_lock_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path))
    with open(writer_lock.lock_path("statcan_writer"), "w") as fh:
        fh.write("{garbage")
    with pytest.raises(SystemExit, match="cannot be judged"):
        writer_lock.refuse_if_held("statcan_writer", "a writer")


def test_the_other_statcan_writers_TAKE_the_lock():
    """Round-2 P6: checking alone was one-way - a writer that passed the check held nothing, and the
    lane acquired in the gap between its iterations and served over it."""
    for rel in ("core/derive_csv.py", "tools/upload_statcan_store.py", "jobs/ingest_statcan.py",
                "tools/derive_statcan_tables.py", "tools/derive_csv_bulk.py"):
        src = open(os.path.join(ROOT, rel), encoding="utf-8").read()
        assert 'hold_or_refuse("statcan_writer"' in src, rel
        assert 'refuse_if_held("statcan_writer"' not in src, rel


_OTHER_WRITER = ("import sys, time; sys.path.insert(0, sys.argv[1]); from updater import writer_lock as w; "
                 "w.LOCK_DIR = sys.argv[2]; w.hold_or_refuse('statcan_writer', 'a derive'); "
                 "print('writing', flush=True); time.sleep(60)")


def test_a_writer_that_holds_the_lock_keeps_the_lane_out(tmp_path, monkeypatch):
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path))
    p = subprocess.Popen([sys.executable, "-c", _OTHER_WRITER, ROOT, str(tmp_path)],
                         stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "writing"
        assert writer_lock.acquire("statcan_writer", "jobs/statcan_lane.py") is False, \
            "the lane must not start an iteration while another writer is writing"
    finally:
        p.kill()
        p.wait()
    assert writer_lock.acquire("statcan_writer", "jobs/statcan_lane.py") is True


def test_the_lane_holding_the_lock_keeps_another_writer_out(tmp_path, monkeypatch):
    monkeypatch.setattr(writer_lock, "LOCK_DIR", str(tmp_path))
    assert writer_lock.acquire("statcan_writer", "jobs/statcan_lane.py")
    try:
        r = subprocess.run([sys.executable, "-c", _OTHER_WRITER, ROOT, str(tmp_path)],
                           capture_output=True, text=True, timeout=60)
        assert r.returncode != 0 and "REFUSING a derive" in (r.stderr + r.stdout), (r.stdout, r.stderr)
    finally:
        writer_lock.release("statcan_writer")
    src = open(os.path.join(ROOT, "tools", "_delete_statcan_r2.py"), encoding="utf-8").read()
    # main's DEFUSED refusal (tests/test_defused_one_shots) stands before any import that could delete
    assert src.index("raise SystemExit(\"tools/_delete_statcan_r2.py is DEFUSED") < src.index("import boto3")


def test_the_lane_sets_r2_when_unset_and_refuses_any_other_backend(monkeypatch):
    class _Cfg:
        BACKEND = "local"
    env, cfg = {}, _Cfg()
    lane.pin_backend(env, cfg)
    assert env["AQUEDUCT_BACKEND"] == "r2" and cfg.BACKEND == "r2"
    with pytest.raises(SystemExit, match="must be r2"):
        lane.pin_backend({"AQUEDUCT_BACKEND": "local"}, _Cfg())
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    from core import cutover
    monkeypatch.setattr(cutover, "is_cut_over", lambda: False)
    # a network tripwire: if pin ordering ever regressed, main would reach StatCan (review round 3, R7)
    monkeypatch.setattr(sc, "_changed_releases", lambda *a, **k: pytest.fail("the lane reached the network"))
    with pytest.raises(SystemExit, match="must be r2"):
        lane.main([])                                   # before any lock, network or store


# --------------------------------------------------------------------------- #
# the orchestrator leaves a lane-served source alone
# --------------------------------------------------------------------------- #
def test_statcan_is_served_by_its_lane_and_the_csv_phase_skips_it():
    orchestrate._served_by_lane.__dict__.pop("_cache", None)
    assert orchestrate._served_by_lane("statcan") is True
    assert orchestrate._served_by_lane("fhfa") is False
    src = open(orchestrate.__file__, encoding="utf-8").read()
    assert ('_should_derive_csvs(status, getattr(res, "changed_keys", None)) and not dry and not '
            '_served_by_lane(unit.source_id)') in src


def test_a_mistyped_served_by_is_a_registry_error():
    bad = {"sources": [{"source_id": "x", "strategy": "extend_by_date", "cadence": "weekly",
                        "served_by": "lanes"}]}
    assert any("served_by" in p for p in registry.validate(bad))


# --------------------------------------------------------------------------- #
# the store merge's memory limit (2026-10-10: 23 cubes failed every merge under the cloud runner's 2 GB)
# --------------------------------------------------------------------------- #
def _gb(limit: str) -> float:
    assert limit.endswith("GB"), limit
    return float(limit[:-2])


def _record_merge_kwargs(monkeypatch):
    seen = []
    real = lane.merge.merge_and_write_bounded

    def _recorded(*a, **k):
        seen.append(dict(k))
        return real(*a, **k)
    monkeypatch.setattr(lane.merge, "merge_and_write_bounded", _recorded)
    return seen


def test_the_lane_merges_under_its_own_memory_limit(world, monkeypatch):
    """merge.BOUNDED_MEMORY_LIMIT is sized for the 16 GB cloud runner. The lane runs on the workstation only
    and must hand the merge its own, larger limit - with the default every merge of a cube of some millions
    of rows ended in DuckDB's OutOfMemoryException, and 23 such cubes never merged in the lane (read
    2026-10-10; the lane itself went on with the smaller cubes)."""
    monkeypatch.delenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", raising=False)
    seen = _record_merge_kwargs(monkeypatch)
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    assert len(seen) == 1, "the cube was merged once"
    assert seen[0]["memory_limit"] == lane.MERGE_MEMORY_LIMIT
    assert _gb(lane.MERGE_MEMORY_LIMIT) >= 16, "the largest cube was measured to merge under 16 GB, no smaller limit was"
    assert _gb(lane.MERGE_MEMORY_LIMIT) > _gb(lane.merge.BOUNDED_MEMORY_LIMIT), "not the cloud runner's limit"
    assert _state(world)["cubes"][str(PID)]["merged"] == REL, "and the merge went through"


def test_the_environment_still_sets_the_lanes_merge_memory(world, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", "5GB")
    seen = _record_merge_kwargs(monkeypatch)
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    assert [k["memory_limit"] for k in seen] == ["5GB"]
    monkeypatch.setenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", "")
    assert lane._merge_memory() == lane.MERGE_MEMORY_LIMIT, "an empty value is no value"


def test_the_second_merge_call_gets_the_limit_too(world, monkeypatch):
    """A cube with more series than the changed-key report's cap takes the lane's OTHER merge call (cube
    12100152: about 17.5 million series). The cap is lowered here so that the test cube takes it."""
    monkeypatch.delenv("AQUEDUCT_BOUNDED_MERGE_MEMORY", raising=False)
    monkeypatch.setattr(lane.merge, "CHANGED_KEYS_CAP", 0)
    seen = _record_merge_kwargs(monkeypatch)
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket())
    assert len(seen) == 1 and "report_changed_keys" not in seen[0], "the other call was taken"
    assert seen[0]["memory_limit"] == lane.MERGE_MEMORY_LIMIT
    assert _state(world)["cubes"][str(PID)]["merged"] == REL


def test_every_store_merge_of_the_lane_passes_the_limit():
    """The lane has two merge calls and no third: the two tests above reach one each, and this pins the count
    by the source, so a new call cannot come in without the limit."""
    src = open(lane.__file__, encoding="utf-8").read()
    assert src.count("merge.merge_and_write_bounded(") == 2
    assert src.count("memory_limit=_merge_memory())") == 2


# --------------------------------------------------------------------------- #
# 2026-11-22 (owner leave): stale_upstream, the pre-floor reconcile, the CIMT history floor
# --------------------------------------------------------------------------- #
def _ends(end, freq=6, err=None, pid=PID):
    """An injected publisher_ends: {pid: {end, freq}} as getAllCubesListLite gives it, or an error."""
    return lambda: ({} if err else {str(pid): {"end": end, "freq": freq}}, err)


def _since_rel(mapping):
    """An enumeration that HONOURS `since` (drops releases before it), as _changed_releases does - so a
    lane that does not ask for every cube loses its pre-floor reconcile members."""
    return lambda since: {p: rt for p, rt in mapping.items() if rt[:10] >= since.isoformat()}


def _owed(d):
    return json.loads((d / "_lane_progress.json").read_text())["owed"]


def test_network_guard_records_and_fails_a_reaching_test(_no_network):
    """The guard itself can fail: a call is recorded and refused (and cleared here so this test passes)."""
    with pytest.raises(_NetworkCalled):
        sc._get("getAllCubesListLite", tries=1, timeout=1)
    assert _no_network == [f"{sc.BASE}/getAllCubesListLite"]
    _no_network.clear()


def test_a_zip_that_ends_before_the_publisher_is_stale_upstream_not_merged(world, monkeypatch, capsys):
    _net(monkeypatch, NEW, (5, 3))                                  # the zip ends 2026-03-01
    b = _Bucket()
    lane.run(enumerate_releases=_rel({PID: REL}), put=b, ends_fn=_ends("2026-06-01"))
    out = capsys.readouterr().out
    assert (f"[lane] {PID}: merge stale_upstream (merged; the full-table zip ends 2026-03-01, the publisher's "
            f"cube ends 2026-06-01: 3 period(s) behind, frequency 6)") in out
    assert f"[lane] {PID}: merge merged\n" not in out
    c = _state(world)["cubes"][str(PID)]
    u = c["upstream"]
    assert (u["class"], u["lag"], u["release"], u["zip_end"]) == ("stale_upstream", 3, REL, "2026-03-01")
    assert c["merged"] == c["served"] == REL, "the merge itself is unchanged: a stale zip still merges"
    assert ("v1", "2026-02-01", 2.5, "Windsor - other locations") in _rows(world / f"{PID}.parquet")
    o = _owed(world)
    assert o["stale_upstream"] == [{"pid": str(PID), "release": REL, "zip_end": "2026-03-01",
                                    "publisher_end": "2026-06-01", "lag": 3}]
    assert o["upstream"]["stale_upstream"] == 1 and o["oldest_owed_release"] is None, "off the owed clock"


def test_a_zip_that_reaches_the_publisher_is_current_and_logged_as_before(world, monkeypatch, capsys):
    _net(monkeypatch, SAME, (4, 3))                                  # the zip ends 2026-02-01
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends("2026-02-01"))
    assert f"[lane] {PID}: merge merged\n" in capsys.readouterr().out
    assert _state(world)["cubes"][str(PID)]["upstream"]["class"] == "current"
    # the UNCHANGED path (an identical later release) writes the record too
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), now_fn=_hours(2),
             ends_fn=_ends("2026-06-01"))
    c = _state(world)["cubes"][str(PID)]
    assert c["served"] == "2026-09-19T08:30" and c["upstream"]["release"] == "2026-09-19T08:30"
    assert c["upstream"]["class"] == "stale_upstream"
    assert "merge stale_upstream (unchanged;" in capsys.readouterr().out
    o = _owed(world)
    assert o["stale_upstream"] and o["upstream"] == {"current": 0, "ahead": 0, "stale_upstream": 1, "unmeasured": 0}


@pytest.mark.parametrize("zip_end, end, freq, want", [
    ("2024-12-31", "2025-01-01", 12, ("stale_upstream", 1)),        # annual, period-end store
    ("2025-12-31", "2025-01-01", 12, ("current", 0)),
    ("2025-01-01", "2025-01-01", 12, ("current", 0)),               # period-start store
    ("2025-10-01", "2026-01-01", 9, ("stale_upstream", 1)),         # quarterly
    ("2026-01-01", "2026-01-01", 9, ("current", 0)),
    ("2026-11-07", "2026-11-07", 2, ("current", 0)),                # weekly: compare()'s own rule
    ("2026-11-06", "2026-11-07", 2, ("stale_upstream", 1)),
    ("2026-11-13", "2026-11-07", 2, ("current", 0)),
    ("2026-11-14", "2026-11-07", 2, ("ahead", 0)),
    ("2023-09-01", "2026-09-01", 6, ("stale_upstream", 36)),        # CIMT
])
def test_the_comparison_is_by_frequency(zip_end, end, freq, want):
    r = lane.classify_upstream(zip_end, {"end": end, "freq": freq})
    assert (r["class"], r["lag"]) == want


@pytest.mark.parametrize("zip_end, pub, why", [
    ("2026-03-01", {"error": "HTTP 503"}, "publisher end not read: HTTP 503"),
    ("2026-03-01", {}, "no record"),
    ("2026-03-01", {"end": None, "freq": 6}, "unparseable publisher date"),
    ("2026-03-01", {"end": "2026-06-15", "freq": 6}, "not a period start"),
    ("2026-03-01", {"end": "2026-06-01", "freq": 99}, "unknown frequencyCode"),
    ("2026-03-01", {"end": "2026-06-01", "freq": True}, "malformed frequencyCode"),
    ("2026-03-01", {"end": "2026-06-01", "freq": "6"}, "unknown frequencyCode"),
    (None, {"end": "2026-06-01", "freq": 6}, "no end date"),
    ("not-a-date", {"end": "2026-06-01", "freq": 6}, "unparseable zip end"),
])
def test_what_cannot_be_compared_is_unmeasured_never_current(zip_end, pub, why):
    r = lane.classify_upstream(zip_end, pub)
    assert r["class"] == "unmeasured" and why in r["reason"]


def test_an_unread_publisher_end_is_unmeasured_and_the_merge_goes_on(world, monkeypatch, capsys):
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends(None, err="TransientError: x"))
    out = capsys.readouterr().out
    assert "publisher end dates NOT read this enumeration (TransientError: x)" in out
    assert f"[lane] {PID}: merge merged (publisher end unmeasured: publisher end not read: TransientError: x)" in out
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == c["served"] == REL and c["upstream"]["class"] == "unmeasured"
    assert _owed(world)["upstream_unmeasured"] == [
        {"pid": str(PID), "release": REL, "reason": "publisher end not read: TransientError: x"}]


def test_a_raising_classifier_never_undoes_a_published_merge(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))

    def _boom(*a, **k):
        raise KeyError("boom")
    monkeypatch.setattr(lane, "classify_upstream", _boom)
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends("2026-03-01"))
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == c["served"] == REL and not c.get("transient_fails")
    assert c["upstream"]["class"] == "unmeasured" and "classifier raised KeyError" in c["upstream"]["reason"]


def test_the_end_is_read_after_the_releases_and_before_the_fetch(world, monkeypatch):
    """Round-2 review R2012 F1 (T12b). StatCan releases between the release read and the end read; the
    zip the lane then fetches is still the OLD one (inside the rebuild window). Read after the releases,
    the end is the NEW one and the old zip reads stale_upstream - true of it. Read before them (the
    rev-1 order) it read 'current' and settled the new release over old data. And an end that moves
    AFTER the fetch is never seen."""
    _net(monkeypatch, NEW, (5, 3))                                   # the (old) zip ends 2026-03-01
    pub = {"end": "2026-03-01"}
    reads = []

    def _ends_now():
        reads.append(pub["end"])
        return {str(PID): {"end": pub["end"], "freq": 6}}, None

    def _enum(since):
        out = {PID: REL}
        pub["end"] = "2026-06-01"                                    # the release lands after this read
        return out
    real_download = sc._download

    def _download(url, dest, tries=5, meta=None):
        got = real_download(url, dest, tries, meta=meta)
        pub["end"] = "2026-09-01"                                    # moves after the fetch: never seen
        return got
    monkeypatch.setattr(sc, "_download", _download)
    lane.run(enumerate_releases=_enum, put=_Bucket(), ends_fn=_ends_now)
    c = _state(world)["cubes"][str(PID)]
    assert reads == ["2026-06-01"], "one end read, after the release list and before the fetch"
    assert c["upstream"]["class"] == "stale_upstream" and c["upstream"]["publisher_end"] == "2026-06-01"
    assert c["publisher"]["end"] == "2026-06-01"


def test_the_end_dates_are_read_only_when_a_merge_is_owed(world, monkeypatch):
    _net(monkeypatch, NEW, (5, 3))
    calls = []

    def _ends_now():
        calls.append(1)
        return {str(PID): {"end": "2026-03-01", "freq": 6}}, None
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends_now)
    assert calls == [1]
    # an hour later, nothing new released: the lane enumerates, owes nothing, reads no end dates
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends_now, now_fn=_hours(2))
    assert calls == [1] and _state(world)["last_enum_utc"] > lane._iso(lane._now() + dt.timedelta(hours=1))
    # a QUARANTINED cube is merge-owed on paper but never worked: it must not trigger the read either
    # (verification review V-F2: 49 quarantined cubes would make the GET every idle hour)
    st = _state(world)
    st["cubes"]["10100001"] = {"release": REL, "quarantined": True, "fail_release": REL, "fails": 3}
    (world / "_lane_state.json").write_text(json.dumps(st))
    lane.run(enumerate_releases=_rel({PID: REL, 10100001: REL}), put=_Bucket(), ends_fn=_ends_now,
             now_fn=_hours(4))
    assert calls == [1], "a quarantined cube triggered the end-date read"
    assert _state(world)["last_enum_utc"] > lane._iso(lane._now() + dt.timedelta(hours=3))


def test_publisher_ends_reads_the_cube_list_and_fails_quietly(monkeypatch):
    monkeypatch.setattr(sc, "_LITE_FLOOR", 2)
    lite = [{"productId": 12100152, "cubeEndDate": "2026-09-01T04:00:00Z", "frequencyCode": 6},
            {"productId": 10100085, "cubeEndDate": "", "frequencyCode": 2}, "junk", {"cubeEndDate": "x"}]
    got = []

    def _get(ep, **k):
        got.append((ep, k))
        return lite
    ends, err = lane.publisher_ends(_get)
    assert err is None and got == [("getAllCubesListLite", {"tries": lane.ENDS_TRIES, "timeout": lane.ENDS_TIMEOUT_S})]
    assert ends == {"12100152": {"end": "2026-09-01", "freq": 6}, "10100085": {"end": None, "freq": 2}}
    assert lane.publisher_ends(lambda ep, **k: {"object": lite})[0]["12100152"]["end"] == "2026-09-01"
    assert "below the 2 floor" in lane.publisher_ends(lambda ep, **k: lite[:1])[1]
    assert "no list" in lane.publisher_ends(lambda ep, **k: {"status": "FAILED"})[1]

    def _raise(ep, **k):
        raise sc.TransientError("statcan getAllCubesListLite HTTP 503")
    ends, err = lane.publisher_ends(_raise)
    assert ends == {} and "TransientError" in err and "503" in err


def test_an_old_stale_record_does_not_count_for_a_later_release():
    st = {"cubes": {"1": {"release": "r2", "merged": "r2", "served": "r2",
                          "upstream": {"release": "r1", "class": "stale_upstream", "zip_end": "a",
                                       "publisher_end": "b", "lag": 1}},
                    "2": {"release": "r2", "merged": "r1", "served": "r1",
                          "upstream": {"release": "r1", "class": "unmeasured"}}}}
    o = lane.summarise(st)
    assert o["stale_upstream"] == [] and o["upstream_unmeasured"] == []
    assert o["upstream"] == {"current": 0, "ahead": 0, "stale_upstream": 0, "unmeasured": 0}


def test_the_reporter_and_ci_judge_the_same_with_or_without_the_new_lists(world, monkeypatch):
    gh = _heartbeat()
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends("2026-06-01"))
    st = _state(world)
    prog = json.loads((world / "_lane_progress.json").read_text())
    assert prog["owed"]["stale_upstream"], "the record under test carries a stale entry"
    bare = json.loads(json.dumps(prog))
    for k in ("stale_upstream", "upstream_unmeasured", "history_held", "upstream"):
        bare["owed"].pop(k)
    now = dt.datetime.now(dt.timezone.utc)
    assert sc.verdict(st, prog, now) == sc.verdict(st, bare, now)
    assert gh._lane_problem(prog, now) == gh._lane_problem(bare, now) is None


# --- the pre-floor reconcile ------------------------------------------------- #
BRIEF_39 = set("""10100085 13100768 13100783 13100810 13100879 18100007 18100139 18100140 23100001 23100073
23100268 23100272 35100181 35100182 35100185 36100042 36100652 37100264 37100265 37100266 37100267 37100268
37100271 37100272 37100273 37100274 37100279 37100280 37100281 37100282 37100283 37100284 37100285 37100286
37100287 37100288 37100292 38100032 38100141""".split())


def test_the_reconcile_and_history_constants_are_the_measured_sets():
    r = lane.RECONCILE_PIDS
    assert len(r) == 143 and all(len(p) == 8 and p.isdigit() for p in r)
    assert len(BRIEF_39) == 39 and BRIEF_39 - r == {"10100085"}, "38 of the brief's 39; 10100085 is not owed"
    assert {"32100099", "36100038", "36100474", "36100608", "36100610", "36100611", "36100655"} <= r
    assert lane.HISTORY_FLOOR_PIDS == {f"121001{n}" for n in range(47, 53)}
    assert not (r & lane.HISTORY_FLOOR_PIDS)
    assert lane.ENUM_ALL.isoformat() < lane.FLOOR


def _copy_cube(world, pid):
    import shutil
    shutil.copy(world / f"{PID}.parquet", world / f"{pid}.parquet")


def test_a_reconcile_member_is_owed_merged_and_served_and_nothing_else_old_is(world, monkeypatch, capsys):
    for p in ("10100001", "10100002", "10100003", "10100004"):
        _copy_cube(world, p)
    monkeypatch.setattr(lane, "RECONCILE_PIDS", frozenset({"10100001", "10100004"}))
    _net(monkeypatch, NEW, (5, 3))
    rel = {10100001: "2026-06-10T12:30",                            # a member, released before the floor
           10100004: "2001-03-05T12:30",                            # a member released LONG before it: the
                                                                    # enumeration must reach every listed cube
           10100002: "2026-07-28T23:59",                            # NOT a member, one minute before the floor
           10100003: "2026-07-29T00:01",                            # ON the floor date: owed, as before
           PID: REL}
    lane.run(enumerate_releases=_since_rel(rel), put=_Bucket(), ends_fn=lambda: ({}, None))
    st = _state(world)
    assert set(st["cubes"]) == {"10100001", "10100003", "10100004", str(PID)}, \
        "no entry for a non-member before the floor"
    for p, r in (("10100001", "2026-06-10T12:30"), ("10100004", "2001-03-05T12:30"),
                 ("10100003", "2026-07-29T00:01"), (str(PID), REL)):
        assert st["cubes"][p]["merged"] == st["cubes"][p]["served"] == r
    out = capsys.readouterr().out
    assert "[lane] reconcile: 2 of 2 pre-floor cube(s) newly owed; 2 listed; missing from the publisher list: []" in out
    # a later enumeration with nothing new prints no reconcile line
    lane.run(enumerate_releases=_since_rel(rel), put=_Bucket(), ends_fn=lambda: ({}, None), now_fn=_hours(2))
    assert "reconcile:" not in capsys.readouterr().out
    assert lane.select_releases({10100002: "2026-07-28T23:59"}, lane.FLOOR) == {}
    assert lane.select_releases({10100003: "2026-07-29T00:00"}, lane.FLOOR) == {10100003: "2026-07-29T00:00"}


def test_a_member_re_released_after_the_floor_is_not_counted_as_reconciled(world, monkeypatch, capsys):
    """The receipt counts a member only when its release is BEFORE the floor (V1): a member re-released
    since is an ordinary owed cube, and counting it would inflate the 143 receipt."""
    monkeypatch.setattr(lane, "RECONCILE_PIDS", frozenset({str(PID)}))
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_since_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    assert "reconcile:" not in capsys.readouterr().out
    assert _state(world)["cubes"][str(PID)]["merged"] == REL


def test_a_reconcile_member_missing_from_the_publisher_list_is_named(world, monkeypatch, capsys):
    monkeypatch.setattr(lane, "RECONCILE_PIDS", frozenset({str(PID), "99999998"}))
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_since_rel({PID: "2026-07-01T08:30"}), put=_Bucket(), ends_fn=lambda: ({}, None))
    out = capsys.readouterr().out
    assert "reconcile: 1 of 2 pre-floor cube(s) newly owed; 1 listed; missing from the publisher list: ['99999998']" in out
    assert _state(world)["cubes"][str(PID)]["merged"] == "2026-07-01T08:30"


# --- the history floor ------------------------------------------------------- #
def _history_world(world, monkeypatch, stored):
    """PID armed, its stored copy replaced by `stored` rows (series_key, date, value)."""
    monkeypatch.setattr(lane, "HISTORY_FLOOR_PIDS", frozenset({str(PID)}))
    _stored(world / f"{PID}.parquet", [(k, d, v, "Aden", "2.1") for k, d, v in stored])
    return (world / f"{PID}.parquet").read_bytes()


STORED_2013 = [("v3", "2013-01-01", 1.0), ("v3", "2014-01-01", 2.0)]


def test_a_refresh_that_cuts_the_history_is_held_on_its_first_attempt(world, monkeypatch, capsys):
    before = _history_world(world, monkeypatch, STORED_2013)
    calls = []
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5"), _row("2014-02", "Aden", "v3", "2.1", "3")],
         (2, 1), calls=calls)
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert len(calls) == 1 and c["quarantined"] is True and c["fail_release"] == REL
    assert c["history_hold"]["stored_first"] == "2013-01-01" and c["history_hold"]["new_first"] == "2014-01-01"
    assert "HISTORY FLOOR" in c["last_error"] and c.get("merged") is None
    assert (world / f"{PID}.parquet").read_bytes() == before, "the store is untouched"
    o = _owed(world)
    assert o["history_held"] == [{"pid": str(PID), "release": REL, "new_first": "2014-01-01",
                                  "stored_first": "2013-01-01"}]
    assert o["quarantined"] == [str(PID)] and o["oldest_owed_release"] is None
    out = capsys.readouterr().out
    assert f"[lane] {PID}: HELD by the history floor" in out
    assert f"[lane] {PID}: merge definitive (HISTORY FLOOR" in out, "a hold is never logged as transient"
    why = c["history_hold"]["reason"]
    assert len(why) > 300 and why.startswith("HISTORY FLOOR") and "(b) replace with the new vintage" in why \
        and "owner's decision" in why, "the full decision text survives (last_error is cut at 300)"
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None), now_fn=_hours(2))
    assert len(calls) == 1, "held for this release: not downloaded again"


def test_blank_old_periods_cannot_slip_past_the_history_floor(world, monkeypatch):
    """The merge keeps the LAST row per key whatever its value: a refresh that keeps 2013 with a blank
    value would blank the stored 2013 value. The gate compares the first VALUED dates."""
    before = _history_world(world, monkeypatch, STORED_2013)
    _net(monkeypatch, [_row("2013-01", "Aden", "v3", "2.1", ""), _row("2014-01", "Aden", "v3", "2.1", "2.5")],
         (2, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c["quarantined"] is True and c["history_hold"]["new_first"] == "2014-01-01"
    assert (world / f"{PID}.parquet").read_bytes() == before


def test_a_refresh_with_no_value_at_all_is_held(world, monkeypatch):
    before = _history_world(world, monkeypatch, STORED_2013)
    _net(monkeypatch, [_row("2013-01", "Aden", "v3", "2.1", ""), _row("2014-01", "Aden", "v3", "2.1", "")], (2, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c["quarantined"] is True and c["history_hold"]["new_first"] is None
    assert (world / f"{PID}.parquet").read_bytes() == before


def test_a_refresh_that_keeps_the_history_merges_and_clears_an_old_hold(world, monkeypatch):
    _history_world(world, monkeypatch, STORED_2013)
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5")], (1, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    assert _state(world)["cubes"][str(PID)]["quarantined"] is True
    # re-released: judged again - still cut, held again for the NEW release
    later = lambda: lane._now() + dt.timedelta(minutes=lane.ENUM_MIN_INTERVAL_MIN + 1)  # noqa: E731
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), ends_fn=lambda: ({}, None),
             now_fn=later)
    c = _state(world)["cubes"][str(PID)]
    assert c["quarantined"] is True and c["history_hold"]["release"] == "2026-09-19T08:30"
    # re-released with the history kept: it merges, and the hold and its list entry are gone
    _net(monkeypatch, [_row("2013-01", "Aden", "v3", "2.1", "1"), _row("2014-01", "Aden", "v3", "2.1", "2.5")],
         (2, 1))
    much_later = lambda: lane._now() + dt.timedelta(minutes=3 * lane.ENUM_MIN_INTERVAL_MIN)  # noqa: E731
    lane.run(enumerate_releases=_rel({PID: "2026-09-26T08:30"}), put=_Bucket(), ends_fn=lambda: ({}, None),
             now_fn=much_later)
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == "2026-09-26T08:30" and not c.get("quarantined") and "history_hold" not in c
    assert _owed(world)["history_held"] == []
    assert ("v3", "2014-01-01", 2.5, "Aden") in _rows(world / f"{PID}.parquet")


def test_a_held_record_is_listed_only_for_the_release_it_holds():
    st = {"cubes": {"1": {"release": "r2", "quarantined": True, "fail_release": "r2",
                          "history_hold": {"release": "r1", "new_first": "x", "stored_first": "y"}}}}
    assert lane.summarise(st)["history_held"] == []
    st["cubes"]["1"]["history_hold"]["release"] = "r2"
    assert lane.summarise(st)["history_held"] == [{"pid": "1", "release": "r2", "new_first": "x",
                                                   "stored_first": "y"}]


def test_an_unarmed_cube_with_a_later_start_merges_as_before(world, monkeypatch):
    _stored(world / f"{PID}.parquet", [("v3", d, v, "Aden", "2.1") for _k, d, v in STORED_2013])
    assert str(PID) not in lane.HISTORY_FLOOR_PIDS
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5")], (1, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == REL and not c.get("quarantined")
    assert ("v3", "2013-01-01", 1.0, "Aden") in _rows(world / f"{PID}.parquet"), "keep-old, as today"


def test_the_history_floor_fails_closed(world, monkeypatch):
    before = _history_world(world, monkeypatch, STORED_2013)
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5")], (1, 1))

    def _unreadable(path):
        raise OSError("disk went away")
    monkeypatch.setattr(lane, "_first_valued", _unreadable)
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c["transient_fails"] == 1 and not c.get("quarantined") and c.get("merged") is None
    assert "history-floor gate could not read" in c["last_error"]
    assert (world / f"{PID}.parquet").read_bytes() == before


def test_a_stored_copy_with_rows_but_no_value_cannot_be_judged(world, monkeypatch):
    before = _history_world(world, monkeypatch, [("v3", "2013-01-01", None), ("v3", "2014-01-01", None)])
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5")], (1, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c["transient_fails"] == 1 and not c.get("quarantined") and "cannot judge" in c["last_error"]
    assert (world / f"{PID}.parquet").read_bytes() == before


def test_the_history_floor_runs_before_the_vectorless_row_floor(world, monkeypatch):
    monkeypatch.setattr(lane, "HISTORY_FLOOR_PIDS", frozenset({str(PID)}))
    _stored(world / f"{PID}.parquet", [(f"1.{i}", "2013-01-01", float(i), "Windsor", f"1.{i}") for i in range(1, 11)])
    trimmed = [_row("2014-01", "Windsor", "", f"1.{i}", str(i)) for i in range(1, 9)]      # fewer rows AND cut
    _net(monkeypatch, trimmed, (99, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert "HISTORY FLOOR" in c["last_error"] and "vectorless" not in c["last_error"]


def test_the_merge_line_names_each_outcome():
    up = {"release": "r", "zip_end": "2026-03-01", "publisher_end": "2026-06-01", "lag": 3, "freq": 6}
    c = {"merged": "r", "upstream": dict(up, **{"class": "ahead"})}
    assert lane._merge_line("1", "merged", c) == ("[lane] 1: merge merged (the zip ends 2026-03-01, after the "
                                                   "publisher's cube end 2026-06-01)")
    c["upstream"]["class"] = "current"
    assert lane._merge_line("1", "unchanged", c) == "[lane] 1: merge unchanged"
    c["upstream"].update({"class": "stale_upstream", "release": "older"})
    assert lane._merge_line("1", "merged", c) == "[lane] 1: merge merged", "an old record says nothing now"
    assert lane._merge_line("1", "transient", {"last_error": "x"}) == "[lane] 1: merge transient (x)"
    assert lane._merge_line("1", "absent", {}) == "[lane] 1: merge absent"


def test_an_armed_cube_with_an_empty_stored_copy_has_nothing_to_protect(world, monkeypatch):
    _history_world(world, monkeypatch, [])
    _net(monkeypatch, [_row("2014-01", "Aden", "v3", "2.1", "2.5")], (1, 1))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert not c.get("quarantined") and "history-floor" not in str(c.get("last_error"))


def test_an_empty_refresh_of_an_armed_cube_is_left_to_the_count_gates(world, monkeypatch):
    """0 parsed rows: the history floor does not judge (no first date exists); the existing gates refuse
    it as before - one deterministic failure, not an immediate history hold."""
    before = _history_world(world, monkeypatch, STORED_2013)
    _net(monkeypatch, [], (0, 0))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, None))
    c = _state(world)["cubes"][str(PID)]
    assert c.get("fails") == 1 and not c.get("quarantined") and "history_hold" not in c
    assert "HISTORY FLOOR" not in str(c.get("last_error"))
    assert (world / f"{PID}.parquet").read_bytes() == before


def test_a_cube_waiting_out_a_backoff_triggers_no_end_read_until_it_is_due(world, monkeypatch):
    """V2-F1: a cube in backoff leaves the lane idle (order_owed skips it); it must not make the hourly
    enumeration read the end dates. Once due, the enumeration that works it reads them first."""
    _net(monkeypatch, NEW, (5, 3), corrupt=True)                    # transient: the cube backs off
    calls = []

    def _ends_now():
        calls.append(1)
        return {str(PID): {"end": "2026-06-01", "freq": 6}}, None
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends_now)
    assert calls == [1] and _state(world)["cubes"][str(PID)]["transient_fails"] == 1
    st = _state(world)
    st["cubes"][str(PID)]["retry_after"] = lane._iso(lane._now() + dt.timedelta(hours=12))
    (world / "_lane_state.json").write_text(json.dumps(st))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends_now, now_fn=_hours(2))
    assert calls == [1], "a cube in backoff triggered the end-date read"
    assert _state(world)["last_enum_utc"] > lane._iso(lane._now() + dt.timedelta(hours=1)), "it did enumerate"
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=_ends_now, now_fn=_hours(13))
    c = _state(world)["cubes"][str(PID)]
    assert calls == [1, 1] and c["merged"] == REL and c["upstream"]["class"] == "stale_upstream"


def test_a_re_released_quarantined_cube_gets_its_end_read(world, monkeypatch):
    """V2-F2: quarantined on its FIRST visit (no end on record), then re-released: the lift of the
    quarantine and the end read happen in the same enumeration, so the merge is classified."""
    _net(monkeypatch, NEW[:4], (5, 3))                              # short: refused three times
    for n in (0, 1, 12):                                             # spaced: 1 h, then first + 12 h (R2026)
        lane.run(enumerate_releases=_rel({PID: REL}), put=_Bucket(), ends_fn=lambda: ({}, "down"),
                 now_fn=_hours(n))
    st = _state(world)
    assert st["cubes"][str(PID)]["quarantined"] is True
    st["cubes"][str(PID)].pop("publisher", None)                    # no earlier end on record
    (world / "_lane_state.json").write_text(json.dumps(st))
    _net(monkeypatch, NEW, (5, 3))
    lane.run(enumerate_releases=_rel({PID: "2026-09-19T08:30"}), put=_Bucket(), ends_fn=_ends("2026-06-01"),
             now_fn=_hours(14))
    c = _state(world)["cubes"][str(PID)]
    assert c["merged"] == "2026-09-19T08:30" and c["publisher"]["end"] == "2026-06-01"
    assert c["upstream"]["class"] == "stale_upstream", c["upstream"]
