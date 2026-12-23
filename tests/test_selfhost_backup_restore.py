"""tools/selfhost/backup_restore.py - the backup and the restore (T0 item B7). Every store here is planted under
tmp_path; the machine's own places are replaced by tests/conftest.py. The service proof (it needs node) is in
tests/test_selfhost_backup_service.py."""
import datetime as dt
import gzip
import hashlib
import json
import os
import pathlib
import sqlite3
import subprocess
import sys
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
import backup_restore as br  # noqa: E402
from blobstore import BlobStore  # noqa: E402
from core import catalog as corecat  # noqa: E402
from core import catalog_path, cutover, licence_targets  # noqa: E402
from updater import blob, state  # noqa: E402

IDS = [("ecb:EXR.D.USD", "ecb"), ("ecb:EXR.D.GBP", "ecb"), ("abs:CPI:1", "abs"), ("noaa:gsom:A:CLDD", "noaa")]
FREE = 0                                                 # min_free of the tests: planted sets are a few hundred KB


def csv_of(sid: str) -> bytes:
    return f"series_id,obs_date,value\n{sid},2026-01-01,1.5\n{sid},2026-02-01,2.5\n".encode()


def plant(base: pathlib.Path) -> dict:
    """A catalogue, a state database, a blob store and the lane's files, with the schemas the service uses."""
    base.mkdir(parents=True, exist_ok=True)
    cat, st, statcan = base / "cat.sqlite", base / "state.sqlite", base / "statcan"
    c = sqlite3.connect(cat)
    c.executescript(corecat.SCHEMA)
    c.execute("CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title, geography)")
    c.execute("INSERT INTO license (license_id, name, url, reservable, commercial_ok, attribution_required) "
              "VALUES ('L', 'Open', 'https://example.org', 1, 1, 1)")
    for s in sorted({s for _i, s in IDS}):
        c.execute("INSERT INTO source (source_id, name, homepage, license_id) VALUES (?, ?, 'https://example.org', 'L')",
                  (s, s.upper()))
    c.executemany("INSERT INTO series (series_id, source_id, title, frequency, license_id, start_date, end_date, "
                  "last_updated, metadata) VALUES (?, ?, ?, 'M', 'L', '2026-01-01', '2026-02-01', '2026-03-01', '{}')",
                  [(i, s, f"Title of {i}") for i, s in IDS])
    c.commit()
    c.close()
    s = sqlite3.connect(st)
    s.executescript(state.DDL)
    for src in sorted({s for _i, s in IDS}):
        s.execute("INSERT INTO source_state (source_id, strategy, cadence, status, last_success_utc) "
                  "VALUES (?, 'x', 'daily', 'ok', '2026-03-01T00:00:00+00:00')", (src,))
        s.execute("INSERT INTO unit_state (source_id, unit_id, status, last_success_utc, last_obs_date, obs_count) "
                  "VALUES (?, '_all', 'ok', '2026-03-01T00:00:00+00:00', '2026-02-01', 2)", (src,))
    s.commit()
    s.close()
    store = BlobStore(str(base / "blobs"), create=True)
    for sid, _s in IDS:
        data = gzip.compress(csv_of(sid), mtime=0)
        store.put(br.csv_key(sid), data, etag=hashlib.md5(data).hexdigest(), content_encoding="gzip",
                  content_type="text/csv")
    statcan.mkdir(exist_ok=True)
    for n in br.SIDECARS:
        (statcan / n).write_text(json.dumps({"file": n}))
    (statcan / "10100001.parquet").write_bytes(b"PAR1" + b"x" * 5000)
    return {"catalogue": str(cat), "state": str(st), "index": str(base / "blobs" / "index.db"),
            "statcan": str(statcan), "store": store}


@pytest.fixture
def rig(tmp_path):
    r = plant(tmp_path / "service")
    r["root"], r["tmp"] = str(tmp_path / "backups"), tmp_path
    return r


def sources(r, **more):
    return {**{k: r[k] for k in ("catalogue", "state", "index", "statcan")}, **more}


def make(r, **kw):
    kw.setdefault("sources", sources(r))
    kw.setdefault("min_free", FREE)
    return br.backup(root=r["root"], log=lambda *_: None, **kw)


def rows(path, sql):
    c = sqlite3.connect(f"file:{pathlib.Path(path).as_posix()}?mode=ro&immutable=1", uri=True)
    try:
        return c.execute(sql).fetchall()
    finally:
        c.close()


def last_line(root):
    return json.loads(pathlib.Path(root, "backup_log.jsonl").read_text().splitlines()[-1])


def folders(root):
    return sorted(d for d in os.listdir(root) if d.startswith("set-"))


# ---- a good backup and a good restore ------------------------------------------------------------------------
def test_backup_and_restore_give_every_row_and_file_back(rig):
    user = rig["tmp"] / "users.sqlite"
    with sqlite3.connect(user) as c:
        c.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        c.execute("INSERT INTO users VALUES (1, 'planted')")
    s = make(rig, sources=sources(rig, extra={"users": str(user)}), parquets=True)
    m = br.read_manifest(s)
    assert [f["name"] for f in m["files"]] == [*(f"files/{n}" for n in br.SIDECARS), "files/10100001.parquet",
                                               br.CATALOGUE, br.STATE, "extra_users.sqlite", br.INDEX], \
        "ruling t: the lane state, the parquets, ... and the blob index last"
    assert not [n for n in os.listdir(s) if n.endswith(("-wal", "-shm", "-journal"))]
    into = rig["tmp"] / "restored"
    assert br.restore(set_dir=s, into=str(into), min_free=FREE, log=lambda *_: None) == "NOT CHECKED"
    ids = sorted(i for i, _s in IDS)
    assert [r[0] for r in rows(into / br.CATALOGUE, "SELECT series_id FROM series ORDER BY 1")] == ids
    assert rows(into / br.STATE, "SELECT COUNT(*) FROM source_state") == [(3,)]
    assert rows(into / "extra_users.sqlite", "SELECT name FROM users") == [("planted",)]
    assert (into / "files" / "10100001.parquet").read_bytes().startswith(b"PAR1")
    os.rename(rig["tmp"] / "service" / "blobs" / "objects", into / "blobs" / "objects")
    back = BlobStore(str(into / "blobs"))                # the restored index IS a blob store's index
    assert len(back.list("series/")) == len(IDS)
    assert gzip.decompress(open(back.head(br.csv_key(ids[0]))["path"], "rb").read()) == csv_of(ids[0])
    assert last_line(rig["root"])["result"] == "OK"


WRITER = r"""
import sqlite3, sys, time
c = sqlite3.connect(sys.argv[1], isolation_level=None, timeout=60)
c.execute("PRAGMA journal_mode=WAL")
c.execute("CREATE TABLE IF NOT EXISTS pair_a (n INTEGER)")
c.execute("CREATE TABLE IF NOT EXISTS pair_b (n INTEGER, pad TEXT)")
print("writing", flush=True)
n = 0
while True:                                          # both tables get the row in ONE transaction
    n += 1
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO pair_a VALUES (?)", (n,))
    c.execute("INSERT INTO pair_b VALUES (?, ?)", (n, "x" * 3000))
    c.execute("COMMIT")
"""


def test_a_backup_while_a_writer_commits_is_one_moment(rig, monkeypatch):
    monkeypatch.setattr(br, "STEP_PAGES", 4)             # many steps, so the writer commits between them
    p = subprocess.Popen([sys.executable, "-I", "-B", "-c", WRITER, rig["index"]], stdout=subprocess.PIPE, text=True)
    try:
        assert p.stdout.readline().strip() == "writing"
        time.sleep(0.5)
        before = rows_live(rig["index"])
        s = make(rig)
        after = rows_live(rig["index"])
    finally:
        p.kill()
        p.wait()
        p.stdout.close()
    copy = os.path.join(s, br.INDEX)
    a, b = rows(copy, "SELECT COUNT(*), MAX(n) FROM pair_a")[0], rows(copy, "SELECT COUNT(*), MAX(n) FROM pair_b")[0]
    assert a == b, "one transaction is in the copy whole or not at all"
    assert before <= a[0] <= after and after > before, "the writer was committing during the backup"
    assert rows(copy, "PRAGMA integrity_check") == [("ok",)]


def rows_live(path):
    c = sqlite3.connect(f"file:{pathlib.Path(path).as_posix()}?mode=ro", uri=True)
    try:
        return c.execute("SELECT COUNT(*) FROM pair_a").fetchone()[0]
    finally:
        c.close()


def test_the_source_databases_are_not_changed(rig):
    def digest(k):
        return hashlib.sha256(open(rig[k], "rb").read()).hexdigest()
    before = [digest(k) for k in ("catalogue", "state")]
    make(rig)
    assert [digest(k) for k in ("catalogue", "state")] == before


def test_a_writer_can_replace_a_file_that_the_backup_reads(tmp_path):
    p, new = tmp_path / "lane.json", tmp_path / "new.json"
    p.write_text("old")
    new.write_text("new")
    with br.open_shared(str(p)) as fh:
        os.replace(new, p)
        assert fh.read() == b"old"
    assert p.read_text() == "new"
    with pytest.raises(FileNotFoundError):
        br.open_shared(str(tmp_path / "absent"))


# ---- safe stops --------------------------------------------------------------------------------------------
def test_low_disk_space_before_the_start_copies_nothing(rig, monkeypatch):
    monkeypatch.setattr(br, "free_bytes", lambda p: 10 * br.GB)
    with pytest.raises(br.Skipped, match="low disk space"):
        make(rig, min_free=50 * br.GB)
    assert folders(rig["root"]) == [] and last_line(rig["root"])["result"] == "SKIPPED"


def test_the_set_s_own_size_counts_in_the_space_check(rig, monkeypatch):
    need = sum(br._db_bytes(rig[k]) for k in ("catalogue", "state", "index"))
    monkeypatch.setattr(br, "free_bytes", lambda p: 1000 + need // 2)
    with pytest.raises(br.Skipped, match="Nothing was copied"):
        make(rig, min_free=1000)


def test_low_disk_space_during_the_backup_stops_it_and_removes_only_its_own_folder(rig, monkeypatch):
    old = make(rig)
    calls = iter([10**12] * 3)
    monkeypatch.setattr(br, "free_bytes", lambda p: next(calls, 5))
    with pytest.raises(br.Skipped, match="during the backup"):
        make(rig, min_free=1000)
    assert folders(rig["root"]) == [os.path.basename(old)], "the older set stays, the cut set goes"
    assert "low disk space" in last_line(rig["root"])["why"]


def test_the_end_time_stops_a_running_backup(rig, monkeypatch):
    end = br.utcnow() + dt.timedelta(hours=1)
    real, jump = time.monotonic, [0.0]
    monkeypatch.setattr(br.time, "monotonic", lambda: real() + jump[0])
    check = br.table_counts

    def slow(con):
        jump[0] = 7200.0
        return check(con)
    monkeypatch.setattr(br, "table_counts", slow)
    with pytest.raises(br.Skipped, match="end time"):
        make(rig, end=end)
    assert folders(rig["root"]) == []


def test_a_backup_that_cannot_end_in_time_does_not_start(rig):
    end = br.utcnow() + dt.timedelta(seconds=60)
    with pytest.raises(br.Skipped, match="does not end before"):
        make(rig, end=end, rate_mb_s=1e-6)
    assert folders(rig["root"]) == [] and last_line(rig["root"])["result"] == "SKIPPED"


@pytest.mark.parametrize("now,end", [("2026-01-05 13:10", "2026-01-06 12:00"), ("2026-01-06 11:59", "2026-01-06 12:00"),
                                     ("2026-01-06 12:00", "2026-01-07 12:00")])
def test_the_end_time_is_the_next_one(now, end):
    f = "%Y-%m-%d %H:%M"
    got = br.end_time("12:00",dt.datetime.strptime(now, f))
    assert got.strftime(f) == end and got.tzinfo is not None
    with pytest.raises(br.Refused):
        br.end_time("26:00")


TORN = r"""
import sqlite3, sys, time
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("PRAGMA cache_size=10")
c.execute("BEGIN IMMEDIATE")
c.executemany("INSERT INTO source (source_id, name) VALUES (?, ?)", [("s%d" % i, "x" * 900) for i in range(3000)])
print("mid", flush=True)
time.sleep(60)
"""


def test_a_hot_journal_is_refused_and_left_alone(rig):
    p = subprocess.Popen([sys.executable, "-I", "-B", "-c", TORN, rig["catalogue"]], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "mid"
    p.kill()
    p.wait()
    p.stdout.close()
    journal = pathlib.Path(rig["catalogue"] + "-journal")
    before = journal.read_bytes()
    with pytest.raises(br.Failed, match="is hot"):
        make(rig)
    assert journal.read_bytes() == before and folders(rig["root"]) == []


def test_a_copy_that_lost_a_row_is_not_a_backup(rig, monkeypatch):
    real = br.snapshot

    def lossy(src, dst, tick):
        counts = real(src, dst, tick)
        if dst.endswith(br.CATALOGUE):
            c = sqlite3.connect(dst)
            c.execute("DELETE FROM series WHERE series_id = ?", (IDS[0][0],))
            c.commit()
            c.close()
        return counts
    monkeypatch.setattr(br, "snapshot", lossy)
    with pytest.raises(br.Failed, match="row counts differ"):
        make(rig)
    assert folders(rig["root"]) == [] and last_line(rig["root"])["result"] == "FAILED"


def test_an_empty_source_is_not_a_backup(rig):
    empty = rig["tmp"] / "empty.sqlite"
    sqlite3.connect(empty).close()
    empty.touch()
    with pytest.raises(br.Failed, match="no table"):
        make(rig, sources=sources(rig, state=str(empty)))


def test_a_cut_off_run_leaves_no_set_and_the_next_run_removes_it(rig):
    root = pathlib.Path(rig["root"])
    cut = root / "set-20260101T000000Z-nightly.partial"
    mine = root / "my-notes.partial"
    for d in (cut, mine):
        d.mkdir(parents=True)
        (d / "x").write_text("x")
    assert br.sets(str(root)) == []
    make(rig)
    assert not cut.exists() and mine.exists()


def test_a_second_backup_is_skipped_while_one_runs(rig):
    os.makedirs(rig["root"])
    with br.swap.swap_lock(rig["root"], os.path.join(rig["root"], "backup.lock")):
        with pytest.raises(br.Skipped, match="another backup"):
            make(rig)


# ---- the live places ---------------------------------------------------------------------------------------
@pytest.fixture
def live(rig, monkeypatch):
    """The planted service in the places the tool uses with --live (conftest gives this test its own paths)."""
    data = rig["tmp"] / "live" / "data"
    planted = plant(data / "_plant")
    planted["store"] = None
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(data / "build.sqlite"))
    monkeypatch.setattr(catalog_path, "LIVE_STATE_DIR", str(data / "_aqueduct"))
    monkeypatch.setattr(catalog_path, "LOCK_PATH", str(rig["tmp"] / "econ" / "state" / "writer.lock"))
    monkeypatch.setattr(blob, "SELFHOST_BLOB_ROOT", str(data / "_plant" / "blobs"))
    (data / "_aqueduct").mkdir()
    (data / "clean_full").mkdir()
    os.rename(planted["catalogue"], data / "build.sqlite")
    os.rename(planted["state"], data / "_aqueduct" / "state.db")
    os.rename(planted["statcan"], data / "clean_full" / "statcan")
    (data / "_aqueduct" / licence_targets.REMOVAL_LOG).write_text('{"source": "planted_a"}\n')
    rig["data"] = data
    return rig


def test_live_paths_are_refused_without_live(live):
    data = live["data"]
    for bad in ({"catalogue": str(data / "build.sqlite")}, {"index": str(data / "_plant" / "blobs" / "index.db")},
                {"state": str(data / "_aqueduct" / "state.db")}):
        with pytest.raises(br.Refused, match="LIVE place"):
            make(live, sources=sources(live, **bad))
    with pytest.raises(br.Refused, match="LIVE place"):
        br.backup(root=str(data / "backups"), sources=sources(live), min_free=FREE)
    s = make(live)
    with pytest.raises(br.Refused, match="LIVE place"):
        br.restore(set_dir=s, into=str(data / "restore"), min_free=FREE)


def test_live_before_the_cutover_needs_the_writers_stopped(live):
    with pytest.raises(br.Refused, match="--writers-stopped"):
        make(live, sources=br.live_sources(), live=True)
    s = make(live, sources=br.live_sources(), live=True, writers_stopped=True, kind="pinned")
    names = [f["name"] for f in br.read_manifest(s)["files"]]
    assert names[0] == f"files/{licence_targets.REMOVAL_LOG}" and names[-1] == br.INDEX


def test_live_after_the_cutover_reads_under_the_writer_lock(live, monkeypatch):
    pathlib.Path(cutover.FLAG_PATH).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(cutover.FLAG_PATH).write_text("")
    held = {"read": [], "check": []}
    for name, key in (("snapshot", "read"), ("check_database", "check")):
        def spy(*a, _real=getattr(br, name), _key=key):
            held[_key].append(catalog_path._held is not None)
            return _real(*a)
        monkeypatch.setattr(br, name, spy)
    make(live, sources=br.live_sources(), live=True)
    assert held == {"read": [True] * 3, "check": [False] * 3}, "read under the lock, checked after it"


HOLDER = r"""
import sys, time
sys.path.insert(0, sys.argv[1])
from core import catalog_path as cp, cutover
cp.LOCK_PATH, cutover.FLAG_PATH, cp.BUILD_PATH, cp.CHECKOUT_PATH = sys.argv[2:6]
with cp.writer_lock():
    print("held", flush=True)
    time.sleep(float(sys.argv[6]))
"""


@pytest.mark.parametrize("seconds,wait,ok", [(60, 0.3, False), (1.5, 60, True)])
def test_a_held_writer_lock_is_waited_for_then_the_night_is_skipped(live, seconds, wait, ok, monkeypatch):
    monkeypatch.setattr(br.waiting_writer_lock.__wrapped__, "__defaults__", (0.2,))
    want = catalog_path.LOCK_PATH + ".want"
    p = subprocess.Popen([sys.executable, "-B", "-c", HOLDER, ROOT, catalog_path.LOCK_PATH, cutover.FLAG_PATH,
                          catalog_path.BUILD_PATH, catalog_path.CHECKOUT_PATH, str(seconds)],
                         stdout=subprocess.PIPE, text=True)
    seen, real = [], time.sleep
    monkeypatch.setattr(br.time, "sleep", lambda s: (seen.append(os.path.exists(want)), real(s)))
    try:
        assert p.stdout.readline().strip() == "held"
        kw = dict(sources=br.live_sources(), live=True, writers_stopped=True, lock_wait=wait)
        if ok:
            make(live, **kw)
        else:
            with pytest.raises(br.Skipped, match="writer lock stayed held"):
                make(live, **kw)
            assert folders(live["root"]) == [] and last_line(live["root"])["result"] == "SKIPPED"
    finally:
        p.kill()
        p.wait()
        p.stdout.close()
    assert seen and all(seen), "the .want marker asks the lane to leave the lock free"
    assert not os.path.exists(want)


# ---- restore -----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("name", [br.CATALOGUE, br.STATE, br.INDEX, "files/" + br.SIDECARS[0]])
@pytest.mark.parametrize("damage", ["one byte", "cut", "missing"])
def test_a_damaged_backup_file_is_never_restored(rig, name, damage):
    s = make(rig)
    p = os.path.join(s, *name.split("/"))
    if damage == "missing":
        os.remove(p)
    else:
        with open(p, "r+b") as fh:
            size = os.path.getsize(p)
            if damage == "cut":
                fh.truncate(size - 1)
            else:
                fh.seek(size // 2)
                b = fh.read(1)
                fh.seek(size // 2)
                fh.write(bytes([b[0] ^ 1]))
    into = rig["tmp"] / "restored"
    with pytest.raises(br.Failed, match="damaged"):
        br.restore(set_dir=s, into=str(into), min_free=FREE, log=lambda *_: None)
    assert not into.exists(), "no half restore is left"


def test_restore_never_writes_over_anything(rig):
    s = make(rig)
    into = rig["tmp"] / "restored"
    into.mkdir()
    (into / "mine.txt").write_text("keep")
    with pytest.raises(br.Refused, match="not an empty folder"):
        br.restore(set_dir=s, into=str(into), min_free=FREE)
    assert os.listdir(into) == ["mine.txt"]


def test_restore_stops_on_low_disk_space(rig, monkeypatch):
    s = make(rig)
    monkeypatch.setattr(br, "free_bytes", lambda p: 1000)
    with pytest.raises(br.Skipped, match="low disk space"):
        br.restore(set_dir=s, into=str(rig["tmp"] / "a"), min_free=1000)
    calls = iter([10**12])
    monkeypatch.setattr(br, "free_bytes", lambda p: next(calls, 5))
    with pytest.raises(br.Skipped, match="during the restore"):
        br.restore(set_dir=s, into=str(rig["tmp"] / "b"), min_free=1000)
    assert not (rig["tmp"] / "a").exists() and not (rig["tmp"] / "b").exists()


def test_an_incomplete_or_foreign_set_is_refused(rig):
    s = make(rig)
    m = json.loads(pathlib.Path(s, br.MANIFEST).read_text())
    for bad in ({**m, "tool": "another"}, {**m, "files": m["files"][:2]},
                {**m, "files": [*m["files"], {"name": "../x", "bytes": 1, "sha256": ""}]}):
        pathlib.Path(s, br.MANIFEST).write_text(json.dumps(bad))
        with pytest.raises(br.Refused):
            br.read_manifest(s)
    os.remove(os.path.join(s, br.MANIFEST))
    with pytest.raises(br.Refused, match="not a complete backup set"):
        br.restore(set_dir=s, into=str(rig["tmp"] / "r"), min_free=FREE)


def test_a_licence_removal_after_the_backup_is_reported_before_anything_is_served(rig, capsys):
    log = rig["tmp"] / "removals.jsonl"
    log.write_text('{"source": "planted_a"}\n')
    s = make(rig, sources=sources(rig, removal_log=str(log)))
    args = ["restore", "--set", s, "--min-free-gb", "0", "--removal-log", str(log)]
    assert br.main([*args, "--into", str(rig["tmp"] / "r1")]) == 0
    log.write_text('{"source": "planted_a"}\n{"source": "planted_b"}\n')
    capsys.readouterr()
    assert br.main([*args, "--into", str(rig["tmp"] / "r2")]) == 4
    out = capsys.readouterr().out
    assert "DO NOT SERVE" in out and "planted_b" not in out, "a removed source is never named"
    log.unlink()
    assert br._removals_since(s, br.read_manifest(s), str(log)) == "NOT CHECKED", "a lost log is no clean answer"


# ---- retention and status ------------------------------------------------------------------------------------
def test_retention_keeps_seven_nights_four_weeks_and_every_pinned_set(tmp_path):
    day = dt.datetime(2026, 12, 20, 6, tzinfo=dt.timezone.utc)            # a Sunday
    names = [(day - dt.timedelta(days=n), "nightly") for n in range(60)] + [(day - dt.timedelta(days=300), "pinned")]
    for when, kind in names:
        d = tmp_path / f"set-{when:%Y%m%dT%H%M%SZ}-{kind}"
        d.mkdir()
        (d / br.MANIFEST).write_text(json.dumps({"tool": br.TOOL, "files": [
            {"name": n} for n in (br.CATALOGUE, br.STATE, br.INDEX)]}))
    gone = br.expired(str(tmp_path))
    kept = sorted({os.path.basename(s) for s in br.sets(str(tmp_path))} - {os.path.basename(g) for g in gone})
    days = [day - dt.timedelta(days=n) for n in (0, 1, 2, 3, 4, 5, 6, 7, 14, 21, 28)]
    assert kept == sorted([f"set-{d:%Y%m%dT%H%M%SZ}-nightly" for d in days]
                          + [f"set-{day - dt.timedelta(days=300):%Y%m%dT%H%M%SZ}-pinned"])


def test_an_expired_set_goes_but_a_file_the_tool_did_not_make_stays(rig, monkeypatch):
    monkeypatch.setattr(br, "KEEP_NIGHTLY", 1)
    monkeypatch.setattr(br, "KEEP_WEEKLY", 0)
    first = pathlib.Path(make(rig))
    (first / "mine.txt").write_text("keep")
    old = first.rename(first.with_name("set-20260101T000000Z-nightly"))
    new = make(rig)
    assert os.listdir(old) == ["mine.txt"] and br.sets(rig["root"]) == [new]


def test_status_is_an_alarm_when_a_night_was_skipped(rig, monkeypatch):
    said = []
    assert br.status(rig["root"], 30, said.append) is False
    make(rig)
    assert br.status(rig["root"], 30, said.append) is True
    with monkeypatch.context() as m:
        m.setattr(br, "free_bytes", lambda p: 0)
        with pytest.raises(br.Skipped):
            make(rig, min_free=1)
    assert br.status(rig["root"], 30, said.append) is False
    make(rig)
    later = br.utcnow() + dt.timedelta(hours=31)
    monkeypatch.setattr(br, "utcnow", lambda: later)
    assert br.status(rig["root"], 30, said.append) is False
    assert any("older than" in s for s in said)


@pytest.mark.parametrize("value", [None, "", "  ", "backups"])
def test_without_the_setting_nothing_starts(rig, monkeypatch, capsys, value):
    """The backup folder is private: this public code reads it from the setting and never falls back to a path."""
    monkeypatch.chdir(rig["tmp"])
    if value is None:
        monkeypatch.delenv(br.ROOT_SETTING, raising=False)
    else:
        monkeypatch.setenv(br.ROOT_SETTING, value)
    given = ["--catalogue", rig["catalogue"], "--state", rig["state"], "--index", rig["index"], "--min-free-gb", "0"]
    for args in (["backup", *given], ["status"]):
        assert br.main(args) == 2
        assert "REFUSED: the setting ECON_BACKUP_ROOT" in capsys.readouterr().out
    assert sorted(os.listdir(rig["tmp"])) == ["service"]


def test_the_command_line_says_what_happened(rig, capsys, monkeypatch):
    monkeypatch.setenv(br.ROOT_SETTING, rig["root"])
    base = ["backup", "--min-free-gb", "0"]
    assert br.main(base) == 2 and "REFUSED: give --catalogue" in capsys.readouterr().out
    assert br.main([*base, "--live", "--state", rig["state"]]) == 2
    good = [*base, "--catalogue", rig["catalogue"], "--state", rig["state"], "--index", rig["index"]]
    assert br.main([*good, "--min-free-gb", "1e9"]) == 3 and "SKIPPED: low disk" in capsys.readouterr().out
    assert br.main(good) == 0 and "OK " in capsys.readouterr().out
    assert br.main(["status"]) == 0
