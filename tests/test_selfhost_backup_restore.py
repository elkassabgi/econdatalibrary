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
# The three files that updater/value_check.py keeps in its folder beside state.db.
RECORD = {"baseline.json.gz": b"\x1f\x8bplanted now", "baseline.prev.json.gz": b"\x1f\x8bplanted before",
          "latest.json": b'{"planted": 1}'}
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


def night(r, **kw):
    """A backup of the (planted) live service: the only kind that counts as a night. `r` is the `live` fixture."""
    return make(r, sources=br.live_sources(), live=True, writers_stopped=True, **kw)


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
    assert pathlib.Path(rig["index"]).read_bytes()[18:20] == b"\x02\x02", "the live index is in WAL mode"
    for n in (br.CATALOGUE, br.STATE, br.INDEX):
        assert pathlib.Path(s, n).read_bytes()[18:20] == b"\x01\x01", "a copy is one plain file, not in WAL mode"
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


def test_a_writer_can_replace_a_file_that_is_read_whole(tmp_path, monkeypatch):
    """On Windows os.replace fails while anyone has the target open, so the source must be closed before the copy is
    written. (On another system this passes always.)"""
    p, new, out = tmp_path / "lane.json", tmp_path / "new.json", tmp_path / "copy"
    p.write_text("old")
    new.write_text("new")
    monkeypatch.setattr(br, "CHUNK", 1)                  # larger than one step: the size does not matter
    ticks = []

    def tick():
        ticks.append(1)
        os.replace(new, p)
    assert br.copy_hashed(str(p), str(out), tick, whole=True) == (3, hashlib.sha256(b"old").hexdigest())
    assert ticks == [1] and out.read_bytes() == b"old" and p.read_text() == "new"


def test_a_file_of_any_size_is_copied_whole(tmp_path, monkeypatch):
    monkeypatch.setattr(br, "CHUNK", 4)
    for n in (0, 3, 4, 5, 8, 9):
        data = bytes(range(n))
        (tmp_path / f"in{n}").write_bytes(data)
        for whole in (False, True):
            out = tmp_path / f"out{n}{whole}"
            got = br.copy_hashed(str(tmp_path / f"in{n}"), str(out), lambda: None, whole)
            assert got == (n, hashlib.sha256(data).hexdigest()) and out.read_bytes() == data


def test_a_backup_reads_each_file_of_the_lane_whole(rig, monkeypatch):
    real, asked = br.copy_hashed, {}

    def spy(src, dst, tick, whole=False):
        asked[os.path.basename(src)] = whole
        return real(src, dst, tick, whole)
    monkeypatch.setattr(br, "copy_hashed", spy)
    make(rig, parquets=True)
    assert asked == {**{n: True for n in br.SIDECARS}, "10100001.parquet": False}


def test_the_large_parquets_of_the_live_store_need_a_stopped_lane(live):
    pathlib.Path(cutover.FLAG_PATH).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(cutover.FLAG_PATH).write_text("")
    with pytest.raises(br.Refused, match="stop the lane first"):
        make(live, sources=br.live_sources(), live=True, parquets=True)
    assert not os.path.exists(live["root"])
    s = make(live, sources=br.live_sources(), live=True, parquets=True, writers_stopped=True)
    assert "files/10100001.parquet" in [f["name"] for f in br.read_manifest(s)["files"]]


# ---- safe stops --------------------------------------------------------------------------------------------
def test_low_disk_space_before_the_start_copies_nothing(rig, monkeypatch):
    monkeypatch.setattr(br, "free_bytes", lambda p: 10 * br.GB)
    with pytest.raises(br.Skipped, match="low disk space.*Nothing was copied"):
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
def live(rig, monkeypatch, live_checkout):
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
    (data / "_aqueduct" / "value_check").mkdir()
    for n, content in RECORD.items():
        (data / "_aqueduct" / "value_check" / n).write_bytes(content)
    for rel, content in STORE_FILES.items():
        (data / "clean_full" / rel).parent.mkdir(exist_ok=True)
        (data / "clean_full" / rel).write_bytes(content)
    rig["data"] = data
    return rig


def parquet_of(footer: bytes) -> bytes:
    return b"PAR1" + b"rows" + footer + len(footer).to_bytes(4, "little") + b"PAR1"


LISTS = [*(f"{s}/_catalog.json" for s in ("bfs", "cso", "dst", "ecb", "hagstofa", "ksh_stadat", "scb", "ssb", "stat_estonia",
                                          "stat_latvia", "stat_slovenia", "statfin")), "treasury/_treasury_catalog_final.json"]
MAPS = [f"{s}/_split_map.json" for s in ("census", "ilostat", "istat", "statcan")]
PARENTS = "defillama/tvl_protocol_shard_parents.parquet"
STORE_FILES = {**{n: json.dumps([{"id": n, "title": "Größe"}]).encode() for n in LISTS},
               **{n: json.dumps({n: {"dim": "geo"}}).encode() for n in MAPS}, PARENTS: parquet_of(b"footer")}
KIND = {**dict.fromkeys(LISTS, "publisher_list"), **dict.fromkeys(MAPS, "split_map"), PARENTS: "shard_parents"}


def in_set(rel: str) -> str:
    return f"files/{KIND[rel]}.{rel.split('/')[0]}{os.path.splitext(rel)[1]}"


def test_each_single_file_of_the_store_is_in_the_backup_and_comes_back(live):
    """The table lists, the split maps and the shard parents: some of them exist on this machine only."""
    said, into = [], live["tmp"] / "restored"
    s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
    files = br.read_manifest(s)["files"]
    held = {f["name"]: f["sha256"] for f in files}
    assert len(STORE_FILES) == len(br.STORE_FILES) == len(br.STORE_FILE_AT) == 18
    for rel, content in STORE_FILES.items():
        assert held[in_set(rel)] == hashlib.sha256(content).hexdigest()
        assert pathlib.Path(s, *in_set(rel).split("/")).read_bytes() == content
    names = [f["name"] for f in files]
    assert names.index(br.CATALOGUE) > max(names.index(in_set(rel)) for rel in STORE_FILES)
    br.restore(set_dir=s, into=str(into), min_free=FREE, log=said.append)
    assert tree_of(into / "files" / "clean_full") == STORE_FILES, "each under its own name in the folder of its source"
    assert not any("ATTENTION" in x for x in said) and "left_out" not in last_line(live["root"])
    assert br.status(live["root"], 30, lambda *_: None) is True


def _remove(live, source, *, delete=True, tool="retire_source"):
    """What tools/retire_source.py does to the store after T0: the line in the log first, then the archive and the delete."""
    t = object.__new__(licence_targets.Targets)
    t.selfhosted = True
    t.record_removal(tool, source, "planted")
    if delete:
        keys = [k for k, _ in t.list(licence_targets.store_prefix(source))]
        t.archive_store_objects(source, keys)
        assert keys and t.delete(keys, licence_targets.store_prefixes(source)) == len(keys)


def test_after_a_source_is_removed_the_next_set_is_green_without_its_file(live, monkeypatch):
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(live["data"].parent))
    night(live)
    _remove(live, "treasury")
    s, rel = night(live), "treasury/_treasury_catalog_final.json"
    m = br.read_manifest(s)
    assert not m.get("left_out") and "left_out" not in last_line(live["root"])
    held = {f["name"] for f in m["files"]}
    assert in_set(rel) not in held and {in_set(r) for r in STORE_FILES if r != rel} <= held, "only this one"
    assert br.status(live["root"], 30, lambda *_: None) is True


@pytest.mark.parametrize("case", ["no line in the log", "delisted only", "the folder is there", "the log is torn"])
def test_a_missing_file_stays_an_alarm_when_the_source_was_not_removed_to_its_end(live, case):
    folder = live["data"] / "clean_full" / "treasury"
    if case == "delisted only":
        _remove(live, "treasury", delete=False, tool="delist_source_rows")
    elif case != "no line in the log":
        _remove(live, "treasury", delete=False)
    if case == "the log is torn":
        with open(live["data"] / "_aqueduct" / licence_targets.REMOVAL_LOG, "a") as fh:
            fh.write('{"source": ')
    (folder / "_treasury_catalog_final.json").unlink()
    if case != "the folder is there":
        folder.rmdir()
    night(live)
    assert last_line(live["root"])["left_out"] == {"publisher_list": 1}
    assert br.status(live["root"], 30, lambda *_: None) is False


@pytest.mark.parametrize("rel", ["dst/_catalog.json", "treasury/_treasury_catalog_final.json", "istat/_split_map.json", PARENTS])
@pytest.mark.parametrize("content, why", [
    (None, "missing"), (b"", "empty"), (b" \n", "empty"), ("cut", "damaged"), ("zeros", "damaged")])
def test_a_single_file_that_is_missing_damaged_or_empty_is_an_alarm_and_the_set_is_made(live, monkeypatch, capsys, rel,
                                                                                       content, why):
    path = live["data"] / "clean_full" / rel
    good = STORE_FILES[rel]
    path.unlink()
    if content is not None:
        path.write_bytes({"cut": good[:-3], "zeros": b"\0" * len(good)}.get(content, content))
    said = []
    s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
    m, line = json.loads(pathlib.Path(s, br.MANIFEST).read_text()), last_line(live["root"])
    ((kind, (entry,)),) = m["left_out"].items()
    assert kind == KIND[rel] and entry["path"] == rel and entry["why"].split(":")[0] == why
    assert line["result"] == "OK" and line["left_out"] == {kind: 1}
    assert len([x for x in said if f"ATTENTION: {br.LEFT_OUT}" in x]) == 1
    assert in_set(rel) not in {f["name"] for f in m["files"]} and not pathlib.Path(s, *in_set(rel).split("/")).exists()
    said.clear()
    br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=said.append)
    assert tree_of(live["tmp"] / "restored" / "files" / "clean_full") == {k: v for k, v in STORE_FILES.items() if k != rel}
    (loud,) = [x for x in said if f"ATTENTION: {br.LEFT_OUT}" in x]
    assert json.dumps(rel) in loud, "the restore says which file is missing"
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    capsys.readouterr()
    assert br.main(["status", "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["alarms"] == ["files_left_out"]
    path.write_bytes(good)                               # it is back: the next set ends the alarm
    night(live)
    assert br.status(live["root"], 30, lambda *_: None) is True


@pytest.mark.parametrize("raw, name, why", [
    (b"[]", "a.json", "empty"), (b"{}", "a.json", "empty"), (b"null", "a.json", "empty"), (b"[1]", "a.json", None),
    (b"\xef\xbb\xbf[1]", "a.json", None), (b"<html>", "a.json", "damaged: no JSON"), (b"[deep", "a.json", "damaged: no JSON"),
    (parquet_of(b"f"), "a.parquet", None), (parquet_of(b"f")[:-1], "a.parquet", "damaged: no whole parquet file"),
    (b"PAR1PAR1", "a.parquet", "damaged: no whole parquet file"), (b"[1]", "a.parquet", "damaged: no whole parquet file"),
    (b"PAR1" + (99).to_bytes(4, "little") + b"PAR1", "a.parquet", "damaged: no whole parquet file")])
def test_what_is_a_whole_file_with_something_in_it(tmp_path, raw, name, why):
    (tmp_path / name).write_bytes(b"[" * 200_000 if raw == b"[deep" else raw)
    assert br.content_fault(str(tmp_path / name)) == why


def test_the_single_files_count_for_the_free_space(live, monkeypatch):
    (live["data"] / "clean_full" / "ecb" / "_catalog.json").write_bytes(b"[" + b" " * 50_000_000 + b"1]")
    monkeypatch.setattr(br, "free_bytes", lambda p: 40_000_000)
    with pytest.raises(br.Skipped, match="Nothing was copied"):
        night(live)


def test_a_single_file_that_changes_in_the_set_is_found(live, monkeypatch):
    real_copy = br.copy_hashed

    def copy(src, dst, tick, whole=False):
        got = real_copy(src, dst, tick, whole)
        if "publisher_list.dst" in str(dst):
            pathlib.Path(dst).write_bytes(b'["another"]')
        return got
    monkeypatch.setattr(br, "copy_hashed", copy)
    with pytest.raises(br.Failed, match="publisher_list.dst.json: the copy reads back differently"):
        night(live)
    monkeypatch.undo()


def test_a_damaged_single_file_of_a_set_is_never_restored(live):
    s = night(live)
    p = pathlib.Path(s, "files", "split_map.istat.json")
    p.write_bytes(p.read_bytes().replace(b"geo", b"uom"))
    with pytest.raises(br.Failed, match="split_map.istat.json is not the file that was backed up"):
        br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=lambda *_: None)
    assert not (live["tmp"] / "restored").exists()


def test_a_fault_of_the_backup_disk_at_a_single_file_fails_the_run(live, monkeypatch):
    def opened(p, mode="r", *a, **kw):
        if mode == "xb" and "publisher_list." in str(p):
            raise OSError(5, "planted: the target disk")
        return open(p, mode, *a, **kw)
    monkeypatch.setattr(br, "open", opened, raising=False)
    with pytest.raises(OSError, match="the target disk"):
        night(live)
    assert last_line(live["root"])["result"] == "FAILED" and br.sets(live["root"]) == []


def test_the_single_files_can_be_given_by_hand_and_the_live_ones_need_live(live, capsys, monkeypatch):
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    args = ["backup", "--min-free-gb", "0", "--catalogue", live["catalogue"], "--state", live["state"],
            "--index", live["index"]]
    assert br.main([*args, "--store", str(live["data"] / "clean_full")]) == 2 and "LIVE place" in capsys.readouterr().out
    given = live["tmp"] / "given"
    (given / "dst").mkdir(parents=True)
    (given / "dst" / "_catalog.json").write_bytes(b"[1]")
    assert br.main([*args, "--store", str(given)]) == 0
    assert last_line(live["root"])["left_out"] == {"publisher_list": 12, "split_map": 4, "shard_parents": 1}
    capsys.readouterr()
    assert br.main(args) == 0 and "ATTENTION" not in capsys.readouterr().out, "no store was given: nothing is said"


def held_record(set_dir):
    return {n[len("files/value_check."):] for n in (f["name"] for f in br.read_manifest(set_dir)["files"])
            if n.startswith("files/value_check.")}


def test_the_record_of_the_value_check_is_in_the_backup_and_comes_back(live):
    """After the cutover this folder is the only copy of the record (updater/value_check.py)."""
    s = night(live)
    assert held_record(s) == set(RECORD)
    said, into = [], live["tmp"] / "restored"
    br.restore(set_dir=s, into=str(into), min_free=FREE, log=said.append)
    back = into / "files" / "value_check"
    assert {p.name: p.read_bytes() for p in back.iterdir()} == RECORD, "the names that value_check.py reads"
    assert not any("ATTENTION" in x for x in said) and "value_check_missing" not in last_line(live["root"])
    assert br.status(live["root"], 30, lambda *_: None) is True


@pytest.mark.parametrize("gone, missing", [
    (list(RECORD), ["baseline.json.gz", "latest.json"]), (["baseline.json.gz"], ["baseline.json.gz"]),
    (["latest.json"], ["latest.json"]), (["baseline.prev.json.gz"], [])])
def test_a_missing_record_of_the_value_check_is_loud_and_the_set_is_made(live, monkeypatch, capsys, gone, missing):
    folder = live["data"] / "_aqueduct" / "value_check"
    for n in gone:
        (folder / n).unlink()
    if len(gone) == len(RECORD):
        folder.rmdir()                                   # the whole folder is missing
    said, words = [], ", ".join(missing)
    s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
    line = last_line(live["root"])
    assert line["result"] == "OK" and held_record(s) == set(RECORD) - set(gone)
    assert line.get("value_check_missing", []) == missing
    loud = [x for x in said if "ATTENTION: THE RECORD OF THE VALUE CHECK IS NOT IN THIS BACKUP" in x]
    assert len(loud) == bool(missing) and all(f"{words} is not in" in x for x in loud)
    said.clear()
    br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=said.append)
    loud = [x for x in said if "ATTENTION: THIS SET DOES NOT HOLD THE RECORD OF THE VALUE CHECK" in x]
    assert len(loud) == bool(missing) and all(words in x for x in loud)
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    capsys.readouterr()
    assert br.main(["status", "--json"]) == bool(missing)
    assert json.loads(capsys.readouterr().out)["alarms"] == ["value_check_missing"] * bool(missing)
    for n in RECORD:                                     # the record is back: the next set ends the alarm
        folder.mkdir(exist_ok=True)
        (folder / n).write_bytes(RECORD[n])
    night(live)
    assert br.status(live["root"], 30, lambda *_: None) is True


def test_the_record_of_the_value_check_can_be_given_by_hand_and_the_live_one_needs_live(live, capsys, monkeypatch):
    given = live["tmp"] / "given"
    given.mkdir()
    (given / "baseline.json.gz").write_bytes(b"by hand")
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    args = ["backup", "--min-free-gb", "0", "--catalogue", live["catalogue"], "--state", live["state"],
            "--index", live["index"], "--value-check"]
    assert br.main([*args, str(live["data"] / "_aqueduct" / "value_check")]) == 2
    assert "LIVE place" in capsys.readouterr().out and not os.path.exists(live["root"])
    assert br.main([*args, str(given)]) == 0
    assert "NOT IN THIS BACKUP: latest.json is not in" in capsys.readouterr().out
    (s,) = folders(live["root"])
    assert held_record(os.path.join(live["root"], s)) == {"baseline.json.gz"}


EDITIONS = {"planted_a/table.parquet/2024.parquet": b"PAR1 first", "planted_a/table.parquet/2025.parquet": b"PAR1 second",
            "planted_b/other/2025-01.parquet": b"PAR1 third", "memory.json": b"{}"}


NOTES = {"planted_a___all.jsonl": b'{"file": "clean_full/planted_a/t.parquet", "keys": ["K1"]}\n',
         "planted_b__u%2F1.jsonl": b'{"file": "clean_full/planted_b/t.parquet", "keys": null}\n{"file": "cut'}
FOLDERS = {"superseded": ("_superseded", EDITIONS), "unrecorded": ("unrecorded", NOTES)}


def plant_folder(live, role):
    folder = {"superseded": live["data"], "unrecorded": live["data"] / "_aqueduct"}[role] / FOLDERS[role][0]
    for n, content in FOLDERS[role][1].items():
        (folder / n).parent.mkdir(parents=True, exist_ok=True)
        (folder / n).write_bytes(content)
    return folder


def plant_editions(live):
    return plant_folder(live, "superseded")


def tree_of(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in pathlib.Path(folder).rglob("*") if p.is_file()}


@pytest.mark.parametrize("roles", [["superseded"], ["unrecorded"], ["superseded", "unrecorded"]])
def test_every_file_of_the_two_folders_is_in_the_backup_and_comes_back(live, roles):
    for role in roles:
        plant_folder(live, role)
    said = []
    s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
    want = {n: content for role in roles for n, content in FOLDERS[role][1].items()}
    listed = br.read_manifest(s)["files"]
    held = {f["path"]: f for f in listed if "path" in f}
    assert set(held) == set(want)
    for path, f in held.items():
        assert f["sha256"] == hashlib.sha256(want[path]).hexdigest() and f["bytes"] == len(want[path])
        assert pathlib.Path(s, *f["name"].split("/")).read_bytes() == want[path]
    names = [f["name"] for f in listed]
    assert names[-1] == br.INDEX, "ruling t: the blob index is last"
    assert names.index(br.STATE) > max(names.index(f["name"]) for f in held.values()), "a note is read before the state"
    into = live["tmp"] / "restored"
    br.restore(set_dir=s, into=str(into), min_free=FREE, log=said.append)
    for role, (name, content) in FOLDERS.items():
        if role in roles:
            assert tree_of(into / "files" / name) == content
        else:
            assert not (into / "files" / name).exists()
    assert not [p for p in (into / "files").iterdir() if p.name.startswith(("superseded.", "unrecorded."))]
    assert not any("planted_a" in x or "planted_b" in x for x in said), "no line names a source"
    assert br.status(live["root"], 30, lambda *_: None) is True


@pytest.mark.parametrize("there", [False, True])
def test_no_replaced_edition_and_no_note_is_normal_and_silent(live, there):
    if there:
        (live["data"] / "_superseded").mkdir()
        (live["data"] / "_aqueduct" / "unrecorded").mkdir()
    said = []
    s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
    br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=said.append)
    assert not any("superseded" in x or "unrecorded" in x or "ATTENTION" in x for x in said
                   if not x.startswith("Clear files/")), "that line belongs to DO NOT SERVE, not to the folders"
    assert last_line(live["root"])["result"] == "OK" and br.status(live["root"], 30, lambda *_: None) is True
    assert not {"_superseded", "unrecorded"} & set(os.listdir(live["tmp"] / "restored" / "files"))


@pytest.mark.parametrize("role", list(FOLDERS))
def test_a_file_that_comes_during_the_wait_for_the_lock_is_in_the_set(live, monkeypatch, role):
    folder, real = plant_folder(live, role), br.waiting_writer_lock

    def lock(*a, **kw):
        (folder / "late").write_bytes(b"late")
        return real(*a, **kw)
    monkeypatch.setattr(br, "waiting_writer_lock", lock)
    assert {f["path"] for f in br.read_manifest(night(live))["files"] if "path" in f} == {*FOLDERS[role][1], "late"}


def test_replaced_editions_that_are_gone_give_one_line_and_no_alarm(live):
    folder, said = plant_editions(live), []

    def run():
        said.clear()
        br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                  log=said.append)
        return [x for x in said if "ATTENTION: the last set has replaced editions" in x]
    assert run() == [] and run() == []
    os.rename(folder, live["tmp"] / "moved")
    assert len(run()) == 1 and last_line(live["root"])["result"] == "OK"
    assert br.status(live["root"], 30, lambda *_: None) is True
    assert run() == [], "the last set has none now"


@pytest.mark.parametrize("fault, path, why", [
    ("cannot be listed", "planted_b/", "PermissionError"), ("cannot be listed", "/", "PermissionError"),
    ("cannot be read", "planted_b/other/2025-01.parquet", "PermissionError"), ("a link", "link", "a link")])
def test_a_replaced_edition_that_cannot_be_saved_is_loud_and_the_set_is_made(live, monkeypatch, capsys, fault, path, why):
    """The databases of the night are worth more than one entry of a small folder: the set is made without it."""
    folder, patch, said = plant_editions(live), pytest.MonkeyPatch(), []
    if fault == "cannot be listed":
        real = os.scandir

        def scandir(p):
            if str(p).endswith("_superseded" if path == "/" else "planted_b"):
                raise PermissionError(13, "planted", str(p))
            return real(p)
        patch.setattr(br.os, "scandir", scandir)
    elif fault == "a link":
        if os.name == "nt":
            import _winapi  # noqa: PLC0415
            _winapi.CreateJunction(str(live["tmp"] / "service"), str(folder / "link"))
        else:
            os.symlink(live["tmp"] / "service", folder / "link")
    else:
        class Half:                                      # the file opens, gives a part, and then the read fails
            def __init__(self, fh):
                self.fh, self.n = fh, 0

            def __enter__(self):
                return self

            def __exit__(self, *_a):
                self.fh.close()

            def read(self, _n=-1):
                self.n += 1
                if self.n > 1:
                    raise PermissionError(13, "planted")
                return self.fh.read(4)

        def opened(p, mode="r", *a, **kw):
            fh = open(p, mode, *a, **kw)
            return Half(fh) if mode == "rb" and "planted_b" in str(p) else fh
        patch.setattr(br, "open", opened, raising=False)
    try:
        s = br.backup(root=live["root"], sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE,
                      log=said.append)
    finally:
        patch.undo()
    m, line = json.loads(pathlib.Path(s, br.MANIFEST).read_text()), last_line(live["root"])
    assert m["left_out"] == {"superseded": [{"path": path, "why": why}]}, "the manifest names what is missing"
    assert line["result"] == "OK" and line["left_out"] == {"superseded": 1}
    gone = {"/": set(EDITIONS), "link": set()}.get(path, {n for n in EDITIONS if n.startswith(path)})
    assert {f["path"] for f in m["files"] if "path" in f} == set(EDITIONS) - gone
    assert set(os.listdir(os.path.join(s, "files"))) == {f["name"][6:] for f in m["files"] if f["name"][:6] == "files/"}, \
        "no half copy is left in the set"
    assert len([x for x in said if f"ATTENTION: {br.LEFT_OUT}" in x]) == 1
    assert "planted_b" not in "".join(said) + json.dumps(line), "the log of the night names no source"
    said.clear()
    br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=said.append)
    (loud,) = [x for x in said if f"ATTENTION: {br.LEFT_OUT}" in x]
    assert json.dumps(path) in loud, "the restore says which files are missing"
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    capsys.readouterr()
    assert br.main(["status", "--json"]) == 1
    out = capsys.readouterr().out
    assert json.loads(out)["alarms"] == ["files_left_out"] and "planted_b" not in out


def test_a_fault_of_the_backup_disk_is_never_told_as_a_file_that_cannot_be_read(live, monkeypatch):
    plant_editions(live)

    class Full:
        def __init__(self, fh):
            self.fh = fh

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            self.fh.close()

        def write(self, _buf):
            raise OSError(5, "planted: the target disk")

    def opened(p, mode="r", *a, **kw):
        fh = open(p, mode, *a, **kw)
        return Full(fh) if mode == "xb" and "superseded." in str(p) else fh
    monkeypatch.setattr(br, "open", opened, raising=False)
    with pytest.raises(OSError, match="the target disk"):
        night(live)
    line = last_line(live["root"])
    assert line["result"] == "FAILED" and "left_out" not in line and folders(live["root"]) == []
    assert br.sets(live["root"]) == [] and br.status(live["root"], 30, lambda *_: None) is False


def test_a_copy_of_an_edition_that_reads_back_differently_stops_the_backup(live, monkeypatch):
    plant_editions(live)
    real_copy = br.copy_hashed

    def copy(src, dst, tick, whole=False):
        got = real_copy(src, dst, tick, whole)
        if "planted_b" in str(src):
            pathlib.Path(dst).write_bytes(b"x" * got[0])
        return got
    monkeypatch.setattr(br, "copy_hashed", copy)
    with pytest.raises(br.Failed, match="reads back differently"):
        night(live)
    assert last_line(live["root"])["result"] == "FAILED" and folders(live["root"]) == []


def test_the_replaced_editions_count_for_the_free_space(live, monkeypatch):
    folder = plant_editions(live)
    said = []
    kw = {"root": live["root"], "sources": br.live_sources(), "live": True, "writers_stopped": True, "min_free": FREE}
    br.backup(log=said.append, **kw)
    (folder / "large.parquet").write_bytes(b"x" * 50_000_000)
    monkeypatch.setattr(br, "free_bytes", lambda p: 40_000_000)
    with pytest.raises(br.Skipped, match="Nothing was copied"):
        br.backup(log=said.append, **kw)


def test_a_damaged_edition_is_never_restored_and_an_expired_set_goes_whole(live, monkeypatch):
    plant_editions(live)
    s = night(live)
    (f,) = [f for f in br.read_manifest(s)["files"] if f.get("path") == "planted_b/other/2025-01.parquet"]
    p = pathlib.Path(s, *f["name"].split("/"))
    good = p.read_bytes()
    p.write_bytes(b"x" * len(good))
    with pytest.raises(br.Failed, match="damaged"):
        br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=lambda *_: None)
    p.unlink()
    assert br.status(live["root"], 30, lambda *_: None) is False, "a file that the manifest names is missing"
    p.write_bytes(good)
    monkeypatch.setattr(br, "KEEP_NIGHTLY", 1)
    monkeypatch.setattr(br, "KEEP_WEEKLY", 0)
    new = night(live)
    assert folders(live["root"]) == [os.path.basename(new)]


@pytest.mark.parametrize("path", ["../out.parquet", "a/../../out", "/out", "C:/out", "a\\b", "a//b", "a/", "", "a.", None, 5])
def test_a_manifest_never_leads_a_restore_out_of_its_folder(live, path):
    plant_editions(live)
    s = pathlib.Path(night(live))
    m = json.loads((s / br.MANIFEST).read_text())
    next(f for f in m["files"] if "path" in f)["path"] = path
    (s / br.MANIFEST).write_text(json.dumps(m))
    with pytest.raises(br.Refused, match="does not say where files/superseded.0000"):
        br.restore(set_dir=str(s), into=str(live["tmp"] / "restored"), min_free=FREE, log=lambda *_: None)
    assert not (live["tmp"] / "restored").exists()


@pytest.mark.parametrize("role", list(FOLDERS))
def test_the_live_place_of_the_two_folders_needs_live(live, capsys, monkeypatch, role):
    folder = plant_folder(live, role)
    monkeypatch.setenv(br.ROOT_SETTING, live["root"])
    args = ["backup", "--min-free-gb", "0", "--catalogue", live["catalogue"], "--state", live["state"],
            "--index", live["index"], f"--{role}"]
    assert br.main([*args, str(folder)]) == 2 and "LIVE place" in capsys.readouterr().out
    given = live["tmp"] / "given"
    given.mkdir()
    (given / "one.parquet").write_bytes(b"PAR1")
    assert br.main([*args, str(given)]) == 0
    (s,) = folders(live["root"])
    assert [f["path"] for f in br.read_manifest(os.path.join(live["root"], s))["files"] if "path" in f] == ["one.parquet"]


def test_a_damaged_record_of_the_value_check_is_never_restored(live):
    s = night(live)
    pathlib.Path(s, "files", "value_check.baseline.json.gz").write_bytes(b"x" * len(RECORD["baseline.json.gz"]))
    with pytest.raises(br.Failed, match="damaged"):
        br.restore(set_dir=s, into=str(live["tmp"] / "restored"), min_free=FREE, log=lambda *_: None)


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


def test_no_write_reaches_the_live_statcan_store(live):
    """The evidence for "elsewhere" in the inventory of tests/test_statcan_selfhost_lane.py, by behaviour: with a
    good set at hand, a restore, a backup folder or a proof's work folder in the lane's store is refused before
    anything is written, also through a link, before T0 and after it. (conftest gives every test its own live places.)"""
    s = night(live)
    store = br.live_sources()["statcan"]
    link = str(live["tmp"] / "link")
    if os.name == "nt":
        import _winapi  # noqa: PLC0415
        _winapi.CreateJunction(store, link)
    else:
        os.symlink(store, link)

    def tree():
        return {str(p): p.read_bytes() if p.is_file() else None for p in pathlib.Path(store).rglob("*")}
    before = tree()
    assert before, "the control: the store holds files"
    for phase in ("before T0", "after T0"):
        assert cutover.is_cut_over() is (phase == "after T0")
        for p in (store, os.path.join(store, "new"), os.path.join(store, "..", "statcan", "new"),
                  link, os.path.join(link, "new")):
            with pytest.raises(br.Refused, match="LIVE place"):
                br.restore(set_dir=s, into=p, min_free=FREE, log=lambda *_: None)
            with pytest.raises(br.Refused, match="LIVE place"):
                br.backup(root=p, sources=br.live_sources(), live=True, writers_stopped=True, min_free=FREE)
            with pytest.raises(br.Refused, match="LIVE place"):
                br.prove(original={k: live[k] for k in ("catalogue", "state", "index")},
                         restored={k: live[k] for k in ("catalogue", "state", "index")}, ids=["x"], work=p, deps="",
                         object_sample=0, seed=1, min_free=FREE)
            assert tree() == before, phase
        pathlib.Path(cutover.FLAG_PATH).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(cutover.FLAG_PATH).write_text("")
    br.restore(set_dir=s, into=str(live["tmp"] / "ok"), min_free=FREE, log=lambda *_: None)      # the control
    assert (live["tmp"] / "ok" / br.RESTORED).is_file() and tree() == before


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
from core import catalog_path as cp
with open(sys.argv[2], "a+b") as fh:                # the lock itself: this child is not the live checkout
    cp._lock(fh)
    print("held", flush=True)
    time.sleep(float(sys.argv[3]))
"""


def test_a_backup_from_another_checkout_stops_at_once_with_the_true_reason(live, monkeypatch):
    """After T0 the real writer_lock() refuses here: a FAILED night with the reason, not a wait and a SKIPPED one."""
    pathlib.Path(cutover.FLAG_PATH).parent.mkdir(parents=True, exist_ok=True)
    pathlib.Path(cutover.FLAG_PATH).write_text("")
    monkeypatch.setattr(blob, "_code_root", lambda: str(live["tmp"] / "a_worktree"))
    monkeypatch.setattr(br.time, "sleep", lambda s: pytest.fail("it waited"))
    with pytest.raises(br.Failed, match="only the live checkout may"):
        make(live, sources=br.live_sources(), live=True, lock_wait=60)
    assert folders(live["root"]) == [] and not os.path.exists(catalog_path.LOCK_PATH + ".want")
    assert not os.path.exists(catalog_path.LOCK_PATH), "refused before the lock file is opened"


@pytest.mark.parametrize("seconds,wait,ok", [(60, 0.3, False), (1.5, 60, True)])
def test_a_held_writer_lock_is_waited_for_then_the_night_is_skipped(live, seconds, wait, ok, monkeypatch):
    monkeypatch.setattr(br.waiting_writer_lock.__wrapped__, "__defaults__", (0.2,))
    want = catalog_path.LOCK_PATH + ".want"
    os.makedirs(os.path.dirname(catalog_path.LOCK_PATH), exist_ok=True)
    p = subprocess.Popen([sys.executable, "-B", "-c", HOLDER, ROOT, catalog_path.LOCK_PATH, str(seconds)],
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
    assert "Clear files/_superseded/ and files/unrecorded/ of the same sources too" in out


@pytest.mark.parametrize("set_has_log", [True, False])
@pytest.mark.parametrize("given", ["no path", "a path that is not there"])
def test_an_unanswered_licence_question_is_never_a_clean_restore(rig, capsys, set_has_log, given):
    log = rig["tmp"] / "removals.jsonl"
    log.write_text('{"source": "planted_a"}\n')
    s = make(rig, sources=sources(rig, **({"removal_log": str(log)} if set_has_log else {})))
    args = ["restore", "--set", s, "--min-free-gb", "0", "--into", str(rig["tmp"] / "r")]
    if given != "no path":
        args += ["--removal-log", str(rig["tmp"] / "wrong.jsonl")]
    assert br.main(args) == 4
    out = capsys.readouterr().out
    assert "removals after this backup: NOT CHECKED" in out and "DO NOT SERVE" in out


def test_two_restores_never_share_or_clean_a_folder(rig, monkeypatch):
    s, into = make(rig), rig["tmp"] / "restored"
    kw = dict(set_dir=s, into=str(into), min_free=FREE, log=lambda *_: None)
    real, second = br.copy_hashed, []

    def copy(src, dst, tick):
        if not second:                                   # the first restore has the folder and no file in it yet
            second.append(1)
            with monkeypatch.context() as m:             # the moment both saw an empty folder
                m.setattr(br.os, "listdir", lambda p: [])
                with pytest.raises(br.Refused, match="another restore"):
                    br.restore(**kw)
        return real(src, dst, tick)
    monkeypatch.setattr(br, "copy_hashed", copy)
    br.restore(**kw)
    assert (into / br.CATALOGUE).exists() and (into / br.RESTORED).exists() and not (into / br.RESTORING).exists()


# ---- retention and status ------------------------------------------------------------------------------------
def planted_set(root, when, kind="nightly", live=True):
    d = pathlib.Path(root) / f"set-{when:%Y%m%dT%H%M%SZ}-{kind}"
    (d / "files").mkdir(parents=True)
    names = (br.CATALOGUE, br.STATE, br.INDEX, *(f"files/value_check.{n}" for n in RECORD))
    for n in names:
        (d / n).write_bytes(b"x" * 100)
    (d / br.MANIFEST).write_text(json.dumps({"tool": br.TOOL, "live": live, "started_utc": when.isoformat(), "files": [
        {"name": n, "bytes": 100} for n in names]}))
    return str(d)


DAY = dt.datetime(2026, 1, 18, 6, tzinfo=dt.timezone.utc)                 # a Sunday


def ago(days):
    return DAY - dt.timedelta(days=days)


def test_retention_keeps_seven_nights_four_weeks_and_every_pinned_set(tmp_path):
    every = {n: planted_set(tmp_path, ago(n)) for n in range(60)}
    pinned = planted_set(tmp_path, ago(300), "pinned")
    kept = set(br.sets(str(tmp_path))) - set(br.expired(str(tmp_path)))
    assert kept == {every[n] for n in (0, 1, 2, 3, 4, 5, 6, 7, 14, 21, 28)} | {pinned}


def test_a_copy_made_without_live_never_counts_as_a_night(live):
    nights = [planted_set(live["root"], ago(n)) for n in range(7)]
    s = make(live, kind="nightly")                       # no --live
    assert s.endswith("-copy") and br.expired(live["root"]) == [] and br.sets(live["root"]) == nights
    assert br.last_live_line(live["root"]) is None, "its log line says nothing about the nights"
    forged = planted_set(live["root"], ago(20), "nightly", live=False)
    assert forged not in br.sets(live["root"]), "the manifest decides, not only the name"


@pytest.mark.parametrize("damage", ["cut", "missing", "no manifest"])
def test_a_damaged_set_is_no_set_and_an_alarm(live, damage):
    root, said = live["root"], []
    night(live)
    sets = [planted_set(root, ago(n)) for n in range(8)]
    assert br.status(root, 30, said.append) is True
    victim = pathlib.Path(sets[3], br.MANIFEST if damage == "no manifest" else br.CATALOGUE)
    if damage == "cut":
        victim.write_bytes(b"x")
    else:
        victim.unlink()
    assert sets[3] not in br.sets(root) and br.expired(root) == [], "it takes no place of a good set"
    assert br.status(root, 30, said.append) is False
    assert any("ALARM" in s and os.path.basename(sets[3]) in s for s in said)


def test_an_expired_set_goes_but_a_file_the_tool_did_not_make_stays(live, monkeypatch):
    monkeypatch.setattr(br, "KEEP_NIGHTLY", 1)
    monkeypatch.setattr(br, "KEEP_WEEKLY", 0)
    old, other = planted_set(live["root"], ago(1)), planted_set(live["root"], ago(2))
    pathlib.Path(old, "mine.txt").write_text("keep")
    new = night(live)
    assert os.listdir(old + br.EXPIRED) == ["mine.txt"] and br.sets(live["root"]) == [new]
    assert not os.path.exists(other + br.EXPIRED) and not os.path.exists(old)
    assert br.status(live["root"], 30, lambda *_: None) is True, "a file of someone else is no failure"


def test_a_removal_that_was_cut_is_visible_and_the_next_run_ends_it(live, monkeypatch):
    monkeypatch.setattr(br, "KEEP_NIGHTLY", 1)
    monkeypatch.setattr(br, "KEEP_WEEKLY", 0)
    old, said = planted_set(live["root"], ago(1)), []
    real = br._forget

    def held(path):
        if path.endswith(br.STATE):
            raise PermissionError("planted: another program holds the file")
        real(path)
    with monkeypatch.context() as m:
        m.setattr(br, "_forget", held)
        with pytest.raises(br.Failed, match="is good, but expired sets could not be removed"):
            night(live)
    line = last_line(live["root"])
    assert line["result"] == "OK" and "PermissionError" in line["not_removed"][0]
    assert br.status(live["root"], 30, said.append) is False and any("could not be removed" in s for s in said)
    left = pathlib.Path(old + br.EXPIRED)
    assert (left / br.STATE).exists() and (left / br.MANIFEST).exists() and not (left / br.CATALOGUE).exists()
    night(live)
    assert not left.exists() and br.status(live["root"], 30, said.append) is True


def test_a_clock_that_was_ahead_never_drops_the_new_set_and_is_an_alarm(live):
    ahead, said = br.utcnow() + dt.timedelta(days=1), []
    for n in range(11):
        planted_set(live["root"], ahead + dt.timedelta(days=8 * n))
    new = night(live)
    assert os.path.isdir(new)
    assert br.status(live["root"], 30, said.append) is False and any("from the future" in s for s in said)


def test_two_sets_in_one_second_get_two_names(live, monkeypatch):
    start, slept = br.utcnow(), []
    monkeypatch.setattr(br.time, "sleep", slept.append)  # the clock goes on only while the tool waits
    monkeypatch.setattr(br, "utcnow", lambda: start + dt.timedelta(seconds=sum(slept)))
    assert len({night(live) for _ in range(3)}) == 3 and slept


def test_status_is_an_alarm_when_a_night_was_skipped(live, monkeypatch):
    root, said = live["root"], []
    assert br.status(root, 30, said.append) is False
    night(live)
    assert br.status(root, 30, said.append) is True
    with monkeypatch.context() as m:
        m.setattr(br, "free_bytes", lambda p: 0)
        with pytest.raises(br.Skipped):
            night(live, min_free=1)
    make(live)                                           # a copy made by hand does not hide the skipped night
    assert br.status(root, 30, said.append) is False
    night(live)
    assert br.status(root, 30, said.append) is True
    later = br.utcnow() + dt.timedelta(hours=31)
    monkeypatch.setattr(br, "utcnow", lambda: later)
    assert br.status(root, 30, said.append) is False
    assert any("older than" in s for s in said)


CODES = {"no_set", "too_old", "damaged", "future", "value_check_missing", "files_left_out", "last_run_not_ok",
         "not_removed", "not_configured",
         "folder_unreadable", "log_unreadable"}


def nothing_read(code):
    return {"ok": False, "newest_utc": None, "good": None, "damaged": None, "last_run": None, "alarms": [code]}


def test_status_json_is_one_line_with_the_same_verdict_as_status(live, monkeypatch, capsys):
    root = live["root"]
    monkeypatch.setenv(br.ROOT_SETTING, root)

    def ask(*more):
        plain = 0 if br.status(root, 30, lambda *_: None) else 1
        capsys.readouterr()
        code = br.main(["status", "--json", *more])
        out = capsys.readouterr().out
        assert out.count("\n") == 1 and out.endswith("\n")
        got = json.loads(out)
        assert list(got) == ["ok", "newest_utc", "good", "damaged", "last_run", "alarms"]
        assert set(got["alarms"]) <= CODES and got["ok"] is (code == 0) and (more or code == plain)
        return code, got
    assert ask()[1] == nothing_read("folder_unreadable"), "the folder is not there: no number is given"
    os.makedirs(root)
    assert ask()[1] == {"ok": False, "newest_utc": None, "good": 0, "damaged": 0, "last_run": None,
                        "alarms": ["last_run_not_ok", "no_set"]}, "the folder was read and is empty"
    s = night(live)
    code, got = ask()
    assert code == 0 and got["alarms"] == [] and got["good"] == 1 and got["last_run"]["result"] == "OK"
    assert got["newest_utc"] == br.read_manifest(s)["started_utc"]
    with monkeypatch.context() as m:
        later = br.utcnow() + dt.timedelta(hours=31)
        m.setattr(br, "utcnow", lambda: later)
        assert ask()[1]["alarms"] == ["too_old"] and ask("--max-age-hours", "40")[0] == 0
    os.remove(os.path.join(planted_set(root, ago(3)), br.STATE))
    code, got = ask()
    assert code == 1 and got["alarms"] == ["damaged"] and (got["good"], got["damaged"]) == (1, 1)
    planted_set(root, br.utcnow() + dt.timedelta(days=2))
    assert ask()[1]["alarms"] == ["damaged", "future"]
    monkeypatch.setenv(br.ROOT_SETTING, "")
    assert br.main(["status", "--json"]) == 2
    assert json.loads(capsys.readouterr().out) == nothing_read("not_configured")


def test_status_json_never_names_a_folder_a_set_or_a_path(live, monkeypatch, capsys):
    """The word is planted in every input that status reads: the setting, the folder, the log, a manifest, an error."""
    word = "secretfolder"
    root = str(live["tmp"] / word)
    live["root"] = root
    night(live)
    good_log = pathlib.Path(root, br.LOG).read_text()

    def check(code, *alarms):
        capsys.readouterr()
        assert br.main(["status", "--json"]) == code
        cap = capsys.readouterr()
        assert word not in (cap.out + cap.err).lower() and "set-" not in cap.out, cap
        assert "/" not in cap.out and "\\" not in cap.out and cap.out.count("\n") == 1
        got = json.loads(cap.out)
        assert set(alarms) <= set(got["alarms"]) <= CODES
        return got
    monkeypatch.setenv(br.ROOT_SETTING, root)
    check(0)
    line = json.loads(good_log.splitlines()[-1])
    for bad, code in (({"not_removed": [f"set-{word}: PermissionError"]}, "not_removed"),
                      ({"result": "FAILED", "why": f"no file at {root}"}, "last_run_not_ok"),
                      ({"result": word}, "log_unreadable"), ({"utc": word}, "log_unreadable"),
                      ({"live": word, "utc": 5}, "log_unreadable")):
        pathlib.Path(root, br.LOG).write_text(json.dumps({**line, **bad}) + "\n")
        check(1, code)
    pathlib.Path(root, br.LOG).write_text(good_log + '{"' + word)
    got = check(1, "log_unreadable")
    assert got["last_run"] is None and got["alarms"] == ["log_unreadable"] and got["good"] == 1
    pathlib.Path(root, br.LOG).write_text(good_log)
    m = pathlib.Path(planted_set(root, ago(1)), br.MANIFEST)
    good = json.loads(m.read_text())
    for bad in ({"started_utc": word}, {"tool": word}, {"files": word}, {"files": [{"name": word, "bytes": 1}]}, {"live": word}):
        m.write_text(json.dumps({**good, **bad}))
        assert check(1, "damaged")["damaged"] == 1
    for value, code, alarm in ((root + "-not-there", 1, "folder_unreadable"), (word, 2, "not_configured")):
        monkeypatch.setenv(br.ROOT_SETTING, value)
        check(code, alarm)
    monkeypatch.setenv(br.ROOT_SETTING, root)

    def broken(_root):
        raise RuntimeError(f"cannot read {root}")
    monkeypatch.setattr(br, "survey", broken)
    assert check(1) == nothing_read("folder_unreadable")


@pytest.mark.parametrize("swallowed", [False, True])
def test_a_stop_in_a_long_statement_is_raised_even_when_the_statement_ends_normally(monkeypatch, swallowed):
    """quick_check can give the interrupt back as text, so the statement does not raise."""
    monkeypatch.setattr(br, "TICK_OPS", 10)
    con = sqlite3.connect(":memory:")

    def tick():
        raise br.Skipped("no time")
    with pytest.raises(br.Skipped, match="no time"):
        with br.ticking(con, tick):
            try:
                con.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<9999) SELECT sum(i) FROM n")
            except sqlite3.OperationalError:
                if not swallowed:
                    raise
    con.close()


def test_a_half_written_log_line_is_an_alarm_and_does_not_spoil_the_next(live):
    root, said = live["root"], []
    night(live)
    with open(os.path.join(root, br.LOG), "a", encoding="utf-8") as fh:
        fh.write('{"utc": "2026')
    assert br.status(root, 30, said.append) is False and any("the log cannot be read" in s for s in said)
    night(live)
    assert last_line(root)["result"] == "OK" and br.status(root, 30, said.append) is True


def test_the_clock_and_the_disk_are_looked_at_during_a_count_and_quick_check(rig, monkeypatch):
    monkeypatch.setattr(br, "TICK_OPS", 5)

    def stop():
        raise br.Skipped("planted")
    con = sqlite3.connect(rig["catalogue"])
    try:
        with pytest.raises(br.Skipped, match="planted"):
            br.snapshot(con, str(rig["tmp"] / "out.sqlite"), stop)
        assert not (rig["tmp"] / "out.sqlite").exists(), "stopped in the count, before the copy"
        counts = br.table_counts(con)
    finally:
        con.close()
    with pytest.raises(br.Skipped, match="planted"):
        br.check_database(rig["catalogue"], counts, stop)
    br.check_database(rig["catalogue"], counts)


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


def test_backup_status_and_restore_need_the_standard_library_only(rig):
    """The nightly runner starts `python -I`, which hides the user's own package folder (pyarrow is there on this
    machine). -S hides every installed package, so this holds on each machine."""
    tool, env = br.__file__, {**os.environ, br.ROOT_SETTING: rig["root"]}

    def run(*args):
        r = subprocess.run([sys.executable, "-I", "-S", "-B", *args], env=env, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    code, said = run("-c", "import pyarrow")
    assert code == 1 and "ModuleNotFoundError" in said, "the control: pyarrow is hidden"
    code, said = run("-c", "import sys; sys.path.insert(0, sys.argv[1]); import backup_restore as b; "
                           "print(b.live_sources()['index']); print(b.live_roots()[2])", os.path.dirname(tool))
    with open(os.path.join(ROOT, "updater", "blob.py"), encoding="utf-8") as fh:
        (line,) = [x for x in fh if x.startswith("SELFHOST_BLOB_ROOT = ")]
    want = line.split('"')[1]
    assert code == 0 and said.splitlines() == [os.path.join(want, "index.db"), os.path.dirname(want)], said
    code, said = run(tool, "backup", "--min-free-gb", "0", "--catalogue", rig["catalogue"], "--state", rig["state"],
                     "--index", rig["index"], "--statcan", rig["statcan"])
    assert code == 0 and "OK " in said, said
    code, said = run(tool, "status", "--json")
    assert code == 1 and json.loads(said)["alarms"] == ["last_run_not_ok", "no_set"], "a copy is no night"
    s = os.path.join(rig["root"], folders(rig["root"])[0])
    code, said = run(tool, "restore", "--min-free-gb", "0", "--set", s, "--into", str(rig["tmp"] / "back"))
    assert code == 4 and "OK restored" in said, said


def test_the_command_line_says_what_happened(live, capsys, monkeypatch):
    rig = live
    monkeypatch.setenv(br.ROOT_SETTING, rig["root"])
    base = ["backup", "--min-free-gb", "0"]
    assert br.main(base) == 2 and "REFUSED: give --catalogue" in capsys.readouterr().out
    assert br.main([*base, "--live", "--state", rig["state"]]) == 2
    good = [*base, "--catalogue", rig["catalogue"], "--state", rig["state"], "--index", rig["index"]]
    assert br.main([*good, "--min-free-gb", "1e9"]) == 3 and "SKIPPED: low disk" in capsys.readouterr().out
    assert br.main(good) == 0 and "OK " in capsys.readouterr().out
    assert br.main(["status"]) == 1, "a copy is no night"
    assert br.main([*base, "--live"]) == 2 and br.main([*base, "--live", "--writers-stopped"]) == 0
    assert br.main(["status"]) == 0
