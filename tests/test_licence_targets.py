"""core/licence_targets.py + tools/retire_source.py on it (plan change 5: licence tools get their local backend
first). After T0 a retirement must act on the self-hosted places only and leave D1 alone; before T0 it must
make exactly today's calls. Every real path is replaced by a temporary one."""
import io
import os
import sqlite3
import sys

import pytest

from core import catalog_path, cutover, d1_remote, licence_targets as lt
from updater import blob
from updater import config as updater_config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
sys.path.insert(0, os.path.join(ROOT, "tools"))
from blobstore import BlobStore  # noqa: E402
import retire_source  # noqa: E402

CSV = b"series_id,obs_date,value\nfoo:a,2020-01-01,1\n"


def _catalogue(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as c:
        c.execute("CREATE TABLE series (series_id TEXT PRIMARY KEY, source_id TEXT)")
        c.execute("CREATE TABLE source (source_id TEXT PRIMARY KEY)")
        c.executemany("INSERT INTO series VALUES (?, ?)", [("foo:a", "foo"), ("foo:b", "foo"),
                                                           ("foo_direct:a", "foo_direct")])
        c.executemany("INSERT INTO source VALUES (?)", [("foo",), ("foo_direct",)])
        c.execute("CREATE VIRTUAL TABLE series_fts USING fts5(series_id UNINDEXED, title)")
        c.executemany("INSERT INTO series_fts VALUES (?, 't')", [("foo:a",), ("foo:b",), ("foo_direct:a",)])
        for table in ("source_counts", "unit_state", "source_state", "source_data_through"):
            c.execute(f"CREATE TABLE {table} (source_id TEXT, v INTEGER)")
            c.executemany(f"INSERT INTO {table} VALUES (?, 1)", [("foo",), ("foo_direct",)])


def _ro(path):
    """A check reads the build READ-ONLY: after T0 core.catalog_path's runtime guard refuses a plain read-write
    open of the build without the lock (R1209)."""
    import pathlib
    return sqlite3.connect(pathlib.Path(path).resolve().as_uri() + "?mode=ro", uri=True)


def _extras(path):
    with _ro(path) as c:
        return {t: sorted(r[0] for r in c.execute(f"SELECT source_id FROM {t}"))
                for t in ("source_counts", "unit_state", "source_state", "source_data_through")}


def _rows(path):
    with _ro(path) as c:
        return (sorted(r[0] for r in c.execute("SELECT series_id FROM series")),
                sorted(r[0] for r in c.execute("SELECT source_id FROM source")))


@pytest.fixture(autouse=True)
def _no_real_store(tmp_path, monkeypatch):
    """A retirement looks at the files of the workstation too: never at the real ones."""
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(tmp_path / "no_store_here"))


@pytest.fixture
def live(tmp_path, monkeypatch):
    """A cut-over machine: flag, blob store, store files, catalogue build and lock all in tmp_path. The build is
    made BEFORE the flag: making it is a write, and after T0 core.catalog_path's runtime guard refuses a
    plain read-write open of the build without the lock (R1209)."""
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    store_root = tmp_path / "store"
    for rel in ("clean_full/foo/x.parquet", "clean_full/foo/sub/y.parquet", "clean_full/foo_direct/z.parquet"):
        p = store_root / "data" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"PAR1" + rel.encode())
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(store_root))
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(tmp_path / "live" / "catalog.db"))
    monkeypatch.setattr(catalog_path, "LOCK_PATH", str(tmp_path / "live" / "writer.lock"))
    monkeypatch.setattr(catalog_path, "LIVE_STATE_DIR", str(tmp_path / "live" / "state"))
    # this code stands in for the live checkout's (R1203/R1217: after T0 only that checkout changes the store)
    monkeypatch.setattr(blob, "_code_root", lambda: str(store_root))
    monkeypatch.setattr(updater_config, "ROOT", str(store_root))
    monkeypatch.setattr(updater_config, "DATA_ROOT", str(store_root / "data" / "clean_full"))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    _catalogue(tmp_path / "live" / "catalog.db")
    BlobStore(str(tmp_path / "blobs"), create=True)
    monkeypatch.setattr(blob, "SELFHOST_BLOB_ROOT", str(tmp_path / "blobs"))
    sb = blob.SelfhostBlob()
    for k in ("series/foo%3Aa.csv", "series/foo%3Ab.csv", "series/foo_direct%3Aa.csv"):
        sb.put_atomic(k, CSV)                                # before T0: seeding takes no lock
    (tmp_path / "CUTOVER").write_text("")                    # T0, now that the build and the store exist

    def no_d1(*a, **k):
        raise AssertionError("D1 must not be written after T0")
    monkeypatch.setattr(d1_remote, "execute_wrangler", no_d1)
    yield tmp_path, store_root, sb
    if blob._process_session is not None:      # a store write outside the tool's lock took one: let go
        blob._process_session.__exit__(None, None, None)
        blob._process_session = None


def test_after_t0_a_retirement_from_another_checkout_changes_nothing(live, monkeypatch, tmp_path):
    """R1217 finding 2: the refusal came at the first CSV delete - after the catalogue rows and parquets were
    gone. It comes before any change now."""
    tmp, store, sb = live
    monkeypatch.setattr(blob, "_code_root", lambda: str(tmp_path / "a_worktree"))
    before_rows = _rows(tmp / "live" / "catalog.db")
    with pytest.raises(cutover.CutoverRefused, match="the code's own checkout"):
        retire_source.main(["foo", "--apply"])
    assert _rows(tmp / "live" / "catalog.db") == before_rows
    assert (store / "data" / "clean_full" / "foo" / "x.parquet").exists()
    assert sorted(sb.list_keys("series/")) == ["series/foo%3Aa.csv", "series/foo%3Ab.csv",
                                               "series/foo_direct%3Aa.csv"]
    assert catalog_path._held is None


def test_after_t0_a_dry_run_from_another_checkout_is_allowed_and_reads_only(live, monkeypatch, tmp_path):
    """R1220: the up-front refusal also refused a dry run, which only reads. It applies to --apply only."""
    tmp, store, sb = live
    monkeypatch.setattr(blob, "_code_root", lambda: str(tmp_path / "a_worktree"))
    before = _rows(tmp / "live" / "catalog.db")
    assert retire_source.main(["foo"]) == 0
    assert delist_source_rows.main(["foo"]) == 0
    assert _rows(tmp / "live" / "catalog.db") == before and len(sb.list_keys("series/")) == 3
    with pytest.raises(cutover.CutoverRefused):
        delist_source_rows.main(["foo", "--apply"])


def test_after_t0_a_retired_source_is_not_restored_from_r2(live):
    """R1220 finding 1, end to end: retire, then try to import the retired CSVs from the frozen R2 copy."""
    import hashlib
    import io
    import import_from_r2
    tmp, store, sb = live
    assert retire_source.main(["foo", "--apply"]) == 0

    class S3:
        def get_object(self, **kw):
            return {"Body": io.BytesIO(CSV), "ETag": '"%s"' % hashlib.md5(CSV).hexdigest()}  # noqa: S324
    for key in ("series/foo%3Aa.csv", "series/foo%3Ab.csv"):
        with pytest.raises(cutover.CutoverRefused, match="licence removal"):
            import_from_r2.copy_one(S3(), sb.store, key, overwrite=True, restore_missing=True)
    assert sb.list_keys("series/") == ["series/foo_direct%3Aa.csv"]


def test_after_t0_an_interrupted_retirement_still_blocks_the_restore(live, monkeypatch):
    """R1222 finding 3: the removal was logged only after both deletes; a retirement that stopped half way left
    no record, and --restore-missing put the deleted CSV back. The log line now comes first."""
    import hashlib
    import io
    import import_from_r2
    tmp, store, sb = live
    real_delete, n = blob.SelfhostBlob.delete, []

    def second_fails(self, key):
        n.append(key)
        if len(n) == 2:
            raise OSError("the disk went away")
        return real_delete(self, key)
    monkeypatch.setattr(blob.SelfhostBlob, "delete", second_fails)
    with pytest.raises(OSError):
        retire_source.main(["foo", "--apply"])
    monkeypatch.setattr(blob.SelfhostBlob, "delete", real_delete)
    gone = [k for k in ("series/foo%3Aa.csv", "series/foo%3Ab.csv") if not sb.exists(k)]
    assert gone, "precondition: the first delete happened"

    class S3:
        def get_object(self, **kw):
            return {"Body": io.BytesIO(CSV), "ETag": '"%s"' % hashlib.md5(CSV).hexdigest()}  # noqa: S324
    with pytest.raises(cutover.CutoverRefused, match="licence removal"):
        import_from_r2.copy_one(S3(), sb.store, gone[0], restore_missing=True)
    assert not sb.exists(gone[0])


def test_after_t0_the_removal_is_logged_before_the_first_change(live, monkeypatch):
    """R1225: moving the log line to just before the CSV deletes (step 4) passed every test, because only a
    failure DURING those deletes was tested. A failure in step 1 (the archive) must find it logged already."""
    tmp, store, sb = live

    def archive_fails(self, key, dst):
        raise OSError("the archive disk is full")
    monkeypatch.setattr(lt.Targets, "archive", archive_fails)
    with pytest.raises(OSError, match="archive disk"):
        retire_source.main(["foo", "--apply"])
    assert [r["source"] for r in _log(tmp)] == ["foo"]
    assert _rows(tmp / "live" / "catalog.db")[0] != ["foo_direct:a"], "precondition: nothing else changed yet"


def test_after_t0_an_unfinished_csv_purge_still_blocks_the_restore(live, monkeypatch):
    tmp, store, sb = live
    monkeypatch.setattr(blob.SelfhostBlob, "delete", lambda self, key: None)      # deletes nothing
    assert delist_source_rows.main(["foo", "--apply", "--purge-csv-prefix", ""]) == 1
    from core.licence_targets import removed_csv_prefixes
    assert "series/foo%3A" in removed_csv_prefixes()


def test_after_t0_a_retirement_acts_only_on_the_self_hosted_places(live, capsys):
    tmp, store, sb = live
    assert retire_source.main(["foo", "--apply"]) == 0
    assert _rows(tmp / "live" / "catalog.db") == (["foo_direct:a"], ["foo_direct"])
    assert set(map(tuple, _extras(tmp / "live" / "catalog.db").values())) == {("foo_direct",)},         "after T0 the freshness tables go too (R709) - D1 no longer does it"
    assert sb.list_keys("series/") == ["series/foo_direct%3Aa.csv"], "the _direct neighbour survives"
    assert not (store / "data" / "clean_full" / "foo" / "x.parquet").exists()
    assert not (store / "data" / "clean_full" / "foo" / "sub" / "y.parquet").exists()
    assert (store / "data" / "clean_full" / "foo_direct" / "z.parquet").exists()
    assert (store / "data" / "archive" / "retired" / "foo" / "x.parquet").read_bytes() == b"PAR1clean_full/foo/x.parquet"
    out = capsys.readouterr().out
    assert "D1: skipped" in out and "edge denylist" in out
    assert catalog_path._held is None, "the writer lock is released"


def test_after_t0_a_dry_run_changes_nothing(live):
    tmp, store, sb = live
    assert retire_source.main(["foo"]) == 0
    assert _rows(tmp / "live" / "catalog.db")[0] == ["foo:a", "foo:b", "foo_direct:a"]
    assert len(sb.list_keys("series/")) == 3
    assert (store / "data" / "clean_full" / "foo" / "x.parquet").exists()


def test_after_t0_another_writer_blocks_the_retirement(live, monkeypatch):
    class Busy:
        def __enter__(self):
            raise cutover.CutoverRefused("refused: another process holds the catalogue writer lock")

        def __exit__(self, *a):
            return False
    monkeypatch.setattr(catalog_path, "writer_lock", lambda: Busy())
    with pytest.raises(cutover.CutoverRefused):
        retire_source.main(["foo", "--apply"])


def test_a_successor_is_never_a_target():
    assert retire_source.main(["foo_direct", "--apply"]) == 1


def test_keys_outside_the_terminated_prefixes_are_refused(live):
    t = lt.Targets()
    with pytest.raises(ValueError, match="outside"):
        t.delete(["series/foo_direct%3Aa.csv"], (lt.csv_prefix("foo"), lt.store_prefix("foo")))


# ---- before T0: exactly today's calls ------------------------------------------------------------------
class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.calls = []

    def list_objects_v2(self, Bucket, Prefix, MaxKeys, ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        return {"Contents": [{"Key": k, "Size": len(self.objects[k])} for k in keys], "IsTruncated": False}

    def copy_object(self, **kw):
        self.calls.append(("copy", kw["CopySource"]["Key"], kw["Key"]))
        self.objects[kw["Key"]] = self.copied(kw["CopySource"]["Key"])

    def copied(self, key):
        return self.objects[key]

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def delete_objects(self, Bucket, Delete):
        self.calls.append(("delete", sorted(o["Key"] for o in Delete["Objects"])))


def test_before_t0_the_calls_are_todays(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "checkout" / "catalog.db"))
    _catalogue(tmp_path / "checkout" / "catalog.db")
    s3 = FakeS3({"series/foo%3Aa.csv": b"x", "series/foo_direct%3Aa.csv": b"x",
                 "clean_full/foo/x.parquet": b"p", "clean_full/foo/m.json": b"{}",
                 "clean_full/foo_direct/z.parquet": b"p"})
    from core import r2_util
    monkeypatch.setattr(r2_util, "client", lambda write=False: s3)
    d1 = []
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: d1.append((db, stmts)) or True)
    assert retire_source.main(["foo", "--apply"]) == 0
    assert s3.calls == [("copy", "clean_full/foo/m.json", "archive/retired/foo/m.json"),
                        ("copy", "clean_full/foo/x.parquet", "archive/retired/foo/x.parquet"),
                        ("delete", ["series/foo%3Aa.csv"]),
                        ("delete", ["clean_full/foo/m.json", "clean_full/foo/x.parquet"])]
    assert d1[0][0] == "econ-catalog" and len(d1[0][1]) == 6
    assert all("source_id='foo'" in s for s in d1[0][1])
    assert _rows(tmp_path / "checkout" / "catalog.db") == (["foo_direct:a"], ["foo_direct"])
    assert set(map(tuple, _extras(tmp_path / "checkout" / "catalog.db").values())) == {("foo", "foo_direct")},         "before T0 only series + source are deleted locally, as always (D1 carries the rest)"


def test_before_t0_a_d1_failure_stops_before_the_purge(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "checkout" / "catalog.db"))
    _catalogue(tmp_path / "checkout" / "catalog.db")
    s3 = FakeS3({"series/foo%3Aa.csv": b"x", "clean_full/foo/x.parquet": b"p"})
    from core import r2_util
    monkeypatch.setattr(r2_util, "client", lambda write=False: s3)
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: False)
    assert retire_source.main(["foo", "--apply"]) == 1
    assert not any(c[0] == "delete" for c in s3.calls), "nothing purged after a D1 failure"


def test_execute_wrangler_refuses_after_t0(tmp_path, monkeypatch):
    """The refusal is checked with wrangler replaced: if it ever regressed, this test must fail here, not send a
    real `wrangler d1 execute --remote` from a machine that holds a Cloudflare login. execute_wrangler starts
    wrangler through subprocess.run (and the other roads through _wrangler); both are fakes that record the
    call and fail the test. The statement is a harmless read: the refusal does not depend on its text."""
    import subprocess
    reached = []

    def no_wrangler(*a, **k):
        reached.append(a)
        pytest.fail(f"execute_wrangler reached wrangler after T0: {a!r}")
    monkeypatch.setattr(subprocess, "run", no_wrangler)
    monkeypatch.setattr(d1_remote, "_wrangler", no_wrangler)
    (tmp_path / "CUTOVER").write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    with pytest.raises(cutover.CutoverRefused):
        d1_remote.execute_wrangler("econ-catalog", ["SELECT 1"])
    assert reached == []


# ---- tools/delist_source_rows.py on the same helper -----------------------------------------------------
import delist_source_rows  # noqa: E402


def test_after_t0_a_delisting_removes_rows_only(live, capsys):
    tmp, store, sb = live
    assert delist_source_rows.main(["foo", "--apply"]) == 0
    assert _rows(tmp / "live" / "catalog.db") == (["foo_direct:a"], ["foo_direct"])
    assert set(map(tuple, _extras(tmp / "live" / "catalog.db").values())) == {("foo_direct",)}
    assert len(sb.list_keys("series/")) == 3, "a delisting never touches stored objects"
    assert (store / "data" / "clean_full" / "foo" / "x.parquet").exists()
    assert "D1: skipped" in capsys.readouterr().out


def test_after_t0_the_csv_only_mode_touches_nothing_else(live):
    tmp, store, sb = live
    assert delist_source_rows.main(["foo", "--purge-csv-prefix", "a", "--apply"]) == 0
    assert sb.list_keys("series/") == ["series/foo%3Ab.csv", "series/foo_direct%3Aa.csv"]
    assert _rows(tmp / "live" / "catalog.db")[0] == ["foo:a", "foo:b", "foo_direct:a"], "catalogue untouched"


def test_before_t0_a_delisting_makes_todays_calls(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "checkout" / "catalog.db"))
    _catalogue(tmp_path / "checkout" / "catalog.db")
    from core import r2_util
    monkeypatch.setattr(r2_util, "client", lambda write=False: pytest.fail("a delisting must not touch R2"))
    d1 = []
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: d1.append((db, stmts)) or True)
    assert delist_source_rows.main(["foo", "--apply"]) == 0
    assert d1 == [("econ-catalog", lt.Targets.d1_statements("foo"))] and len(d1[0][1]) == 6
    assert _rows(tmp_path / "checkout" / "catalog.db") == (["foo_direct:a"], ["foo_direct"])


# ---- AR-153 ------------------------------------------------------------------------------------------
import json as _json  # noqa: E402


def _fts(path):
    with _ro(path) as c:
        return sorted(r[0] for r in c.execute("SELECT series_id FROM series_fts"))


def _log(tmp):
    p = tmp / "live" / "state" / lt.REMOVAL_LOG
    return [_json.loads(l) for l in open(p, encoding="utf-8")] if p.exists() else []


def test_after_t0_the_search_index_and_the_empty_folders_go_and_the_removal_is_logged(live):
    tmp, store, sb = live
    assert retire_source.main(["foo", "--apply"]) == 0
    assert _fts(tmp / "live" / "catalog.db") == ["foo_direct:a"], "no FTS orphans (the swap check counts them)"
    assert not (store / "data" / "clean_full" / "foo").exists(), "the emptied source folder is removed"
    assert (store / "data" / "clean_full" / "foo_direct").exists()
    assert (store / "data").exists(), "never above the store's data folder"
    log = _log(tmp)
    assert [(e["tool"], e["source"]) for e in log] == [("retire_source", "foo")] and log[0]["at"]
    assert delist_source_rows.main(["foo_direct", "--apply"]) == 0
    assert [(e["tool"], e["source"]) for e in _log(tmp)][-1] == ("delist_source_rows", "foo_direct")


def test_before_t0_nothing_is_logged_and_the_fts_is_untouched_locally(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "checkout" / "catalog.db"))
    monkeypatch.setattr(catalog_path, "LIVE_STATE_DIR", str(tmp_path / "live" / "state"))
    _catalogue(tmp_path / "checkout" / "catalog.db")
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: True)
    assert delist_source_rows.main(["foo", "--apply"]) == 0
    assert _log(tmp_path) == []
    assert _fts(tmp_path / "checkout" / "catalog.db") == ["foo:a", "foo:b", "foo_direct:a"], "as before T0 always"


def test_archived_series_objects_keep_their_metadata(live):
    tmp, store, sb = live
    t = lt.Targets()
    t.archive("series/foo%3Aa.csv", "archive/retired/foo/foo%3Aa.csv")
    src, dst = sb.store.head("series/foo%3Aa.csv"), sb.store.head("archive/retired/foo/foo%3Aa.csv")
    for k in ("etag", "size", "content_encoding", "content_type", "custom_metadata", "sha256"):
        assert dst[k] == src[k], k
    assert sb.get("archive/retired/foo/foo%3Aa.csv") == sb.get("series/foo%3Aa.csv")


def test_after_t0_a_dry_run_needs_no_lock(live, monkeypatch):
    class Busy:
        def __enter__(self):
            raise cutover.CutoverRefused("refused: another process holds the catalogue writer lock")

        def __exit__(self, *a):
            return False
    monkeypatch.setattr(catalog_path, "writer_lock", lambda: Busy())
    assert retire_source.main(["foo"]) == 0
    assert delist_source_rows.main(["foo"]) == 0


def test_before_t0_a_sharded_source_is_deleted_on_the_shard_too(tmp_path, monkeypatch):
    plan = lt.Targets.d1_plan("noaa")
    assert plan[0] == ("econ-catalog", lt.Targets.d1_statements("noaa"))
    assert plan[1] == ("econ-catalog-climate", ["DELETE FROM series WHERE source_id='noaa';",
                                                "DELETE FROM source_counts WHERE source_id='noaa';"])
    assert lt.Targets.d1_plan("foo") == [("econ-catalog", lt.Targets.d1_statements("foo"))]
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    calls = []
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: calls.append(db) or db != "econ-catalog-climate")
    assert lt.Targets().d1_execute("noaa") is False, "a failure on the shard is a failure"
    assert calls == ["econ-catalog", "econ-catalog-climate"]


# ---- every place in which rows or keys of a source lie -----------------------------------------------------------
OWN = ["_aqueduct/unrecorded/foo__foo%3Aflow__with__lines__0123456789ab-2.jsonl", "_aqueduct/unrecorded/foo__u__abcdef012345.jsonl",
       "_superseded/foo/one/E1.0123456789ab.1.json", "_superseded/foo/one/E1.0123456789ab.1.parquet",
       "_superseded/foo/two/E1.0123456789ab.1.parquet", "clean_full/foo/x.parquet", "clean_grouped/foo/g.parquet"]
# sources whose names begin with "foo", and a file in the folder of the notes that is no note
OTHERS = [k for s in ("foo_direct", "foobar", "foo-2", "foo_") for k in (
    f"clean_full/{s}/z.parquet", f"clean_grouped/{s}/g.parquet", f"_superseded/{s}/one/E1.0123456789ab.1.parquet")] + \
    [f"_aqueduct/unrecorded/{s}__u__abcdef012345.jsonl" for s in ("foo_direct", "foobar", "foo-2", "foo%3A")] + \
    ["_aqueduct/unrecorded/paid_on_r2.txt", "_superseded/foo.txt"]


def _plant(keys):
    """Files at the places that catalog_path names, by their keys."""
    for k in keys:
        head, tail = ("", k)
        if k.startswith("_aqueduct/"):
            head, tail = catalog_path.LIVE_STATE_DIR, k[len("_aqueduct/"):]
        p = os.path.join(head or os.path.join(catalog_path.LIVE_STORE_ROOT, "data"), *tail.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as fh:
            fh.write(k.encode())


def _files(*roots):
    return sorted(os.path.join(d, f) for r in roots for d, _s, fs in os.walk(r) for f in fs)


def _before_t0(tmp_path, monkeypatch, objects):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "absent" / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "CHECKOUT_PATH", str(tmp_path / "checkout" / "catalog.db"))
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(tmp_path / "desktop"))
    monkeypatch.setattr(catalog_path, "LIVE_STATE_DIR", str(tmp_path / "desktop_state"))
    _catalogue(tmp_path / "checkout" / "catalog.db")
    s3 = FakeS3({k: b"x" for k in objects})
    from core import r2_util
    monkeypatch.setattr(r2_util, "client", lambda write=False: s3)
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: True)
    return s3


def _named(out, where, keys):
    csvs = f"  {where} {lt.csv_prefix('foo')}*: {sum(k.startswith('series/') for k in keys)} - deleted WITHOUT an archive copy"
    return csvs in out and all(f"  {where} {p}*: {sum(k.startswith(p) for k in keys)}\n" in out for p in lt.store_prefixes("foo"))


def test_the_dry_run_after_t0_names_a_source_in_every_place_and_changes_nothing(live, capsys):
    tmp, store, sb = live
    own = OWN + ["clean_full/foo/sub/y.parquet"]                                  # the fixture has it
    _plant(OWN + OTHERS)
    before = _files(tmp)
    assert [k for k, _ in lt.Targets(apply=False).store_objects("foo")] == \
        ["clean_full/foo/sub/y.parquet", "clean_full/foo/x.parquet", OWN[6], *OWN[2:5], *OWN[:2]]
    assert retire_source.main(["foo"]) == 0
    out = capsys.readouterr().out
    assert _named(out, "self-hosted", own + ["series/foo%3Aa.csv", "series/foo%3Ab.csv"]), out
    assert "workstation" not in out and _files(tmp) == before


def test_after_t0_a_retirement_takes_its_own_files_only(live):
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    assert retire_source.main(["foo", "--apply"]) == 0
    t = lt.Targets(apply=False)
    assert t.store_objects("foo") == []
    state, data = str(tmp / "live" / "state"), str(store / "data")
    left = {"_aqueduct/" + os.path.relpath(p, state).replace(os.sep, "/") for p in _files(state)} | \
           {os.path.relpath(p, data).replace(os.sep, "/") for p in _files(data)}
    assert set(OTHERS) <= left and not set(OWN) & left
    kept = store / "data" / "archive" / "retired" / "foo"
    for k in OWN:                                                                 # each file, also the notes and the lists
        assert (kept / k.removeprefix("clean_full/foo/")).read_bytes().decode() == k
    assert (kept / "sub" / "y.parquet").exists()
    assert not (store / "data" / "_superseded" / "foo").exists()


@pytest.mark.parametrize("bad", ["_aqueduct/unrecorded/foo__u__abcdef012345.jsonl", "_superseded/foo/one/E1.0123456789ab.1.json"])
@pytest.mark.parametrize("how", ["shorter", "same size", "no copy", "copy fails"])
def test_after_t0_one_bad_copy_stops_the_run_before_the_first_delete(live, monkeypatch, capsys, bad, how):
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    real, rows = lt.Targets.archive, _rows(tmp / "live" / "catalog.db")
    before = {p: open(p, "rb").read() for p in _files(store, tmp / "live" / "state")}
    csvs = {k: sb.get(k) for k in sb.list_keys("series/")}

    def archive(self, key, dst):
        if key == bad and how == "copy fails":
            raise OSError("the disk is full")
        if key != bad or how != "no copy":
            real(self, key, dst)
        if key == bad and how in ("shorter", "same size"):
            body = key.encode()
            with open(self._store_path(dst), "wb") as fh:
                fh.write(body[:-1] + (b"" if how == "shorter" else b"?"))
    monkeypatch.setattr(lt.Targets, "archive", archive)
    with pytest.raises({"no copy": FileNotFoundError, "copy fails": OSError}.get(how, lt.NotArchived)):
        retire_source.main(["foo", "--apply"])
    assert "NOTHING was deleted" in capsys.readouterr().out
    assert {p: open(p, "rb").read() for p in before} == before and _rows(tmp / "live" / "catalog.db") == rows
    assert {k: sb.get(k) for k in sb.list_keys("series/")} == csvs and len(csvs) == 3


def test_before_t0_one_bad_copy_on_r2_stops_the_run_before_the_first_delete(tmp_path, monkeypatch):
    s3 = _before_t0(tmp_path, monkeypatch, OWN)
    monkeypatch.setattr(s3, "copied", lambda key: b"?" if key == OWN[2] else s3.objects[key])     # the same size
    d1 = []
    monkeypatch.setattr(d1_remote, "execute_wrangler", lambda db, stmts, **k: d1.append(db) or True)
    with pytest.raises(lt.NotArchived, match="E1.0123456789ab.1.json"):
        retire_source.main(["foo", "--apply"])
    assert not [c for c in s3.calls if c[0] == "delete"] and d1 == []
    assert _rows(tmp_path / "checkout" / "catalog.db")[1] == ["foo", "foo_direct"]


NOT_IDS = ["", " ", "/", ".", "..", "a/b", "foo/", "foo/..", "../foo", "foo\\", "foo ", "FOO", "foo_", "foo__u", "foo:", "foo%3A", "*"]


@pytest.mark.parametrize("apply", [[], ["--apply"]])
@pytest.mark.parametrize("name", [*NOT_IDS, "fo", "foo_dir"])                     # the last two: an id that was cut short
def test_a_name_that_is_no_known_source_is_refused_before_anything(live, monkeypatch, capsys, name, apply):
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    before = _files(tmp)

    def never(*a, **k):
        raise AssertionError("it was refused too late")
    monkeypatch.setattr(lt.Targets, "list", never)
    monkeypatch.setattr(lt.Targets, "record_removal", never)
    for tool in (retire_source, delist_source_rows):
        code = tool.main([*apply, "--", name])
        out = capsys.readouterr().out
        assert (code, "REFUSED" in out) == (2, True), out
    assert delist_source_rows.main(["--purge-csv-prefix", "", *apply, "--", name]) == 2
    assert _files(tmp) == before


def test_no_prefix_is_made_from_a_name_that_is_no_id():
    for name in NOT_IDS:
        for make in (lt.csv_prefix, lt.store_prefix, lt.store_prefixes):
            with pytest.raises(ValueError, match="not a source id"):
                make(name)


@pytest.mark.parametrize("prefix", ["clean_full//", "clean_full/./", "clean_full/foo/../", "clean_grouped//", "_superseded//",
                                    "_superseded/../clean_full/foo/"])
def test_a_wrong_prefix_lists_nothing_and_its_keys_are_not_deleted(live, prefix):
    """The second wall behind plain_id(): the keys come from the data folder, and a key with an empty or dotted part is refused."""
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    before = _files(tmp)
    t = lt.Targets()
    assert t.list(prefix) == []
    with pytest.raises(ValueError, match="outside"):
        t.delete([prefix + "x.parquet"], (prefix,))
    assert _files(tmp) == before


def test_the_owner_of_a_key_is_read_from_the_key():
    assert {lt.owner_of(k) for k in OWN + ["series/foo%3Aa.csv", "series/foo%3Aa%3Ab.csv"]} == {"foo"}
    assert not {lt.owner_of(k) for k in OTHERS + ["series/foo_direct%3Aa.csv", "series/foo", "clean_full//foo/x", "clean_full/foo",
                                                  "archive/retired/foo/x.parquet"]} & {"foo"}


@pytest.mark.parametrize("apply", [[], ["--apply"]])
@pytest.mark.parametrize("where", ["list", "store_objects"])
def test_a_file_of_another_source_in_the_list_stops_the_run(live, monkeypatch, where, apply):
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    before, real = _files(tmp), getattr(lt.Targets, where)
    extra = "series/foo_direct%3Aa.csv" if where == "list" else "clean_full/foo_direct/z.parquet"
    monkeypatch.setattr(lt.Targets, where, lambda self, what: real(self, what) + [(extra, 1)])
    with pytest.raises(ValueError, match="not of foo"):
        retire_source.main(["foo", *apply])
    assert [p for p in _files(tmp) if not p.endswith("writer.lock")] == before       # --apply took the lock, and nothing more


def test_apply_deletes_exactly_what_the_dry_run_lists(live):
    tmp, store, sb = live
    _plant(OWN + OTHERS)
    t = lt.Targets(apply=False)
    listed = {k for k, _ in t.store_objects("foo") + t.list(lt.csv_prefix("foo"))}

    def there():
        return {k for p in ("clean_full/", "clean_grouped/", "_superseded/", "_aqueduct/unrecorded/", "series/") for k, _ in t.list(p)}
    before = there()
    assert retire_source.main(["foo", "--apply"]) == 0
    assert before - there() == listed and listed == set(OWN) | {"clean_full/foo/sub/y.parquet", "series/foo%3Aa.csv", "series/foo%3Ab.csv"}


@pytest.mark.parametrize("left", [["_superseded/foo/one/E1.0123456789ab.1.parquet"], ["clean_full/foo/_catalog.json"], []])
def test_csvs_that_nothing_can_make_again_stop_the_run(live, capsys, left):
    import shutil
    tmp, store, sb = live
    shutil.rmtree(store / "data" / "clean_full" / "foo")
    _plant(left)
    before = _files(store, tmp / "live" / "state")
    assert retire_source.main(["foo"]) == 0
    assert "REFUSED for --apply: foo has 2 CSV(s) and no parquet file" in capsys.readouterr().out
    assert retire_source.main(["foo", "--apply"]) == 1
    assert _files(store, tmp / "live" / "state") == before and len(sb.list_keys("series/foo%3A")) == 2
    assert _rows(tmp / "live" / "catalog.db")[1] == ["foo", "foo_direct"]


def test_each_file_has_its_own_name_in_the_archive(live, monkeypatch):
    _plant(OWN)
    real, names = lt.Targets.archive, []
    monkeypatch.setattr(lt.Targets, "archive", lambda self, key, dst: (names.append(dst), real(self, key, dst)))
    try:
        lt.Targets().archive_store_objects("foo", OWN)
    except lt.NotArchived:                                                        # two files with one name
        pass
    assert names == ["archive/retired/foo/" + k.removeprefix("clean_full/foo/") for k in OWN]


def _old_copy(store, body):
    p = store / "data" / "archive" / "retired" / "foo" / "x.parquet"
    p.parent.mkdir(parents=True)
    p.write_bytes(body)
    return p


def test_an_older_archive_copy_with_other_content_is_not_written_over(live, capsys):
    tmp, store, sb = live
    old = _old_copy(store, b"PAR1 the only copy of older rows")
    try:
        retire_source.main(["foo", "--apply"])
        stopped = False
    except lt.NotArchived:
        stopped = True
    assert old.read_bytes() == b"PAR1 the only copy of older rows" and stopped
    assert (store / "data" / "clean_full" / "foo" / "x.parquet").exists() and len(sb.list_keys("series/")) == 3


def test_an_equal_archive_copy_of_a_run_that_stopped_is_used_again(live):
    tmp, store, sb = live
    old = _old_copy(store, b"PAR1clean_full/foo/x.parquet")
    assert retire_source.main(["foo", "--apply"]) == 0
    assert old.read_bytes() == b"PAR1clean_full/foo/x.parquet" and not (store / "data" / "clean_full" / "foo").exists()


def test_before_t0_an_older_archive_copy_on_r2_is_not_written_over(tmp_path, monkeypatch):
    s3 = _before_t0(tmp_path, monkeypatch, OWN)
    s3.objects["archive/retired/foo/x.parquet"] = b"older"
    try:
        retire_source.main(["foo", "--apply"])
        stopped = False
    except lt.NotArchived:
        stopped = True
    assert s3.objects["archive/retired/foo/x.parquet"] == b"older" and stopped
    assert not [c for c in s3.calls if c[0] == "delete"]


def test_after_t0_each_copy_is_on_the_disk_before_the_first_delete(live, monkeypatch):
    tmp, store, sb = live
    _plant(OWN)
    done, sync, remove, delete = [], os.fsync, os.remove, blob.SelfhostBlob.delete
    archive = os.path.join(str(store), "data", "archive") + os.sep

    def see_sync(fd):
        done.append(("sync", os.fstat(fd).st_ino))
        sync(fd)

    def see_remove(p, *a, **k):
        done.append(("delete", str(p)))
        remove(p, *a, **k)
    monkeypatch.setattr(os, "fsync", see_sync)
    monkeypatch.setattr(os, "remove", see_remove)
    monkeypatch.setattr(blob.SelfhostBlob, "delete", lambda self, k: (done.append(("delete", k)), delete(self, k)))
    assert retire_source.main(["foo", "--apply"]) == 0
    first = next(i for i, (what, p) in enumerate(done) if what == "delete" and (p.startswith("series/") or str(store) in p))
    synced = {x for what, x in done[:first] if what == "sync"}
    copies = [p for p in _files(store) if p.startswith(archive)]
    assert len(copies) == len(OWN) + 1 and [p for p in copies if os.stat(p).st_ino not in synced] == []


def test_a_removed_source_is_still_known_by_the_log(live):
    assert retire_source.main(["foo", "--apply"]) == 0
    assert _rows(live[0] / "live" / "catalog.db") == (["foo_direct:a"], ["foo_direct"])
    assert retire_source.main(["foo"]) == 0, "a second look for files that are left"


def test_the_folder_of_the_notes_stays_when_its_last_note_goes(live):
    tmp, _store, _sb = live
    _plant(OWN[:2])
    assert retire_source.main(["foo", "--apply"]) == 0
    notes = tmp / "live" / "state" / "unrecorded"
    assert notes.is_dir() and list(notes.iterdir()) == []


def test_before_t0_the_dry_run_names_r2_and_the_copies_on_the_workstation(tmp_path, monkeypatch, capsys):
    s3 = _before_t0(tmp_path, monkeypatch, OWN + OTHERS + ["series/foo%3Aa.csv", "series/foo_direct%3Aa.csv"])
    _plant(OWN + OTHERS)
    before = _files(tmp_path)
    assert retire_source.main(["foo"]) == 0
    out = capsys.readouterr().out
    assert _named(out, "R2", OWN + ["series/foo%3Aa.csv"]), out
    assert f"NOT removed by this tool before T0: {len(OWN)} file(s)" in out
    for p, n in zip(lt.store_prefixes("foo"), (1, 1, 3, 2)):
        assert f"    {p}*: {n}\n" in out, out
    assert s3.calls == [] and _files(tmp_path) == before


def test_before_t0_a_retirement_deletes_its_own_objects_on_r2_and_no_file_here(tmp_path, monkeypatch):
    s3 = _before_t0(tmp_path, monkeypatch, OWN + OTHERS)
    _plant(OWN)
    before = _files(tmp_path / "desktop", tmp_path / "desktop_state")
    assert retire_source.main(["foo", "--apply"]) == 0
    assert [c[1] for c in s3.calls if c[0] == "delete"] == [sorted(OWN)]
    assert _files(tmp_path / "desktop", tmp_path / "desktop_state") == before


def test_every_id_of_the_registry_has_the_form_of_an_id():
    """A note names its source up to the first two underscores, so an id must not hold two, or end with one."""
    from updater import registry
    ids = [e["source_id"] for e in registry.load()["sources"]]
    assert len(ids) > 100 and [lt.plain_id(i) for i in ids] == ids and all(lt.known_id(i) == i for i in ids[:3])


def test_residual_rows_fail_the_delisting(live, monkeypatch):
    monkeypatch.setattr(lt.Targets, "remove_source_rows", lambda self, con, src: 1)
    assert delist_source_rows.main(["foo", "--apply"]) == 1


def test_residual_objects_fail_the_csv_purge(live, monkeypatch):
    monkeypatch.setattr(lt.Targets, "delete", lambda self, keys, allowed: 0)        # nothing really removed
    assert delist_source_rows.main(["foo", "--purge-csv-prefix", "a", "--apply"]) == 1
    # CHANGED BY R1222 finding 3: the removal is logged BEFORE the deletes, so a purge that fails half way is
    # still on record - import_from_r2 then refuses to restore under it, and a rollback denies it at the edge.
    # Both readers err toward "removed", which is the safe direction for a licence removal.
    assert [r["what"] for r in _log(live[0])] == ["series CSVs under series/foo%3Aa"]


# ---- the CSVs of a source with no parquet file are the only copy -----------------------------------------------------
YES = "the owner, 2026-12-24: series/foo_direct%3A is not meant"                  # a word that looks like a prefix


def _no_parquet(store, left=("_superseded/foo/one/E1.0123456789ab.1.parquet", "clean_full/foo/_catalog.json")):
    import shutil
    shutil.rmtree(store / "data" / "clean_full" / "foo")
    _plant(left)


@pytest.mark.parametrize("prefix, n", [("", 2), ("a", 1)])
def test_csvs_that_are_the_only_copy_are_not_purged_without_the_agreement(live, capsys, prefix, n):
    tmp, store, sb = live
    _no_parquet(store)
    before = _files(store, tmp / "live" / "state")
    assert delist_source_rows.main(["foo", f"--purge-csv-prefix={prefix}"]) == 0
    out = capsys.readouterr().out
    assert f"CSVs that have no other copy: {n} (" in out and "REFUSED for --apply without --only-copy-agreed" in out, out
    code = delist_source_rows.main(["foo", f"--purge-csv-prefix={prefix}", "--apply"])
    assert (code, len(sb.list_keys("series/foo%3A"))) == (1, 2)
    assert _files(store, tmp / "live" / "state") == before, "no line in the removal log either"


def test_with_the_agreement_the_only_copy_goes_and_the_text_is_in_the_log(live, capsys):
    """The whole road of docs/SOURCE_REMOVAL.md: the CSVs, and after them the rest."""
    tmp, store, sb = live
    _no_parquet(store)
    asked = ["foo", "--purge-csv-prefix=", "--only-copy-agreed", YES]
    assert delist_source_rows.main(asked) == 0
    assert YES in capsys.readouterr().out and len(sb.list_keys("series/")) == 3, "a dry run deletes nothing"
    assert delist_source_rows.main([*asked, "--apply"]) == 0
    assert sb.list_keys("series/") == ["series/foo_direct%3Aa.csv"]
    assert [(r["what"], r.get("agreed")) for r in _log(tmp)] == [("series CSVs under series/foo%3A", YES)]
    assert lt.removed_csv_prefixes() == ["series/foo%3A"], "a word of the text is not read as a prefix"
    assert retire_source.main(["foo", "--apply"]) == 0
    assert _rows(tmp / "live" / "catalog.db") == (["foo_direct:a"], ["foo_direct"]) and lt.Targets(apply=False).store_objects("foo") == []


def test_the_agreement_is_in_the_log_before_the_first_delete(live, monkeypatch):
    tmp, store, sb = live
    _no_parquet(store)
    seen = []
    monkeypatch.setattr(lt.Targets, "delete", lambda self, keys, allowed: seen.extend(r.get("agreed") for r in _log(tmp)))
    assert delist_source_rows.main(["foo", "--purge-csv-prefix=", "--only-copy-agreed", YES, "--apply"]) == 1
    assert seen == [YES]


def test_csvs_of_a_source_with_a_parquet_file_need_no_agreement(live, capsys):
    tmp, store, sb = live
    assert delist_source_rows.main(["foo", "--purge-csv-prefix=", "--apply"]) == 0
    out = capsys.readouterr().out
    assert "no other copy: 0 known" in out and "NOT checked" in out and "WITHOUT an archive copy" in out
    assert sb.list_keys("series/") == ["series/foo_direct%3Aa.csv"] and "agreed" not in _log(tmp)[0]


@pytest.mark.parametrize("args", [["--purge-csv-prefix=", "--only-copy-agreed", ""], ["--purge-csv-prefix=", "--only-copy-agreed", "  "],
                                  ["--only-copy-agreed", YES]])
def test_an_agreement_needs_a_text_and_a_purge(live, args):
    tmp, store, sb = live
    _no_parquet(store)
    before = _files(tmp)
    try:
        code = delist_source_rows.main(["foo", *args, "--apply"])
    except SystemExit as e:
        code = e.code
    assert code == 2
    assert _files(tmp) == before and _rows(tmp / "live" / "catalog.db")[1] == ["foo", "foo_direct"]


def test_before_t0_the_only_copy_on_r2_needs_the_agreement_too(tmp_path, monkeypatch, capsys):
    s3 = _before_t0(tmp_path, monkeypatch, ["series/foo%3Aa.csv", "series/foo_direct%3Aa.csv", "clean_full/foo_direct/z.parquet"])
    monkeypatch.setattr(s3, "delete_objects", lambda Bucket, Delete: [s3.objects.pop(o["Key"]) for o in Delete["Objects"]])
    code = delist_source_rows.main(["foo", "--purge-csv-prefix=", "--apply"])
    assert (code, "series/foo%3Aa.csv" in s3.objects) == (1, True)
    assert delist_source_rows.main(["foo", "--purge-csv-prefix=", "--only-copy-agreed", YES, "--apply"]) == 0
    assert "before T0 there is no removal log" in capsys.readouterr().out
    assert sorted(s3.objects) == ["clean_full/foo_direct/z.parquet", "series/foo_direct%3Aa.csv"]


def test_the_folder_of_the_notes_has_one_name():
    from updater import unrecorded
    assert unrecorded.R2_PREFIX == lt.UNRECORDED


@pytest.mark.parametrize("tool, argv", [(retire_source, ["foo", "--apply"]),
                                        (delist_source_rows, ["foo", "--purge-csv-prefix=", "--apply"])])
def test_after_t0_a_removal_takes_the_files_by_year(live, tool, argv):
    """A table that is too large for one CSV lies under year_files/<id>/ in the same store: a removal that left it there would
    go on giving a removed source to its users."""
    _tmp, _store, sb = live
    keys = [f"year_files/{who}%3Abig/{rest}" for who in ("foo", "foo_direct") for rest in ("list.json", "20270101T000000Z/2020.csv")]
    with catalog_path.writer_lock():
        for k in keys:
            sb.put_atomic(k, b"x")
    assert tool.main(argv) == 0
    assert sorted(sb.list_keys("year_files/")) == sorted(keys[2:])
    assert sb.list_keys("series/") == ["series/foo_direct%3Aa.csv"]
