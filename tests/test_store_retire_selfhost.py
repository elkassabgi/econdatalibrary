"""Retiring a store file (tools/repull_file.py, cso_repull_matrix.py, cso_repull_subject.py) through
updater.blob.backup_store_object / delete_store_object: before T0 a server-side R2 copy and delete, exactly as the
tools did; after T0 the store is local, so the backup is a local copy beside it (<data>/_backup/...), proved byte
for byte, never overwritten - from the live checkout only, with the writer lock held."""
import datetime as dt
import hashlib
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from core import catalog_path, cutover
from updater import blob
from updater import config as updater_config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools"))
import repull_file  # noqa: E402


@pytest.fixture
def live(tmp_path, monkeypatch):
    root = tmp_path / "live"
    full = root / "data" / "clean_full"
    (full / "cso").mkdir(parents=True)
    pq.write_table(pa.table({"series_key": ["a", "b"], "obs_date": [dt.date(2020, 1, 1), dt.date(9999, 1, 1)],
                             "value": [1.0, 2.0]}), full / "cso" / "X.parquet")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    monkeypatch.setattr(catalog_path, "LIVE_STORE_ROOT", str(root))
    monkeypatch.setattr(catalog_path, "BUILD_PATH", str(tmp_path / "no_build" / "catalog.db"))
    monkeypatch.setattr(catalog_path, "LOCK_PATH", str(tmp_path / "lock" / "writer.lock"))
    monkeypatch.setattr(blob, "_code_root", lambda: str(root))
    monkeypatch.setattr(updater_config, "ROOT", str(root))
    monkeypatch.setattr(updater_config, "DATA_ROOT", str(full))
    monkeypatch.setattr(updater_config, "source_dir", lambda s: str(full / s))
    monkeypatch.delenv("ECONDL_DATA", raising=False)
    monkeypatch.delenv("ECONDL_CATALOG", raising=False)
    monkeypatch.delenv("AQUEDUCT_BACKEND", raising=False)
    monkeypatch.setattr(repull_file, "runs_in_flight", lambda: [])
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: pytest.fail("R2 used after T0"))
    (tmp_path / "CUTOVER").write_text("")
    return root, full


def test_after_t0_repull_backs_up_locally_then_deletes_under_the_lock(live, monkeypatch):
    root, full = live
    held = []
    real_delete = blob.delete_store_object
    monkeypatch.setattr(blob, "delete_store_object",
                        lambda p, **k: held.append(catalog_path._held is not None) or real_delete(p, **k))
    original = (full / "cso" / "X.parquet").read_bytes()
    monkeypatch.setattr(sys, "argv", ["repull_file.py", "cso", "X.parquet", "--apply", "--cursor-cleared"])
    assert repull_file.main() == 0
    assert not (full / "cso" / "X.parquet").exists()
    backups = list((root / "data" / "_backup" / "repull" / "cso").rglob("X.parquet"))
    assert len(backups) == 1 and backups[0].read_bytes() == original, "a byte-exact local backup"
    assert held == [True], "the delete ran under the writer lock"
    assert catalog_path._held is None, "and let it go"


def test_after_t0_repull_refuses_another_checkout_before_the_lock_and_the_backup(live, monkeypatch, tmp_path):
    """R1230: the up-front check was removable, because the backup helper refused later anyway. The refusal
    must come first: no write session is opened and no helper is reached."""
    monkeypatch.setattr(blob, "_code_root", lambda: str(tmp_path / "a_worktree"))
    monkeypatch.setattr(catalog_path, "write_session", lambda: pytest.fail("the write session opened first"))
    monkeypatch.setattr(blob, "backup_store_object", lambda *a: pytest.fail("the backup was reached first"))
    monkeypatch.setattr(sys, "argv", ["repull_file.py", "cso", "X.parquet", "--apply", "--cursor-cleared"])
    with pytest.raises(cutover.CutoverRefused, match="R1203"):
        repull_file.main()


class _FakeR2:
    """Before T0 the retire is a server-side R2 copy and delete. The delete also removes the local mirror's
    file, so the tool's own "still present" check (a local exists, backend local) sees what R2 would."""
    bucket = "econ-data"

    def __init__(self, local, calls):
        outer = self

        class C:
            def copy_object(self, **kw):
                calls.append(("copy", kw["Key"], kw["CopySource"]["Key"]))

            def delete_object(self, **kw):
                calls.append(("delete", kw["Key"]))
                if os.path.exists(outer.local):
                    os.remove(outer.local)
        self.local, self.client = local, C()

    def exists(self, key):
        return True


def test_before_t0_repull_reports_the_r2_key_it_deleted(live, monkeypatch, tmp_path, capsys):
    """R1230: the pre-T0 success line named the local path as "deleted" when the R2 key was deleted."""
    root, full = live
    (tmp_path / "CUTOVER").unlink()
    calls = []
    local = str(full / "cso" / "X.parquet")
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: _FakeR2(local, calls))
    monkeypatch.setattr(sys, "argv", ["repull_file.py", "cso", "X.parquet", "--apply", "--cursor-cleared"])
    assert repull_file.main() == 0
    out = capsys.readouterr().out
    assert "deleted r2://clean_full/cso/X.parquet" in out, out[-600:]
    assert [c[0] for c in calls] == ["copy", "delete"]


def test_after_t0_repull_from_another_checkout_changes_nothing(live, monkeypatch, tmp_path):
    root, full = live
    monkeypatch.setattr(blob, "_code_root", lambda: str(tmp_path / "a_worktree"))
    monkeypatch.setattr(sys, "argv", ["repull_file.py", "cso", "X.parquet", "--apply", "--cursor-cleared"])
    with pytest.raises(cutover.CutoverRefused, match="R1203"):
        repull_file.main()
    assert (full / "cso" / "X.parquet").exists()
    assert not (root / "data" / "_backup").exists()


def test_after_t0_the_helpers_refuse_without_the_lock(live):
    root, full = live
    with pytest.raises(cutover.CutoverRefused, match="writer lock"):
        blob.backup_store_object(str(full / "cso" / "X.parquet"), "_backup/t/X.parquet")
    with pytest.raises(cutover.CutoverRefused, match="writer lock"):
        blob.delete_store_object(str(full / "cso" / "X.parquet"), tool="t", reason="r")
    assert (full / "cso" / "X.parquet").exists()


def test_a_backup_is_never_overwritten_and_keys_stay_in_the_backup_tree(live):
    root, full = live
    p = str(full / "cso" / "X.parquet")
    with catalog_path.writer_lock():
        where = blob.backup_store_object(p, "_backup/t/X.parquet")
        assert os.path.exists(where)
        with pytest.raises(FileExistsError):
            blob.backup_store_object(p, "_backup/t/X.parquet")
        for bad in ("clean_full/cso/X.parquet", "_backup/../clean_full/x", "_backup\\x", "C:_backup/x"):
            with pytest.raises(ValueError):
                blob.backup_store_object(p, bad)


def test_after_t0_a_delete_that_did_nothing_is_an_abort(live, monkeypatch, capsys):
    """R1228: repull_file's check after the delete was removable."""
    root, full = live
    monkeypatch.setattr(blob, "delete_store_object", lambda p, **_k: None)
    monkeypatch.setattr(sys, "argv", ["repull_file.py", "cso", "X.parquet", "--apply", "--cursor-cleared"])
    assert repull_file.main() == 1
    assert "still present after delete" in capsys.readouterr().out


def test_a_copy_that_differs_is_not_a_backup(live, monkeypatch):
    """R1228: the byte check of the local backup was removable."""
    root, full = live
    import shutil
    monkeypatch.setattr(shutil, "copy2", lambda s, d: open(d, "wb").write(b"not the same bytes"))
    with catalog_path.writer_lock():
        with pytest.raises(RuntimeError, match="does not match"):
            blob.backup_store_object(str(full / "cso" / "X.parquet"), "_backup/t/X.parquet")


def test_before_t0_an_unreadable_r2_backup_is_not_a_backup(tmp_path, monkeypatch):
    """R1228: the pre-T0 exists check was removable."""
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag"))

    class R2:
        bucket = "econ-data"
        client = type("C", (), {"copy_object": lambda self, **kw: None})()

        def exists(self, key):
            return False
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: R2())
    with pytest.raises(RuntimeError, match="not readable"):
        blob.backup_store_object(os.path.join("x", "data", "clean_full", "cso", "X.parquet"), "_backup/r/X.parquet")


def test_before_t0_the_helpers_use_r2_as_the_tools_did(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag"))
    calls = []

    class C:
        def copy_object(self, **kw):
            calls.append(("copy", kw["Key"], kw["CopySource"]["Key"]))

        def delete_object(self, **kw):
            calls.append(("delete", kw["Key"]))

    class R2:
        bucket = "econ-data"
        client = C()

        def exists(self, key):
            return True
    monkeypatch.setattr(blob, "R2Blob", lambda *a, **k: R2())
    path = os.path.join("x", "data", "clean_full", "cso", "X.parquet")
    assert blob.backup_store_object(path, "_backup/r/X.parquet") == "r2://_backup/r/X.parquet"
    blob.delete_store_object(path, tool="t", reason="r")
    assert calls == [("copy", "_backup/r/X.parquet", "clean_full/cso/X.parquet"),
                     ("delete", "clean_full/cso/X.parquet")]


# ---- the two lines of a delete (STORE_DELETES)

def _lines(root):
    p = root / "data" / "_aqueduct" / blob.STORE_DELETES
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.endswith("}")] if p.exists() else []


def _delete(full, **k):
    with catalog_path.writer_lock():
        blob.delete_store_object(str(full / "cso" / "X.parquet"), **{"tool": "t", "reason": "why", **k})


def test_a_delete_is_on_record_before_the_file_goes_and_its_end_after_it(live, monkeypatch):
    root, full = live
    p = full / "cso" / "X.parquet"
    raw, real, order = p.read_bytes(), blob._record_store_delete, []
    monkeypatch.setattr(blob, "_record_store_delete", lambda rec: order.append((rec["step"], p.exists())) or real(rec))
    _delete(full)
    assert order == [("begin", True), ("end", False)]
    begin, end = _lines(root)
    assert {k: v for k, v in begin.items() if k not in ("at", "id")} == {
        "step": "begin", "file": "clean_full/cso/X.parquet", "size": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
        "tool": "t", "reason": "why"}
    assert end["id"] == begin["id"] and end["file"] == begin["file"] and begin["at"] <= end["at"] and end["at"].endswith("Z")
    assert [(d["file"], d["ended"]) for d in blob.ended_store_deletes()] == [("clean_full/cso/X.parquet", end["at"])]


@pytest.mark.parametrize("where", ["open", "fsync"])
def test_without_the_first_line_nothing_is_deleted(live, monkeypatch, where):
    root, full = live
    if where == "open":
        (root / "data" / "_aqueduct" / blob.STORE_DELETES).mkdir(parents=True)

    def full_disk(_fd):
        raise OSError(28, "no space left")
    with catalog_path.writer_lock(), monkeypatch.context() as m:
        if where == "fsync":
            m.setattr(blob.os, "fsync", full_disk)
        with pytest.raises(OSError):
            blob.delete_store_object(str(full / "cso" / "X.parquet"), tool="t", reason="why")
    assert (full / "cso" / "X.parquet").exists()


def test_a_delete_that_failed_has_no_end(live, monkeypatch):
    root, full = live

    def busy(_p):
        raise PermissionError(13, "in use")
    with catalog_path.writer_lock(), monkeypatch.context() as m:
        m.setattr(blob.os, "remove", busy)
        with pytest.raises(PermissionError):
            blob.delete_store_object(str(full / "cso" / "X.parquet"), tool="t", reason="why")
    assert [x["step"] for x in _lines(root)] == ["begin"] and blob.ended_store_deletes() == []


def test_each_delete_has_an_id_of_its_own(live):
    """With one id for two, the end of the second would end the first, which can have failed."""
    root, full = live
    p = full / "cso" / "X.parquet"
    raw = p.read_bytes()
    _delete(full)
    p.write_bytes(raw)
    _delete(full)
    ids = [x["id"] for x in _lines(root) if x["step"] == "begin"]
    assert len(ids) == len(set(ids)) == 2 == len(blob.ended_store_deletes())


def test_a_cut_line_does_not_spoil_the_next_one(live):
    root, full = live
    p = root / "data" / "_aqueduct" / blob.STORE_DELETES
    p.parent.mkdir(parents=True)
    p.write_text('{"step": "begin", "id": "a", "fi', encoding="utf-8")
    _delete(full)
    assert [x["step"] for x in _lines(root)] == ["begin", "end"] and len(blob.ended_store_deletes()) == 1


def test_an_end_without_its_beginning_is_no_delete(live):
    root, _full = live
    p = root / "data" / "_aqueduct" / blob.STORE_DELETES
    p.parent.mkdir(parents=True)
    p.write_text(json.dumps({"at": "2027-01-01T00:00:00Z", "step": "end", "id": "a", "file": "x"}) + "\n", encoding="utf-8")
    assert blob.ended_store_deletes() == []


def test_the_record_of_deletes_is_not_the_licence_removal_log(live, monkeypatch):
    """A line there blocks the restore of every CSV of the source."""
    from core import licence_targets
    root, full = live
    monkeypatch.setattr(catalog_path, "LIVE_STATE_DIR", str(root / "data" / "_aqueduct"))
    _delete(full)
    assert licence_targets.removed_csv_prefixes() == []


def test_every_caller_says_which_tool_and_why():
    import ast
    seen = 0
    for top in ("updater", "tools", "jobs", "core"):
        for folder, _d, names in os.walk(os.path.join(ROOT, top)):
            for n in names:
                if n.endswith(".py"):
                    with open(os.path.join(folder, n), encoding="utf-8") as f:
                        text = f.read()
                    for c in ast.walk(ast.parse(text)) if "delete_store_object(" in text else ():
                        if isinstance(c, ast.Call) and ast.unparse(c.func) == "blob.delete_store_object":
                            assert {k.arg for k in c.keywords} == {"tool", "reason"}, n
                            seen += 1
    assert seen == 4
