"""A file of our own store that cannot be read is not an empty file, and a new file is on the disk before it takes the
name of an old one.

After the switch to our own server the local file is the only copy. A loss of power can leave a file of zeros under a
good name. Until 2026-12-24 blob.row_count gave 0 for such a file, so an overwrite passed the never-shrink guard, and
the unit ended ok. Now the guard refuses, the unit is not ok, and the mail names the file in a red box."""
import datetime as dt
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))

import updater.send_digest as sd  # noqa: E402
from core import atomic  # noqa: E402
from test_digest_in_progress import NOTE, _gate, _send, _write_state  # noqa: E402
from test_drain_retry_on_no_change import SRC, _Rig, _Strategy  # noqa: E402
from updater import blob, merge, notes, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, StoreFileUnreadable  # noqa: E402
from updater.strategies.base import Result  # noqa: E402

KEYS = ["series_key", "obs_date"]


def _table(n, first=0):
    return pa.table({"series_key": [f"K{i:05d}" for i in range(first, first + n)],
                     "obs_date": pa.array([dt.date(2026, 1, 1)] * n, pa.date32()), "value": [float(i) for i in range(n)]})


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("AQUEDUCT_BACKEND", "local")
    blob.unreadable_reset()
    p = tmp_path / "data" / "clean_full" / "src" / "T.parquet"
    p.parent.mkdir(parents=True)
    pq.write_table(_table(1000), p)
    yield str(p)
    blob.unreadable_reset()


def _zeros(path):
    n = os.path.getsize(path)
    with open(path, "wb") as f:
        f.write(b"\x00" * n)


def _bad_body(path):
    """The footer is good and the pages are zeros."""
    with open(path, "rb") as f:
        data = f.read()
    tail = int.from_bytes(data[-8:-4], "little") + 8
    with open(path, "wb") as f:
        f.write(b"PAR1" + b"\x00" * (len(data) - 4 - tail) + data[-tail:])


def _bytes(path):
    with open(path, "rb") as f:
        return f.read()


# ---- two answers

def test_no_rows_and_cannot_be_read_are_two_answers(store):
    assert blob.stored_rows(store) == 1000
    assert blob.stored_rows(store + ".absent") == 0 and not blob.unreadable_text()
    _zeros(store)
    with pytest.raises(StoreFileUnreadable, match="STORE FILE UNREADABLE: clean_full/src/T.parquet"):
        blob.stored_rows(store)
    blob.unreadable_reset()
    assert blob.row_count(store) == 0                                    # a total stays a number, and the file is noted
    assert blob.unreadable_text().startswith("STORE FILE UNREADABLE: clean_full/src/T.parquet (ArrowInvalid")


def test_a_file_that_another_program_holds_is_not_damaged(store, monkeypatch):
    def held(*_a, **_k):
        raise PermissionError(13, "in use")
    monkeypatch.setattr(pq, "read_metadata", held)
    with pytest.raises(PermissionError):
        blob.stored_rows(store)
    assert blob.row_count(store) == 0 and not blob.unreadable_text()


@pytest.mark.skipif(os.name != "nt", reason="a lock of Windows; elsewhere it does not stop a reader")
@pytest.mark.parametrize("part", ["all", "footer", "a byte of the data"])
def test_a_file_with_a_locked_part_is_not_damaged(store, part, monkeypatch):
    """A real lock: pyarrow's error for it has no errno, as its error for bad content."""
    import msvcrt
    monkeypatch.setattr(blob, "_LOOK_BYTES", 50)               # the lock is not in the first part that is read
    before, size = _bytes(store), os.path.getsize(store)
    at, n = {"all": (0, size), "footer": (size - 8, 8), "a byte of the data": (100, 1)}[part]
    with open(store, "rb+") as f:
        f.seek(at)
        msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, n)
        try:
            with pytest.raises(OSError) as e:
                merge.merge_and_write(store, _table(5), mode="merge", dedup_keys=KEYS)
            if n > 1:
                with pytest.raises((OSError, DefinitiveError)) as e2:
                    merge.merge_and_write_bounded(store, _table(5), dedup_keys=KEYS, in_memory_max_bytes=1, in_memory_max_new_rows=1)
                assert not isinstance(e2.value, StoreFileUnreadable) and not blob.unreadable_text()
            assert not isinstance(e.value, StoreFileUnreadable) and not blob.unreadable_text()
        finally:
            f.seek(at)
            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, n)
    assert _bytes(store) == before
    merge.merge_and_write(store, _table(5), mode="merge", dedup_keys=KEYS)


@pytest.mark.skipif(os.name != "nt", reason="a lock of Windows; elsewhere it does not stop a reader")
def test_a_lock_that_only_the_read_of_the_data_meets_is_no_damage(store):
    """A small file is read whole with its footer; in this one the footer is read well."""
    import msvcrt
    pq.write_table(_table(200_000), store, compression="none", use_dictionary=False)
    assert os.path.getsize(store) > 1_000_000
    with open(store, "rb+") as f:
        f.seek(100)
        msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            assert blob.stored_rows(store) == 200_000
            with pytest.raises(OSError) as e:
                merge.merge_and_write(store, _table(5), mode="merge", dedup_keys=KEYS)
        finally:
            f.seek(100)
            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
    assert not isinstance(e.value, StoreFileUnreadable) and not blob.unreadable_text()


# ---- the guards

@pytest.mark.parametrize("harm", [_zeros, _bad_body])
def test_a_merge_over_a_damaged_file_is_refused(store, harm):
    harm(store)
    before = _bytes(store)
    with pytest.raises(StoreFileUnreadable):
        merge.merge_and_write(store, _table(5), mode="merge", dedup_keys=KEYS)
    assert _bytes(store) == before and "T.parquet" in blob.unreadable_text()


def test_an_overwrite_with_few_rows_over_a_damaged_file_is_refused(store):
    with pytest.raises(DefinitiveError, match="refusing shrink"):        # the guard works over a good file
        merge.merge_and_write(store, _table(5), mode="overwrite", dedup_keys=KEYS)
    _zeros(store)
    before = _bytes(store)
    with pytest.raises(StoreFileUnreadable):
        merge.merge_and_write(store, _table(5), mode="overwrite", dedup_keys=KEYS)
    assert _bytes(store) == before


def test_a_bounded_merge_over_a_damaged_file_is_refused(store):
    _zeros(store)
    before = _bytes(store)
    with pytest.raises(StoreFileUnreadable):
        merge.merge_and_write_bounded(store, _table(5), dedup_keys=KEYS, in_memory_max_bytes=1, in_memory_max_new_rows=1)
    assert _bytes(store) == before


# ---- the unit

class _Fetcher(_Strategy):
    """A fetcher that meets the damaged file in the way `what` does."""

    def __init__(self, path, what, result):
        super().__init__(result=result, vintage="v2")
        self.path, self.what = path, what

    def run(self, unit, since=None):
        self.what(self.path)
        return self.result


def _merge_only(path):
    merge.merge_and_write(path, _table(5), mode="merge", dedup_keys=KEYS)


def _merge_caught(path):
    try:
        _merge_only(path)
    except DefinitiveError:
        pass                                                             # a fetcher that goes on with its next table


def _other_error(path):
    blob.row_count(path)
    raise RuntimeError("something else")


@pytest.mark.parametrize("what,status,want", [
    (blob.row_count, "ok", "partial"),
    (blob.row_count, "no_change", "partial"),
    (_merge_caught, "ok", "partial"),
    (_merge_only, "ok", "partial"),
    (_other_error, "ok", "transient_fail"),
])
def test_a_unit_that_met_a_damaged_file_is_not_ok_and_names_it(store, tmp_path, monkeypatch, what, status, want):
    _zeros(store)
    (tmp_path / "rig" / "data" / "_aqueduct").mkdir(parents=True)
    rig = _Rig(tmp_path / "rig", monkeypatch)
    rig.seed(SRC, [])
    rig.run(_Fetcher(store, what, Result(status=status, obs=10, new_vintage="v2")))
    row = rig.state.get_unit(SRC, "_all")
    assert row["status"] == want, row["last_error"]
    assert row["last_error"].startswith("STORE FILE UNREADABLE: clean_full/src/T.parquet"), row["last_error"]
    assert row["last_error"].count("STORE FILE UNREADABLE") == 1
    assert row["upstream_vintage"] == "v1", "the pass must come back to this version"
    # and the next unit does not inherit the name
    pq.write_table(_table(1000), store)
    rig.run(_Fetcher(store, blob.row_count, Result(status="ok", obs=10, new_vintage="v2")))
    assert "UNREADABLE" not in (rig.state.get_unit(SRC, "_all")["last_error"] or "")


# ---- the mail

DAMAGE = "STORE FILE UNREADABLE: clean_full/abs/ABS_X.parquet (ArrowInvalid: no magic bytes)"


def test_the_words_are_the_same_on_both_sides():
    assert sd._DAMAGE_WORDS == notes.STORE_UNREADABLE_NOTE == orchestrate.STORE_UNREADABLE_NOTE


def test_the_mail_names_the_file_in_red(tmp_path, monkeypatch, capsys):
    # abs with this budget note alone is in the calm list (test_digest_in_progress)
    _write_state(tmp_path, [("bls", "ok", 3, None, 1, None), ("abs", "partial", 10, f"{DAMAGE}; {NOTE}", 1, None)])
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys, run_status="success")
    assert "ATTENTION" in sent["subject"] and "1 need attention, 0 in progress" in sent["subject"]
    assert "All systems normal" not in sent["html"]
    for body in (sent["body"], sent["html"]):
        assert "OUR OWN STORE HAS A FILE THAT CANNOT BE READ" in body
        assert "abs: STORE FILE UNREADABLE: clean_full/abs/ABS_X.parquet" in body
    box = sent["html"][:sent["html"].index("OUR OWN STORE HAS A FILE")].rsplit("<div", 1)[1]
    assert "border-left:4px solid #b91c1c" in box


def test_the_mail_is_silent_without_damage(tmp_path, monkeypatch, capsys, healthy_values):
    _write_state(tmp_path, [("bls", "ok", 3, None, 1, None), ("abs", "partial", 10, NOTE, 1, None)])
    _gate(tmp_path, monkeypatch, capsys)
    sent = _send(tmp_path, monkeypatch, capsys, run_status="success")
    assert "OUR OWN STORE" not in sent["body"] + sent["html"] and ": OK" in sent["subject"]


# ---- on the disk before it takes the name

@pytest.fixture
def order(monkeypatch):
    """What happened, in order: ('sync' | 'replace', did the file hold its final bytes)."""
    seen, fsync, replace = [], os.fsync, os.replace

    def _fsync(fd):
        seen.append(("sync", os.fstat(fd).st_size))
        fsync(fd)

    def _replace(a, b):
        seen.append(("replace", os.path.getsize(a)))
        replace(a, b)
    monkeypatch.setattr(os, "fsync", _fsync)
    monkeypatch.setattr(os, "replace", _replace)
    return seen


def _write_table(p):
    blob.write_table_atomic(p, _table(10))


def _write_bytes(p):
    blob.write_bytes_atomic(p, b"x" * 100)


def _commit(p):
    pq.write_table(_table(10), p + ".new")
    blob.commit_local_file(p + ".new", p)


def _put(p):
    blob.LocalBlob().put_atomic(p, b"x" * 100)


def _replacing(p):
    with atomic.replacing(p) as tmp:
        pq.write_table(_table(10), tmp)


@pytest.mark.parametrize("write", [_write_table, _write_bytes, _commit, _put, _replacing])
def test_the_bytes_are_on_the_disk_before_the_new_name(store, order, write):
    write(store)
    assert [k for k, _ in order] == ["sync", "replace"], order
    assert order[0][1] == order[1][1] > 0, "synced before the file was complete"


@pytest.mark.parametrize("write", [_write_table, _write_bytes, _commit])
def test_before_the_switch_the_local_copy_is_not_waited_for(store, order, monkeypatch, write):
    class _R2:
        def put_atomic(self, *_a, **_k):
            pass

        put_file = put_atomic
    monkeypatch.setattr(blob, "_r2_routed", lambda: _R2())
    write(store)
    assert [k for k, _ in order] == ["replace"], order


def test_a_new_file_held_by_a_scanner_is_tried_again(store, monkeypatch):
    real, calls = open, []

    def _open(path, mode="r", *a, **k):
        if mode == "rb+" and len(calls) < 2:
            calls.append(path)
            raise PermissionError(13, "in use")
        return real(path, mode, *a, **k)
    monkeypatch.setattr(atomic, "BACKOFF_S", (0.0, 0.0, 0.0))
    monkeypatch.setattr("builtins.open", _open)
    atomic.to_disk(store)
    assert len(calls) == 2
