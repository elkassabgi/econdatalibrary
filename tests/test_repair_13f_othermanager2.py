"""tools/repair_13f_othermanager2.py: dry by default, refuses a changed object, writes only proved bytes."""
import hashlib
import io
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from core import cutover
from tools import repair_13f_othermanager2 as T

FULL = [("A-13-1", 5, "first"), ("A-13-1", 5, "second"), ("A-13-1", 6, "third")]


def _bytes(rows, seq=pa.int64()):
    acc, num, name = zip(*rows)
    buf = io.BytesIO()
    pq.write_table(pa.table({"ACCESSION_NUMBER": pa.array(acc), "SEQUENCENUMBER": pa.array(num, seq),
                             "NAME": pa.array(name)}), buf)
    return buf.getvalue()


def _md5(b):
    return hashlib.md5(b).hexdigest()


class Store:
    def __init__(self, objects):
        self.o, self.writes, self.race, self.damage = dict(objects), [], None, None

    def get(self, key):
        return self.o.get(key)

    def put_if(self, key, data, *, if_match=None, if_none_match=False):
        if if_match is not None and self.race:
            self.o[key] = self.race
        now = self.o.get(key)
        if (if_none_match and now is not None) or (if_match is not None and (now is None or _md5(now) != if_match)):
            return None
        self.o[key] = self.damage if self.damage and key.startswith(self.damage_at) else data
        self.writes.append(key)
        return _md5(data)


@pytest.fixture
def world(tmp_path):
    """Two periods. make(local, remote) -> (store, pins); both periods hold the same rows."""
    class W:
        data, backup = str(tmp_path / "data"), str(tmp_path / "bk")

        def make(self, local=None, remote=None, **pin):
            local = _bytes(FULL) if local is None else local
            remote = _bytes(FULL[1:]) if remote is None else remote
            pins, objects = {}, {}
            for p in ("2013q3", "2013q4"):
                path = os.path.join(self.data, *T.key_of(p).split("/"))
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "wb") as fh:
                    fh.write(local)
                objects[T.key_of(p)] = remote
                pins[p] = (hashlib.sha256(local).hexdigest(), _md5(remote), pq.read_table(io.BytesIO(local)).num_rows,
                           pq.read_table(io.BytesIO(remote)).num_rows)
            self.store, self.pins, self.local, self.remote = Store(objects), pins, local, remote
            return self

        def run(self, **kw):
            return T.run(self.store, self.data, periods=self.pins, stamp="S", backup_dir=self.backup, **kw)
    return W()


def test_the_default_writes_nothing(world):
    assert world.make().run() == 3
    assert world.store.writes == [] and not os.path.exists(world.backup)


def test_apply_backs_up_then_writes_the_full_file_and_a_second_run_has_nothing_to_do(world):
    assert world.make().run(apply=True) == 0
    k1, k2 = T.key_of("2013q3"), T.key_of("2013q4")
    b = "_backup/13f_othermanager2/S/"
    assert world.store.writes == [b + k1, k1, b + k2, k2]
    assert world.store.o[k1] == world.store.o[k2] == world.local
    assert world.store.o[b + k1] == world.remote
    with open(os.path.join(world.backup, "S", *k1.split("/")), "rb") as fh:
        assert fh.read() == world.remote
    world.store.writes.clear()
    assert world.run(apply=True) == 0 and world.store.writes == []


@pytest.mark.parametrize("what", ["remote changed", "remote changed, all else passes", "local changed", "remote absent"])
def test_one_changed_file_stops_every_write(world, what):
    world.make()
    key = T.key_of("2013q4")
    if what == "remote changed":
        world.store.o[key] = _bytes(FULL[:1])
    elif what == "remote changed, all else passes":
        world.store.o[key] = _bytes([FULL[0], FULL[2]])
    elif what == "remote absent":
        del world.store.o[key]
    else:
        with open(os.path.join(world.data, *key.split("/")), "ab") as fh:
            fh.write(b"x")
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_a_row_that_only_r2_has_is_refused(world):
    world.make(remote=_bytes(FULL[1:] + [("B-13-9", 1, "only on R2")]))
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_a_repeated_row_in_the_local_file_is_refused(world):
    world.make(local=_bytes(FULL + FULL[:1]))
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_another_column_type_is_refused(world):
    world.make(remote=_bytes(FULL[1:], pa.int32()))
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_other_row_counts_than_the_pinned_ones_are_refused(world):
    world.make()
    world.pins["2013q4"] = world.pins["2013q4"][:3] + (99,)
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_an_object_that_changes_after_the_check_is_not_overwritten(world):
    world.make().store.race = b"somebody else's bytes"
    assert world.run(apply=True) == 1
    assert world.store.o[T.key_of("2013q3")] == b"somebody else's bytes"


@pytest.mark.parametrize("at", ["_backup/", "clean_full/"])
def test_a_damaged_write_is_found_and_stops_the_run(world, at):
    world.make()
    world.store.damage, world.store.damage_at = b"damaged", at
    assert world.run(apply=True) == 1
    assert T.key_of("2013q4") not in world.store.writes
    if at == "_backup/":
        assert T.key_of("2013q3") not in world.store.writes


def test_apply_without_a_backup_folder_is_refused(world):
    world.make().backup = None
    assert world.run(apply=True) == 1 and world.store.writes == []


def test_after_t0_it_does_nothing(monkeypatch):
    monkeypatch.setattr(cutover, "is_cut_over", lambda: True)
    monkeypatch.setattr(T, "run", lambda *a, **k: pytest.fail("ran after T0"))
    assert T.main(["--apply", "--backup-dir", "unused"]) == 2


def test_the_pins_are_the_seven_periods_and_135_rows():
    assert list(T.PERIODS) == ["2013q3", "2013q4", "2014q1", "2014q2", "2014q3", "2014q4", "2015q1"]
    assert sum(n - m for _s, _e, n, m in T.PERIODS.values()) == 135
    assert all(len(s) == 64 and len(e) == 32 for s, e, _n, _m in T.PERIODS.values())
