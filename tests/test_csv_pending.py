"""fetchers/_csv_pending.py: which stored parts still wait for their CSVs, and orchestrate._csv_step_lost: when a pass
may not record its receipt. Each fetcher that uses them is tested in its own file."""
import hashlib
import json
import os
import sqlite3
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from updater import blob, config, orchestrate  # noqa: E402
from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import _csv_pending as P  # noqa: E402
from updater.strategies.fetchers._common import Tally  # noqa: E402


class _Env:
    def __init__(self, tmp_path):
        self.dir = str(tmp_path / "clean_full" / "zz")
        os.makedirs(self.dir)
        self.versions, self.saved = {"a": "1", "b": "1"}, []

    def path(self, part):
        return os.path.join(self.dir, f"{part}.parquet")

    def put(self, part, body=b"data"):
        with open(self.path(part), "wb") as f:
            f.write(body)

    def pending(self):
        return P.CsvPending(self.dir, "zz", self.versions, lambda: self.saved.append(dict(self.versions)), self.path)

    def file(self):
        with open(os.path.join(self.dir, P.FILE), encoding="utf-8") as f:
            return json.load(f)

    def record(self, receipt):
        con = sqlite3.connect(config.STATE_DB)
        con.execute("CREATE TABLE IF NOT EXISTS build_receipt(source_id TEXT, unit_id TEXT, receipt TEXT, "
                    "recorded_utc TEXT, PRIMARY KEY(source_id, unit_id))")
        con.execute("INSERT OR REPLACE INTO build_receipt VALUES('zz','_all',?,'t')", (receipt,))
        con.commit()
        con.close()

    def a_pass(self, part="a", version="2"):
        """One pass that replaces `part`. Returns its Result."""
        p, t = self.pending(), Tally()
        p.begin()
        self.put(part)
        p.replaced(part, version, "2020-01-01")
        t.added_unit(1, part)
        return p.result(t, 1, None, series_cursors={part: "2020-01-01"})


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(blob, "_r2_routed", lambda: None)
    monkeypatch.setattr(config, "DATA_ROOT", str(tmp_path / "clean_full"))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state.db"))
    return _Env(tmp_path)


def test_a_recorded_receipt_settles_and_the_version_is_noted_first(env, monkeypatch):
    res = env.a_pass()
    assert res.status == "ok" and res.build_receipt == env.file()["receipt"]
    assert env.versions["a"] == "1" and P.csvs_wait(env.dir, "zz")
    env.record(res.build_receipt)
    assert not P.csvs_wait(env.dir, "zz")
    p = env.pending()
    monkeypatch.setattr(p, "save", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))       # killed between the two
    with pytest.raises(KeyboardInterrupt):
        p.begin()
    assert env.saved[-1]["a"] == "2" and env.file()["datasets"]
    p = env.pending()
    assert p.begin() == [] and p.parts == {} and p.owed == set() and p.held("a") == "2"
    assert env.file() == {"receipt": None, "datasets": {}}


@pytest.mark.parametrize("receipt", [None, "another pass"])
def test_without_that_receipt_the_part_stays_owed_and_the_old_receipt_dies(env, receipt):
    old = env.a_pass().build_receipt
    if receipt:
        env.record(receipt)
    p = env.pending()
    assert p.begin() == [] and p.owed == {"a"} and p.held("a") == "2" and env.versions["a"] == "1"
    env.record(old)                                          # a receipt that comes late speaks for a pass gone by
    assert P.csvs_wait(env.dir, "zz")


def test_a_pending_version_wins_over_the_noted_one(env):
    """The publisher goes back to version 1: the store holds 2, so 1 must be downloaded."""
    env.a_pass()
    p = env.pending()
    p.begin()
    assert p.held("a") == "2" and p.held("b") == "1" and p.held("c") is None


class _R2:
    """A client whose one object has the md5 and size of `body`; None: a HEAD that fails."""
    bucket = "b"

    def __init__(self, body):
        self.client, self.body = self, body

    def head_object(self, Bucket, Key):
        if self.body is None:
            raise OSError("planted: no answer")
        return {"ETag": f'"{hashlib.md5(self.body).hexdigest()}"', "ContentLength": len(self.body)}

    get = staticmethod(lambda key: None)


@pytest.mark.parametrize("there,here,stays", [(b"data", b"data", True), (b"data", b"dat1", False),
                                              (b"data", None, False), (None, b"data", False)])
def test_only_a_file_shown_to_be_the_stored_one_is_reported_again(env, monkeypatch, there, here, stays):
    env.a_pass()
    os.remove(env.path("a"))
    if here is not None:
        env.put("a", here)
    monkeypatch.setattr(P.blob, "_r2_routed", lambda: _R2(there))
    monkeypatch.setattr(P.blob, "read_bytes", lambda p: open(p, "rb").read())
    monkeypatch.setattr(P.blob, "write_bytes_atomic", lambda p, b: open(p, "wb").write(b))
    p = env.pending()
    assert p.begin() == ([] if stays else ["a"])
    assert (p.owed, p.held("a")) == (({"a"}, "2") if stays else (set(), None))        # None: it is downloaded again
    assert ("a" in env.versions, "a" in env.file()["datasets"]) == (stays, stays)
    assert env.versions["b"] == "1"


def test_on_a_local_store_a_missing_file_is_downloaded_again(env):
    env.a_pass()
    os.remove(env.path("a"))
    p = env.pending()
    assert p.begin() == ["a"] and p.held("a") is None


def test_a_structural_break_does_not_take_the_report_away(env):
    p, t = env.pending(), Tally()
    p.begin()
    p.replaced("a", "2")
    t.added_unit(1, "a")
    t.structural_unit("b: 0 rows")
    res = p.result(t, 1, None, series_cursors={"a": None})
    assert res.status == "partial" and res.series_cursors == {"a": None} and "b: 0 rows" in res.error
    assert res.build_receipt == env.file()["receipt"]
    env.record(res.build_receipt)
    p, t = env.pending(), Tally()                            # the control: nothing is pending, so it is raised
    p.begin()
    t.structural_unit("b: 0 rows")
    with pytest.raises(DefinitiveError):
        p.result(t, 1, None)


def test_only_a_source_that_asks_for_it_keeps_the_name_of_a_part_that_is_taken_out(env):
    env.a_pass("a")
    p = env.pending()
    p.begin()
    p.forget(["a"])
    assert env.file() == {"receipt": None, "datasets": {}} and not P.csvs_wait(env.dir, "zz")


def test_an_unmade_part_ends_with_a_new_file(env):
    env.a_pass("a")
    p = env.pending()
    p.keep_debt = True
    p.begin()
    p.forget(["a"])
    assert env.file()["unmade"] == {"a": "2020-01-01"} and P.csvs_wait(env.dir, "zz")
    p.replaced("a", "3", None)
    p.save()
    assert "unmade" not in env.file()


@pytest.mark.parametrize("stored, why", [(b"new", ""), (None, "no file"), (OSError("planted"), "could not be read")])
def test_the_stored_file_is_brought_here(env, monkeypatch, stored, why):
    env.put("a", b"old")

    def local_copy(path):
        if stored is None:
            return None
        if isinstance(stored, Exception):
            raise stored
        with open(path + ".src", "wb") as f:
            f.write(stored)
        return path + ".src", True

    def not_stored(path):
        with open(path, "rb") as f:
            return "" if f.read() == stored else "different"
    monkeypatch.setattr(P.blob, "local_copy", local_copy)
    monkeypatch.setattr(P, "not_the_stored_file", not_stored)
    got = P._bring_here(env.path("a"))
    assert (why in got) if why else got == ""
    with open(env.path("a"), "rb") as f:
        assert f.read() == (stored if why == "" else b"old")


def test_a_stored_file_that_cannot_be_put_in_place_leaves_no_copy(env, monkeypatch):
    env.put("a", b"old")
    src = env.path("a") + ".src"

    def local_copy(path):
        with open(src, "wb") as f:
            f.write(b"new")
        return src, True

    def refuse(a, b):
        raise PermissionError("planted")
    monkeypatch.setattr(P.blob, "local_copy", local_copy)
    monkeypatch.setattr(P, "not_the_stored_file", lambda path: "different")
    monkeypatch.setattr(P.os, "replace", refuse)
    assert "PermissionError" in P._bring_here(env.path("a"))
    assert not os.path.exists(src), "the copy is removed"


@pytest.mark.parametrize("body", ["{not json", "[]", "{}", '{"receipt": null, "datasets": {"a": "2"}}'])
def test_a_damaged_file_raises(env, body):
    with open(os.path.join(env.dir, P.FILE), "w", encoding="utf-8") as f:
        f.write(body)
    assert P.csvs_wait(env.dir, "zz")
    with pytest.raises(TransientError, match="not readable"):
        env.pending().begin()


def test_a_pass_with_nothing_pending_writes_no_file_and_no_receipt(env):
    p, t = env.pending(), Tally()
    p.begin()
    t.empty_unit("a")
    assert p.result(t, 1, None).build_receipt is None
    assert not os.path.exists(os.path.join(env.dir, P.FILE)) and env.saved == []


# ---- orchestrate: a lost CSV step --------------------------------------------------------------------------------
CRASH = "csv_derive crashed (0 of 5 changed series queued): OSError()"


@pytest.mark.parametrize("tripped,failed,deferred,note,local,cloud", [
    (False, [], [], None, False, False),                                     # a finished step
    (False, [], [], "csv coverage note: 3 keys have no catalogue id", False, False),
    (False, [], [], "csv coherence unmet: fetcher reported no series_cursors", False, False),    # booked by run_once
    (True, [], [], "csv coverage note: ...", True, True),                    # the fence: nothing queued
    (False, [], [], CRASH, True, True),                                      # died before the ids were known
    (False, ["zz:a"], [], CRASH, False, True),                               # queued: paid where the file stays
    (False, ["zz:a"], [], "csv_derive failed 1/5", False, True),
    (False, [], ["zz:a"], None, False, True),
])
def test_when_the_csv_step_is_lost(monkeypatch, tripped, failed, deferred, note, local, cloud):
    monkeypatch.setattr(orchestrate, "_csv_misses", lambda s: None)
    for here, want in (("local", local), ("cloud", cloud)):
        monkeypatch.setenv("AQUEDUCT_RUN_LOCATION", here)
        assert orchestrate._csv_step_lost("zz", tripped, failed, deferred, note) is want
        monkeypatch.setattr(orchestrate, "_csv_misses", lambda s: "desktop_owed")            # booked per id
        assert orchestrate._csv_step_lost("zz", tripped, failed, deferred, note) is False
        monkeypatch.setattr(orchestrate, "_csv_misses", lambda s: None)


def test_a_lost_step_keeps_the_receipt_out_of_the_state():
    got = []
    store = SimpleNamespace(note_build_receipt=lambda *a: got.append(a))
    unit = SimpleNamespace(source_id="zz", unit_id="_all", key="zz/_all")
    res = SimpleNamespace(build_receipt="r")
    assert orchestrate._record_build_receipt(store, unit, res, "ok", dry=False, unhomed=True) is False
    assert orchestrate._record_build_receipt(store, unit, res, "ok", dry=False, unhomed=False) is True
    assert got == [("zz", "_all", "r")]
