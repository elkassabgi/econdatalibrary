"""T0 plan, S5: tools/selfhost/prefix_check.py. Offline; the R2 is tests/_level_fake.py."""
import hashlib
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import levelkit as K  # noqa: E402
import prefix_check as P  # noqa: E402

GOOD = {"clean_full/": "copied", "_backup/": "left-out"}
AFTER = "2026-12-01T00:00:00Z"


class Env:
    def __init__(self, t):
        self.t, self.s3, self.out = t, F.FakeS3(), str(t / "out" / "p.json")
        for k in ("clean_full/a/a.parquet", "clean_full/b/b.parquet", "_backup/x/1"):
            self.s3.put(k, b"12345")

    def run(self, table=None, *argv, **over):
        rows = [{"prefix": p, "decision": d, "how": "why", "signed_by": "me", **over} for p, d in (table or GOOD).items()]
        K.write_tsv(str(self.t / "t.tsv"), P.COLS, rows)
        return P.main(["--table", str(self.t / "t.tsv"), "--out", self.out, *argv])

    def rec(self):
        return K.read_json(self.out)


@pytest.fixture
def env(tmp_path, monkeypatch):
    e = Env(tmp_path)
    monkeypatch.setattr(K, "open_client", lambda ops, pool=24: K.ReadOnlyS3(e.s3, ops))
    return e


def test_each_top_folder_is_named_and_signed(env):
    assert env.run(None, "--count") == 0
    assert env.rec()["sizes"] == {"clean_full/": {"objects": 2, "bytes": 10}, "_backup/": {"objects": 1, "bytes": 5}}
    assert P.problems(env.out, K.parse_utc(AFTER)) == []


@pytest.mark.parametrize("key", ["_superseded/s/f/e.parquet", "lonely.json"])
def test_a_new_name_at_the_top_is_a_failure(env, key):
    env.s3.put(key, b"x")
    assert env.run() == 1 and env.rec()["unknown"] == [key.split("/")[0] + ("/" if "/" in key else "")]
    assert "that no signed row names" in P.problems(env.out, K.parse_utc(AFTER))[0]


def test_each_name_directly_below_aqueduct_needs_its_row(env):
    for k in ("withheld.json", "backups/1/a", "backups/2/b"):
        env.s3.put("_aqueduct/" + k, b"x")
    whole = {**GOOD, "_aqueduct/": "copied", "_aqueduct/withheld.json": "copied", "_aqueduct/backups/": "left-out"}
    assert env.run(whole) == 0
    for k in list(whole)[2:]:
        assert env.run({p: d for p, d in whole.items() if p != k}) == 1 and env.rec()["unknown"] == [k]
    assert env.run({**whole, "_aqueduct/backups/1/": "copied"}) == 2


def test_a_row_without_a_signature_is_a_failure(env):
    assert env.run(signed_by="") == 1 and env.rec()["unsigned"] == ["_backup/", "clean_full/"]


def test_a_named_folder_that_is_not_there_yet_is_only_said(env):
    assert env.run({**GOOD, "_superseded/": "copied"}) == 0 and env.rec()["not_on_r2"] == ["_superseded/"]


def test_a_folder_that_must_be_empty(env, capsys):
    """A name there is a debt of a pass that died: a signature does not make it good."""
    table = {**GOOD, "_aqueduct/": "copied", "_aqueduct/unrecorded/": "empty"}
    assert env.run(table) == 0 and env.rec()["not_empty"] == []
    env.s3.put("_aqueduct/unrecorded/bls__cu.jsonl", b"{}")
    assert env.run(table) == 1 and env.rec()["not_empty"] == ["_aqueduct/unrecorded/bls__cu.jsonl"]
    assert "MUST BE EMPTY" in capsys.readouterr().out
    rec = {**env.rec(), "pass": True}
    K.write_json(env.out, rec)
    assert "_aqueduct/unrecorded/" in P.problems(env.out, K.parse_utc("2026-01-01T00:00:00Z"))[0]


NOTE = "_aqueduct/unrecorded/bls__cu.jsonl"


@pytest.mark.parametrize("fault,rc", [
    (None, 0), ({"key": NOTE + "2"}, 2), ({"md5": "0" * 32}, 1), ("no copy", 1), ({"copy": "note.jsonl"}, 2), ({"signed_by": " "}, 2),
    ({"case": "late"}, 2), ({"key": "_aqueduct/unrecorded/"}, 2), ("two notes", 1), ("no note", 1), ("nothing", 1), ("other copy", 1),
    ("two rows", 2), ("other place", 2), ("no state dir", 2), ({"key": "clean_full/a/a.parquet"}, 2),
    ({"key": "_aqueduct/unrecorded/../x"}, 2)])
def test_only_the_signed_and_copied_notes_may_be_there(env, fault, rc):
    table = {**GOOD, "_aqueduct/": "copied", "_aqueduct/unrecorded/": "empty"}
    if fault != "nothing":
        env.s3.put("_aqueduct/unrecorded/x" if fault == "no note" else NOTE, b"{}")
    if fault == "two notes":
        env.s3.put(NOTE.replace("cu", "cw"), b"{}")
    state = env.t / "state"
    copy = state / "unrecorded" / "bls__cu.jsonl"
    for p in (copy, state / "other.jsonl"):
        os.makedirs(p.parent, exist_ok=True)
        p.write_bytes(b"{} " if fault == "other copy" else b"{}")
    if fault == "no copy":
        os.remove(copy)
    if fault == "other place":
        copy = state / "other.jsonl"
    row = {"key": NOTE, "source": "bls", "case": "after-s0", "md5": hashlib.md5(b"{}").hexdigest(), "copy": str(copy),
           "signed_by": "me", **(fault if isinstance(fault, dict) else {})}
    K.write_tsv(str(env.t / "c.tsv"), P.CARRIED, [row] * (2 if fault == "two rows" else 1))
    where = [] if fault == "no state dir" else ["--state-dir", str(state)]
    assert env.run(table, "--carried", str(env.t / "c.tsv"), *where) == rc
    if rc == 0:
        assert list(env.rec()["carried"]) == [NOTE] and P.problems(env.out, K.parse_utc("2026-01-01T00:00:00Z")) == []


def test_an_empty_listing_and_an_error_prove_nothing(env, monkeypatch):
    env.s3.o.clear()
    assert env.run() == 1 and env.rec()["pass"] is False
    assert P.problems(env.out, K.parse_utc(AFTER))
    os.remove(env.out)

    def no(*a, **k):
        raise OSError
    monkeypatch.setattr(K, "list_prefix", no)
    assert env.run() == 1 and not os.path.exists(env.out)


@pytest.mark.parametrize("table,over", [({"clean_full/": "maybe"}, {}), (GOOD, {"how": " "}), ({"a/b/": "copied"}, {}),
                                        ({"clean_full/": "copied"}, {"prefix": ""})])
def test_a_table_that_says_nothing_is_refused(env, table, over):
    assert env.run(table, **over) == 2


def test_an_old_or_damaged_receipt_is_no_proof(env):
    env.run()
    assert "older" in P.problems(env.out, K.parse_utc("2099-01-01T00:00:00Z"))[0]
    for bad in ({**env.rec(), "pass": False}, {**env.rec(), "top": []}, {**env.rec(), "unknown": ["x/"]}, {**env.rec(), "carried": None},
                {"utc": AFTER}):
        K.write_json(env.out, bad)
        assert P.problems(env.out, K.parse_utc(AFTER))
    assert P.problems(str(env.t / "none.json"), K.parse_utc(AFTER))
