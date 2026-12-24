"""o7: tools/selfhost/publish_one.py. Offline; the R2 is tests/_level_fake.py with a conditional PUT."""
import hashlib
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import levelkit as K  # noqa: E402
import publish_one as P  # noqa: E402

KEY = P.ALLOWED[0]
OLD, NEW = b"PAR1 january PAR1", b"PAR1 december PAR1"


def sha(b):
    return hashlib.sha256(b).hexdigest()


class Store:
    """put_if as R2 does it: the condition is judged at the moment of the write."""
    def __init__(self, s3, race=None, spoil=None):
        self.s3, self.race, self.spoil, self.puts, self.asked = s3, race, spoil, 0, None

    def put_if(self, key, data, *, if_match):
        self.asked = if_match
        if self.race:
            self.s3.put(key, self.race)
        if self.s3.o[key]["etag"] != if_match:
            return None
        self.puts += 1
        self.s3.put(key, self.spoil or data)
        return self.s3.o[key]["etag"]


@pytest.fixture
def env(tmp_path, monkeypatch):
    class E:
        s3, data, out = F.FakeS3({KEY: OLD}), str(tmp_path / "data"), str(tmp_path / "out")

        def __init__(self):
            self.store = Store(self.s3)
            self.path = os.path.join(self.data, *KEY.split("/"))
            os.makedirs(os.path.dirname(self.path))
            self.write(NEW)

        def write(self, b):
            with open(self.path, "wb") as f:
                f.write(b)

        def run(self, *extra, sha256=sha(NEW), etag=hashlib.md5(OLD).hexdigest(), key=KEY):
            fresh = F.FakeS3()
            fresh.o = self.s3.o
            monkeypatch.setattr(P.K, "open_client", lambda ops, pool=24: K.ReadOnlyS3(fresh, ops))
            import updater.blob as B
            monkeypatch.setattr(B, "R2Blob", lambda *_a, **_k: self.store)
            return P.main(["--key", key, "--data", self.data, "--out", self.out, "--local-sha256", sha256,
                           "--r2-etag", etag, *extra])

        def now(self):
            return self.s3.o[KEY]["body"]

        def backup(self):
            return [os.path.join(self.out, n) for n in os.listdir(self.out) if n.startswith("r2_before")]
    return E()


def test_the_dry_run_sends_nothing_and_keeps_a_proven_backup(env):
    assert env.run() == 0 and env.now() == OLD and env.store.puts == 0
    assert open(env.backup()[0], "rb").read() == OLD


def test_apply_replaces_the_object_and_the_way_back_works(env, capsys):
    assert env.run("--apply") == 0 and env.now() == NEW and "PROVEN" in capsys.readouterr().out
    ev = [json.loads(x)["event"] for x in open(os.path.join(env.out, "publish_one.jsonl"))]
    assert ev == ["intent", "sent"]
    assert env.run("--apply") == 0 and env.store.puts == 1                       # again: nothing is sent
    assert env.run("--apply", "--file", env.backup()[0], sha256=sha(OLD), etag=hashlib.md5(NEW).hexdigest()) == 0
    assert env.now() == OLD


@pytest.mark.parametrize("fault", ["local", "object", "key", "not a parquet", "absent"])
def test_what_is_not_the_signed_version_is_refused(env, fault):
    kw = {}
    if fault == "local":
        env.write(b"PAR1 a third one PAR1")
    elif fault == "object":
        env.s3.put(KEY, b"PAR1 other PAR1")
    elif fault == "key":
        env.s3.put("clean_full/aa/a.parquet", OLD)
        kw["key"] = "clean_full/aa/a.parquet"                                    # all but the key itself is right
        env.path = os.path.join(env.data, "clean_full", "aa", "a.parquet")
        os.makedirs(os.path.dirname(env.path))
        env.write(NEW)
    elif fault == "not a parquet":
        env.write(b"text")
        kw["sha256"] = sha(b"text")
    else:
        os.remove(env.path)
    before = {k: v["body"] for k, v in env.s3.o.items()}
    assert env.run("--apply", **kw) == 2 and env.store.puts == 0
    assert {k: v["body"] for k, v in env.s3.o.items()} == before


def test_the_condition_of_the_put_is_the_version_that_was_backed_up(env, monkeypatch):
    real = os.replace

    def replace(a, b):                                                           # a writer comes just after the backup
        real(a, b)
        env.s3.put(KEY, b"PAR1 newer PAR1")
    monkeypatch.setattr(os, "replace", replace)
    assert env.run("--apply") == 1 and env.now() == b"PAR1 newer PAR1"
    assert env.store.asked == hashlib.md5(OLD).hexdigest() and env.store.puts == 0


def test_a_writer_between_the_reading_and_the_put_wins(env, capsys):
    env.store.race = b"PAR1 newer PAR1"
    assert env.run("--apply") == 1 and env.now() == b"PAR1 newer PAR1" and env.store.puts == 0
    assert "Nothing was written" in capsys.readouterr().out


def test_an_object_that_reads_back_different_is_not_proven(env, capsys):
    env.store.spoil = b"PAR1 spoiled PAR1"
    assert env.run("--apply") == 1 and "NOT PROVEN" in capsys.readouterr().out


def test_a_damaged_backup_stops_the_publish(env):
    os.makedirs(env.out)
    with open(os.path.join(env.out, f"r2_before_{hashlib.md5(OLD).hexdigest()}.parquet"), "wb") as f:
        f.write(b"PAR1")
    assert env.run("--apply") == 2 and env.now() == OLD


def test_it_refuses_after_the_cutover(env, monkeypatch):
    from core import cutover

    def no(_what):
        raise cutover.CutoverRefused("no") if hasattr(cutover, "CutoverRefused") else RuntimeError("no")
    monkeypatch.setattr(cutover, "refuse_if_cut_over", no)
    with pytest.raises(Exception, match="no"):
        env.run("--apply")
    assert env.now() == OLD
