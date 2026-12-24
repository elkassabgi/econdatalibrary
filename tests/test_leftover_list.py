"""T0 plan, before SB1: tools/selfhost/leftover_list.py. Offline; the R2 is tests/_level_fake.py."""
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import leftover_list as L  # noqa: E402
import levelkit as K  # noqa: E402


class Env:
    def __init__(self, t):
        self.t, self.data, self.out, self.s3 = t, str(t / "data"), str(t / "out"), F.FakeS3()
        for d in ("clean_full/s", "clean_grouped/g", "_aqueduct"):
            os.makedirs(t / "data" / d)
        self.why = []

    def put(self, key, body=b"x", cloud=None):
        p = os.path.join(self.data, *key.split("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(body)
        if cloud is not None:
            self.s3.put(key, cloud)

    def explain(self, *marked, **kw):
        self.why += [{"marked": m, "made_by": "a tool", "fate": "to F:", "signed_by": "me", **kw} for m in marked]

    def run(self, *a):
        K.write_tsv(str(self.t / "why.tsv"), L.WHY, self.why)
        return L.main(["--data", self.data, "--out", self.out, "--why", str(self.t / "why.tsv"), *a])

    def rows(self):
        return {r["key"]: r for r in K.read_tsv(os.path.join(self.out, "leftover.tsv"), L.COLS)}

    def rec(self):
        return K.read_json(os.path.join(self.out, "leftover.json"))


@pytest.fixture
def env(tmp_path, monkeypatch):
    e = Env(tmp_path)
    monkeypatch.setattr(K, "open_client", lambda ops, pool=24: K.ReadOnlyS3(e.s3, ops))
    return e


P = "clean_full/s/a.parquet"


@pytest.mark.parametrize("name,marked,partner", [
    ("a.parquet.prestamp", "a.parquet.prestamp", "a.parquet"), ("a.parquet.bak-20260724", "a.parquet.bak-20260724", "a.parquet"),
    ("_m.json.bak_force_2", "_m.json.bak_force_2", "_m.json"), ("_split_map.20260907.bak", "_split_map.20260907.bak",
                                                              "_split_map.json"),
    ("a.parquet.pre_repair.bak", "a.parquet.pre_repair.bak", "a.parquet"), ("a.pre_x.parquet", "a.pre_x.parquet", "a"),
    ("a_old.parquet", "a_old.parquet", "a"), ("st.pre_out.bak/x/y.json", "st.pre_out.bak", "st/x/y.json"),
    ("_poisoned_1/x.json", "_poisoned_1", ""), ("A.ORIG", "A.ORIG", "A")])
def test_the_mark_and_the_partner(name, marked, partner):
    assert L.split("clean_full/s/" + name) == ("clean_full/s/" + marked, partner and "clean_full/s/" + partner)


@pytest.mark.parametrize("name", ["household.parquet", "bold.json", "old.parquet", "a.older.parquet", "baku.parquet", "x_origin.json"])
def test_a_usual_name_has_no_mark(name):
    assert L.split("clean_full/s/" + name) is None


def test_the_file_in_place_is_the_store(env):
    env.put(P, b"new", b"new")
    env.put(P + ".bak", b"old")
    env.explain(P + ".bak")
    assert env.run() == 0 and env.rows()[P + ".bak"]["verdict"] == L.RIGHT
    r = env.rows()[P + ".bak"]
    assert (r["partner"], r["partner_r2"], r["r2"], r["size"], r["fate"]) == (P, "equal", "absent", "3", "to F:")


def test_a_trial_in_place_is_found_even_when_it_is_explained(env, capsys):
    env.put(P, b"trial", b"first")
    env.put(P + ".prestamp", b"first")
    env.explain(P + ".prestamp")
    assert env.run() == 1 and env.rec()["verdicts"][L.TRIAL] == 1 and "HOLDS THE KEPT ONE" in capsys.readouterr().out


@pytest.mark.parametrize("mine,cloud,verdict", [(b"a", b"c", L.OTHER), (b"a", None, L.NOT_R2), (None, None, L.NONE)])
def test_the_other_answers(env, mine, cloud, verdict):
    if mine:
        env.put(P, mine, cloud)
    env.put(P + ".old", b"b")
    env.explain(P + ".old")
    assert env.run() == 0 and env.rows()[P + ".old"]["verdict"] == verdict


def test_the_partner_is_gone_and_R2_has_it(env):
    env.s3.put(P, b"b")
    env.put(P + ".old", b"b")
    env.explain(P + ".old")
    assert env.run() == 1 and env.rows()[P + ".old"]["verdict"] == L.TRIAL


def test_what_cannot_be_read_is_a_failure(env, monkeypatch):
    env.put(P, b"a", b"a")
    env.put(P + ".bak")
    env.explain(P + ".bak")
    with monkeypatch.context() as m:
        m.setattr(K, "file_matches_etag", lambda p, e: None)
        assert env.run() == 1 and env.rows()[P + ".bak"]["verdict"] == L.UNJUDGED

    def no(p):
        raise PermissionError
    monkeypatch.setattr(K, "md5_file", no)
    assert env.run() == 1 and env.rows()[P + ".bak"]["verdict"] == L.UNJUDGED


def test_a_kept_folder_has_one_row_for_all_its_files(env):
    for n in "12":
        env.put(f"clean_grouped/g.pre_out.bak/{n}.parquet")
    assert env.run() == 1 and env.rec()["not_explained"] == ["clean_grouped/g.pre_out.bak"]
    env.explain("clean_grouped/g.pre_out.bak")
    assert env.run() == 0 and len(env.rec()["read_as_data"]) == 2


@pytest.mark.parametrize("kw", [{"signed_by": ""}, {"made_by": " "}, {"fate": ""}])
def test_an_explanation_that_is_not_whole(env, kw):
    env.put(P + ".bak")
    env.explain(P + ".bak", **kw)
    assert env.run() == (1 if "signed_by" in kw else 2)


def test_a_row_that_nothing_uses_is_old(env):
    env.explain(P + ".bak")
    assert env.run() == 1 and env.rec()["unused_rows"] == [P + ".bak"]
    env.why *= 2
    assert env.run() == 2


def test_it_moves_and_changes_nothing(env):
    env.put("clean_full/cso/999_Retired_Upstream.parquet", b"trial", b"first")
    env.put("clean_full/cso/999_Retired_Upstream.parquet.pre_tlist_repair.bak", b"first")

    def tree():
        return {os.path.join(d, f): (os.stat(os.path.join(d, f)).st_mtime_ns, open(os.path.join(d, f), "rb").read())
                for d, _s, fs in os.walk(env.data) for f in fs}
    was = tree()
    assert env.run() == 1 and tree() == was and len(was) == 2


def test_a_closed_file_is_not_opened_and_not_named(env, monkeypatch, capsys):
    env.put("clean_full/quiet/quiet.parquet.stale", b"b")
    env.put("clean_full/quiet/quiet.parquet", b"a", b"a")
    monkeypatch.setattr(K, "md5_file", lambda p: pytest.fail("a file was opened"))
    row = {"key_sha256": L.name_hash("clean_full/quiet/QUIET.parquet.stale"), "fate": "not copied", "signed_by": "me"}

    def run(*rows):
        K.write_tsv(str(env.t / "closed.tsv"), L.CLOSED, rows)
        return env.run("--closed", str(env.t / "closed.tsv"))
    assert run(row) == 0 and env.rec()["verdicts"][L.SHUT] == 1
    text = capsys.readouterr().out + "".join(open(os.path.join(env.out, n), encoding="utf-8").read() for n in os.listdir(env.out))
    assert "quiet" not in text and row["key_sha256"] in text
    assert run({**row, "signed_by": ""}) == 1 and env.rec()["not_explained"] == [row["key_sha256"]]
    assert run(row, {**row, "key_sha256": "0" * 64}) == 1 and env.rec()["unused_rows"] == ["0" * 64]
    assert run(row, row) == 2 and run({**row, "fate": " "}) == 2


@pytest.mark.parametrize("put,rc", [
    (None, 0), ("clean_full/quiet/quiet.parquet.stale", 1), ("clean_full/quiet/QUIET.parquet.stale", 1), ("clean_full/gone.pre_x.bak/a/b.json", 1),
    ("clean_full/quiet/quiet.parquet", 0), ("no root", 2), ("empty root", 2), ("not signed", 2)])
def test_no_closed_file_stands_in_the_new_store(env, monkeypatch, capsys, put, rc):
    monkeypatch.setattr(K, "open_client", lambda *a, **k: pytest.fail("R2 is not needed"))
    new = env.t / "new"
    for k in ("clean_full/s/a.parquet", "clean_grouped/g/a.parquet", *([put] if put and "/" in put else [])):
        os.makedirs((new / k).parent, exist_ok=True)
        (new / k).write_bytes(b"x")
    if put == "no root":
        os.rename(new / "clean_grouped", new / "other")
    if put == "empty root":
        os.remove(new / "clean_grouped" / "g" / "a.parquet")
    K.write_tsv(str(env.t / "closed.tsv"), L.CLOSED, [
        {"key_sha256": L.name_hash(k), "fate": "not copied", "signed_by": "" if put == "not signed" else "me"}
        for k in ("clean_full/quiet/quiet.parquet.stale", "clean_full/gone.pre_x.bak")])
    assert L.main(["--not-in", str(new), "--closed", str(env.t / "closed.tsv"), "--out", env.out]) == rc
    out = capsys.readouterr().out
    assert "quiet" not in out and "gone" not in out
    if rc < 2:
        assert K.read_json(os.path.join(env.out, "closed_check.json"))["pass"] is (rc == 0)


def test_not_in_needs_the_closed_list(env):
    assert L.main(["--not-in", env.data, "--out", env.out]) == 2 and L.main(["--out", env.out]) == 2


def test_below_aqueduct_only_the_names(env, monkeypatch):
    env.put("_aqueduct/state.db.bak")
    env.put("_aqueduct/state.db")
    monkeypatch.setattr(K, "md5_file", lambda p: pytest.fail("a file was opened"))
    assert env.run() == 0 and env.rec()["aqueduct_names"] == ["_aqueduct/state.db.bak"]


def test_a_root_that_is_not_there_is_refused(env):
    os.rename(env.t / "data" / "clean_grouped", env.t / "data" / "other")
    assert env.run() == 2
