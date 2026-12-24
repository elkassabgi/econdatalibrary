"""T0 plan, SB2 (P1 to P4): take_r2.py --pull. Offline; the R2 is tests/_level_fake.py, the store is a temp folder."""
import argparse
import datetime as dt
import hashlib
import io
import os
import sys

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("duckdb")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import levelkit as K  # noqa: E402
import take_r2 as T  # noqa: E402
import take_r2_pull as P  # noqa: E402

from core import atomic, cutover  # noqa: E402

NS = int(F.T0.timestamp()) * 10**9
A, B, C = "clean_full/cso/a.parquet", "clean_full/cso/deep/b.parquet", "clean_grouped/wdi/c.parquet"
REG = """sources:
- source_id: cso
  scripts: [jobs/ingest_cso_ireland.py]
- source_id: wdi
- source_id: bea
  run_location: local
"""


def table(n, key="k"):
    f = io.BytesIO()
    pq.write_table(pa.table({"series_key": [f"{key}{i}" for i in range(n)], "obs_date": pa.array([dt.date(2020, 1, 1)] * n),
                             "value": [float(i) for i in range(n)]}), f)
    return f.getvalue()


OLD, CLOUD = table(2), table(3)


class Env:
    def __init__(self, tmp, mp):
        self.t, self.mp, self.data, self.out = tmp, mp, str(tmp / "econ" / "data"), str(tmp / "out")
        self.waiting, self.quiet = str(tmp / "bl" / "old"), str(tmp / "QUIET")
        self.s3, self.gate, self.lines, self.asked = F.FakeS3(), "", [], 0
        for d in ("logs", "updater"):
            os.makedirs(os.path.join(tmp, "econ", d))
        with open(tmp / "econ" / "updater" / "registry.yaml", "w") as f:
            f.write(REG)
        for k in (A, B):
            self.here(k)
        for k in (A, B, C):
            self.s3.put(k, CLOUD)                                # C is only on R2

        def ask(_w):
            self.asked += 1
            return self.gate
        mp.setattr(P.Watch, "ask_gate", ask)
        mp.setattr(P.footer_runs, "QUIET", self.quiet)
        mp.setattr(P.Watch.__init__, "__defaults__", ((), self.quiet))
        mp.setattr(T, "command_lines", lambda: self.lines)
        mp.setattr(P, "SCAN_S", -1)
        mp.setattr(K, "Withheld", lambda: argparse.Namespace(source=lambda s: s == "hiddensrc"))
        self.list(self.row(A), self.row(B), self.row(C))

    def p(self, key):
        return os.path.join(self.data, *key.split("/"))

    def here(self, key, body=OLD, ns=NS - 700):
        os.makedirs(os.path.dirname(self.p(key)), exist_ok=True)
        with open(self.p(key), "wb") as f:
            f.write(body)
        os.utime(self.p(key), ns=(ns, ns))

    def row(self, key, **kw):
        b, (root, st, name) = self.s3.o[key], key[:-8].split("/", 2)
        s = os.stat(self.p(key)) if os.path.exists(self.p(key)) else None
        return {"store": f"{root}/{st}", "name": name, "local_size": s.st_size if s else "-", "local_md5": "-",
                "local_mtime_ns": s.st_mtime_ns if s else "-", "r2_size": len(b["body"]), "r2_etag": b["etag"],
                "reason": "behind 2 3", "kind": "behind" if s else "r2_only", **kw}

    def list(self, *rows):
        self.lst = str(self.t / "list.tsv")
        K.write_tsv(self.lst, P.COLS, rows)

    def run(self, *argv, next_pass="2999-01-01T00:00:00Z", budget="100"):
        fresh = F.FakeS3()
        fresh.o, fresh.before = self.s3.o, self.s3.before
        self.mp.setattr(K, "open_client", lambda ops, pool=24: K.ReadOnlyS3(fresh, ops))
        return T.main(["--pull", "--data", self.data, "--list", self.lst, "--list-sha256", K.sha256_file(self.lst), "--waiting",
                       self.waiting, "--out", self.out, "--workers", "3", "--budget-s", budget, "--next-pass-utc", next_pass, *argv])

    def tree(self, top=None):
        out = {}
        for d, _s, fs in os.walk(top or self.data):
            for n in fs:
                q = os.path.join(d, n)
                with open(q, "rb") as f:
                    out[os.path.relpath(q, top or self.data).replace(os.sep, "/")] = (hashlib.md5(f.read()).hexdigest(),
                                                                                       os.stat(q).st_mtime_ns)
        return out

    def got(self, mode="pull"):
        return K.read_json(os.path.join(self.out, mode + ".json"))

    def why(self, key, mode="pull"):
        return self.got(mode)["files"][key]["why"]

    def ledger(self):
        with open(os.path.join(self.out, "ledger.jsonl")) as f:
            return [T.json.loads(x) for x in f]


md5 = lambda b: hashlib.md5(b).hexdigest()  # noqa: E731
LEVEL = {A: (md5(CLOUD), NS), B: (md5(CLOUD), NS), C: (md5(CLOUD), NS)}


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_flag"))
    monkeypatch.setenv("ECONDL_DUCKDB_TMP", str(tmp_path / "spill"))
    return Env(tmp_path, monkeypatch)


def test_the_dry_run_changes_nothing(env):
    before = env.tree()
    assert env.run() == 0 and env.tree() == before and env.got("pull.plan")["counts"]["ready"] == 3
    assert not os.path.exists(env.waiting) and not os.path.exists(os.path.join(env.out, "ledger.jsonl"))


def test_apply_makes_the_files_level_keeps_the_old_ones_and_the_way_back_is_whole(env):
    before = env.tree()
    assert env.run("--apply") == 0 and env.tree() == LEVEL
    kept = env.tree(env.waiting)
    assert kept == {"cso/a.parquet": (md5(OLD), NS - 700), "cso/deep/b.parquet": (md5(OLD), NS - 700)}
    assert env.run("--apply") == 0 and env.got()["counts"]["done"] == 3 and len(env.ledger()) == 6, "a second start does nothing"
    assert env.run("--undo") == 0 and env.tree() == LEVEL and env.got("undo.plan")["counts"]["ready"] == 3
    assert env.run("--undo", "--apply") == 0 and env.tree() == before
    assert {k: v for k, v in env.tree(env.waiting).items() if "_undone" not in k} == kept, "the kept file stays"
    assert env.tree(env.waiting)["_undone/clean_grouped/wdi/c.parquet"][0] == md5(CLOUD)
    assert env.run("--undo", "--apply") == 0 and env.got("undo")["counts"]["done"] == 3


def test_P4_the_receipt_line_of_each_file(env):
    env.here(A, table(4, "gone"))
    env.list(env.row(A), env.row(C))
    assert env.run("--apply") == 0
    x = {r["key"]: r for r in env.ledger() if r["event"] == "outcome"}
    a, sha = x[A], hashlib.sha256(table(4, "gone")).hexdigest()
    assert (a["what"], a["old_size"], a["old_mtime_ns"], a["old_sha256"]) == ("replaced", len(table(4, "gone")), NS - 700, sha)
    assert (a["new_size"], a["new_md5"], a["etag"], a["new_rows"], a["proven"]) == (len(CLOUD), md5(CLOUD), md5(CLOUD), 3, True)
    assert a["lost_rows"] == 4 and "4 identities absent" in a["about"] and env.got()["rows_only_in_old_files"] == {A: 4}
    assert len(a["commit"]) == 40 and set(a["programs_sha256"]) == {"take_r2.py", "take_r2_pull.py"} and a["utc"]
    assert x[C]["what"] == "new" and "old_sha256" not in x[C] and x[C]["lost_rows"] == 0


def test_only_one_file_goes_back(env):
    assert env.run("--apply") == 0
    assert env.run("--undo", "--apply", "--only", "clean_full/cso/a") == 0
    assert env.tree() == {**LEVEL, A: (md5(OLD), NS - 700)}
    assert env.run("--undo", "--only", "clean_full/cso/nosuch") == 2
    assert env.run("--apply") == 0 and env.tree() == LEVEL, "and forward again"


def test_a_file_that_was_written_after_the_pull_does_not_go_back(env):
    env.run("--apply")
    env.here(A, table(9))
    env.here(C, table(9))
    before = env.tree()
    assert env.run("--undo", "--apply") == 1 and env.tree() == {**before, B: (md5(OLD), NS - 700)}
    assert "a person looks first" in env.why(A, "undo") and "a person looks first" in env.why(C, "undo")


@pytest.mark.parametrize("key", [A, C])
def test_a_write_during_the_way_back_stays(env, monkeypatch, key):
    """A program that starts and ends during the copy: nobody sees the process, only the file tells it."""
    env.list(env.row(key))
    env.run("--apply")
    real = P.shutil.copy2
    with monkeypatch.context() as m:
        m.setattr(P.shutil, "copy2", lambda *a: (real(*a), env.here(key, table(9), NS + 500)))
        assert env.run("--undo", "--apply") == 1 and "written again" in env.why(key, "undo")
    assert env.tree()[key] == (md5(table(9)), NS + 500)


def test_a_way_back_that_was_stopped_after_the_copy_goes_on(env, monkeypatch):
    env.list(env.row(C))
    env.run("--apply")
    real = P.shutil.copy2
    with monkeypatch.context() as m:
        m.setattr(P.shutil, "copy2", lambda *a: (real(*a), setattr(env, "lines", [(77, "python -m updater.run")])))
        assert env.run("--undo", "--apply") == 1
    env.lines = []
    assert env.run("--undo", "--apply") == 0 and C not in env.tree()


def test_the_place_for_undone_files_is_not_written_over(env):
    env.list(env.row(C))
    env.run("--apply")
    q = os.path.join(env.waiting, "_undone", *C.split("/"))
    os.makedirs(os.path.dirname(q))
    with open(q, "wb") as f:
        f.write(b"another")
    assert env.run("--undo", "--apply") == 1 and env.tree()[C] == LEVEL[C] and open(q, "rb").read() == b"another"


@pytest.mark.parametrize("cut", ['{"key": "clean_f', '{"event": "intent"}', "7"])
def test_a_ledger_line_that_is_not_whole_is_named(env, capsys, cut):
    env.run("--apply")
    with open(os.path.join(env.out, "ledger.jsonl"), "a") as f:
        f.write(cut)
    before = env.tree()
    for argv in (("--apply",), ("--undo", "--apply")):
        assert env.run(*argv) == 2 and "line 7 of" in capsys.readouterr().out and env.tree() == before


def test_a_damaged_kept_file_does_not_come_back(env):
    env.run("--apply")
    with open(os.path.join(env.waiting, "cso", "a.parquet"), "ab") as f:
        f.write(b"x")
    assert env.run("--undo", "--apply") == 1 and env.tree()[A] == LEVEL[A] and "not at the waiting place" in env.why(A, "undo")
    assert env.run("--apply") == 1 and "not at the waiting place" in env.why(A)


@pytest.mark.parametrize("fault,why", [
    (lambda e: open(os.path.join(e.t, "econ", "logs", "local_heavy.lock"), "w").close(), "local_heavy.lock"),
    (lambda e: open(e.quiet, "w").close(), "QUIET_PYTHON"),
    (lambda e: setattr(e, "gate", "the writer gate is not CLEAR"), "not CLEAR"),
    (None, "less than 30 minutes")])
def test_P1_a_closed_window_refuses(env, fault, why, capsys):
    before, kw = env.tree(), {}
    if fault:
        fault(env)
    else:
        kw["next_pass"] = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=29)).isoformat()
    assert env.run("--apply", **kw) == 2 and env.tree() == before and why in capsys.readouterr().out
    assert env.run(**kw) == 0 and "WOULD BE REFUSED" in capsys.readouterr().out, "the dry run says it"


def test_P1_a_pass_that_starts_during_the_download_stops_the_replace(env):
    before = env.tree()

    def before_op(op, key):
        if op == "GetObject":
            open(os.path.join(env.t, "econ", "logs", "local_heavy.lock"), "w").close()
    env.s3.before = before_op
    assert env.run("--apply") in (1, 4)
    assert {k: v for k, v in env.tree().items() if not k.endswith(T.NEW)} == before
    os.remove(os.path.join(env.t, "econ", "logs", "local_heavy.lock"))
    env.s3.before = None
    assert env.run("--apply") == 0 and env.tree() == LEVEL, "the same command goes on"


@pytest.mark.parametrize("line", ["python jobs/ingest_cso_ireland.py", "python -m updater.run", "python x.py --source cso", None])
def test_P1_a_running_program_of_the_store_stops_only_that_store(env, line):
    before = env.tree()
    env.lines = [(77, line)]
    assert env.run("--apply") == 1
    everyone = line is None or "updater" in line
    assert env.tree() == ({**before} if everyone else {**before, C: LEVEL[C]}) and "77" in env.why(A)


def test_the_gate_is_asked_again_after_ten_minutes_and_not_in_the_hold(env, monkeypatch):
    env.run("--apply")
    assert env.asked == 1
    w = P.Watch(env.data, P.registry(env.data), K.parse_utc("2999-01-01T00:00:00Z"))
    assert w.closed() is None and w.closed() is None and env.asked == 2
    w.gate = (w.gate[0] - 601, "")
    env.gate = "not CLEAR"
    assert w.closed() == "not CLEAR" and env.asked == 3
    for n in ("STOP_DISPATCH", "local_heavy.DONE"):
        assert w.closed()
        open(os.path.join(env.t, "econ", "logs", n), "w").close()
    assert w.closed() is None


def test_a_gate_with_no_answer_is_not_clear(env, monkeypatch):
    def dead(_w):
        raise OSError("no gh")
    monkeypatch.setattr(P.Watch, "ask_gate", dead)
    assert env.run("--apply") == 2


def test_the_real_gate_program_is_asked_and_only_exit_0_is_clear(env, monkeypatch):
    monkeypatch.undo()
    d = env.t / "econ" / "tools"
    d.mkdir()
    w = P.Watch(env.data, {}, K.parse_utc("2999-01-01T00:00:00Z"))
    for code, clear in ((0, True), (3, False), (2, False)):
        (d / "ci_writer_gate.py").write_text(f"print('said this'); raise SystemExit({code})")
        said = w.ask_gate()
        assert (said == "") is clear and (clear or "said this" in said)


@pytest.mark.parametrize("side", ["here", "r2", "both"])
def test_another_version_is_left_alone(env, side):
    if side != "r2":
        env.here(A, table(5))
    if side != "here":
        env.s3.put(A, table(6))
    before = env.tree()
    assert env.run("--apply") == 1 and env.why(A).startswith("VOID") and env.tree()[A] == before[A] and env.tree()[B] == LEVEL[B]


@pytest.mark.parametrize("op", ["GetObject", "HeadObject"])
def test_a_write_during_the_work_stops_the_replace(env, op):
    env.list(env.row(A))
    n = []

    def write(o, _key):
        n.append(o)
        if o == op and (op == "GetObject" or len(n) > 2):
            env.here(A, table(7), NS - 100)
    env.s3.before = write
    assert env.run("--apply") == 1 and env.tree()[A] == (md5(table(7)), NS - 100), env.why(A)


def test_a_new_file_that_somebody_else_wrote_first_stays(env):
    env.list(env.row(C))
    env.s3.before = lambda op, _k: op == "GetObject" and env.here(C, table(8))
    assert env.run("--apply") == 1 and env.tree()[C][0] == md5(table(8)) and "VOID" in env.why(C)


def test_a_file_that_was_written_here_after_the_upload_needs_a_person(env):
    env.here(A, ns=NS + 100)                                      # NTFS keeps steps of 100 ns
    env.list(env.row(A))
    assert env.run("--apply") == 1 and "a person decides" in env.why(A) and env.tree()[A] == (md5(OLD), NS + 100)
    env.list(env.row(A, kind="signed", signed_by="me", signed_utc="2026-12-01T00:00:00Z"))
    assert env.run("--apply") == 0 and env.tree()[A] == LEVEL[A]


def test_an_object_that_is_no_parquet_and_a_comparison_that_fails_leave_our_file(env):
    env.s3.put(A, b"no parquet")
    env.here(B, b"our own file is damaged")
    env.list(env.row(A), env.row(B))
    before = env.tree()
    assert env.run("--apply") == 1 and env.got()["counts"]["kept"] == 2
    assert {k: v for k, v in env.tree().items() if not k.endswith(T.NEW)} == before
    assert len(env.got()["unfinished_downloads"]) == 2


def test_the_waiting_place_is_never_written_over(env):
    q = os.path.join(env.waiting, "cso", "a.parquet")
    os.makedirs(os.path.dirname(q))
    with open(q, "wb") as f:
        f.write(b"another")
    assert env.run() == 1 and "another file is at the waiting place" in env.why(A, "pull.plan"), "the dry run says it"
    assert env.run("--apply") == 1 and "another file is at the waiting place" in env.why(A)
    assert open(q, "rb").read() == b"another" and env.tree()[A][0] == md5(OLD)


def test_a_new_object_that_is_no_parquet_and_a_file_that_is_gone(env):
    env.s3.put(C, b"no parquet")
    env.list(env.row(A), env.row(C))
    os.remove(env.p(A))
    assert env.run() == 1 and env.why(A, "pull.plan") == "the local file is gone"
    assert env.run("--apply") == 1 and env.got()["counts"]["kept"] == 2 and not os.path.exists(env.p(A)) and not os.path.exists(env.p(C))


@pytest.mark.parametrize("when", ["before", "during the copy"])
def test_the_way_back_waits_for_a_running_program_too(env, monkeypatch, when):
    env.run("--apply")
    line, real = [(77, "python jobs/ingest_cso_ireland.py")], P.shutil.copy2
    with monkeypatch.context() as m:
        if when == "before":
            env.lines = line
        else:
            m.setattr(P.shutil, "copy2", lambda *a: (real(*a), setattr(env, "lines", line)))
        assert env.run("--undo", "--apply") == 1 and "77" in env.why(A, "undo")
    now = env.tree()
    assert now[A] == LEVEL[A] and now[B] == LEVEL[B] and (when != "before" or len(now) == 2), "wdi has no program that runs"
    env.lines = []
    assert env.run("--undo", "--apply") == 0


@pytest.mark.parametrize("cut", ["before the replace", "after the replace"])
def test_a_cut_is_finished_by_the_second_run(env, monkeypatch, cut):
    env.list(env.row(A))
    real = atomic.atomic_replace

    class Dead(BaseException):
        pass

    def die(src, dst, *a):
        if cut == "after the replace":
            real(src, dst, *a)
        raise Dead()
    with monkeypatch.context() as m:
        m.setattr(atomic, "atomic_replace", die)
        with pytest.raises(Dead):
            env.run("--apply")
    if cut == "before the replace":
        assert env.run("--undo", "--apply") == 0 and "old file is in place" in env.why(A, "undo"), "nothing was replaced"
    assert env.run("--apply") == 0 and env.tree()[A] == LEVEL[A] and env.tree(env.waiting)["cso/a.parquet"][0] == md5(OLD)
    assert env.run("--undo", "--apply") == 0 and env.tree()[A] == (md5(OLD), NS - 700)


def test_the_budget_stops_and_says_so(env):
    assert env.run("--apply", budget="-1") == 4 and env.got()["counts"]["not reached"] == 3


@pytest.mark.parametrize("kw", [{"kind": "x"}, {"kind": "r2_only"}, {"reason": ""}, {"r2_etag": "zz"}, {"name": "../a"}, {"r2_size": "0"},
                                {"store": "clean_full/bea"}, {"store": "clean_full/nobody"}, {"store": "clean_full/cbs_nl", "signed_by": "me", "signed_utc": "2026-12-01T00:00:00Z"},
                                {"store": "clean_full/unctad_ciocgeaia"}, {"kind": "signed"}, {"store": "clean_full/hiddensrc"},
                                {"name": "999_Retired_Upstream"}, {"kind": "signed", "signed_by": "me", "signed_utc": "2999-01-01T00:00:00Z"}])
def test_a_list_with_one_wrong_row_is_refused_whole(env, kw, capsys):
    before = env.tree()
    env.list(env.row(B), env.row(A, **kw))
    assert env.run("--apply") == 2 and env.tree() == before and "hiddensrc" not in capsys.readouterr().out


def test_a_file_two_times_an_empty_list_and_another_list_are_refused(env):
    env.list(env.row(A), env.row(A, name="A"))
    assert env.run() == 2
    env.list()
    assert env.run() == 2
    env.list(env.row(A))
    assert env.run("--list-sha256", "0" * 64) == 2


def test_a_store_that_this_computer_writes_goes_with_a_signature(env):
    key = "clean_full/bea/x.parquet"
    env.here(key)
    env.s3.put(key, CLOUD)
    env.list(env.row(key, signed_by="me", signed_utc="2026-12-01T00:00:00Z"))
    assert env.run("--apply") == 0 and env.tree()[key] == LEVEL[A]


def test_refused_after_the_flag_and_the_options_stay_with_pull(env, monkeypatch, tmp_path):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "CUTOVER"))
    (tmp_path / "CUTOVER").write_text("")
    with pytest.raises(cutover.CutoverRefused):
        env.run("--apply")
    assert T.main(["--data", "d", "--list", "l", "--list-sha256", "s", "--waiting", "w", "--out", "o", "--undo"]) == 2


# ---- the list ------------------------------------------------------------------------------------------------------------

def test_the_list_from_the_scan_and_the_comparisons(tmp_path, monkeypatch):
    w = F.World(tmp_path, [{"store": "cso", "content_set": True}, {"store": "bea", "content_set": False},
                           {"store": "cbs_nl", "content_set": False}])
    with open(os.path.join(w.repo, "updater", "registry.yaml"), "w") as f:
        f.write(REG)
    w.stores and w.save()
    for st, n, kw in (("cso", "beh", {"r2_dt": 9.0}), ("cso", "late", {"r2_dt": -9.0}), ("cso", "rev", {"r2_dt": 9.0}), ("cso", "ah", {}),
                      ("cso", "new", {"local": None}), ("cso", "mine", {"r2": None}), ("cso", "open", {}), ("bea", "b", {"r2_dt": 9.0}),
                      ("cbs_nl", "c", {"r2_dt": 9.0})):
        w.put(st, n, etag="e" * 32, **kw)
    w.listed()
    rev = ["rev", 3, 3, "fl", "fr", "2026-12-02T00:00:00Z"]
    v = {n: w.E.version(w.files["clean_full", "cso"], n) for n in ("beh", "late", "rev", "ah")}
    for folder, content in (("footer", False), ("content", True)):
        w.run(folder, "cso", content=content, versions=v, behind=[["beh", 1, 2], ["late", 1, 2]], ahead=[["ah", 3, 2]],
              **({"revised": [rev]} if content else {}))
        w.run(folder, "bea", content=content, behind=[["b", 1, 2]])
        w.run(folder, "cbs_nl", content=content, behind=[["c", 1, 2]])
    out = str(tmp_path / "pull.tsv")
    argv = ["--sources", w.src, "--scan", w.scan, "--econ-repo", w.repo, "--data", w.data, "--out", out,
            "--runs", str(tmp_path / "content"), "--runs", str(tmp_path / "footer")]
    monkeypatch.setattr(P.A, "mirror_may_replace", lambda st, *a: st == "cso")
    assert P.main(argv) == 1
    rows, sign = K.read_tsv(out, P.COLS), K.read_tsv(out + ".sign.tsv", P.COLS)
    assert [(r["name"], r["kind"]) for r in rows] == [("beh", "behind"), ("new", "r2_only"), ("rev", "revised")]
    assert [(r["store"], r["name"]) for r in sign] == [("clean_full/bea", "b"), ("clean_full/cso", "late")] or \
        sorted(r["name"] for r in sign) == ["b", "late"]
    rec = K.read_json(out + ".receipt.json")
    assert rec["left_out"] == {"no answer yet: a comparison is owed": 1, "ahead of R2: a decision of `build`": 1}
    assert rec["sha256"] == K.sha256_file(out) and rec["bytes"] == 27
    P.load_list(out, rec["sha256"], P.registry(w.data.replace(w.data, os.path.join(w.repo, "data"))), argparse.Namespace(source=lambda s: False))
    monkeypatch.setattr(P.A, "mirror_may_replace", lambda *a: False)
    P.main(argv)
    assert "rev" in {r["name"] for r in K.read_tsv(out + ".sign.tsv", P.COLS)}, "a revision that mirror_sync may not take needs a person"
