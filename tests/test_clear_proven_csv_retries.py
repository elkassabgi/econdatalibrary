"""tools/clear_proven_csv_retries.py clears a queue row ONLY while a finished comparison still proves its CSV current.

Offline: a fake metadata-only R2, evidence files in tmp_path, the state store in tmp_path, pull/push recorded.
Each refusal has its own planted fault, and the clean plan beside it clears, so a check that never fires fails here:
  (a) report only: no pull, no clear, no push; (b) --apply clears exactly the proven ids of the planned sources, once;
  (c) DIFFERENT with a later IDENTICAL read-back is proven, without one it stands; a later DIFFERENT wins too;
  (d) a served object written since, a 404, a HEAD error, an evidence row with no time: the id stands;
  (e) store object republished / resized / new / missing, before the proof or after the pull: the source stands;
  (f) evidence that is incomplete, for another mirror or source, or from a stopped run: the source stands;
  (g) changed derive code: the source stands; (h) the writer guards, a failed pull and a failed push.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "clients", "python"))

from tools import clear_proven_csv_retries as T  # noqa: E402
from tools.derive_csv_bulk import csv_key  # noqa: E402
from updater import config  # noqa: E402
from updater.state import StateStore  # noqa: E402

S1, S2 = "imf_pip_direct", "unctad_rca"
T0 = dt.datetime(2026, 12, 3, 13, 0, 0, tzinfo=dt.timezone.utc)
T1 = T0 + dt.timedelta(hours=2)


class _Err(Exception):
    def __init__(self, code):
        self.response = {"ResponseMetadata": {"HTTPStatusCode": code}}


class FakeS3:
    def __init__(self):
        self.store, self.served, self.page = {}, {}, 2

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for k in self.store if k.startswith(Prefix))
        i = int(ContinuationToken or 0)
        r = {"Contents": [{"Key": k, "ETag": f'"{self.store[k][0]}"', "Size": self.store[k][1]}
                          for k in keys[i:i + self.page]], "IsTruncated": i + self.page < len(keys)}
        if r["IsTruncated"]:
            r["NextContinuationToken"] = str(i + self.page)
        return r

    def head_object(self, Bucket, Key):
        v = self.served.get(Key)
        if v is None:
            raise _Err(404)
        if isinstance(v, Exception):
            raise v
        return {"LastModified": v}


class Rig:
    def __init__(self, tmp):
        self.tmp, self.s3, self.plan, self.calls = tmp, FakeS3(), {}, []
        self.rc = {"--pull-state": 0, "--push-state": 0}
        self.on_pull = lambda: None
        self.n = 0

    def source(self, sid, ids):
        """`sid`: a store of three objects, its manifest, and one IDENTICAL verdict per id, served at T0."""
        objs = {f"clean_full/{sid}/{n}": (hashlib.md5(n.encode()).hexdigest(), 10 + i)
                for i, n in enumerate(("a.parquet", "b.parquet", "c.json"))}
        self.s3.store.update(objs)
        man = self.tmp / f"{sid}.manifest.json"
        man.write_text(json.dumps({"source": sid, "bucket": "econ-data", "prefix": f"clean_full/{sid}/",
                                   "n_objects": 3, "objects": [{"key": k, "etag": e, "size": n}
                                                               for k, (e, n) in objs.items()]}), encoding="utf-8")
        self.plan[sid] = {"manifest": str(man), "code_commit": "abcdef0", "evidence": []}
        self.evidence(sid, {i: "IDENTICAL" for i in ids}, T0)
        for i in ids:
            self.s3.served[self.key(sid, i)] = T0
        return self

    @staticmethod
    def key(sid, i):
        return csv_key("series", sid, i.split(":", 1)[1])

    def evidence(self, sid, verdicts, served, end=None, **over):
        self.n += 1
        p = self.tmp / f"ev{self.n}.tsv"
        with open(p, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("series_id\tverdict\tclass\tdetail\tserved_last_modified\n")
            for i, v in verdicts.items():
                fh.write(f"{i}\t{v}\t\t\t{served.isoformat() if served else ''}\n")
        counts = {"IDENTICAL": 0, "DIFFERENT": 0}
        for v in verdicts.values():
            counts[v] = counts.get(v, 0) + 1
        sha = hashlib.sha256(open(self.plan[sid]["manifest"], "rb").read()).hexdigest()
        res = {"source": sid, "exit": int(counts["DIFFERENT"] > 0), "mirror_manifest_sha256": sha, "counts": counts,
               "compared": len(verdicts), "utc_end": (end or served or T0).strftime("%Y-%m-%dT%H:%M:%SZ"), **over}
        (self.tmp / f"ev{self.n}.tsv.result.json").write_text(json.dumps(res), encoding="utf-8")
        self.plan[sid]["evidence"].append(str(p))
        return p

    def state_runner(self, *args):
        self.calls.append(args[0])
        if args[0] == "--pull-state":
            self.on_pull()
        return self.rc[args[0]]

    def run(self, *flags):
        plan = self.tmp / "plan.json"
        plan.write_text(json.dumps(self.plan), encoding="utf-8")
        self.n += 1
        self.out = self.tmp / f"verdicts{self.n}.tsv"
        return T.main(["--plan", str(plan), "--out", str(self.out), *flags], s3=self.s3,
                      state_runner=self.state_runner)

    def verdicts(self):
        return dict(ln.split("\t") for ln in self.out.read_text(encoding="utf-8").splitlines()[1:])

    def queue(self):
        st = StateStore()
        try:
            return {r["series_id"] for r in st.csv_retries()}
        finally:
            st.db.close()


def ids(sid, *n):
    return [f"{sid}:{x}" for x in n]


@pytest.fixture
def rig(tmp_path, monkeypatch):
    from core import cutover
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no_cutover"))
    monkeypatch.setattr(config, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(config, "STATE_DB", str(tmp_path / "state" / "state.db"))
    monkeypatch.setattr(T, "guards_ok", lambda window_min=None: True)
    monkeypatch.setattr(T, "code_unchanged", lambda commit, root=T.ROOT: True)
    r = Rig(tmp_path)
    r.source(S1, ids(S1, "A", "B")).source(S2, ids(S2, "X"))
    st = StateStore()
    st.enqueue_csv_retry(S1, ids(S1, "A", "B", "NOT_COMPARED"), "e")
    st.enqueue_csv_retry(S2, ids(S2, "X"), "e")
    st.enqueue_csv_retry("scb", ["scb:Q"], "e")
    st.db.close()
    return r


ALL = {f"{S1}:A", f"{S1}:B", f"{S1}:NOT_COMPARED", f"{S2}:X", "scb:Q"}


def test_a_report_only_touches_nothing(rig, capsys):
    assert rig.run() == T.EXIT_OK
    assert rig.calls == [] and rig.queue() == ALL
    assert "3 id(s) clearable in 2 source(s)" in capsys.readouterr().out
    assert set(rig.verdicts().values()) == {"proven"}


def test_b_apply_clears_exactly_the_proven_ids_with_one_push(rig):
    assert rig.run("--apply") == T.EXIT_OK
    assert rig.calls == ["--pull-state", "--push-state"]
    assert rig.queue() == {f"{S1}:NOT_COMPARED", "scb:Q"}


def test_b2_a_proven_id_queued_under_another_source_is_not_deleted(rig):
    rig.source("scb", ["scb:Q"])
    st = StateStore()
    st.db.execute("UPDATE csv_retry_queue SET source_id='other' WHERE series_id='scb:Q'")
    st.db.commit()
    st.db.close()
    assert rig.run("--apply") == T.EXIT_OK
    assert "scb:Q" in rig.queue()


def test_c_the_latest_verdict_decides(rig):
    a, b = ids(S1, "A", "B")
    rig.evidence(S1, {a: "DIFFERENT", b: "DIFFERENT"}, T0, end=T0 + dt.timedelta(minutes=5))
    assert rig.run() == T.EXIT_STAND
    assert rig.verdicts()[a] == rig.verdicts()[b] == "evidence_DIFFERENT"
    rig.evidence(S1, {a: "IDENTICAL"}, T1)                  # A was rewritten at T1 and read back; B was not
    rig.s3.served[rig.key(S1, a)] = T1
    rig.plan[S1]["evidence"].reverse()                      # the order in the plan does not matter
    assert rig.run("--apply") == T.EXIT_STAND
    assert rig.verdicts()[a] == "proven" and rig.verdicts()[b] == "evidence_DIFFERENT"
    assert rig.queue() == {b, f"{S1}:NOT_COMPARED", "scb:Q"}


def test_c2_two_runs_of_one_second_that_disagree_prove_nothing(rig):
    a = f"{S1}:A"
    rig.evidence(S1, {a: "DIFFERENT"}, T0)
    assert rig.run() == T.EXIT_STAND and rig.verdicts()[a] == "evidence_CONFLICT"


@pytest.mark.parametrize("served, verdict", [
    (T0 + dt.timedelta(seconds=1), "served_changed_since"), (T0 - dt.timedelta(days=1), "served_changed_since"),
    (None, "served_404"), (_Err(503), "head_error:_Err"), (TimeoutError(), "head_error:TimeoutError")])
def test_d_a_served_object_that_is_not_the_compared_one_stands(rig, served, verdict):
    a = f"{S1}:A"
    rig.s3.served[rig.key(S1, a)] = served
    assert rig.run("--apply") == T.EXIT_STAND
    assert rig.verdicts()[a] == verdict and a in rig.queue() and f"{S1}:B" not in rig.queue()


def test_d2_evidence_with_no_served_time_proves_nothing(rig):
    a = f"{S1}:A"
    rig.evidence(S1, {a: "IDENTICAL"}, None, end=T1)
    assert rig.run() == T.EXIT_STAND and rig.verdicts()[a] == "no_time_in_evidence"


def _republish(s):
    s[f"clean_full/{S1}/a.parquet"] = ("f" * 32, 10)


def _resize(s):
    s[f"clean_full/{S1}/a.parquet"] = (s[f"clean_full/{S1}/a.parquet"][0], 11)


def _new(s):
    s[f"clean_full/{S1}/zz.parquet"] = ("f" * 32, 10)          # sorts last: only a full listing sees it


def _gone(s):
    del s[f"clean_full/{S1}/b.parquet"]


@pytest.mark.parametrize("move", [_republish, _resize, _new, _gone])
def test_e_a_moved_store_refuses_its_source_and_no_other(rig, move, capsys):
    move(rig.s3.store)
    assert rig.run("--apply") == T.EXIT_STAND
    assert f"{S1}: STANDS - store moved" in capsys.readouterr().out
    assert rig.queue() == ALL - {f"{S2}:X"}


@pytest.mark.parametrize("move", [_republish, _new])
def test_e2_a_store_that_moves_after_the_pull_is_dropped(rig, move):
    rig.on_pull = lambda: move(rig.s3.store)
    assert rig.run("--apply") == T.EXIT_STAND
    assert rig.queue() == ALL - {f"{S2}:X"}
    del rig.plan[S2]
    rig.s3.store.clear()
    rig.source(S1, ids(S1, "A", "B"))
    rig.calls.clear()
    assert rig.run("--apply") == T.EXIT_MOVED and rig.calls == ["--pull-state"]


@pytest.mark.parametrize("over, why", [
    ({"exit": 2}, "exit 2"), ({"exit": None}, "exit None"), ({"source": S2}, "result is about"),
    ({"mirror_manifest_sha256": "0" * 64}, "another mirror"), ({"compared": 3}, "but the result says"),
    ({"counts": {"IDENTICAL": 1, "DIFFERENT": 1}}, "but the result says"), ({"utc_end": ""}, "no utc_end")])
def test_f_evidence_that_is_not_a_complete_run_of_this_mirror_refuses(rig, over, why, capsys):
    rig.evidence(S1, dict.fromkeys(ids(S1, "A", "B"), "IDENTICAL"), T0, **over)
    assert rig.run("--apply") == T.EXIT_STAND
    out = capsys.readouterr().out
    assert f"{S1}: STANDS" in out and why in out
    assert rig.queue() == ALL - {f"{S2}:X"}


def test_f2_a_cut_or_foreign_evidence_file_refuses(rig, capsys):
    p = rig.evidence(S1, dict.fromkeys(ids(S1, "A", "B"), "IDENTICAL"), T0)
    lines = p.read_text(encoding="utf-8").splitlines(True)
    p.write_text("".join(lines[:-1]), encoding="utf-8")
    assert rig.run() == T.EXIT_STAND and "but the result says" in capsys.readouterr().out
    p.write_text("".join(lines[:-1]) + lines[-1].replace(S1, S2), encoding="utf-8")
    assert rig.run() == T.EXIT_STAND and "is not of" in capsys.readouterr().out
    p.write_text("".join(lines[:-1]) + lines[-2], encoding="utf-8")
    assert rig.run() == T.EXIT_STAND and "listed twice" in capsys.readouterr().out
    os.remove(p)
    assert rig.run() == T.EXIT_STAND


def test_f3_a_manifest_that_is_not_complete_or_not_this_source_refuses(rig, capsys):
    m = json.loads(open(rig.plan[S1]["manifest"], encoding="utf-8").read())
    for bad in ({**m, "n_objects": 4}, {**m, "objects": [], "n_objects": 0}, {**m, "prefix": "clean_full/scb/"}):
        with pytest.raises(T.EvidenceError):
            with open(rig.tmp / "bad.json", "w", encoding="utf-8") as fh:
                json.dump(bad, fh)
            T.load_manifest(S1, str(rig.tmp / "bad.json"))


def test_g_changed_derive_code_refuses(rig, monkeypatch, capsys):
    monkeypatch.setattr(T, "code_unchanged", lambda commit, root=T.ROOT: False)
    assert rig.run("--apply") == T.EXIT_STAND
    assert rig.calls == [] and rig.queue() == ALL and "code under core" in capsys.readouterr().out


def test_g2_code_unchanged_reads_git(tmp_path):
    def git(*a):
        return subprocess.run(["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                               *a], capture_output=True, text=True, check=True).stdout.strip()
    git("init", "-q")
    for d in ("core", "clients/python/econdl", "docs"):
        os.makedirs(tmp_path / d)
        (tmp_path / d / "f.py").write_text("1\n", encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "x")
    c = git("rev-parse", "HEAD")
    ok = lambda: T.code_unchanged(c, str(tmp_path))                      # noqa: E731
    assert ok()
    (tmp_path / "docs" / "f.py").write_text("2\n", encoding="utf-8")
    assert ok(), "a change elsewhere does not matter"
    (tmp_path / "core" / "f.py").write_text("2\n", encoding="utf-8")
    assert not ok(), "a working-tree change counts"
    (tmp_path / "core" / "f.py").write_text("1\n", encoding="utf-8")
    assert ok()
    (tmp_path / "clients/python/econdl/new.py").write_text("1\n", encoding="utf-8")
    assert not ok(), "an untracked module counts"
    assert not T.code_unchanged("", str(tmp_path)) and not T.code_unchanged("0" * 40, str(tmp_path))
    assert not T.code_unchanged("--stat", str(tmp_path))


@pytest.mark.parametrize("answers, code, calls", [
    ([False], T.EXIT_GUARD, []), ([True, False], T.EXIT_GUARD, ["--pull-state"])])
def test_h_the_writer_guards(rig, monkeypatch, answers, code, calls):
    it = iter(answers)
    monkeypatch.setattr(T, "guards_ok", lambda window_min=None: next(it))
    assert rig.run("--apply") == code
    assert rig.calls == calls and rig.queue() == ALL


def test_h2_a_failed_pull_and_a_failed_push(rig):
    rig.rc["--pull-state"] = 1
    assert rig.run("--apply") == T.EXIT_PULL and rig.queue() == ALL
    rig.rc.update({"--pull-state": 0, "--push-state": 1})
    assert rig.run("--apply") == T.EXIT_PUSH


def test_h3_cutover_a_used_out_file_and_a_bad_plan_refuse(rig, monkeypatch):
    from core import cutover
    assert rig.run() == T.EXIT_OK
    assert T.main(["--plan", str(rig.tmp / "plan.json"), "--out", str(rig.out)], s3=rig.s3) == T.EXIT_REFUSED
    assert T.main(["--plan", str(rig.tmp / "none.json"), "--out", str(rig.tmp / "n.tsv")], s3=rig.s3) == T.EXIT_REFUSED

    def no(what):
        raise RuntimeError("cut over")
    monkeypatch.setattr(cutover, "refuse_if_cut_over", no)
    assert rig.run("--apply") == T.EXIT_REFUSED and rig.calls == []


def test_i_the_client_reads_metadata_only(rig):
    c = T._ReadMetaClient(rig.s3)
    for name in ("get_object", "put_object", "delete_object", "delete_objects", "copy_object", "upload_file"):
        with pytest.raises(RuntimeError):
            getattr(c, name)
