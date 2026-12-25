"""o7 (T0 plan, T27): tools/selfhost/take_r2.py. Offline; the R2 is tests/_level_fake.py, the store is a temp folder."""
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost")]
import _level_fake as F  # noqa: E402
import levelkit as K  # noqa: E402
import take_r2 as T  # noqa: E402

from core import atomic, cutover  # noqa: E402

NS = int(F.T0.timestamp()) * 10**9
AREA, CBS = "clean_full/gus_dbw/area_3.parquet", "clean_full/cbs_nl/37230ned.parquet"
MINE, CLOUD = b"the file of the crawler", b"R2's copy"


class Env:
    def __init__(self, tmp):
        self.t, self.data, self.out = tmp, str(tmp / "econ" / "data"), str(tmp / "out")
        self.waiting = str(tmp / "backup" / "crawler")
        self.refuse(("area_999", "0" * 32))
        self.s3 = F.FakeS3()
        os.makedirs(os.path.join(tmp, "econ", "logs"))
        for k in (AREA, CBS, "clean_grouped/istat/x/y.parquet"):
            self.pair(k)
        self.marks = {"3": {"last_refresh": "2026-12-11T00:00:00"}, "7": {"last_refresh": "2026-12-12T00:00:00"}}
        with open(self.p("clean_full/gus_dbw/_refresh_state.json"), "w") as f:
            json.dump(self.marks, f)

    def p(self, key):
        return os.path.join(self.data, *key.split("/"))

    def pair(self, key, mine=MINE, cloud=CLOUD):
        os.makedirs(os.path.dirname(self.p(key)), exist_ok=True)
        with open(self.p(key), "wb") as f:
            f.write(mine)
        os.utime(self.p(key), ns=(NS + 700, NS + 700))
        if cloud is not None:
            self.s3.put(key, cloud)

    def row(self, key, **kw):
        s, b, (root, st, name) = os.stat(self.p(key)), self.s3.o[key], key[:-8].split("/", 2)
        return {"store": f"{root}/{st}", "name": name, "local_size": s.st_size, "local_mtime_ns": s.st_mtime_ns,
                "local_md5": hashlib.md5(self.read(key)).hexdigest(), "r2_size": len(b["body"]), "r2_etag": b["etag"],
                "reason": "why", "signed_by": "me", "signed_utc": "2026-12-01T00:00:00Z", **kw}

    def list(self, *rows):
        self.lst = str(self.t / "list.tsv")
        K.write_tsv(self.lst, T.COLS, [r if isinstance(r, dict) else self.row(r) for r in rows])
        self.sha = K.sha256_file(self.lst)

    def refuse(self, *rows, **kw):
        """The signed list of versions of R2 that must not be taken: (name, etag)."""
        self.bad = str(self.t / "refused.tsv")
        K.write_tsv(self.bad, T.REFUSED_COLS, [{"store": "clean_full/gus_dbw", "name": n, "r2_etag": e, "reason": "why",
                                                "signed_by": "me", "signed_utc": "2026-12-01T00:00:00Z", **kw}
                                               for n, e in rows])
        self.bad_sha = K.sha256_file(self.bad)

    def run(self, *argv, waiting=None):
        a = ["--data", self.data, "--list", self.lst, "--list-sha256", self.sha, "--waiting", waiting or self.waiting,
             "--out", self.out, "--program-commit", "abcdef1",
             "--refused-versions", self.bad, "--refused-versions-sha256", self.bad_sha, *argv]
        self.asked = []
        real = K.open_client

        def client(ops, pool=24):
            self.asked.append(ops)
            fresh = F.FakeS3()                                                   # one client for one run, as in use
            fresh.o, fresh.before = self.s3.o, self.s3.before
            return K.ReadOnlyS3(fresh, ops)
        try:
            K.open_client = client
            return T.main(a)
        finally:
            K.open_client = real

    def read(self, key):
        with open(self.p(key), "rb") as f:
            return f.read()

    def old(self, key):
        root, st, name = key.split("/", 2)
        p = os.path.join(self.waiting, st, *([] if root == "clean_full" else [root]), *name.split("/"))
        if not os.path.exists(p):
            return None
        with open(p, "rb") as f:
            return f.read()

    def why(self, key, mode="apply"):
        return K.read_json(os.path.join(self.out, mode + ".json"))["files"][key]["why"]

    def state(self):
        return K.read_json(self.p("clean_full/gus_dbw/_refresh_state.json"))

    def is_whole(self, key):
        """The end state: R2's bytes with R2's time in the store, the crawler's bytes with their time aside."""
        assert self.read(key) == CLOUD and self.old(key) == MINE
        assert os.stat(self.p(key)).st_mtime_ns == NS
        assert not os.path.exists(self.p(key) + T.NEW)


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(cutover, "FLAG_PATH", str(tmp_path / "no" / "CUTOVER"))
    monkeypatch.setattr(T, "command_lines", lambda: [(1, "python other.py")])
    monkeypatch.setattr(T, "who", lambda pid: (None, "a made process"))
    monkeypatch.setattr(K, "below_normal", lambda: "a test does not change its own priority")
    monkeypatch.setattr(T, "program_fixed", lambda data, commit: None)
    monkeypatch.setattr(T, "SPARE", 0)
    return Env(tmp_path)


def test_the_dry_run_says_what_can_be_done_and_changes_nothing(env):
    env.list(AREA, CBS)
    assert env.run() == 0 and env.asked == [("HeadObject",)]
    assert env.read(AREA) == env.read(CBS) == MINE and env.state() == env.marks
    assert not os.path.exists(env.waiting) and sorted(os.listdir(env.out)) == ["plan.json", "take_r2.lock"]
    assert K.read_json(os.path.join(env.out, "plan.json"))["counts"] == {"ready": 2, "taken": 0, "done": 0, "kept": 0}


def test_apply_takes_the_named_files_only_and_the_second_run_does_nothing(env):
    env.list(AREA, "clean_grouped/istat/x/y.parquet")
    assert env.run("--apply") == 0
    env.is_whole(AREA)
    env.is_whole("clean_grouped/istat/x/y.parquet")
    assert env.read(CBS) == MINE and env.old(CBS) is None                        # it is not on the list
    assert env.state() == {"7": env.marks["7"]}                                  # only the mark of the replaced area
    marks = os.path.join(env.out, "marks")
    assert K.read_json(os.path.join(marks, os.listdir(marks)[0])) == env.marks
    with open(os.path.join(env.out, "ledger.jsonl")) as f:
        assert [json.loads(x)["event"] for x in f] == ["intent", "mark", "outcome", "intent", "outcome"]
    assert env.run("--apply") == 0
    assert K.read_json(os.path.join(env.out, "apply.json"))["counts"] == {"ready": 0, "taken": 0, "done": 2, "kept": 0}


@pytest.mark.parametrize("volume", ["same", "another"])
@pytest.mark.parametrize("cut", ["in the download", "after the download", "after the intent", "after the mark",
                                 "in the copy", "after the second name", "in the replace", "after the replace"])
def test_a_cut_at_each_point_is_finished_by_the_second_run(env, monkeypatch, cut, volume):
    class Cut(BaseException):
        pass

    def stop(*a, **k):
        raise Cut
    if volume == "another":
        real_stat = os.stat

        class Other:
            def __init__(self, s):
                self.s = s

            def __getattr__(self, n):
                return 99 if n == "st_dev" else getattr(self.s, n)
        monkeypatch.setattr(T.os, "stat", lambda p, *a, **k: Other(real_stat(p, *a, **k)) if "backup" in str(p)
                            else real_stat(p, *a, **k))
    elif cut == "in the copy":
        pytest.skip("a hard link has no half state")
    env.list(AREA)
    real_line, real_aside = K.append_line, T.Job.set_aside
    with monkeypatch.context() as m:
        if cut == "in the download":
            m.setattr(T.os, "utime", stop)
            with open(env.p(AREA) + T.NEW, "wb") as f:
                f.write(CLOUD[:4])                                               # half a file of an older cut
        elif cut in ("after the download", "after the mark", "after the replace"):
            event = {"after the download": "intent", "after the mark": "mark", "after the replace": "outcome"}[cut]
            m.setattr(K, "append_line", lambda p, o: stop() if o["event"] == event else real_line(p, o))
        elif cut == "after the intent":
            m.setattr(T, "drop_mark", stop)
        elif cut == "in the copy":
            m.setattr(T.os, "rename", stop)
        elif cut == "after the second name":
            m.setattr(T.Job, "set_aside", lambda *a: (real_aside(*a), stop()))
        else:
            m.setattr(atomic, "atomic_replace", lambda tmp, dest: stop() if dest == env.p(AREA) else os.replace(tmp, dest))
        with pytest.raises(Cut):
            env.run("--apply")
    assert os.path.exists(env.p(AREA))                                           # the store never lacks the file
    assert env.read(AREA) == (CLOUD if cut == "after the replace" else MINE)
    if cut == "after the replace":
        assert env.old(AREA) == MINE
    assert env.run("--apply") == 0
    env.is_whole(AREA)
    assert "3" not in env.state()


@pytest.mark.parametrize("fault", ["other bytes", "same bytes, later time", "gone", "R2 other", "R2 gone"])
def test_a_file_that_changed_after_the_signature_is_left_alone(env, fault):
    env.list(CBS)
    if fault == "other bytes":
        with open(env.p(CBS), "wb") as f:
            f.write(MINE[::-1])
        os.utime(env.p(CBS), ns=(NS + 700, NS + 700))                            # the same size and the old time
    elif fault == "same bytes, later time":
        os.utime(env.p(CBS), ns=(NS + 900, NS + 900))
    elif fault == "gone":
        os.remove(env.p(CBS))
    elif fault == "R2 other":
        env.s3.put(CBS, CLOUD[::-1])
    else:
        del env.s3.o[CBS]
    before = env.read(CBS) if fault != "gone" else None
    assert env.run() == 1 and env.run("--apply") == 1 and env.old(CBS) is None
    assert (env.read(CBS) if fault != "gone" else None) == before
    assert "VOID" in env.why(CBS) or "gone" in env.why(CBS) or "no such object" in env.why(CBS)


@pytest.mark.parametrize("side", ["here", "on R2", "a program starts"])
def test_a_change_during_the_work_stops_before_the_replace(env, monkeypatch, side):
    env.list(CBS)
    real = T.Job.set_aside

    def then(self, r, p, old):
        got = real(self, r, p, old)
        if side == "here":
            os.utime(p, ns=(NS + 5, NS + 5))
        elif side == "on R2":
            env.s3.put(CBS, b"a third copy")
        else:
            monkeypatch.setattr(T, "command_lines", lambda: [(5, "python -m jobs.ingest_cbs_nl --daily")])
        return got
    monkeypatch.setattr(T.Job, "set_aside", then)
    assert env.run("--apply") == 1 and env.read(CBS) == MINE


def test_a_download_that_is_not_R2s_object_is_not_used(env, monkeypatch):
    env.list(CBS)
    real = F.FakeS3.get_object
    monkeypatch.setattr(F.FakeS3, "get_object",
                        lambda self, **k: {**real(self, **k), "Body": __import__("io").BytesIO(CLOUD[::-1])})
    assert env.run("--apply") == 1 and env.read(CBS) == MINE and "not proven" in env.why(CBS)


def test_an_ETag_that_proves_nothing_is_not_taken(env):
    env.s3.put(CBS, CLOUD, etag="0" * 32 + "-3")
    env.list(CBS)
    assert env.run("--apply") == 1 and env.read(CBS) == MINE and "not proven" in env.why(CBS)


ISTAT = "clean_full/istat/F1.parquet"


@pytest.mark.parametrize("cut", ["before the replace", "none"])
def test_istat_gets_a_copy_so_a_write_into_the_file_cannot_reach_the_old_bytes(env, monkeypatch, cut):
    env.pair(ISTAT)
    env.list(ISTAT)
    env.waiting = os.path.join(env.data, "_replaced")                            # the same volume
    if cut == "none":
        assert env.run("--apply") == 0
        env.is_whole(ISTAT)
        return

    def stop(*_a):
        raise KeyboardInterrupt
    monkeypatch.setattr(atomic, "atomic_replace", stop)
    with pytest.raises(KeyboardInterrupt):
        env.run("--apply")
    with open(env.p(ISTAT), "r+b") as f:                                         # the crawler starts before the second run
        f.write(b"XXXX")
    assert env.old(ISTAT) == MINE


def test_an_istat_flow_that_the_crawler_would_ask_again_is_refused(env):
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq
    b = io.BytesIO()
    pq.write_table(pa.table({"value": [1.0, 2.0]}), b)
    env.pair(ISTAT, cloud=b.getvalue())
    env.list(ISTAT)
    rec = env.p("clean_full/istat/_sliced_rows.json")
    K.write_json(rec, {"F1": 3})
    assert env.run("--apply") == 1 and "3 rows, R2's copy has 2" in env.why(ISTAT)
    assert env.read(ISTAT) == MINE and env.old(ISTAT) is None
    K.write_json(rec, {"F1": 2, "F2": 9})
    assert env.run("--apply") == 0 and env.read(ISTAT) == b.getvalue()


@pytest.mark.parametrize("place", ["_waiting", "_waiting/crawler", "_WAITING"])
def test_the_folder_of_the_intake_is_the_waiting_place_for_cbs_alone(env, place, tmp_path):
    (tmp_path / "probe").touch()
    if place == "_WAITING" and not (tmp_path / "PROBE").exists():                # asked of the file system, not of the name of the system
        pytest.skip("this file system tells upper from lower case: _WAITING is another folder than the intake's _waiting")
    env.pair(ISTAT)
    w = os.path.join(env.data, *place.split("/"))
    for keys in ((ISTAT,), (CBS, ISTAT)):
        env.list(*keys)
        assert env.run("--apply", waiting=w) == 2 and env.read(ISTAT) == MINE and env.read(CBS) == MINE
    env.list(CBS)
    os.makedirs(os.path.join(env.data, "_waiting", "cbs_nl"))
    with open(os.path.join(env.data, "_waiting", "cbs_nl", "_prepared.json"), "w") as f:
        f.write("{}")
    assert env.run("--apply", waiting=w) == (2 if "/" in place else 0)
    p = os.path.join(env.data, "_waiting", "cbs_nl", "37230ned.parquet")         # where the crawler looks for its file
    if "/" in place:
        assert env.read(CBS) == MINE and not os.path.exists(p)
    else:
        with open(p, "rb") as f:
            assert f.read() == MINE and env.read(CBS) == CLOUD


@pytest.mark.parametrize("key,free,rc", [(ISTAT, 1, 2), (ISTAT, 0, 0), (CBS, 1, 0)])
def test_the_copies_of_istat_need_room_beside_the_store(env, monkeypatch, key, free, rc):
    env.pair(key)
    env.list(key)
    env.waiting = os.path.join(env.data, "_replaced")
    monkeypatch.setattr(T.shutil, "disk_usage",
                        lambda p: types.SimpleNamespace(free=len(CLOUD) + len(MINE) + T.SPARE - free))
    assert env.run("--apply") == rc and env.read(key) == (MINE if rc else CLOUD)


def test_a_damaged_copy_at_the_waiting_place_stops_the_file(env, monkeypatch):
    env.pair(ISTAT)
    env.list(ISTAT)

    def bad(a, b):
        with open(b, "wb") as f:
            f.write(MINE[:-1] + b"?")
    monkeypatch.setattr(T.shutil, "copy2", bad)
    assert env.run("--apply") == 1 and "not equal to the old file" in env.why(ISTAT)
    assert env.read(ISTAT) == MINE and env.old(ISTAT) is None


def test_a_file_that_comes_to_the_waiting_place_during_the_work_stays(env, monkeypatch):
    env.list(CBS)
    real = T.Job.fetch

    def fetch(self, r, new):
        p = self.paths(r)[2]
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(b"another file")
        return real(self, r, new)
    monkeypatch.setattr(T.Job, "fetch", fetch)
    assert env.run("--apply") == 1 and "another file is at the waiting place" in env.why(CBS)
    assert env.read(CBS) == MINE and env.old(CBS) == b"another file"


def test_the_waiting_place_is_never_written_over(env):
    env.list(CBS)
    p = os.path.join(env.waiting, "cbs_nl", "37230ned.parquet")
    os.makedirs(os.path.dirname(p))
    with open(p, "wb") as f:
        f.write(b"an older one")
    assert env.run("--apply") == 1 and env.read(CBS) == MINE and env.old(CBS) == b"an older one"


def test_R2s_copy_in_place_with_no_old_file_aside_is_not_done(env):
    env.list(CBS)
    with open(env.p(CBS), "wb") as f:
        f.write(CLOUD)
    assert env.run("--apply") == 1 and "not at the waiting place" in env.why(CBS)


def test_an_ahead_file_of_a_cloud_store_goes_the_same_way(env, monkeypatch):
    k = "clean_full/ilostat/EAR_A.parquet"
    env.pair(k)
    env.list(k)
    assert env.run("--apply", waiting=str(env.t / "econ" / "data" / "_waiting")) == 2               # evidence
    for line in ("python tools/mirror_sync.py ilostat --apply", "python -m updater.orchestrate"):
        with monkeypatch.context() as m:
            m.setattr(T, "command_lines", lambda: [(7, line)])
            assert env.run("--apply") == 2 and env.read(k) == MINE
    assert env.run("--apply") == 0
    env.is_whole(k)


@pytest.mark.parametrize("name", ["999_Retired_Upstream", "999_RETIRED_upstream"])
@pytest.mark.parametrize("known", [False, True])
def test_a_held_file_is_refused_by_name(env, monkeypatch, capsys, name, known):
    """Also when a later change puts its store on the list of programs."""
    if known:
        monkeypatch.setitem(T.PROGRAMS, "cso", ("ingest_cso_ireland",))
    env.list(env.row(CBS, store="clean_full/cso", name=name))
    assert env.run("--apply") == 2 and "held" in capsys.readouterr().out


def test_the_store_where_R2_is_wrong_cannot_be_on_the_list(env):
    k = "clean_full/edgar_13f/OTHERMANAGER2/period=2013q3/OTHERMANAGER2.parquet"
    env.pair(k)
    env.list(k)
    assert env.run() == 2


@pytest.mark.parametrize("line", ["python E:\\econ\\jobs\\ingest_gus_dbw.py --loop", "python -m jobs.gus_dbw_refresh", None])
def test_refused_while_the_program_of_the_store_runs(env, monkeypatch, line):
    env.list(AREA)
    monkeypatch.setattr(T, "command_lines", lambda: [(1, "python x.py"), (2, line)])
    assert env.run("--apply") == 2 and env.asked == [] and env.read(AREA) == MINE
    assert env.run() == 0                                                        # the dry run reads only
    if line:
        env.list(CBS)
        assert env.run("--apply") == 0                                           # another store's program


@pytest.mark.parametrize("name", T.LOCKS)
def test_refused_beside_a_writer_lock(env, name):
    env.list(CBS)
    open(os.path.join(env.t, "econ", "logs", name), "w").close()
    assert env.run("--apply") == 2 and env.read(CBS) == MINE


def test_the_running_programs_are_really_seen():
    import subprocess
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "jobs.ingest_cbs_nl"])
    try:
        assert any(pid == p.pid and "jobs.ingest_cbs_nl" in (line or "") for pid, line in T.command_lines())
    finally:
        p.kill()
        p.wait()


# ---- the list ----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("kw", [
    {"store": "clean_full/eurostat"}, {"store": "cbs_nl"}, {"store": "other/cbs_nl"}, {"name": "../x"}, {"name": "a//b"},
    {"name": "C:x"}, {"reason": ""}, {"signed_by": ""}, {"signed_utc": "2026-12-01T00:00:00"},
    {"signed_utc": "2999-01-01T00:00:00Z"}, {"local_md5": "x"}, {"r2_etag": ""}, {"local_size": "1.5"}])
def test_a_list_with_one_wrong_row_is_refused_whole(env, kw):
    env.list(AREA, env.row(CBS, **kw))
    assert env.run("--apply") == 2 and env.read(AREA) == MINE and env.asked == []


def test_the_list_is_the_signed_one(env):
    env.list(CBS)
    with open(env.lst, "a") as f:
        f.write("\t".join(str(v) for v in env.row(AREA).values()) + "\n")
    assert env.run("--apply") == 2 and env.read(AREA) == env.read(CBS) == MINE
    env.list(CBS, env.row(CBS, name="37230NED"))
    assert env.run() == 2
    env.list()
    assert env.run() == 2
    env.sha = ""
    assert env.run() == 2


@pytest.mark.parametrize("place", ["econ/data/clean_full", "econ/data/clean_full/gus_dbw/w", "econ/data", "econ/data/_replaced"])
def test_the_waiting_place(env, place):
    env.list(AREA)
    assert env.run(waiting=str(env.t / place)) == 2                              # gus_dbw: also not below data/
    env.list(CBS)
    ok = place == "econ/data/_replaced"
    assert env.run("--apply", waiting=str(env.t / place)) == (0 if ok else 2)
    if ok:
        env.waiting = str(env.t / place)
        env.is_whole(CBS)


# ---- gus_dbw -------------------------------------------------------------------------------------------------------------

def test_a_part_file_and_a_refused_version_of_R2_are_not_taken(env, capsys):
    part = "clean_full/gus_dbw/parts/a.parquet"
    env.pair(part)
    env.list(part)
    assert env.run() == 2
    bad = "clean_full/gus_dbw/area_900.parquet"
    env.pair(bad)
    env.refuse(("area_900", hashlib.md5(CLOUD).hexdigest()))
    env.list(bad)
    assert env.run("--apply") == 1 and env.read(bad) == MINE and "a signed list refuses" in env.why(bad)
    assert K.read_json(os.path.join(env.out, "apply.json"))["refused_versions"] == [
        f"{bad} {hashlib.md5(CLOUD).hexdigest()}"]
    assert "refuses: 1: gus_dbw/area_900" in capsys.readouterr().out
    env.refuse(("area_900", "0" * 32), ("area_901", hashlib.md5(CLOUD).hexdigest()))         # another version, another file
    assert env.run("--apply") == 0


def test_gus_dbw_needs_the_signed_and_pinned_list_of_refused_versions(env, capsys):
    env.list(AREA)
    env.refuse(("area_900", "0" * 32), signed_by="")
    assert env.run("--apply") == 2 and "not signed" in capsys.readouterr().out
    env.refuse()
    assert env.run("--apply") == 2 and "is empty" in capsys.readouterr().out
    env.refuse(("area_900", "0" * 32))
    env.bad_sha = "0" * 64
    assert env.run("--apply") == 2 and "not the pinned file" in capsys.readouterr().out
    env.bad_sha = ""
    assert env.run("--apply") == 2 and "needs --refused-versions" in capsys.readouterr().out
    assert env.read(AREA) == MINE
    env.list(CBS)                                                                # another store does not need it
    assert env.run("--apply") == 0


@pytest.mark.parametrize("line,ok", [
    ({"area": 3, "utc": "NOW"}, False), ({"area": "3", "utc": "OLD"}, True), ({"area": 4, "utc": "NOW"}, True),
    ({"area": 3}, False), ("{", False)])
def test_an_area_with_a_young_clearance_line_is_refused(env, line, ok):
    now = dt.datetime.now(dt.timezone.utc)
    s = (line if isinstance(line, str) else json.dumps(line)).replace("NOW", now.isoformat()).replace(
        "OLD", (now - dt.timedelta(days=15)).isoformat())
    with open(env.p("clean_full/gus_dbw/_guard_clearances.jsonl"), "w") as f:
        f.write(s + "\n")
    env.list(AREA)
    assert env.run("--apply") == (0 if ok else 1) and env.read(AREA) == (CLOUD if ok else MINE)
    assert ("3" in env.state()) is not ok


def test_a_state_file_that_cannot_be_read_stops_the_area(env):
    with open(env.p("clean_full/gus_dbw/_refresh_state.json"), "w") as f:
        f.write("{")
    env.list(AREA)
    assert env.run("--apply") == 1 and env.read(AREA) == MINE


def test_the_program_reads_the_state_that_is_left(env):
    from jobs import gus_dbw_refresh as R
    env.list(AREA)
    d = os.path.dirname(env.p(AREA))
    assert env.run("--apply") == 0
    now = dt.datetime(2026, 12, 13)
    assert R.area_due(3, R.load_state(d), now) and not R.area_due(7, R.load_state(d), now)


def test_an_area_that_owes_a_publish_is_named(env, capsys):
    with open(env.p("clean_full/gus_dbw/_publish_owed.jsonl"), "w") as f:
        f.write(json.dumps({"area": "3", "md5": "m"}) + "\n" + json.dumps({"area": "9", "md5": "m"}) + "\n")
    env.list(AREA)
    assert env.run("--apply") == 0 and "in the store now: 3\n" in capsys.readouterr().out


def test_the_named_program_must_be_in_the_checkout(env, monkeypatch, tmp_path):
    monkeypatch.undo()
    for bad in (None, "", "HEAD", "--all", "0" * 40):
        with pytest.raises(K.Refused):
            T.program_fixed(os.path.join(ROOT, "data"), bad)
    import subprocess
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    T.program_fixed(os.path.join(ROOT, "data"), head)


def test_a_run_for_gus_dbw_asks_for_the_named_program_before_it_writes(env, monkeypatch):
    asked = []

    def fixed(data, commit):
        asked.append((data, commit))
        raise K.Refused("the checkout does not hold --program-commit")
    monkeypatch.setattr(T, "program_fixed", fixed)
    env.list(AREA)
    assert env.run("--apply") == 2 and asked == [(env.data, "abcdef1")] and env.read(AREA) == MINE
    env.list(CBS)
    assert env.run("--apply") == 0 and len(asked) == 1


def test_a_file_that_the_date_tool_changed_gives_way_to_the_original(env, monkeypatch):
    key = "clean_full/unctad_ciocgeaia/unctad_ciocgeaia.parquet"
    env.pair(key)
    kept = env.p(key) + ".prestamp"
    with open(kept, "wb") as f:
        f.write(CLOUD)
    env.list(key)
    assert env.run("--apply", waiting=os.path.join(env.data, "_replaced")) == 2   # evidence never waits below data/
    monkeypatch.setattr(T, "command_lines", lambda: [(1, "python tools/restamp_period_end.py --all-start --apply")])
    assert env.run("--apply") == 2 and env.read(key) == MINE
    monkeypatch.setattr(T, "command_lines", lambda: [])
    assert env.run("--apply") == 0
    env.is_whole(key)
    with open(kept, "rb") as f:
        assert f.read() == CLOUD                                                  # the file beside it stays


def test_the_crawlers_folder_must_be_prepared_already(env):
    w = os.path.join(env.data, "_waiting")
    env.list(CBS)
    for argv in ((), ("--apply",)):
        assert env.run(*argv, waiting=w) == 2 and not os.path.exists(w)
    os.makedirs(os.path.join(w, "cbs_nl"))
    assert env.run("--apply", waiting=w) == 2 and os.listdir(os.path.join(w, "cbs_nl")) == [] and env.read(CBS) == MINE
    with open(os.path.join(w, "cbs_nl", "_prepared.json"), "w") as f:
        f.write("{}")
    assert env.run("--apply", waiting=w) == 0 and env.read(CBS) == CLOUD


@pytest.mark.parametrize("bad", [{"store": "clean_full/boe"}, {"store": "gus_dbw"}, {"name": "area_7.parquet"},
                                 {"r2_etag": "A" * 32}, {"r2_etag": '"' + "a" * 32 + '"'}, {"r2_etag": "a" * 31}])
def test_a_refused_version_that_can_never_fit_is_no_protection(env, bad):
    env.list(AREA)
    env.refuse(("area_7", "a" * 32), **bad)
    assert env.run() == 2
    env.refuse(("area_7", "a" * 32 + "-3"))
    assert env.run() == 0


def test_the_receipt_names_a_download_that_stays_in_the_store(env, monkeypatch, capsys):
    env.list(CBS)
    monkeypatch.setattr(T.Job, "set_aside", lambda *a: "no")
    assert env.run("--apply") == 1 and env.read(CBS) == MINE
    assert K.read_json(os.path.join(env.out, "apply.json"))["unfinished_downloads"] == [CBS + T.NEW]
    assert "UNFINISHED DOWNLOAD" in capsys.readouterr().out


# ---- the run ---------------------------------------------------------------------------------------------------------------

def test_refused_after_the_flag(env, monkeypatch, tmp_path):
    env.list(CBS)
    flag = tmp_path / "CUTOVER"
    flag.write_text("")
    monkeypatch.setattr(cutover, "FLAG_PATH", str(flag))
    with pytest.raises(cutover.CutoverRefused):
        env.run()


def test_two_runs_at_the_same_time_and_no_room(env, monkeypatch):
    env.list(CBS)
    f = T.one_at_a_time(K.out_dir(env.out))
    assert env.run() == 2
    f.close()
    assert env.run() == 0
    monkeypatch.setattr(T, "SPARE", 2**60)
    assert env.run("--apply") == 2 and env.read(CBS) == MINE


# --- a process that has ended but is still in the list

@pytest.mark.skipif(os.name != "nt", reason="the exit code of a handle is a Windows matter")
@pytest.mark.parametrize("code,is_ended", [(None, False), (143, True), (0, True), (259, False)])
def test_windows_says_if_a_process_has_ended(code, is_ended):
    """The open handle of Popen keeps the ended process, so that Windows can still be asked about its number."""
    p = subprocess.Popen([sys.executable, "-I", "-c", "import sys; sys.exit(int(sys.stdin.read()))"], stdin=subprocess.PIPE, text=True)
    try:
        if code is not None:
            p.communicate(str(code))
        assert T.ended(p.pid) is is_ended
    finally:
        p.kill()
        p.wait()


def test_a_process_that_cannot_be_asked_counts_as_running():
    assert T.ended(3) is False                                            # no process of Windows has this number, on another system: always False


LINE = "python -c 'a test' updater.db"


@pytest.mark.parametrize("line,gone,ok,why", [
    (LINE, False, (), "runs (process 700)"), (LINE, True, (), "--ended-ok 700"), (LINE, True, (701,), "--ended-ok 700"), (LINE, True, (700,), None),
    (LINE, False, (700,), "runs (process 700)"), (None, True, (700,), "cannot be read"), ("python x.py", True, (), None), ("python x.py", False, (), None)])
def test_an_ended_process_passes_only_when_a_person_names_it(tmp_path, monkeypatch, line, gone, ok, why):
    monkeypatch.setattr(T, "command_lines", lambda: [(700, line), (701, "python y.py")])
    monkeypatch.setattr(T, "ended", lambda pid: gone)
    got = T.writer("unctad_ciocgeaia", str(tmp_path / "data"), ok)
    assert got is None if why is None else why in got
    if line == LINE and why:
        assert repr(LINE) in got and ("may still be open" in got) is gone, "the person sees the command line"


def test_a_writer_beside_a_named_process_is_still_seen(tmp_path, monkeypatch):
    monkeypatch.setattr(T, "command_lines", lambda: [(700, "python -m updater.run"), (701, "python -m updater.run")])
    monkeypatch.setattr(T, "ended", lambda pid: pid == 700)
    assert "(process 701)" in T.writer("unctad_ciocgeaia", str(tmp_path / "data"), (700,))


def test_the_preview_says_what_the_apply_would_say(env, monkeypatch, capsys):
    env.list(CBS)
    monkeypatch.setattr(T, "command_lines", lambda: [(700, LINE)])
    monkeypatch.setattr(T, "ended", lambda pid: True)
    assert env.run() == 0
    r = json.loads(open(os.path.join(env.out, "plan.json"), encoding="utf-8").read())
    assert r["ended_ok"] == [] and "(process 700)" in r["apply_would_be_refused"][0]
    assert env.run("--apply") == 2 and env.read(CBS) == MINE
    a, b = (x for x in capsys.readouterr().out.splitlines() if "REFUSED: " in x)
    assert a == "NOW --apply WOULD BE " + b and "--ended-ok 700" in a
    for mode, more in (("plan", ()), ("apply", ("--apply",))):
        assert env.run("--ended-ok", "700", "--ended-ok", "9", *more) == 0
        r = json.loads(open(os.path.join(env.out, mode + ".json"), encoding="utf-8").read())
        assert r["ended_ok"] == [9, 700] and r["apply_would_be_refused"] == []
    assert env.read(CBS) == CLOUD


def test_the_named_process_is_asked_again_before_the_replace(env, monkeypatch):
    """The number can go to a new process, or another ended process can come, while the files are read."""
    env.list(CBS)
    monkeypatch.setattr(T, "command_lines", lambda: [(700, LINE)])
    state = {"ended": True}
    monkeypatch.setattr(T, "ended", lambda pid: state["ended"])
    real = T.Job.fetch
    monkeypatch.setattr(T.Job, "fetch", lambda self, r, new: state.update(ended=False) or real(self, r, new))
    assert env.run("--apply", "--ended-ok", "700") == 1 and env.read(CBS) == MINE and "runs (process 700)" in env.why(CBS)


@pytest.mark.parametrize("have, want", [(0, 10), (10, 10), (15, 15)])
def test_a_process_that_is_lower_already_stays_there(monkeypatch, have, want):
    """On Linux without root the system refuses to raise a priority: a process at 15 that asked for 10 stopped the tool."""
    class Proc:
        now = have

        def nice(self, value=None):
            if value is None:
                return Proc.now
            if value < Proc.now:
                raise PermissionError(13, "Permission denied")
            Proc.now = value
    monkeypatch.setattr(K, "os", types.SimpleNamespace(name="posix"))
    monkeypatch.setitem(sys.modules, "psutil", types.SimpleNamespace(Process=Proc))
    assert K.below_normal() == f"nice {want}" and Proc.now == want


# ---- a process of another account: it shows no command line (a made list, never the processes of this computer) ---------------

BORN = dt.datetime(2026, 12, 24, 10, 0, 0, tzinfo=dt.timezone.utc).timestamp() + 0.4
SERVICE = (4321, "2026-12-24T10:00:00Z")


class Proc:
    """One line of the made list. line: its command line, or an error to raise. name None: Windows does not even give the name."""

    def __init__(self, pid, name, line, born=BORN, up=900):
        self.pid, self._name, self._line, self._born, self._up, self.info = pid, name, line, born, up, {"pid": pid, "name": name}

    def _give(self, x):
        import psutil
        if x is None or x is psutil.AccessDenied:
            raise psutil.AccessDenied(self.pid)
        if x is psutil.NoSuchProcess:
            raise psutil.NoSuchProcess(self.pid)
        return x

    def name(self):
        return self._give(self._name)

    def cmdline(self):
        return self._give(self._line)

    def create_time(self):
        return self._give(self._born)

    def ppid(self):
        return self._give(self._up)


@pytest.fixture
def made(monkeypatch):
    import psutil

    def table(*rows):
        by = {r.pid: r for r in (*rows, Proc(900, "svchost.exe", None))}

        def one(pid=None):
            if pid not in by:
                raise psutil.NoSuchProcess(pid)
            return by[pid]
        monkeypatch.setattr(psutil, "process_iter", lambda *a, **k: iter(list(by.values())))
        monkeypatch.setattr(psutil, "Process", one)
        return by
    return table


def test_only_a_process_that_can_be_a_writer_and_shows_nothing_is_unread(made):
    import psutil
    made(Proc(4, "System", None), Proc(5, "MsMpEng.exe", None), Proc(6, "python.exe", ["python", "x.py"]), Proc(7, "Python3.14", None),
         Proc(8, None, None), Proc(9, "pythonw.exe", []), Proc(10, "py.exe", psutil.NoSuchProcess), Proc(11, None, ["seen"]),
         Proc(os.getpid(), "python.exe", ["me"]))
    assert T.command_lines() == [(6, "python x.py"), (7, None), (8, None), (9, None), (11, None)]


def test_what_the_kernel_started_with_no_name_is_not_asked_and_nothing_else_passes(made, monkeypatch):
    """"Secure System" of Windows has no name for psutil and no command line for anybody (seen on 2026-12-25): the tools could never run."""
    monkeypatch.setattr(T, "KERNEL", 4)
    made(Proc(1208, None, None, up=4), Proc(1209, None, None, up=5), Proc(1210, None, None, up=None), Proc(1211, "python.exe", None, up=4))
    assert T.command_lines() == [(1209, None), (1210, None), (1211, None)]


def test_a_service_that_is_no_python_never_stops_the_tool(made, tmp_path):
    made(Proc(4, "System", None), Proc(5, "MsMpEng.exe", None), Proc(6, "node.exe", None))
    assert T.writer("cbs_nl", str(tmp_path / "data")) is None


def test_a_python_service_is_named_and_passes_only_with_its_number_and_its_start(made, tmp_path):
    made(Proc(4321, "python.exe", None))
    d = str(tmp_path / "data")
    why = T.writer("cbs_nl", d)
    for part in ("process 4321", "python.exe", "started 2026-12-24T10:00:00Z", "parent 900 svchost.exe", "--not-a-writer 4321@2026-12-24T10:00:00Z"):
        assert part in why, part
    assert T.writer("cbs_nl", d, [SERVICE]) is None
    for other in (4321, (4322, SERVICE[1]), (4321, "2026-12-24T10:00:01Z")):
        assert "cannot be read" in T.writer("cbs_nl", d, [other]), "the number went to another process, or nobody named the start"


def test_a_second_unread_process_and_a_readable_writer_are_still_seen(made, tmp_path):
    d = str(tmp_path / "data")
    made(Proc(4321, "python.exe", None), Proc(4400, "python.exe", None))
    assert "process 4400" in T.writer("cbs_nl", d, [SERVICE])
    made(Proc(4321, "python.exe", ["python", "-m", "jobs.ingest_cbs_nl"]))
    assert "a program of cbs_nl runs (process 4321)" in T.writer("cbs_nl", d, [SERVICE]), "it shows its line now, so the line counts"


def test_a_process_with_no_start_or_that_is_gone_cannot_be_named(made, tmp_path):
    made(Proc(4321, "python.exe", None, born=None))
    why = T.writer("cbs_nl", str(tmp_path / "data"), [SERVICE])
    assert "a time that cannot be read" in why and "--not-a-writer" not in why
    assert T.who(77)[0] is None


@pytest.mark.parametrize("bad", ["4321", "4321@", "@2026-12-24T10:00:00Z", "4321@2026-12-24", "x@2026-12-24T10:00:00Z"])
def test_the_name_of_a_process_is_whole(env, bad):
    env.list(CBS)
    with pytest.raises(SystemExit):
        env.run("--not-a-writer", bad)


def test_the_apply_with_a_named_service(env, monkeypatch, made):
    monkeypatch.undo()                                                    # the real command_lines and who, on the made list
    monkeypatch.setattr(cutover, "FLAG_PATH", str(env.t / "no" / "CUTOVER"))
    monkeypatch.setattr(T, "SPARE", 0)
    monkeypatch.setattr(K, "below_normal", lambda: "")
    import psutil
    p = Proc(4321, "python.exe", None)
    monkeypatch.setattr(psutil, "process_iter", lambda *a, **k: iter([p]))
    monkeypatch.setattr(psutil, "Process", lambda pid=None: p)
    env.list(CBS)
    assert env.run("--apply") == 2 and env.read(CBS) == MINE and env.asked == []
    assert env.run("--not-a-writer", "4321@2026-12-24T10:00:00Z", "--apply") == 0 and env.read(CBS) == CLOUD
    r = json.loads(open(os.path.join(env.out, "apply.json"), encoding="utf-8").read())
    assert r["not_a_writer"] == ["4321@2026-12-24T10:00:00Z"] and r["ended_ok"] == []
