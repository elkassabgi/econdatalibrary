"""tools/selfhost/service - the origin starts with Windows, without a log-on.

The supervisor, the router and swap.py are the real ones, in real processes on spare ports. The instances are
tests/_fake_origin.py on real catalogue copies; the sidecar is a stand-in. No task is registered here, and nothing
needs an administrator."""
import contextlib
import gzip
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SVC = os.path.join(ROOT, "tools", "selfhost", "service")
sys.path[:0] = [SVC, os.path.join(ROOT, "tools", "selfhost"), ROOT]
import _fake_service_parts as parts  # noqa: E402
import origin_service as osv  # noqa: E402
import swap  # noqa: E402
from test_selfhost_origin_copies import _catalogue  # noqa: E402
from test_selfhost_swap import _alive, _port  # noqa: E402

SECRET = "service-test-secret"
POWERSHELL = shutil.which("powershell") if os.name == "nt" else None
windows = pytest.mark.skipif(os.name != "nt", reason="Windows only")


def _until(what, seconds=60.0, every=0.1):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        got = what()
        if got:
            return got
        time.sleep(every)
    raise AssertionError(f"not true within {seconds} s")


def _write(path, obj):
    with open(path + ".t", "w") as fh:
        json.dump(obj, fh)
    swap._replace(path + ".t", path)


class Rig:
    """A root with two generations (real copies of one small catalogue), a package folder and a state folder."""

    def __init__(self, tmp, **over):
        self.tmp = str(tmp)
        self.root, self.pkg = os.path.join(self.tmp, "root"), os.path.join(self.tmp, "pkg")
        self.state_dir, self.work = os.path.join(self.tmp, "state"), os.path.join(self.root, "work")
        self.ports = {k: _port() for k in ("router", "sidecar", "blue", "green", "tunnel")}
        for d in (self.work, os.path.join(self.root, "tmp"), os.path.join(self.tmp, "blobs", "objects")):
            os.makedirs(d)
        open(os.path.join(self.tmp, "blobs", "index.db"), "w").write("x")
        self.worker = os.path.join(self.pkg, "api", "worker")
        os.makedirs(os.path.join(self.worker, "src"))
        open(os.path.join(self.worker, "src", "index.ts"), "w").write("// the worker\n")
        shutil.copy(os.path.join(ROOT, "api", "worker", "src", "denylist.ts"), os.path.join(self.worker, "src"))
        self.cat = os.path.join(self.tmp, "catalog.db")
        _catalogue(self.cat)
        self.recs = {}
        for n in ("blue", "green"):
            gen = os.path.join(self.work, f"gen-{n}-20260101T000000Z")
            swap.origin_copies.build(self.cat, os.path.join(gen, "copies"))
            ids = swap.samples(*(os.path.join(gen, "copies", f + ".sqlite") for f in ("primary", "climate")))
            swap.place(os.path.join(gen, "copies"), os.path.join(gen, "persist"), parts.SLOTS)
            shutil.copytree(self.worker, os.path.join(gen, "code", "api", "worker"))
            self.recs[n] = {"gen": gen, "port": self.ports[n], "instance": f"id-{n}", "pid": 1, "created": 1.0,
                            "state": "active", "check": {"sources": 3, "candidates": ids}}
        open(os.path.join(self.worker, ".dev.vars"), "w").write(f"ORIGIN_SECRET={SECRET}\n")
        self.save()
        self.active("blue")
        self.config = os.path.join(self.tmp, "service.json")
        cfg = {"root": self.root, "code": self.pkg, "state_dir": self.state_dir, "blobs": os.path.join(self.tmp, "blobs"),
               "python": sys.executable, "node": sys.executable, "router_port": self.ports["router"],
               "sidecar_port": self.ports["sidecar"], "tunnel_metrics_port": self.ports["tunnel"], "tick_s": 0.2,
               "check_every_s": 0.5, "start_timeout_s": 30, "http_timeout_s": 5, "drain_settle_s": 0.5, "disk_wait_s": 5}
        _write(self.config, {**cfg, **over})
        self.procs = []

    def save(self):
        _write(os.path.join(self.work, "instances.json"), self.recs)

    def active(self, name):
        _write(os.path.join(self.root, "router_state.json"),
               {"active": name, "targets": {n: f"http://127.0.0.1:{self.ports[n]}" for n in ("blue", "green")}})

    def mode(self, name, text):
        with open(os.path.join(self.recs[name]["gen"], "mode"), "w") as fh:
            fh.write(text)

    def spawn(self, argv, cwd=ROOT):
        with open(os.path.join(self.tmp, f"out{len(self.procs)}.txt"), "wb") as out:
            self.procs.append(subprocess.Popen(argv, cwd=cwd, stdout=out, stderr=subprocess.STDOUT))
        return self.procs[-1]

    def service(self):
        return self.spawn([sys.executable, "-B", parts.ME, "service", self.config])

    def session_instance(self, name):
        return self.spawn(parts.instance_command(self.recs[name]), self.worker)

    def status(self):
        try:
            with open(os.path.join(self.work, "service_status.json")) as fh:
                return json.load(fh)
        except (OSError, ValueError):
            return {}

    def wait(self, state, seconds=60.0):
        try:
            return _until(lambda: (lambda s: s if s.get("state") == state else None)(self.status()), seconds)
        except AssertionError:
            raise AssertionError(f"never {state}: {self.status()}\n{self.log()}") from None

    def log(self):
        try:
            return open(os.path.join(self.state_dir, "logs", "service.log")).read()
        except OSError:
            return "(no log)"

    def ask(self, path, secret=SECRET):
        return osv.get(self.ports["router"], path, 5, secret)

    def close(self):
        for p in self.procs:
            _kill_tree(p.pid)
            p.wait(timeout=20)


def _kill_tree(pid):
    import psutil
    with contextlib.suppress(psutil.Error):
        for c in [*psutil.Process(pid).children(recursive=True), psutil.Process(pid)]:
            with contextlib.suppress(psutil.Error):
                c.kill()


@pytest.fixture
def rig(tmp_path):
    made = []

    def make(**over):
        made.append(Rig(tmp_path, **over))
        return made[-1]
    yield make
    for r in made:
        r.close()


# ---- the whole program ---------------------------------------------------------------------------------------
def test_up_serves_through_the_router_and_records_its_pid(rig):
    r = rig()
    r.service()
    s = r.wait("UP")
    assert s["checked"]["sources"] == 3 and s["checked"]["climate"].startswith("noaa:") and s["checked"]["primary"]
    assert s["active"] == "blue" and set(s["children"]) == {"sidecar", "router", "blue"} and s["attention"] == []
    status, headers, body = r.ask("/v1/series/" + s["checked"]["primary"] + ".csv")
    assert status == 200 and b"1.5" in body and headers["x-econ-instance"] == "id-blue"
    assert r.ask("/v1/sources", secret=None)[0] == 403
    rec = _until(lambda: (lambda x: x if x["pid"] != 1 else None)(swap.load_instances(r.work)["blue"]))
    assert rec["pid"] == s["children"]["blue"] and rec["started_by"] == "origin_service"
    assert abs(swap.created(rec["pid"]) - rec["created"]) < 1.0      # what swap.stop compares before it stops anything
    assert osv.cmd_status(osv.load_config(r.config)) == 0


@pytest.mark.parametrize("mode,why", [
    ("empty", "holds no value"), ("die", ""), ("nolist", "/v1/withheld answered 500"),
    ("fewer", "1 sources, fewer than 3"), ("noclimate", "climate sample")])
def test_the_router_never_opens_for_an_instance_that_does_not_pass(rig, mode, why):
    r = rig(fail_limit=2, cooldown_s=600)
    r.mode("blue", mode)
    r.service()
    seen = []

    def cooled():
        seen.append(osv.listening(r.ports["router"]))
        return "failure 2 of 2" in r.log()
    _until(cooled, 120)
    assert seen and not any(seen)
    assert why in r.log()
    s = r.wait("WAITING")
    assert s["cooldowns_24h"] == 1 and not s["children"]


def test_a_withheld_sample_is_passed_over(rig):
    r = rig()
    r.mode("blue", "withheld")
    r.service()
    first = r.recs["blue"]["check"]["candidates"]["primary"][0][0]
    assert r.wait("UP")["checked"]["primary"] != first
    r.mode("blue", "")                                   # back off the list: UP stays
    time.sleep(2)
    assert r.status()["state"] == "UP"


def test_an_open_door_is_a_hold_at_once_and_it_stays(rig):
    r = rig()
    p = r.service()
    r.wait("UP")
    r.mode("blue", "open")
    s = r.wait("HOLD")
    assert not s["children"] and not osv.listening(r.ports["router"]) and s["attention"]
    hold = os.path.join(r.root, "HOLD")
    assert "WITHOUT the secret" in open(hold).read()
    _kill_tree(p.pid)
    p.wait()
    r.mode("blue", "")
    r.service()                                          # a restart
    time.sleep(3)
    assert os.path.exists(hold) and not osv.listening(r.ports["router"])
    os.remove(hold)                                      # the person's decision
    r.wait("UP")


def test_a_dead_instance_comes_back(rig):
    r = rig()
    r.service()
    first = r.wait("UP")["children"]["blue"]
    _kill_tree(first)
    _until(lambda: r.status().get("state") == "UP" and r.status()["children"].get("blue") not in (None, first))
    assert r.ask("/v1/sources")[0] == 200


@pytest.mark.parametrize("mode", ["empty", "hang", "noclimate"])
def test_a_fault_behind_living_processes_is_found(rig, mode):
    r = rig(fail_limit=2, cooldown_s=600, http_timeout_s=2)
    r.service()
    r.wait("UP")
    r.mode("blue", mode)
    _until(lambda: "3 checks in a row failed" in r.log())
    r.wait("WAITING")
    assert not osv.listening(r.ports["router"])


def test_the_check_goes_on_while_something_is_waited_for(rig):
    """The state file cannot be read, the router stays open - and bad data must still close it."""
    r = rig(cooldown_s=600, fail_limit=1)
    r.service()
    r.wait("UP")
    _write(os.path.join(r.work, "instances.json"), "broken")
    r.mode("blue", "empty")
    _until(lambda: "3 checks in a row failed" in r.log())    # written when all programs are stopped, the router first
    assert not osv.listening(r.ports["router"])


def test_waiting_for_long_asks_for_attention(rig):
    r = rig(attention_after_s=2)
    os.remove(os.path.join(r.tmp, "blobs", "index.db"))
    r.service()
    s = _until(lambda: (lambda x: x if x.get("attention") else None)(r.status()))
    assert s["state"] == "WAITING" and "index.db" in s["attention"][0]
    assert osv.cmd_status(osv.load_config(r.config)) == 1


def test_stop_file_parks_and_its_removal_starts_again(rig):
    r = rig()
    r.service()
    r.wait("UP")
    stop = os.path.join(r.root, "STOP")
    open(stop, "w").close()
    assert not r.wait("STOP")["children"]
    assert not osv.listening(r.ports["router"]) and not osv.listening(r.ports["blue"])
    os.remove(stop)
    r.wait("UP")


def test_a_second_copy_leaves_and_starts_nothing(rig):
    r = rig()
    r.service()
    kids = r.wait("UP")["children"]
    assert r.service().wait(timeout=30) == 0
    assert r.status()["children"] == kids


@windows
def test_the_end_of_the_supervisor_ends_every_program(rig):
    r = rig()
    p = r.service()
    pids = list(r.wait("UP")["children"].values())
    pids.append(int(open(os.path.join(r.recs["blue"]["gen"], "grandchild.pid")).read()))
    assert all(_alive(x) for x in pids)
    p.kill()
    _until(lambda: not any(_alive(x) for x in pids), 15)


def test_a_foreign_program_on_a_port_is_waited_for_and_not_touched(rig):
    r = rig()
    other = r.spawn([sys.executable, "-B", parts.ME, "sidecar", str(r.ports["router"])])
    _until(lambda: osv.listening(r.ports["router"]))
    r.service()
    assert "did not start" in r.wait("WAITING")["why"]
    assert other.poll() is None
    other.kill()
    other.wait()
    r.wait("UP")


# ---- with swap.py --------------------------------------------------------------------------------------------
def _freeze(worker_dir, dest):
    shutil.copytree(worker_dir, os.path.join(dest, "api", "worker"))
    return os.path.join(dest, "api", "worker"), "test-sha"


def _real_swap(r, **kw):
    return swap.swap(**{**dict(catalogue=r.cat, state_path=os.path.join(r.root, "router_state.json"),
                               router_url=f"http://127.0.0.1:{r.ports['router']}", work=r.work, worker_dir=r.worker,
                               freeze=_freeze, slots=parts.SLOTS, health_timeout=30, drain_timeout=20, space_check=False,
                               log=lambda *_: None, service=True), **kw})


def test_swap_with_the_service_two_times(rig):
    r = rig()
    r.service()
    blue = r.wait("UP")["children"]["blue"]
    failures = []

    def ask():
        while not done.is_set():
            with contextlib.suppress(OSError):
                got = r.ask("/v1/sources")[0]
                if got != 200:
                    failures.append(got)
            time.sleep(0.05)
    done = threading.Event()
    t = threading.Thread(target=ask)
    t.start()
    try:
        out = _real_swap(r)
        assert out["active"] == "green" and out["old_stopped"] and "stop_with" not in out
        assert not _alive(blue)
        s = _until(lambda: (lambda x: x if x.get("active") == "green" and x["state"] == "UP" else None)(r.status()))
        assert s["children"]["green"] == swap.load_instances(r.work)["green"]["pid"] and not s["started_by_a_session"]
        out = _real_swap(r)                              # and back again, over the retired one
        assert out["active"] == "blue" and out["old_stopped"]
    finally:
        done.set()
        t.join()
    assert failures == [], "no request failed during two swaps"
    _until(lambda: r.status().get("active") == "blue" and r.status()["state"] == "UP")
    assert "failure" not in r.log()


def test_the_rollback_is_a_flip(rig):
    r = rig()
    r.service()
    r.wait("UP")
    swap.router.flip(os.path.join(r.root, "router_state.json"), "green")
    _until(lambda: r.status().get("active") == "green" and r.status()["state"] == "UP")
    assert r.ask("/v1/sources")[1]["x-econ-instance"] == "id-green"
    _until(lambda: "blue" not in r.status()["children"])


def _checkout(r, name="checkout"):
    """A second worker folder: the checkout that a swap runs from, when it is not equal to the installed package."""
    d = os.path.join(r.tmp, name, "api", "worker")
    shutil.copytree(r.worker, d)
    return d


def _serves(r, name, instance):
    _until(lambda: r.status().get("active") == name and r.status()["state"] == "UP")
    got = r.ask("/v1/sources")
    assert got[0] == 200 and got[1]["x-econ-instance"] == instance


def test_a_worker_change_then_an_install_a_swap_and_a_flip_back_keep_the_site_up(rig):
    """Both generations were made with the old worker. The new package must serve them, take a swap and go back."""
    r = rig()
    p = r.service()
    r.wait("UP")
    old = _checkout(r, "old")
    _kill_tree(p.pid)                                    # the install: the service ends, the package changes
    p.wait()
    os.remove(os.path.join(r.work, "service_status.json"))
    open(os.path.join(r.worker, "src", "index.ts"), "a").write("// a newer worker\n")
    r.service()
    r.wait("UP")
    _serves(r, "blue", "id-blue")
    out = _real_swap(r)                                  # a new generation, made with the new worker
    assert out["active"] == "green" and out["old_stopped"]
    _serves(r, "green", swap.load_instances(r.work)["green"]["instance"])
    swap.router.flip(os.path.join(r.root, "router_state.json"), "blue")
    _serves(r, "blue", "id-blue")                        # back, across the change
    _until(lambda: "green" not in r.status()["children"] and not osv.listening(r.ports["green"]))
    out = _real_swap(r, worker_dir=old)                  # and a checkout with another worker than the package
    assert out["active"] == "green"
    _serves(r, "green", swap.load_instances(r.work)["green"]["instance"])
    assert "failure" not in r.log() and not os.path.exists(os.path.join(r.root, "HOLD"))


@pytest.mark.parametrize("old,new", [
    ('new Set([\n', 'new Set([\n  "zz_planted",\n'), ('  worldbank: [', '  worldbank: ["ZZ.PLANTED", ')])
def test_a_package_that_lacks_a_blocked_id_refuses_the_swap_before_the_build(rig, old, new):
    r = rig()
    r.service()
    kids = r.wait("UP")["children"]
    there = _checkout(r)
    path = os.path.join(there, "src", "denylist.ts")
    src = open(path, encoding="utf-8").read()
    assert src.count(old) == 1
    open(path, "w", encoding="utf-8").write(src.replace(old, new))
    before = sorted(f for f in os.listdir(r.work) if f.startswith("gen-"))
    with pytest.raises(swap.SwapRefused, match=r"lacks 1 id") as e:
        _real_swap(r, worker_dir=there, freeze=lambda *_: pytest.fail("it was built"))
    assert "lanted" not in str(e.value) and "PLANTED" not in str(e.value)
    assert sorted(f for f in os.listdir(r.work) if f.startswith("gen-")) == before
    assert not os.path.exists(os.path.join(r.work, "service_request.json"))
    assert r.wait("UP")["children"] == kids
    shutil.copy(path, os.path.join(r.worker, "src"))     # the package has it now, the checkout may lack it
    swap.package_covers({"code": r.pkg}, there)
    open(path, "w", encoding="utf-8").write(src)
    swap.package_covers({"code": r.pkg}, there)


def test_a_block_list_that_cannot_be_read_is_not_an_empty_one(rig):
    r = rig()
    path = os.path.join(r.worker, "src", "denylist.ts")
    good = open(path, encoding="utf-8").read()
    there = _checkout(r)
    for bad in ("", "export const X = 1;\n", good.replace("SERIES_CARVEOUTS", "OTHER"), None):
        if bad is None:
            os.remove(path)
        else:
            open(path, "w", encoding="utf-8").write(bad)
        with pytest.raises(swap.SwapRefused, match="block list"):
            swap.package_covers({"code": r.pkg}, there)
    with pytest.raises(swap.SwapRefused, match="does not name"):
        swap.package_covers({}, there)


def test_the_age_of_the_installed_program(tmp_path):
    repo = str(tmp_path)
    when = {"n": 0}

    def commit(path, text):
        when["n"] += 1
        full = os.path.join(repo, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        open(full, "w").write(text)
        at = f"2026-01-{when['n']:02d}T00:00:00Z"
        env = {**os.environ, "GIT_COMMITTER_DATE": at, "GIT_AUTHOR_DATE": at}
        for args in (["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@example.org", "commit", "-qm", "x"]):
            subprocess.run(["git", *args], cwd=repo, check=True, env=env)
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True,
                              check=True).stdout.strip()
    subprocess.run(["git", "init", "-q", repo], check=True)
    package = commit("api/worker/src/a.ts", "one")
    commit("api/worker/test/a.test.ts", "x")
    commit("api/worker/README.md", "x")
    commit("connectors/x.py", "x")
    assert swap.program_behind_since(repo, package) is None
    commit("tools/selfhost/router.py", "x")              # 5 January
    commit("api/worker/src/a.ts", "two")
    assert swap.program_behind_since(os.path.join(repo, "api", "worker"), package) == "2026-01-05T00:00:00Z"
    commit("api/worker/src/a.ts", "one")
    subprocess.run(["git", "rm", "-q", "tools/selfhost/router.py"], cwd=repo, check=True)
    commit("connectors/x.py", "y")
    assert swap.program_behind_since(repo, package) is None, "changed and changed back: the same program"
    with pytest.raises(subprocess.CalledProcessError):
        swap.program_behind_since(repo, "0" * 40)
    swap.note_program(repo, {"package_commit": "0" * 40}, repo)
    assert "CalledProcessError" in json.load(open(os.path.join(repo, "service_program.json")))["error"]


def test_an_old_program_asks_for_attention_after_14_days(rig):
    r = rig()
    _write(os.path.join(r.tmp, "PACKAGE.json"), {"commit": "abc"})
    s = _sup(r)
    s.state = "UP"
    s.beat()
    assert r.status()["package_commit"] == "abc" and r.status()["code"] == r.pkg

    def note(days, **more):
        _write(s.program_path, {"package": "abc", "behind_since": osv.utc(time.time() - days * 86400), **more})
        return s.attention()
    assert note(13.9) == [] and note(15, package="another") == []
    assert note(15) == ["the installed program is 15 days behind the checkout: install a new package"]
    assert "could not be compared" in note(0, error="CalledProcessError: git diff")[0]
    for junk in ([], {}, {"package": "abc", "behind_since": 5}, "x"):
        _write(s.program_path, junk)
        assert s.attention() == []


def test_two_bad_checks_and_one_good_one_again_and_again_ask_for_attention(rig, monkeypatch):
    r = rig()
    s = _sup(r)
    turn = {"n": 0}

    def check():
        turn["n"] += 1
        if turn["n"] % 3:
            raise osv.Failed("planted")
        s.bad_checks = 0
    monkeypatch.setattr(s, "check", check)
    for _ in range(18):
        s.last_check = -1e9
        if s.scheduled_check():
            s.set_state("UP")
        if turn["n"] == 15:
            assert s.attention() == []
    assert s.attention() == ["12 bad checks in 24 hours"] and s.state == "UP"
    assert s.memory["failures"] == [], "no failure was counted: only the day's number shows it"
    assert _sup(r).attention() == ["12 bad checks in 24 hours"], "it survives a restart of the program"


def test_a_refused_swap_leaves_nothing_behind(rig):
    r = rig()
    r.service()
    kids = r.wait("UP")["children"]

    def bad_freeze(worker_dir, dest):                    # the service starts it; the swap's own check refuses it
        with open(os.path.join(os.path.dirname(dest), "mode"), "w") as fh:
            fh.write("noclimate")
        return _freeze(worker_dir, dest)
    with pytest.raises(swap.SwapRefused, match="climate sample"):
        _real_swap(r, freeze=bad_freeze)
    assert not any(d.startswith("gen-green-2026") and "20260101T" not in d for d in os.listdir(r.work))
    assert not os.path.exists(os.path.join(r.work, "service_request.json"))
    _until(lambda: r.status().get("state") == "UP" and r.status()["children"] == kids)
    assert "failure" not in r.log()


def test_a_swap_asks_the_service_only_when_it_is_up(rig):
    r = rig()
    router = r.spawn([sys.executable, "-B", os.path.join(ROOT, "tools", "selfhost", "router.py"), "--state",
                      os.path.join(r.root, "router_state.json"), "--port", str(r.ports["router"])])
    _until(lambda: osv.listening(r.ports["router"]))
    with pytest.raises(swap.SwapRefused, match="no readable status"):
        _real_swap(r)
    _write(os.path.join(r.work, "service_status.json"), {"utc": "2026-01-01T00:00:00Z", "state": "UP"})
    with pytest.raises(swap.SwapRefused, match="s ago"):
        _real_swap(r)
    assert router.poll() is None


def test_a_swap_without_the_service_is_refused_while_the_service_runs(rig):
    r = rig()
    p = r.service()
    kids = r.wait("UP")["children"]
    before = sorted(d for d in os.listdir(r.work) if d.startswith("gen-"))
    with pytest.raises(swap.SwapRefused, match="use --service"):
        _real_swap(r, service=False, freeze=lambda *_: pytest.fail("it was built"))
    assert sorted(d for d in os.listdir(r.work) if d.startswith("gen-")) == before
    assert r.status()["children"] == kids
    _kill_tree(p.pid)
    p.wait()
    path = os.path.join(r.work, "service_status.json")
    for state in ("UP", "DEGRADED", "HOLD"):             # each state: the service is there
        _write(path, {"utc": osv.utc(time.time()), "state": state})
        with pytest.raises(swap.SwapRefused, match="use --service"):
            swap.no_service_runs(r.work)
    os.utime(path, (time.time() - 301,) * 2)
    swap.no_service_runs(r.work)                         # an old status: the service is gone
    os.remove(path)
    swap.no_service_runs(r.work)                         # and before the first install


def test_an_instance_of_a_session_is_served_then_replaced(rig):
    """A session started green and flipped. Its process ends (a log-off): the service starts green itself."""
    r = rig()
    r.service()
    blue = r.wait("UP")["children"]["blue"]
    green = r.session_instance("green")
    _until(lambda: osv.listening(r.ports["green"]))
    r.active("green")
    _until(lambda: not _alive(blue))
    s = _until(lambda: (lambda x: x if x.get("active") == "green" and x["state"] == "UP" else None)(r.status()))
    assert "green" not in s["children"] and s["started_by_a_session"] and green.poll() is None
    _kill_tree(green.pid)
    green.wait()
    _until(lambda: r.status()["children"].get("green") and r.status()["state"] == "UP")
    assert r.ask("/v1/sources")[1]["x-econ-instance"] == "id-green"


def test_an_instance_of_a_session_that_hangs_closes_the_router_and_is_named(rig):
    r = rig(http_timeout_s=1, attention_after_s=2)
    green = r.session_instance("green")
    _until(lambda: osv.listening(r.ports["green"]))
    r.active("green")
    r.service()
    r.wait("UP")
    r.mode("green", "hang")
    s = _until(lambda: (lambda x: x if any("another session" in a for a in x.get("attention") or []) else None)(r.status()))
    assert s["state"] == "WAITING" and not osv.listening(r.ports["router"]) and green.poll() is None
    assert not os.path.exists(os.path.join(r.root, "HOLD"))
    _kill_tree(green.pid)                                # what the text asks for
    green.wait()
    r.mode("green", "")
    r.wait("UP")


# ---- the parts -----------------------------------------------------------------------------------------------
def _sup(r):
    cfg = osv.load_config(r.config)
    os.makedirs(os.path.join(cfg["state_dir"], "logs"), exist_ok=True)
    return osv.Supervisor(cfg)


def test_too_many_cooldowns_is_a_hold_and_the_count_survives_a_restart_of_the_program(rig):
    r = rig(fail_limit=2, max_cooldowns=2)
    for cooldown in (1, 2, 3):
        for _ in range(2):
            assert not os.path.exists(os.path.join(r.root, "HOLD"))
            _sup(r).failed("planted")                    # a new object each time = a restart of the program
        if cooldown < 3:
            assert _sup(r).cooling() > 1700
    assert "more than 2 cooldowns" in open(os.path.join(r.root, "HOLD")).read()


def test_a_restart_of_the_computer_ends_a_cooldown_but_not_the_count_of_the_day(rig):
    r = rig(fail_limit=2)
    s = _sup(r)
    s.failed("a")
    s.failed("b")
    assert _sup(r).cooling() > 1700
    m = json.load(open(s.memory_path))
    m["boot"] -= 5000
    _write(s.memory_path, m)
    again = _sup(r)
    assert again.cooling() <= 0 and len(again.memory["day"]) == 2


def test_a_slow_flap_asks_for_attention_and_does_not_stop(rig):
    """One failure each 8 minutes never fills the 30-minute window."""
    r = rig()
    s = _sup(r)
    now = time.time()
    s.memory["day"] = [now - 480 * i for i in range(1, 12)]
    s.state = "UP"
    assert s.attention() == []
    s.failed("one more")
    assert s.attention() == ["12 failures in 24 hours"]
    assert not os.path.exists(os.path.join(r.root, "HOLD")) and s.memory["cooldowns"] == []


def test_the_pause_grows_and_old_or_future_failures_do_not_count(rig):
    s = _sup(rig(tick_s=5))
    now = time.time()
    s.memory["failures"] = [now - 4000, now + 9000]
    assert s.cooling() <= 0
    waits = []
    for n in range(1, 5):
        s.memory["failures"] = [time.time()] * n
        waits.append(round(s.cooling()))
    assert waits == [5, 10, 20, 40]


@pytest.mark.parametrize("change,say", [
    ({"gen": None}, "a new swap is needed"), ({"port": 1}, "the port of 'blue' differs"),
    ({"gen": "ROOT"}, "is not a folder in"), ({"instance": "x --config evil"}, "not a plain word")])
def test_a_record_that_cannot_be_trusted_is_refused(rig, change, say):
    r = rig()
    assert _sup(r).target()[0] == "blue"                 # the control
    if change.get("gen") == "ROOT":
        change = {"gen": r.root}
    r.recs["blue"].update(change)
    r.save()
    with pytest.raises(osv.Failed, match=say):
        _sup(r).target()


HEAD = b"series_id,obs_date,value\n"


@pytest.mark.parametrize("body,ok", [
    (HEAD + b"a,2020,1\n", True), (b"# note\n" + HEAD + b"a,2020,\na,2021,0\n", True),
    (HEAD + b"a,2020,\na,2021,\n", False), (HEAD + b"a,2020,NaN\n", False), (HEAD + b'a,2020,""\n', False),
    (HEAD, False), (b"", False), (b"# only\n# notes\n", False), (b"<html>\n<body>\n", False)])
def test_a_csv_of_empty_cells_is_not_data(body, ok):
    assert osv.csv_has_values(body, {}) is ok
    assert osv.csv_has_values(gzip.compress(body), {"content-encoding": "gzip"}) is ok


def test_gzip_that_is_cut_or_broken():
    whole = gzip.compress(HEAD + b"".join(b"a,%d,%d\n" % (i, i * 7919) for i in range(50000)))
    assert osv.csv_has_values(whole[:len(whole) // 2], {"content-encoding": "gzip"})
    assert not osv.csv_has_values(b"not gzip", {"content-encoding": "gzip"})


def test_a_log_is_cut_while_its_writer_lives(rig, monkeypatch):
    s = _sup(rig())
    monkeypatch.setattr(osv, "LOG_CAP", 1000)
    path = s.child_log("router")
    code = "import sys,time\nfor i in range(400):\n sys.stdout.write('line %04d\\n' % i); sys.stdout.flush(); time.sleep(.005)"
    with osv.open_append(path) as log:
        p = subprocess.Popen([sys.executable, "-c", code], stdout=log)
    while p.poll() is None:
        s.trim_logs()
        time.sleep(0.02)
    s.trim_logs()
    text = open(path, "rb").read()
    assert len(text) < 2000 and b"\0" not in text and os.path.getsize(path + ".1") < 2000
    assert b"line 0399" in text + open(path + ".1", "rb").read()


def test_config_refuses_what_it_does_not_know(rig):
    r = rig()
    good = json.load(open(r.config))
    for bad in ({**good, "ruter_port": 1}, {k: v for k, v in good.items() if k != "blobs"}, {**good, "tick_s": 0},
                {**good, "root": "econ_origin"}, {**good, "fail_limit": True}):
        _write(r.config, bad)
        with pytest.raises(ValueError):
            osv.load_config(r.config)


@windows
def test_the_example_config_loads():
    osv.load_config(os.path.join(SVC, "service.example.json"))


def test_check_starts_nothing_and_says_what_is_missing(rig, capsys):
    r = rig()
    assert osv.cmd_check(osv.load_config(r.config)) == 1
    out = capsys.readouterr().out
    assert "PASS  files: all there" in out and "FAIL  the package names its commit" in out
    assert "FAIL  wrangler is there" in out
    assert not os.path.exists(r.state_dir) and not osv.listening(r.ports["router"])


def test_the_programs_get_a_small_environment(rig, monkeypatch):
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "planted")
    monkeypatch.setenv("NODE_OPTIONS", "--require planted")
    s = _sup(rig())
    e = s.env()
    assert "CLOUDFLARE_API_TOKEN" not in e and "NODE_OPTIONS" not in e
    assert all(e[k].startswith(s.cfg["state_dir"]) for k in ("HOME", "APPDATA", "TEMP"))


def test_a_fault_nobody_foresaw_is_counted_and_not_a_crash(rig):
    r = rig()
    os.remove(os.path.join(r.worker, ".dev.vars"))
    p = r.service()
    _until(lambda: "failure 2 of 5" in r.log())
    assert p.poll() is None and not osv.listening(r.ports["router"])


# ---- the package ---------------------------------------------------------------------------------------------
def test_the_package_holds_the_commit_and_starts(tmp_path):
    """make_package.py on this checkout's own committed files, a stand-in node_modules, then the packaged Python runs the
    packaged program from the unpacked folder."""
    import make_package
    import zipfile
    mods = tmp_path / "node_modules" / "wrangler" / "bin"
    mods.mkdir(parents=True)
    (mods / "wrangler.js").write_text("//")
    cfg = tmp_path / "service.json"
    cfg.write_text(json.dumps({k: str(tmp_path / k) for k in ("root", "state_dir", "blobs", "node")}))
    out = make_package.build(ROOT, str(tmp_path / "node_modules"), str(cfg), str(tmp_path / "p.zip"), commit="HEAD",
                             python=os.name == "nt")
    with zipfile.ZipFile(out["zip"]) as z:
        names = z.namelist()
        assert {"code/tools/selfhost/router.py", "code/api/worker/src/index.ts", "service.json", "PACKAGE.json",
                "code/api/worker/node_modules/wrangler/bin/wrangler.js"} <= set(names)
        assert not [n for n in names if n.endswith((".dev.vars", ".env")) or "/.git/" in n or "\\" in n or ".." in n]
        z.extractall(tmp_path / "x")
    if os.name != "nt":
        return
    p = subprocess.run([str(tmp_path / "x" / "python" / "python.exe"), "-I", "-B",
                        str(tmp_path / "x" / "code" / "tools" / "selfhost" / "service" / "origin_service.py"), "check",
                        "--config", str(tmp_path / "x" / "service.json")], capture_output=True, text=True,
                       env={"SystemRoot": os.environ["SystemRoot"]})
    assert "PASS  swap.py loads" in p.stdout, p.stdout + p.stderr


def test_a_secret_file_never_enters_a_package(tmp_path):
    import make_package
    mods = tmp_path / "node_modules"
    mods.mkdir()
    (mods / ".dev.vars").write_text("ORIGIN_SECRET=x")
    cfg = tmp_path / "service.json"
    cfg.write_text("{}")
    with pytest.raises(SystemExit, match="secret"):
        make_package.build(ROOT, str(mods), str(cfg), str(tmp_path / "p.zip"), commit="HEAD", python=False)
    assert not (tmp_path / "p.zip").exists()


# ---- the PowerShell files ------------------------------------------------------------------------------------
PS = [POWERSHELL, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass"]


def _ps(name):
    raw = open(os.path.join(SVC, name), "rb").read()
    raw.decode("ascii")                                  # R196: PowerShell 5.1 reads a file without a mark as ANSI
    return raw.decode("ascii").replace("\r\n", "\n")


@windows
def test_the_log_on_script_and_the_service_exclude_each_other(tmp_path):
    """The same lock as origin_logon.ps1, both ways round."""
    path = str(tmp_path / "origin_logon.lock")
    line = f"try {{ $f=[IO.File]::Open('{path}','OpenOrCreate','ReadWrite','None'); 'got' }} catch {{ 'busy' }}"
    h = osv.take_lock(path)
    assert subprocess.run([*PS, "-Command", line], capture_output=True, text=True).stdout.strip() == "busy"
    osv._k32().CloseHandle(h)
    p = subprocess.Popen([*PS, "-Command", line + "; [Console]::Out.Flush(); Start-Sleep 60"], stdout=subprocess.PIPE,
                         text=True)
    try:
        assert p.stdout.readline().strip() == "got"
        with pytest.raises(osv.LockBusy):
            osv.take_lock(path)
    finally:
        p.kill()
        p.wait()


def test_the_elevated_script_uses_no_command_of_a_module():
    """R1581: a cmdlet that is autoloaded can come from the user's own Modules folder. Only .NET, COM and the
    built-in core command Get-Module may appear."""
    code = "\n".join(ln.split(" # ")[0] for ln in _ps("boot_task.ps1").splitlines() if not ln.lstrip().startswith("#"))
    code = re.sub(r'@"\n.*?\n"@', "", code, flags=re.S)
    names = set(re.findall(r"(?<![\w$\\.'-])([A-Z][a-z]+-[A-Z][A-Za-z]+)\b", re.sub(r"'[^']*'", "", code)))
    own = set(re.findall(r"function ([A-Za-z]+-[A-Za-z]+)", code))
    assert own and names - own <= {"Get-Module"}, names - own
    assert re.search(r"\)\s*\n\$env:PSModulePath = ", code), "the module path is reset before anything else"


@windows
def test_the_task_definition_is_accepted_and_a_broken_one_is_not(tmp_path):
    text = _ps("boot_task.ps1")
    row = "the Task Scheduler accepts the definition (test only)"
    for name, body, want in (("good", text, "PASS"), ("bad", text.replace("IgnoreNew</", "Nonsense</"), "FAIL")):
        f = tmp_path / f"{name}.ps1"
        f.write_text(body, encoding="ascii", newline="\n")
        out = subprocess.run([*PS, "-File", str(f), "-Do", "Check", "-TaskName", "EkdPytestNever"], capture_output=True,
                             text=True).stdout
        assert f"{want}  {row}" in out, out
        assert "nothing was changed" in out


@windows
def test_a_package_with_another_hash_is_refused(tmp_path):
    z = tmp_path / "p.zip"
    z.write_bytes(b"PK planted")
    import hashlib
    for sha, want in ((hashlib.sha256(b"PK planted").hexdigest(), "PASS"), ("0" * 64, "FAIL")):
        out = subprocess.run([*PS, "-File", os.path.join(SVC, "boot_task.ps1"), "-Do", "Check", "-TaskName", "EkdPytestNever",
                              "-Package", str(z), "-PackageSha", sha], capture_output=True, text=True).stdout
        assert f"{want}  the package is the reviewed one" in out, out


@windows
def test_a_foreign_module_is_refused(tmp_path):
    mod = tmp_path / "Planted"
    mod.mkdir()
    (mod / "Planted.psm1").write_text("function Get-Planted { 1 }", encoding="ascii")
    cmd = f"Import-Module '{mod / 'Planted.psm1'}'; & '{os.path.join(SVC, 'boot_task.ps1')}' -Do Check"
    p = subprocess.run([*PS, "-Command", cmd], capture_output=True, text=True)
    assert "REFUSED: a module from outside Windows is loaded: Planted" in p.stdout and "PASS" not in p.stdout


@windows
@pytest.mark.parametrize("plant,says", [
    (None, "there is no status file"), ({"state": "UP", "age": 10, "attention": []}, None),
    ({"state": "UP", "age": 4000, "attention": []}, "has not reported for"),
    ({"state": "HOLD", "age": 10, "attention": ["HOLD exists"]}, "HOLD exists"),
    ({"state": "WAITING", "age": 10, "attention": []}, "WAITING"),
    ({"state": "UP", "age": 10, "attention": ["12 failures in 24 hours"]}, "12 failures")])
def test_the_log_on_note(tmp_path, plant, says):
    root, desk = tmp_path / "root", tmp_path / "desk"
    (root / "work").mkdir(parents=True)
    desk.mkdir()
    if plant:
        at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - plant["age"]))
        (root / "work" / "service_status.json").write_text(json.dumps(
            {"utc": at, "state": plant["state"], "why": "planted", "attention": plant["attention"]}))
    note = desk / "DATA SERVER - READ ME.txt"
    note.write_text("an old note")
    p = subprocess.run([*PS, "-File", os.path.join(SVC, "logon_note.ps1"), "-Root", str(root), "-NoteDir", str(desk),
                        "-WaitSeconds", "0"], capture_output=True, text=True)
    assert p.returncode == (1 if says else 0), p.stdout + p.stderr
    assert (says in note.read_text()) if says else not note.exists()


def test_the_answer_to_a_swap_names_no_folder(tmp_path):
    answer = tmp_path / "answer.json"

    def gone(path):
        raise FileNotFoundError(2, "No such file or directory", os.path.join("planted-folder", "router_state.json"))
    me = types.SimpleNamespace(request=lambda: {"id": "r1", "target": "green"}, answered=None, state_path="x",
                               log=logging.getLogger("test"), read_json=gone, answer_path=str(answer))
    osv.Supervisor.serve_request(me)
    assert json.loads(answer.read_text()) == {
        "id": "r1", "ok": False, "error": "FileNotFoundError: No such file or directory (router_state.json)"}
