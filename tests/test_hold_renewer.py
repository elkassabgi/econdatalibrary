"""T0 plan item B21: the .PAUSED renewal loop. A fake clock drives it; the fault is planted in each test."""
import os
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.selfhost import hold_renewer as hr  # noqa: E402

T0 = 1_800_000_000.0


class Clock:
    """now/mono/sleep. `at` maps a second offset to an action, run when the clock passes it."""

    def __init__(self, at=None):
        self.t, self.m, self.at, self.jump = T0, 1000.0, dict(at or {}), {}

    def now(self):
        return self.t

    def mono(self):
        return self.m

    def sleep(self, s):
        self.t += s
        self.m += s
        for k in sorted(self.at):
            if self.t - T0 >= k:
                self.at.pop(k)()
        assert self.m < 1000 + 40 * 3600, "the loop never stopped"


@pytest.fixture
def env(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()

    class E:
        pass
    e = E()
    e.logs, e.stop, e.log = logs, tmp_path / "STOP", tmp_path / "renew.log"

    def flag(job, age_min=0.0, kind="PAUSED"):
        p = logs / f"{job}.{kind}"
        p.write_text("")
        os.utime(p, (T0 - age_min * 60,) * 2)
        return p
    e.flag = flag
    e.age = lambda job, c: (c.t - (logs / f"{job}.PAUSED").stat().st_mtime) / 60
    e.run = lambda jobs, c: hr.loop(str(logs), jobs, str(e.stop), str(e.log), c.now, c.mono, c.sleep)
    e.lines = lambda: e.log.read_text(encoding="utf-8").splitlines()
    return e


def test_every_hold_stays_younger_than_the_s10b_limit_over_a_long_switch(env):
    env.flag("a", 5)
    env.flag("b", 50)
    worst = []
    c = Clock()
    base = c.sleep

    def sleep(s):
        base(s)
        worst.append(max(env.age("a", c), env.age("b", c)))
        if c.t - T0 >= 10 * 3600 + 5:
            env.stop.write_text("")
    c.sleep = sleep
    assert env.run(["a", "b"], c) == 0
    assert 59 < max(worst) < hr.LATE_MIN
    ticks = [ln for ln in env.lines() if " tick " in ln]
    assert len(ticks) == 11, "one line per tick: the start and ten hours"


def test_planted_late_renewal_is_said_and_ends_in_exit_1(env):
    """The process was suspended: the hold is 95 minutes old when the loop comes back."""
    env.flag("a", 0)
    c = Clock({600: lambda: setattr(c, "t", c.t + 85 * 60), 7200: lambda: env.stop.write_text("")})
    assert env.run(["a"], c) == 1
    late = [ln for ln in env.lines() if "LATE" in ln]
    assert len(late) == 1 and "a LATE, renewed at 95 min" in late[0]


def test_planted_expired_hold_names_the_relaunch_danger(env):
    env.flag("a", 125)
    c = Clock({30: lambda: env.stop.write_text("")})
    assert env.run(["a"], c) == 1
    assert "a EXPIRED, renewed at 125 min" in env.lines()[0] and "relaunched" in env.lines()[0]


def test_an_absent_hold_is_reported_and_never_created(env):
    env.flag("a")
    c = Clock({4000: lambda: env.stop.write_text("")})
    assert env.run(["a", "gone"], c) == 1
    assert not (env.logs / "gone.PAUSED").exists()
    assert all("gone ABSENT" in ln for ln in env.lines() if " tick " in ln)
    assert sorted(p.name for p in env.logs.iterdir()) == ["a.PAUSED"]


def test_a_hold_removed_between_the_look_and_the_touch_is_not_created(env, monkeypatch):
    p = env.flag("a")
    real = os.utime

    def racing(path, times):
        p.unlink()
        return real(path, times)
    monkeypatch.setattr(hr.os, "utime", racing)
    assert hr.renew(str(env.logs), "a", lambda: T0)[0] == "absent"
    assert not p.exists()


def test_a_retired_job_is_not_a_problem(env):
    env.flag("a", kind="DONE")
    c = Clock({30: lambda: env.stop.write_text("")})
    assert env.run(["a"], c) == 0


def test_a_locked_hold_is_retried_in_a_minute_not_in_an_hour(env, monkeypatch):
    env.flag("a", 55)
    real, calls = os.utime, []

    def locked_once(path, times):
        calls.append(c.t - T0)
        if len(calls) == 1:
            raise PermissionError("in use")
        return real(path, times)
    monkeypatch.setattr(hr.os, "utime", locked_once)
    c = Clock({300: lambda: env.stop.write_text("")})
    assert env.run(["a"], c) == 1
    assert calls[1] - calls[0] <= hr.RETRY_S + hr.POLL_S and len(calls) == 2


def test_a_touch_that_does_not_stick_is_a_failure(env, monkeypatch):
    env.flag("a", 30)
    monkeypatch.setattr(hr.os, "utime", lambda *a, **k: None)
    assert hr.renew(str(env.logs), "a", lambda: T0)[0] == "failed"


def test_the_stop_file_stops_it_within_one_poll_and_touches_nothing_more(env):
    env.flag("a")
    seen = {}

    def stop():
        env.stop.write_text("")
        seen["t"] = c.t
    c = Clock({3590: stop})
    assert env.run(["a"], c) == 0
    assert c.t - seen["t"] <= hr.POLL_S
    assert env.age("a", c) > 59, "no renewal after the stop file"


def test_a_clock_that_stands_still_or_is_set_back_does_not_stop_the_renewal(env):
    env.flag("a")
    c = Clock({1800: lambda: setattr(c, "t", c.t - 7200), 4000: lambda: None})
    base = c.sleep

    def sleep(s):
        base(s)
        if c.m >= 1000 + 2 * 3600:
            env.stop.write_text("")
    c.sleep = sleep
    env.run(["a"], c)
    assert len([ln for ln in env.lines() if " tick " in ln]) >= 3


def test_an_unwritable_log_does_not_stop_the_renewal(env, tmp_path):
    env.flag("a", 40)
    env.log = tmp_path / "no_such_folder" / "x.log"
    c = Clock({30: lambda: env.stop.write_text("")})
    assert hr.loop(str(env.logs), ["a"], str(env.stop), str(env.log), c.now, c.mono, c.sleep) == 0
    assert env.age("a", c) < 2


@pytest.mark.parametrize("extra, text", [
    (["--jobs", "cbs_nl,not_a_job"], "not a guard job: not_a_job"),
    (["STOP"], "stop file is there"),
    (["--logs", "Z:/no/such/folder"], "logs folder does not exist"),
    (["--stop-file", "Z:/no/such/folder/STOP"], "nothing could stop this loop"),
])
def test_refusals_touch_nothing(env, capsys, extra, text):
    p = env.flag("cbs_nl", 90)
    before = p.stat().st_mtime
    if extra == ["STOP"]:
        env.stop.write_text("")
        extra = []
    argv = ["--logs", str(env.logs), "--stop-file", str(env.stop), "--log", str(env.log)] + extra
    assert hr.main(argv) == 2
    assert text in capsys.readouterr().err
    assert p.stat().st_mtime == before and not env.log.exists()


def test_the_limits_and_the_job_list_agree_with_the_guard_and_the_s10b_tool():
    text = (ROOT / "tools/machine/RELAUNCH_GUARD.ps1.workstation-copy").read_text(encoding="utf-8-sig")
    assert hr.EXPIRED_MIN == int(re.search(r"\$PAUSE_MAX_MIN\s*=\s*(\d+)", text).group(1))
    from tools.selfhost import r888_licence_sweep as sweep
    assert (hr.LATE_MIN, hr.EXPIRED_MIN) == (sweep.PAUSE_FRESH_MIN, sweep.PAUSE_MAX_MIN)
    assert hr.guard_jobs() == [n for n, _ in sweep.guard_jobs()] != []
    assert hr.EVERY_MIN + hr.RETRY_S / 60 + 2 * hr.POLL_S / 60 < hr.LATE_MIN


def test_a_guard_entry_the_parser_cannot_read_gives_no_list(tmp_path):
    g = tmp_path / "g.ps1"
    g.write_text("@{ n='a'; match='a.py' }\n@{ match='b.py'; n='b' }\n")
    assert hr.guard_jobs(str(g)) == []
