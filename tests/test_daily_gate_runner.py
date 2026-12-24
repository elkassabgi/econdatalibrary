"""tools/selfhost/run_daily_gate.ps1 (T0 plan B39, C10): when the mail is due, one mail a day, a hang that is named, and a
stamp only after a confirmed send.

Static checks run everywhere. The rest runs on Windows PowerShell 5.1 only, against a COPY of the script in a scratch
root with stand-ins for its five programs, so the checkout's logs/ is never touched and no mail can be sent."""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from updater import desktop_passes as dp  # noqa: E402

PS1 = os.path.join(ROOT, "tools", "selfhost", "run_daily_gate.ps1")
POWERSHELL = shutil.which("powershell.exe") if os.name == "nt" else None
windows = pytest.mark.skipif(not POWERSHELL, reason="Windows PowerShell only")

# One stand-in for every program. plan.json gives its behaviour: an exit code, "crash", "hang", or a mail word.
FAKE = '''
import json, os, sys, time
part = "PART"
root = os.getcwd()
if "--plain" in sys.argv:
    part = "plain"
with open(os.path.join(root, "calls.txt"), "a") as fh:
    fh.write(part + " " + " ".join(sys.argv[1:]) + chr(10))
with open(os.path.join(root, "backend.txt"), "a") as fh:
    fh.write(part + "=" + os.environ.get("AQUEDUCT_BACKEND", "(none)") + chr(10))
with open(os.path.join(root, "runs.txt"), "a") as fh:
    fh.write(part + "=" + os.environ.get("AQUEDUCT_GATE_RUN", "(none)") + os.environ.get("GITHUB_RUN_ID", "") + chr(10))
with open(os.path.join(root, "plan.json")) as fh:
    plan = json.load(fh).get(part, 0)
if plan in ("cloudflare", "resend", "failed", "skipped"):
    with open(os.path.join(root, "logs", "daily_gate.parts.json")) as fh:
        doc = json.load(fh)
    sent = plan in ("cloudflare", "resend")
    with open(os.path.join(root, "logs", "daily_gate.result.json"), "w") as fh:
        json.dump({"day": doc["day"], "utc": "2027-01-05T20:01:00Z", "path": plan, "sent": sent}, fh)
    sys.exit(0 if sent else 3)
if plan == "hang":
    time.sleep(600)
if plan == "library line":
    sys.stderr.write("some_library: No module named speedups" + chr(10))
    sys.exit(1)
if plan == "crash":
    raise RuntimeError("planted")
sys.exit(plan)
'''


def test_the_runner_is_ascii_takes_no_lock_and_reads_the_state_read_only():
    with open(PS1, "rb") as fh:
        src = fh.read().decode("ascii")
    assert "'updater.health', '--read-only', '--fail-past-2x-sla'" in src
    assert "'updater.value_check', '--save', '--minutes', '12'" in src
    assert src.index("'updater.value_check'") < src.index("'updater.health'"), "the gate and the mail read its result"
    assert "writer_lock" not in src and "Read-Host" not in src
    assert "$null = $p.Handle" in src, "PS 5.1: without it ExitCode is null after WaitForExit"
    code = [ln.strip() for ln in src.splitlines()]
    assert code.count("$env:AQUEDUCT_BACKEND = 'selfhost'") == 1 and src.count("AQUEDUCT_BACKEND") == 1
    assert code.index("$env:AQUEDUCT_BACKEND = 'selfhost'") < next(i for i, ln in enumerate(code) if "= Invoke-Part " in ln), \
        "set before the first part starts"


def test_every_program_that_the_runner_starts_is_in_this_tree():
    """Python answers exit 1 for a module that is not there, each day. This test keeps the runner and the check together."""
    with open(PS1, encoding="ascii") as fh:
        src = fh.read()
    started = [m.replace(".", "/") + ".py" for m in re.findall(r"'-m', '([\w.]+)'", src)]
    started += [p.replace("\\", "/") for p in re.findall(r"'(tools\\[\w\\]+\.py)'", src)]
    assert len(started) == 5, started
    assert [p for p in started if not os.path.isfile(os.path.join(ROOT, p))] == []
    with open(os.path.join(ROOT, "updater", "value_check.py"), encoding="utf-8") as fh:
        assert "AQUEDUCT_GATE_RUN" in fh.read(), "a version that ignores the run number can show an earlier result as today's"


def test_all_the_limits_together_end_before_the_heartbeat_wants_the_mail():
    with open(PS1, encoding="ascii") as fh:
        src = fh.read()
    limits = [int(n) for n in re.findall(r"min = (\d+); py", src)] + [int(n) for n in re.findall(r"^\$(?:MAIL|PLAIN)_MIN\s*= (\d+)", src, re.M)]
    assert len(limits) == 6 and sum(limits) < 110, limits
    # due at 14:00, one tick of 5 minutes, and up to 20 s of waiting for each part that had to be killed
    assert 14 * 60 + 5 + sum(limits) + len(limits) * 20 / 60 < 16 * 60


@pytest.fixture
def world(tmp_path):
    root = tmp_path / "root"
    for d in ("tools/selfhost", "updater", "logs"):
        (root / d).mkdir(parents=True)
    shutil.copy(PS1, root / "tools" / "selfhost" / "run_daily_gate.ps1")
    (root / "updater" / "__init__.py").write_text("")
    for part, rel in (("values", "updater/value_check.py"), ("gate", "updater/health.py"), ("csv", "tools/probe_csv_freshness.py"),
                      ("counts", "tools/selfhost/check_served_counts.py"), ("mail", "tools/selfhost/daily_mail.py")):
        (root / rel).write_text(FAKE.replace("PART", part))
    (root / "CUTOVER").write_text("")

    class W:
        dir = root

        def plan(self, **kw):
            (root / "plan.json").write_text(json.dumps({"mail": "cloudflare", **kw}))

        def small(self, **kw):
            (root / "logs" / "desktop_pass_small.last.json").write_text(json.dumps(kw))

        def run(self, now, *args, due=True, env=None):
            cmd = [POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                   str(root / "tools" / "selfhost" / "run_daily_gate.ps1"), "-Python", sys.executable,
                   "-FlagPath", str(root / "CUTOVER"), "-NowUtc", now, "-KillWaitS", "5",
                   *(["-IfDue"] if due else []), *args]
            rc = subprocess.run(cmd, capture_output=True, text=True, timeout=180,
                                env={**os.environ, **(env or {})}).returncode
            st = root / "logs" / "daily_gate.last.json"
            return rc, json.loads(st.read_text()) if st.exists() else None

        def calls(self):
            p = root / "calls.txt"
            return [ln.split(" ")[0] for ln in p.read_text().splitlines()] if p.exists() else []
    w = W()
    w.plan()
    return w


@windows
def test_before_t0_it_is_silent_and_a_manual_start_is_refused(world):
    (world.dir / "CUTOVER").unlink()
    assert world.run("2027-01-05T21:00:00Z") == (0, None)
    assert world.run("2027-01-05T21:00:00Z", due=False) == (4, None)
    assert world.calls() == []


@windows
def test_due_after_the_small_pass_and_one_mail_a_day(world):
    for rec in ({"day": "2027-01-05", "done": False}, {"day": "2027-01-04", "done": True}):
        world.small(**rec)
        world.run("2027-01-05T15:05:00Z")
        assert world.calls() == [], rec
    world.small(day="2027-01-05", done=True)
    world.run("2027-01-05T11:59:00Z")
    assert world.calls() == [], "05:59 Chicago: the backup window"
    rc, st = world.run("2027-01-05T15:05:00Z")
    assert rc == 0 and world.calls() == ["values", "gate", "csv", "counts", "mail"]
    assert st["last_sent_day"] == "2027-01-05" and st["gate"] == "ok" and st["mail"] == "cloudflare"
    world.run("2027-01-06T05:59:00Z")
    assert len(world.calls()) == 5, "23:59 Chicago is the same day, whatever UTC says"


@windows
@pytest.mark.parametrize("before,at", [("2027-01-05T19:59:00Z", "2027-01-05T20:00:00Z"),
                                       ("2027-07-05T18:59:00Z", "2027-07-05T19:00:00Z")])
def test_without_a_pass_it_is_due_at_14_chicago_in_both_seasons(world, before, at):
    world.run(before)
    assert world.calls() == []
    world.run(at)
    assert world.calls()[-1] == "mail"


@windows
def test_a_computer_that_starts_late_still_mails_the_day(world):
    assert world.run("2027-01-06T04:30:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
@pytest.mark.parametrize("how", ["failed", "skipped"])
def test_a_failed_send_is_not_stamped_and_is_tried_again_after_2_h(world, how):
    world.plan(mail=how)
    rc, st = world.run("2027-01-05T20:00:00Z")
    assert rc == 1 and st["last_sent_day"] == "" and "plain" not in world.calls()
    world.run("2027-01-05T21:59:00Z")
    assert len(world.calls()) == 5
    world.plan()
    assert world.run("2027-01-05T22:00:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
def test_a_red_check_a_crash_and_a_check_without_an_answer(world):
    world.plan(gate=1, csv="crash", counts=2)
    _, st = world.run("2027-01-05T20:00:00Z")
    assert [p["state"] for p in st["parts"]] == ["ok", "red", "unmeasured", "unmeasured"], "a traceback also exits 1"
    assert st["gate"] == "red" and st["last_sent_day"] == "2027-01-05"


@windows
@pytest.mark.parametrize("inherited", ["r2", "local"])
def test_every_part_gets_the_self_hosted_backend_whatever_the_runner_inherited(world, inherited):
    """With r2 the health gate judges the cloud's sources only, and after T0 there are none."""
    world.plan(mail="crash", plain="cloudflare")
    assert world.run("2027-01-05T20:00:00Z", env={"AQUEDUCT_BACKEND": inherited})[1]["last_sent_day"] == "2027-01-05"
    seen = (world.dir / "backend.txt").read_text().split()
    assert seen == [f"{p}=selfhost" for p in ("values", "gate", "csv", "counts", "mail", "plain")]


@windows
@pytest.mark.parametrize("how, state", [(1, "red"), ("library line", "red"), (2, "unmeasured"), ("crash", "unmeasured"), ("hang", "hung"),
                                        ("no file", "unmeasured"), ("bad syntax", "unmeasured")])
def test_no_answer_of_the_value_check_stops_the_other_parts(world, how, state):
    program = world.dir / "updater" / "value_check.py"
    if how == "no file":
        program.unlink()
    elif how == "bad syntax":
        program.write_text("def (:\n")
    else:
        world.plan(values=how)
    rc, st = world.run("2027-01-05T20:00:00Z", *(["-LimitMin", "0.25"] if how == "hang" else []))
    assert rc == 0 and st["last_sent_day"] == "2027-01-05"
    assert [c for c in world.calls() if c != "values"] == ["gate", "csv", "counts", "mail"], "each once, and one mail"
    assert [(p["name"], p["state"]) for p in st["parts"]] == [("value check", state), ("health gate", "ok"),
                                                              ("csv freshness probe", "ok"), ("source counts", "ok")]
    assert st["gate"] == "ok", "the state of the health gate, not of the first part"
    doc = json.loads((world.dir / "logs" / "daily_gate.parts.json").read_text())
    line = dp.part_lines(doc["parts"])[0]
    assert "ATTENTION value check" in line and ("values NOT CHECKED" in line) is (state != "red"), line


@windows
def test_a_red_health_gate_is_recorded_as_such_beside_a_good_value_check(world):
    world.plan(gate=1)
    assert world.run("2027-01-05T20:00:00Z")[1]["gate"] == "red"


@windows
def test_all_parts_of_a_run_have_one_number_and_the_next_run_has_another(world):
    world.plan(mail="crash", plain="failed")
    world.run("2027-01-05T20:00:00Z", env={"AQUEDUCT_GATE_RUN": "inherited", "GITHUB_RUN_ID": "77"})
    world.plan()
    world.run("2027-01-05T22:00:00Z")
    seen = (world.dir / "runs.txt").read_text().split()
    first, second = "20270105T200000Z", "20270105T220000Z"
    assert seen == [f"{p}={first}" for p in ("values", "gate", "csv", "counts", "mail", "plain")] + [
        f"{p}={second}" for p in ("values", "gate", "csv", "counts", "mail")]


@windows
def test_a_part_that_hangs_is_named_to_the_mail(world):
    world.plan(csv="hang")
    _, st = world.run("2027-01-05T20:00:00Z", "-LimitMin", "0.25")      # 15 s: a slow start of python is not a hang
    assert [p["state"] for p in st["parts"]] == ["ok", "ok", "hung", "ok"] and st["last_sent_day"] == "2027-01-05"
    doc = json.loads((world.dir / "logs" / "daily_gate.parts.json").read_text())
    assert [p["name"] for p in doc["parts"] if p["state"] == "hung"] == ["csv freshness probe"]


@windows
def test_a_report_that_hangs_gives_the_short_mail(world):
    world.plan(mail="hang", plain="resend")
    _, st = world.run("2027-01-05T20:00:00Z", "-LimitMin", "0.25")
    assert world.calls()[-2:] == ["mail", "plain"] and "--plain hung" in (world.dir / "calls.txt").read_text()
    assert st["last_sent_day"] == "2027-01-05" and "hung" in st["note"]


@windows
def test_a_runner_killed_after_the_send_does_not_mail_twice(world):
    logs = world.dir / "logs"
    (logs / "daily_gate.last.json").write_text(json.dumps(
        {"day": "2027-01-05", "started": "2027-01-05T15:00:00Z", "ended": None, "parts": [],
         "last_sent_day": "2027-01-04", "last_sent_utc": "x"}))
    (logs / "daily_gate.result.json").write_text(json.dumps(
        {"day": "2027-01-05", "utc": "2027-01-05T15:09:00Z", "path": "cloudflare", "sent": True}))
    _, st = world.run("2027-01-05T20:00:00Z")
    assert world.calls() == [] and st["last_sent_day"] == "2027-01-05"


@windows
def test_a_stale_lock_does_not_stop_the_mail(world):
    (world.dir / "logs" / "daily_gate.lock").write_text(f"{os.getpid()},123")      # the pid lives, its start time differs
    assert world.run("2027-01-05T20:00:00Z")[1]["last_sent_day"] == "2027-01-05"
