"""tools/selfhost/run_daily_gate.ps1 (T0 plan B39, C10): when the mail is due, one mail a day, a hang that is named, and a
stamp only after a confirmed send.

Static checks run everywhere. The rest runs on Windows PowerShell 5.1 only, against a COPY of the script in a scratch
root with stand-ins for its six programs, so the checkout's logs/ is never touched and no mail can be sent."""
from __future__ import annotations

import datetime as dt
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
    assert len(started) == 6, started
    assert [p for p in started if not os.path.isfile(os.path.join(ROOT, p))] == []
    with open(os.path.join(ROOT, "updater", "value_check.py"), encoding="utf-8") as fh:
        assert "AQUEDUCT_GATE_RUN" in fh.read(), "a version that ignores the run number can show an earlier result as today's"


def test_all_the_limits_together_end_before_the_heartbeat_wants_the_mail():
    with open(PS1, encoding="ascii") as fh:
        src = fh.read()
    limits = [int(n) for n in re.findall(r"min = (\d+); py", src)] + [int(n) for n in re.findall(r"^\$(?:MAIL|PLAIN)_MIN\s*= (\d+)", src, re.M)]
    assert len(limits) == 7 and sum(limits) < 110, limits
    # due at 14:00, one tick of 5 minutes, and up to 20 s of waiting for each part that had to be killed
    assert 14 * 60 + 5 + sum(limits) + len(limits) * 20 / 60 < 16 * 60


# Each step with a command in the job of updater-daily: the program that does its work in the gate after T0 (PART), or the reason
# why the gate has no part for it (NO_PART). A step that is in neither list fails the test: decide it.
MAIL = "tools/selfhost/daily_mail.py"
PART = {
    "Value check (are the changed files filled with real values?)": "updater.value_check",
    "Health gate (fail past 2x SLA)": "updater.health",
    "Served-bytes freshness probe (rotating sample)": "tools/probe_csv_freshness.py",
    "source_counts drift check (the browse total nothing validated)": "tools/selfhost/check_served_counts.py",
    "Part notes are still true": "tools/check_part_notes.py",
    "Daily digest email (morning report, like hfdatalibrary's)": MAIL,
}
NO_PART = {
    "Install Python dependencies": "the runner's own preparation",
    "Free runner disk for state.db + catalog.db": "the runner's own preparation",
    "Pull state from R2": "after T0 the state is on this machine",
    "Pull catalog.db (CSV-derive dependency, plan O-9)": "after T0 the catalogue is on this machine",
    "Run updater": "the passes of this machine do it",
    "Disk before push": "the runner's own disk",
    "Push state to R2 (compare-and-swap + dated backup)": "R2 is frozen after T0; the nightly backup keeps the state",
    "Sync freshness to D1": "D1 is frozen after T0",
    "Sync new catalog series to D1": "D1 is frozen after T0",
    "Workstation watchdog heartbeat": "it must run off this machine: selfhost-watch.yml does it",
    "Scheduler-stall alarm armed": "it watches the schedule of the workflow that T0 disables",
    "Heartbeat commit (cron-death guard)": "logs/daily_gate.last.json and the guard beat say that the gate ran",
}


def test_every_step_of_the_daily_workflow_has_a_part_in_the_gate_or_a_reason():
    """A check that is in the workflow only ends at T0, and nobody sees it (it happened with the part notes)."""
    import yaml
    with open(os.path.join(ROOT, ".github", "workflows", "updater-daily.yml"), encoding="utf-8") as fh:
        steps = {s.get("name", s["run"]): s["run"] for s in yaml.safe_load(fh)["jobs"]["update"]["steps"] if "run" in s}
    assert not set(PART) & set(NO_PART)
    assert set(steps) - set(PART) - set(NO_PART) == set(), "a new step: give it a part in run_daily_gate.ps1, or write the reason here"
    assert (set(PART) | set(NO_PART)) - set(steps) == set(), "a step that is gone, or has a new name"
    parts = [ln for ln in _source("run_daily_gate.ps1").splitlines() if re.match(r"\s*@\{ name = ", ln)]
    programs = [a or b.replace("\\", "/") for ln in parts for a, b in re.findall(r"py = @\((?:'-m', '([\w.]+)'|'([\w\\]+\.py)')", ln)]
    assert sorted(programs) == sorted(set(PART.values()) - {MAIL}), "the parts of the gate"
    for name, program in PART.items():
        if program not in (MAIL, "tools/selfhost/check_served_counts.py"):             # these two are other programs after T0
            assert program in steps[name], name


def test_the_result_of_the_part_notes_is_the_file_that_the_mail_reads():
    import updater.send_digest as sd
    out = re.findall(r"'tools\\check_part_notes\.py', '--out', '([\w\\.]+)'", _source("run_daily_gate.ps1"))
    assert len(out) == 1, out
    assert os.path.normpath(os.path.join(ROOT, *out[0].split("\\"))) == \
        os.path.normpath(os.path.join(os.path.dirname(sd.STATE), "part_notes.json"))


def _source(name):
    with open(os.path.join(ROOT, "tools", "selfhost", name), encoding="ascii") as fh:
        return fh.read()


def test_the_value_check_of_the_last_gate_ends_before_the_first_backup():
    gate, backup = _source("run_daily_gate.ps1"), _source("run_nightly_backup.ps1")
    hour, end = (re.findall(rf"^\${n}\s*= (\d+)", gate, re.M) for n in ("NO_START_HOUR", "NO_START_END"))
    until = re.findall(r"^\$GATE_WAIT_UNTIL = '(\d\d):(\d\d)'", backup, re.M)
    assert len(hour) == len(end) == len(until) == 1, "each is one named value"
    parts = re.findall(r"@\{ name = '([^']+)';\s+min = (\d+); py", gate)
    assert parts[0][0] == "value check" and "$_.name -eq 'value check'" in backup, "the first part, by the name that the backup reads"
    with open(os.path.join(ROOT, "configs", "desktop_passes.json"), encoding="utf-8") as fh:
        b = json.load(fh)["backup"]
    first, last, starts = (int(b[k][:2]) * 60 + int(b[k][3:]) for k in ("first_start", "last_start", "starts"))
    assert int(hour[0]) * 60 + int(parts[0][1]) + 5 <= first, "with 5 min for the kill"
    wait_end = 24 * 60 + int(until[0][0]) * 60 + int(until[0][1])
    assert first < wait_end <= 24 * 60 + last - 60 and int(end[0]) * 60 >= starts, "an hour of ticks is left to make the backup"


def test_each_script_writes_its_own_mark_before_it_looks_at_the_other():
    gate, backup = _source("run_daily_gate.ps1"), _source("run_nightly_backup.ps1")
    assert gate.index("Set-Content -LiteralPath $lock") < gate.index("if (Test-BackupRuns)") < gate.index("Write-Json $status $rec  ")
    assert backup.index("WriteAllText($runFile") < backup.index("if (Test-ValueCheckRuns)") < backup.index("Start-Process -FilePath $cfg.python")
    assert "'nightly_backup.run', 'nightly_backup.pid'" in gate and "Join-Path $logs 'daily_gate.lock'" in backup
    assert "Join-Path $logs 'nightly_backup.run'" in backup and "Join-Path $logs 'nightly_backup.pid'" in backup


@pytest.fixture
def world(tmp_path):
    root = tmp_path / "root"
    (tmp_path / "sets").mkdir()
    for d in ("tools/selfhost", "updater", "logs"):
        (root / d).mkdir(parents=True)
    shutil.copy(PS1, root / "tools" / "selfhost" / "run_daily_gate.ps1")
    (root / "updater" / "__init__.py").write_text("")
    for part, rel in (("values", "updater/value_check.py"), ("gate", "updater/health.py"), ("csv", "tools/probe_csv_freshness.py"),
                      ("counts", "tools/selfhost/check_served_counts.py"),
                      ("notes", "tools/check_part_notes.py"), ("mail", "tools/selfhost/daily_mail.py")):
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
                   "-BackupFolder", str(tmp_path / "sets"),            # never the real one of this computer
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
    assert rc == 0 and world.calls() == ["values", "gate", "csv", "counts", "notes", "mail"]
    assert st["last_sent_day"] == "2027-01-05" and st["gate"] == "ok" and st["mail"] == "cloudflare"
    world.run("2027-01-06T05:59:00Z")
    assert len(world.calls()) == 6, "23:59 Chicago is the same day, whatever UTC says"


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
    assert len(world.calls()) == 6
    world.plan()
    assert world.run("2027-01-05T22:00:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
def test_a_red_check_a_crash_and_a_check_without_an_answer(world):
    world.plan(gate=1, csv="crash", counts=2)
    _, st = world.run("2027-01-05T20:00:00Z")
    assert [p["state"] for p in st["parts"]] == ["ok", "red", "unmeasured", "unmeasured", "ok"], "a traceback also exits 1"
    assert st["gate"] == "red" and st["last_sent_day"] == "2027-01-05"


@windows
@pytest.mark.parametrize("inherited", ["r2", "local"])
def test_every_part_gets_the_self_hosted_backend_whatever_the_runner_inherited(world, inherited):
    """With r2 the health gate judges the cloud's sources only, and after T0 there are none."""
    world.plan(mail="crash", plain="cloudflare")
    assert world.run("2027-01-05T20:00:00Z", env={"AQUEDUCT_BACKEND": inherited})[1]["last_sent_day"] == "2027-01-05"
    seen = (world.dir / "backend.txt").read_text().split()
    assert seen == [f"{p}=selfhost" for p in ("values", "gate", "csv", "counts", "notes", "mail", "plain")]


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
    assert [c for c in world.calls() if c != "values"] == ["gate", "csv", "counts", "notes", "mail"], "each once, and one mail"
    assert [(p["name"], p["state"]) for p in st["parts"]] == [("value check", state), ("health gate", "ok"),
                                                              ("csv freshness probe", "ok"), ("source counts", "ok"), ("part notes", "ok")]
    assert st["gate"] == "ok", "the state of the health gate, not of the first part"
    doc = json.loads((world.dir / "logs" / "daily_gate.parts.json").read_text())
    line = dp.part_lines(doc["parts"])[0]
    assert "ATTENTION value check" in line and ("values NOT CHECKED" in line) is (state != "red"), line


@windows
@pytest.mark.parametrize("how, state", [(1, "red"), (4, "unmeasured"), (3, "unmeasured"), (2, "unmeasured"), ("crash", "unmeasured")])
def test_a_false_note_and_a_note_that_was_not_measured_are_both_said(world, monkeypatch, how, state):
    from core import cutover
    from tools import guard_heartbeat as gh
    world.plan(notes=how)
    rc, st = world.run("2027-01-05T20:00:00Z")
    assert rc == 0 and world.calls()[-2:] == ["notes", "mail"], "the mail goes after it, whatever it says"
    part = st["parts"][-1]
    assert (part["name"], part["state"]) == ("part notes", state)
    assert dp.part_lines([part])[0].startswith("  ATTENTION part notes: " + ("RED" if state == "red" else "NOT MEASURED"))
    assert dp.overall(st["parts"]) == ("red checks" if state == "red" else "not fully measured")
    monkeypatch.setattr(cutover, "is_cut_over", lambda *a, **k: True)
    problem = gh._daily_gate_problem(st, dt.datetime(2027, 1, 5, 23, tzinfo=dt.timezone.utc))
    assert (problem is None) if state == "red" else ("no answer from: part notes" in problem), problem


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
    assert seen == [f"{p}={first}" for p in ("values", "gate", "csv", "counts", "notes", "mail", "plain")] + [
        f"{p}={second}" for p in ("values", "gate", "csv", "counts", "notes", "mail")]


@windows
def test_a_part_that_hangs_is_named_to_the_mail(world):
    world.plan(csv="hang")
    _, st = world.run("2027-01-05T20:00:00Z", "-LimitMin", "0.25")      # 15 s: a slow start of python is not a hang
    assert [p["state"] for p in st["parts"]] == ["ok", "ok", "hung", "ok", "ok"] and st["last_sent_day"] == "2027-01-05"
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


def _mark_of_this_process():
    ticks = subprocess.run([POWERSHELL, "-NoProfile", "-Command", f"(Get-Process -Id {os.getpid()}).StartTime.ToUniversalTime().Ticks"],
                           capture_output=True, text=True, timeout=60).stdout.strip()
    assert ticks.isdigit()
    return f"{os.getpid()},{ticks}"


@windows
@pytest.mark.parametrize("before,at", [("2027-01-06T04:59:00Z", "2027-01-06T05:00:00Z"), ("2027-07-06T03:59:00Z", "2027-07-06T04:00:00Z")])
def test_no_start_from_23_chicago_on_in_both_seasons(world, before, at):
    assert world.run(at) == (0, None) and world.run(at, due=False) == (3, None)
    assert world.run("2027-07-06T06:59:00Z", due=False) == (3, None), "by hand at 01:59"
    assert world.calls() == [] and not (world.dir / "logs" / "daily_gate.lock").exists()
    world.run(before)
    assert world.calls()[-1] == "mail"


@windows
@pytest.mark.parametrize("name", ["nightly_backup.run", "nightly_backup.pid"])
def test_no_start_while_a_backup_runs_and_the_mark_of_a_dead_one_blocks_nothing(world, name):
    logs, mark = world.dir / "logs", _mark_of_this_process()
    (logs / name).write_text(mark)
    assert world.run("2027-01-05T20:00:00Z") == (0, None) and world.run("2027-01-05T20:00:00Z", due=False) == (3, None)
    assert world.calls() == [] and not (logs / "daily_gate.lock").exists(), "it leaves nothing that the backup would wait for"
    (logs / name).write_text(f"{os.getpid()},123")                    # the id lives, the start time is of another process
    assert world.run("2027-01-05T20:05:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
def test_the_status_file_says_during_a_later_part_that_the_value_check_is_over(world):
    """What run_nightly_backup.ps1 reads: the id of the lock, no end, and the part by its name."""
    seen = world.dir / "seen.json"
    (world.dir / "updater" / "health.py").write_text(
        "import json\nout = {}\nout['lock'] = open('logs/daily_gate.lock').read()\n"
        "out['rec'] = json.load(open('logs/daily_gate.last.json'))\njson.dump(out, open('seen.json', 'w'))\n")
    world.run("2027-01-05T20:00:00Z")
    doc = json.loads(seen.read_text())
    assert str(doc["rec"]["pid"]) == doc["lock"].split(",")[0] and doc["rec"]["ended"] is None
    assert [(p["name"], p["rc"]) for p in doc["rec"]["parts"]] == [("value check", 0)]


@windows
def test_a_mark_that_was_cut_blocks_one_minute_only(world):
    mark = world.dir / "logs" / "nightly_backup.run"
    mark.write_text("")
    world.run("2027-01-05T20:00:00Z")
    assert world.calls() == [], "somebody writes it now"
    os.utime(mark, (mark.stat().st_mtime - 120,) * 2)
    assert world.run("2027-01-05T20:05:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
def test_a_backup_that_a_person_started_holds_the_gate_until_it_ends(world):
    import msvcrt
    with open(world.dir.parent / "sets" / "backup.lock", "wb+") as fh:
        fh.write(b"x")
        fh.flush()
        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)               # as swap.py swap_lock holds it
        assert world.run("2027-01-05T20:00:00Z") == (0, None) and world.calls() == []
        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    assert world.run("2027-01-05T20:05:00Z")[1]["last_sent_day"] == "2027-01-05", "the file stays, nobody holds it"


@windows
def test_a_backup_folder_that_is_not_there_does_not_cost_the_mail(world):
    (world.dir.parent / "sets").rmdir()
    assert world.run("2027-01-05T20:00:00Z")[1]["last_sent_day"] == "2027-01-05"


@windows
def test_a_stale_lock_does_not_stop_the_mail(world):
    (world.dir / "logs" / "daily_gate.lock").write_text(f"{os.getpid()},123")      # the pid lives, its start time differs
    assert world.run("2027-01-05T20:00:00Z")[1]["last_sent_day"] == "2027-01-05"
