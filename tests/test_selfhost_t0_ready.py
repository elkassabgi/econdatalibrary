"""tools/selfhost/t0_ready.py - the check run before the CUTOVER flag is created (AR-153)."""
import json
import os
import shutil
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tools", "selfhost"))
import t0_ready as T  # noqa: E402


def _root(tmp_path, legacy_lines, legacy_d1):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "catalog_db_legacy.txt").write_text("# header\n" + "".join(l + "\n" for l in legacy_lines))
    (tmp_path / "tests" / "test_d1_remote.py").write_text(f"import os\nLEGACY_REMOTE_D1 = {legacy_d1!r}\n")
    return str(tmp_path)


def test_the_legacy_lists_must_be_empty(tmp_path):
    r = _root(tmp_path, ["a.py", "b.py"], {"x.py"})
    assert T.legacy_catalogue(r) == (False, "2 file(s) still open the catalogue outside core.catalog_path")
    assert T.legacy_remote_d1(r)[0] is False and T.legacy_remote_d1(r)[1].startswith("1 file(s)")


def test_empty_legacy_lists_pass(tmp_path):
    r = _root(tmp_path, [], set())
    assert T.legacy_catalogue(r)[0] is True and T.legacy_remote_d1(r)[0] is True


@pytest.mark.parametrize("written", ["frozenset({'a.py'})", "set(['a.py'])", "OTHER", "set(OTHER)", "{*OTHER}",
                                     # R1185: bound once, then changed - the change must be seen
                                     "set()\nLEGACY_REMOTE_D1 |= {'a.py'}", "set()\nLEGACY_REMOTE_D1.add('a.py')",
                                     "set()\nLEGACY_REMOTE_D1 = {'a.py'}", "set()\nLEGACY_REMOTE_D1.update(OTHER)"])
def test_a_list_it_cannot_read_is_a_failure_not_empty(tmp_path, written):
    """R1183: any call used to read as the empty set, so frozenset({...}) printed READY."""
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_d1_remote.py").write_text(f"OTHER = {{'x'}}\nLEGACY_REMOTE_D1 = {written}\n")
    ok, detail = T.legacy_remote_d1(str(tmp_path))
    assert not ok and "cannot tell" in detail


def test_a_bare_empty_set_is_empty(tmp_path):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_d1_remote.py").write_text("LEGACY_REMOTE_D1 = set()\n")
    assert T.legacy_remote_d1(str(tmp_path))[0] is True


def test_a_missing_legacy_list_is_a_failure_not_a_pass(tmp_path):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_d1_remote.py").write_text("OTHER = 1\n")
    assert T.legacy_remote_d1(str(tmp_path))[0] is False


def test_the_real_lists_are_read():
    """Control on the repo as it is today: the catalogue list is non-empty, so its check fails; the remote-D1
    list became empty on 2026-11-16 (tools/refresh_sec_edgar.py moved onto core.d1_remote), so its check passes
    - and says it counted zero, i.e. it really read the bare `set()` (a non-empty list fails test above)."""
    assert T.legacy_catalogue()[0] is False
    ok, why = T.legacy_remote_d1()
    assert ok is True and why.startswith("0 file(s)"), why


HAS_PS = bool(shutil.which("powershell") or shutil.which("pwsh"))
# Only a person's machine may go without PowerShell. In CI the tests run and fail, so they cannot go silent.
needs_ps = pytest.mark.skipif(not HAS_PS and not os.environ.get("CI"),
                              reason="needs PowerShell (it parses the launcher)")
HEAD = ("$repo = Split-Path -Parent $PSScriptRoot\n$pythonExe = 'python'\n"
        "function Say($m) { Write-Output $m }\n")
ASK = ("$cutOut = (Invoke-PassChild -LimitSec 120 -File $pythonExe -c \"import sys; sys.path.insert(0, r'$repo'); from core import cutover; "
       "print(int(cutover.is_cut_over()))\" 2>&1 | Out-String).Trim()\n"
       "$cutRc = $LASTEXITCODE\n")
STOP = "if ($cutRc -ne 0 -or ($cutOut -ne '0' -and $cutOut -ne '1')) {\n    Say 'x'\n    exit 2\n}\n"
SET = "$selfHosted = ($cutOut -eq '1')\n"
BACK = "if ($selfHosted) { $env:AQUEDUCT_BACKEND = 'selfhost' } else { $env:AQUEDUCT_BACKEND = 'r2' }\n"
PULL = "if ($selfHosted) { Say 'local' } else { & $pythonExe -m updater.run --pull-state }\n"
RUN = ("$srcArgs = @()\n"
       "$proc = Start-Process -FilePath $pythonExe -ArgumentList (@('-u','-m','updater.run') + $srcArgs) -PassThru\n")
GOOD = HEAD + ASK + STOP + SET + BACK + PULL + RUN
LOCAL = "$env:AQUEDUCT_BACKEND = 'selfhost'\n"


@needs_ps
@pytest.mark.parametrize("src,ok", [
    (LOCAL + RUN, True),
    ("$env:AQUEDUCT_BACKEND = 'r2'\n" + RUN, False),
    ("$env:AQUEDUCT_BACKEND = \"r2\"\n" + RUN, False),
    (LOCAL + "& $pythonExe -m updater.run --pull-state\n" + RUN, False),
    (LOCAL + "& $pythonExe -m updater.run --push-state\n" + RUN, False),
    ("# $env:AQUEDUCT_BACKEND = 'r2' (old)\n$env:AQUEDUCT_BACKEND = \"selfhost\"\n# --pull-state was here\n" + RUN, True),
    (LOCAL, False),                                                                # the updater never starts
    (RUN + LOCAL, False),                                                          # set too late
    (GOOD, True),
    (GOOD.replace("Say 'local'", "& $pythonExe -m updater.run --push-state"), False),     # a push in the T0 branch
    (GOOD + "& $pythonExe -m updater.run --push-state\n", False),                         # outside any branch
    (GOOD.replace("= 'selfhost' } else", "= 'r2' } else"), False),                 # r2 after T0
    (GOOD.replace("{ $env:AQUEDUCT_BACKEND = 'selfhost' }", "{ }"), False),        # not set after T0
    (GOOD + "$env:AQUEDUCT_BACKEND = 'r2'\n", False),                              # set back afterwards
    (GOOD + "$env:AQUEDUCT_BACKEND = $other\n", False),                            # a value it cannot read
    (GOOD + "Set-Item Env:AQUEDUCT_BACKEND r2\n", False),                          # another way to set it
    (GOOD + "[Environment]::SetEnvironmentVariable('AQUEDUCT_BACKEND', 'r2')\n", False),
    (GOOD.replace(SET, SET + "$selfHosted = $false\n"), False),                    # set twice
    (GOOD.replace(SET, SET + "$script:selfHosted = $false\n"), False),
    (GOOD.replace(SET, SET + "Set-Variable selfHosted $false\n"), False),
    (GOOD.replace(SET, "$selfHosted = $true\n"), False),                           # not from core.cutover
    (GOOD.replace(SET, "$selfHosted = ($cutOut -eq '0')\n"), False),               # the answer turned round
    (GOOD.replace(ASK, "$cutOut = '1'\n$cutRc = 0\n"), False),
    (GOOD.replace("cutover.is_cut_over()", "True"), False),                        # another question asked
    (GOOD.replace(STOP, ""), False),                                               # no stop on "cannot tell"
    (GOOD.replace("exit 2", "exit 0"), False),
    (GOOD.replace("    exit 2\n", ""), False),
    (HEAD + ASK + SET + BACK + PULL + STOP + RUN, False),                           # the stop comes too late
    (GOOD.replace("if ($selfHosted) { Say 'local' }", "if ($Only) { Say 'local' }"), False),
    (GOOD + "function Push { & $pythonExe -m updater.run --push-state }\nif ($selfHosted) { Push }\n", False),
    (GOOD + ". (Join-Path $PSScriptRoot 'not_there.ps1')\n", False),
    (GOOD + "if ($x) {\n", False),                                                 # does not parse
])
def test_the_launcher_check(tmp_path, src, ok):
    p = tmp_path / "run.ps1"
    p.write_text(src)
    got, detail = T.launcher(str(p))
    assert got is ok, detail
    assert "the probe stopped" not in detail, detail                               # a crash is not a finding


@needs_ps
@pytest.mark.parametrize("text,ok", [("# --push-state is not used here\n$a = 1\n", True),
                                     ("$env:AQUEDUCT_BACKEND = 'r2'\n", False),
                                     ("$selfHosted = $false\n", False),
                                     ("Import-Module x\n", False),
                                     ("exit 0\n", False)])
def test_a_dot_sourced_file_may_not_touch_the_cutover_names(tmp_path, text, ok):
    (tmp_path / "inc.ps1").write_text(text)
    p = tmp_path / "run.ps1"
    p.write_text(". (Join-Path $PSScriptRoot 'inc.ps1')\n" + GOOD)
    got, detail = T.launcher(str(p))
    assert got is ok, detail


@needs_ps
def test_the_real_launcher_is_self_hosted_once_the_flag_is_set():
    ok, detail = T.launcher()
    assert ok, detail
    assert "core.cutover" in detail, "it passes BECAUSE of the cutover test, not because the r2 road is gone"


@needs_ps
@pytest.mark.parametrize("old,new", [
    ("$selfHosted = ($cutOut -eq '1')", "$selfHosted = $false"),
    ("if ($selfHosted) { $env:AQUEDUCT_BACKEND = 'selfhost' } else { $env:AQUEDUCT_BACKEND = 'r2' }",
     "$env:AQUEDUCT_BACKEND = 'r2'"),
    ("if ($selfHosted) {\n    # the updater wrote the local state.db itself",
     "if ($false) {\n    # the updater wrote the local state.db itself"),
])
def test_the_real_launcher_fails_when_one_switch_is_broken(tmp_path, old, new):
    src = open(T.LAUNCHER, encoding="utf-8-sig").read().replace("\r\n", "\n")
    assert src.count(old) == 1, "precondition: the line this test breaks is there, once"
    for inc in ("cadence_decision.ps1", "pass_priority.ps1", "desktop_pass_plan.ps1"):
        shutil.copy(os.path.join(os.path.dirname(T.LAUNCHER), inc), tmp_path / inc)
    p = tmp_path / "run_local_heavy.ps1"
    p.write_text(src, encoding="utf-8-sig")
    assert T.launcher(str(p))[0] is True, "control: the unbroken copy passes"
    p.write_text(src.replace(old, new), encoding="utf-8-sig")
    assert T.launcher(str(p))[0] is False


BACK_LINE = BACK.rstrip("\n")
THEN = "$env:PYTHONUNBUFFERED = '1'"              # a line of the real launcher between the backend and the updater
SAYS = '    Say "after T0: no state pull - state.db is local (updater.run refuses a state pull after T0)"'


def _then(text):
    return [(THEN, THEN + "\n" + text)]


# Copies of the REAL launcher with one fault each. The first 19 are the ones that the review of 2026-12-23 found
# (rv_switch: 55 broken copies, 19 passed); the rest are the same faults written another way.
BROKEN = {
    "updater never run": [("'-u','-m','updater.run'", "'-u','-m','updater.nothing'")],
    "T0 branch exits first": [(BACK_LINE, "if ($selfHosted) { exit 0 }\n" + BACK_LINE)],
    "selfhost in a dead inner if": [(BACK_LINE, BACK_LINE.replace(
        "{ $env:AQUEDUCT_BACKEND = 'selfhost' }", "{ if ($false) { $env:AQUEDUCT_BACKEND = 'selfhost' } }"))],
    "selfhost in an uncalled function": [(BACK_LINE, "function Set-B { $env:AQUEDUCT_BACKEND = 'selfhost' }; "
                                                     "if (-not $selfHosted) { $x = 1 }")],
    "selfhost after the updater": [(BACK_LINE, "$x = 1"),
                                   ("\nexit $rc", "\nif ($selfHosted) { $env:AQUEDUCT_BACKEND = 'selfhost' }\nexit $rc")],
    "question patched": [('-c "import sys; ', '-c "import sys; print=lambda v: sys.stdout.write(str(0)); ')],
    "question only in a comment": [('-c "import sys; sys.path', '-c "print(0) # import sys; sys.path')],
    "answer replaced": [(" 2>&1 | Out-String).Trim()\n    $cutRc", " 2>&1 | Out-String).Trim() -replace '1','0'\n    $cutRc")],
    "another checkout asked": [("sys.path.insert(0, r'$repo')", "sys.path.insert(0, r'D:/old')")],
    "name by concat": _then("Set-Item ('Env:AQUEDUCT_' + 'BACKEND') 'r2'"),
    "name by variable": _then("$n = 'BACKEND'; Set-Item \"Env:AQUEDUCT_$n\" 'r2'"),
    "wildcard remove": _then("Remove-Item Env:AQUEDUCT_*"),
    "pull by concat": _then("& $pythonExe -m updater.run ('--pull-' + 'state')"),
    "pull by variable": _then("$w = 'pull'; & $pythonExe -m updater.run \"--$w-state\""),
    "pull short form": _then("& $pythonExe -m updater.run --pull"),
    "Set-Variable by concat": _then("Set-Variable -Name ('self' + 'Hosted') -Value $false"),
    "child script with a limit": _then("Invoke-PassChild -LimitSec 5 -File powershell -File other.ps1"),
    "pull with a limit": _then("Invoke-PassChild -LimitSec 5 -File $pythonExe -m updater.run --pull"),
    "child script": _then("& (Join-Path $PSScriptRoot 'other.ps1')"),
    "Import-Module": _then("Import-Module (Join-Path $PSScriptRoot 'other.psm1')"),
    "stop has an early exit 0": [(STOP.split("\n")[0], STOP.split("\n")[0] + " if ($true) { exit 0 }")],
    # the same faults, written another way
    "T0 branch breaks out": [(BACK_LINE, BACK_LINE + "\nif ($selfHosted) { break }")],
    "exit at script level": _then("exit 0"),
    "exit behind if ($true)": _then("if ($true) { exit 0 }"),
    "exit by .NET": _then("[Environment]::Exit(0)"),
    "exit inside a function": _then("function Stop-It { exit 0 }\nStop-It"),
    "exit in a copy of the answer": _then("$local2 = $selfHosted\nif ($local2) { exit 0 }"),
    "exit on the raw answer": _then("if ($cutOut -eq '1') { exit 0 }"),
    "stop has an early exit behind a test": [(STOP.split("\n")[0], STOP.split("\n")[0] + " if ($Only) { exit 0 }")],
    "updater in a branch": [("try {\n    $proc = Start-Process", "if ($Only) { try {\n    $proc = Start-Process"),
                            ("\n# Cache the handle", " }\n# Cache the handle")],
    "updater twice": _then("Start-Process -FilePath $pythonExe -ArgumentList (@('-u','-m','updater.run') + $srcArgs)"),
    "pull in the updater's arguments": [("$srcArgs = @()", "$srcArgs = @('--pull')")],
    "built argument for the updater": [("$srcArgs = @()", "$srcArgs = @(); $srcArgs += \"--$w-state\"")],
    "another folder": _then("Set-Location 'D:/old'"),
    "another repo": _then("$repo = 'D:/old'"),
    "another python": _then("$pythonExe = 'C:/other/run.cmd'"),
    "another shell": _then("cmd /c \"python -m x\""),
    "text run as code": _then("Invoke-Expression $x"),
    "block run as code": _then("& ([scriptblock]::Create($x))"),
    "command replaced by a function": _then("function Start-Process { Write-Output 'no' }"),
    "pull in the T0 branch": [(SAYS, SAYS + "\n    & $pythonExe -m updater.run --pull-state")],
    # the start of the publish round
    "publish: another program": [("-FilePath $pythonExe -ArgumentList $pubArgs", "-FilePath $other -ArgumentList $pubArgs")],
    "publish: another folder": [("$pubArgs -WorkingDirectory $repo", "$pubArgs -WorkingDirectory 'D:/old'")],
    "publish: it waits": [("-PassThru -RedirectStandardOutput $pubLog", "-Wait -PassThru -RedirectStandardOutput $pubLog")],
    "publish: other arguments": [("'tools\\publish_local_crawl.py', '--source'", "'tools\\other.py', '--source'")],
    "publish: arguments set again": [("$pub = Start-Process", "$pubArgs = @('-m', 'x')\n            $pub = Start-Process")],
    "publish: before the updater": _then(T.PUBLISH_START.replace("` ", "`\n")),
}


def _real(tmp_path):
    for inc in ("cadence_decision.ps1", "pass_priority.ps1", "desktop_pass_plan.ps1"):
        shutil.copy(os.path.join(os.path.dirname(T.LAUNCHER), inc), tmp_path / inc)
    return open(T.LAUNCHER, encoding="utf-8-sig").read().replace("\r\n", "\n")


@needs_ps
@pytest.mark.parametrize("name", sorted(BROKEN))
def test_a_broken_copy_of_the_real_launcher_is_refused(tmp_path, name):
    src = _real(tmp_path)
    for old, new in BROKEN[name]:
        assert src.count(old) == 1, f"precondition: the text this breaks is there, once: {old[:60]}"
        src = src.replace(old, new)
    p = tmp_path / "run_local_heavy.ps1"
    p.write_text(src, encoding="utf-8-sig")
    ok, detail = T.launcher(str(p))
    assert ok is False
    assert "cannot tell" not in detail, f"it must be refused for its fault, not because it does not parse: {detail}"


@needs_ps
@pytest.mark.parametrize("text", ["", "# $env:AQUEDUCT_BACKEND = 'r2' --pull-state", "$env:FOO = 'r2'",
                                  "Say 'a new line of text'"])
def test_a_harmless_change_of_the_real_launcher_passes(tmp_path, text):
    p = tmp_path / "run_local_heavy.ps1"
    p.write_text(_real(tmp_path).replace(THEN, THEN + "\n" + text), encoding="utf-8-sig")
    ok, detail = T.launcher(str(p))
    assert ok, detail


@needs_ps
def test_the_publish_round_is_known_only_after_the_updater(tmp_path):
    line = "$pubArgs = " + T.PUBLISH_ARGS[len("Equals "):] + "\n" + T.PUBLISH_START.replace("` ", "`\n") + "\n"
    p = tmp_path / "run.ps1"
    for src, ok in ((GOOD + line, True), (GOOD.replace(RUN, line + RUN), False), (HEAD + ASK + STOP + SET + BACK + line, False)):
        p.write_text(src)
        got, detail = T.launcher(str(p))
        assert got is ok, detail
        assert ("a command this does not know: Start-Process" in detail) is not ok, detail


@pytest.mark.skipif(not os.environ.get("CI"), reason="only CI must have PowerShell")
def test_ci_has_a_powershell():
    assert HAS_PS, "no PowerShell in CI: the launcher check is not tested"


def test_the_launcher_is_the_text_a_reviewer_read():
    """Fails when the launcher or a file it loads changed. Do the review step at LAUNCHER_REVIEWED in t0_ready.py and
    put the new value there in the same commit."""
    ok, detail = T.launcher_reviewed()
    assert ok, detail
    assert ("launcher-reviewed", T.launcher_reviewed) in T.CHECKS


def test_every_file_the_launcher_loads_is_reviewed():
    src = open(T.LAUNCHER, encoding="utf-8-sig").read()
    loaded = [l.strip() for l in src.splitlines() if l.strip().startswith(". ")]
    assert {f". (Join-Path $PSScriptRoot '{n}')" for n in T.LAUNCHER_REVIEWED} == set(loaded) | {
        ". (Join-Path $PSScriptRoot 'run_local_heavy.ps1')"}


def _three(tmp_path, change=None, eol=b"\n"):
    for name in T.LAUNCHER_REVIEWED:
        data = open(os.path.join(os.path.dirname(T.LAUNCHER), name), "rb").read().replace(b"\r\n", b"\n")
        if name == change:
            data += b"# one more line\n"
        (tmp_path / name).write_bytes(data.replace(b"\n", eol))
    return T.launcher_reviewed(str(tmp_path))


@pytest.mark.parametrize("eol", [b"\n", b"\r\n"])
def test_the_reviewed_text_passes_with_either_line_end(tmp_path, eol):
    ok, detail = _three(tmp_path, eol=eol)
    assert ok, detail


@pytest.mark.parametrize("name", sorted(T.LAUNCHER_REVIEWED))
def test_one_more_line_in_any_of_the_files_is_refused(tmp_path, name):
    ok, detail = _three(tmp_path, change=name)
    assert not ok and detail.startswith(name) and detail.count("not the reviewed text") == 1, detail


@pytest.mark.parametrize("name", sorted(T.LAUNCHER_REVIEWED))
def test_a_missing_launcher_file_is_refused(tmp_path, name):
    _three(tmp_path)
    (tmp_path / name).unlink()
    ok, detail = T.launcher_reviewed(str(tmp_path))
    assert not ok and "cannot read it" in detail


def test_no_powershell_is_a_failure_not_a_pass(monkeypatch):
    def missing(cmd, **kw):
        raise FileNotFoundError(cmd[0])
    monkeypatch.setattr(T.subprocess, "run", missing)
    ok, detail = T.launcher()
    assert not ok and "cannot tell" in detail


def _gh(states):
    def run(cmd, **kw):
        assert cmd[:3] == ["gh", "workflow", "list"]
        out = [{"name": n, "path": f".github/workflows/{n}.yml", "state": s} for n, s in states.items()]
        return types.SimpleNamespace(returncode=0, stdout=json.dumps(out), stderr="")
    return run


def test_ci_writers_must_all_be_disabled():
    off = {n: "disabled_manually" for n in T.CI_WRITERS}
    assert T.ci_writers(_gh({**off, "selfhost-watch": "active"})) == (True, "all disabled")
    ok, detail = T.ci_writers(_gh({**off, "updater-heavy": "active"}))
    assert not ok and "updater-heavy=active" in detail
    ok, detail = T.ci_writers(_gh({n: s for n, s in off.items() if n != "sec-edgar-daily"}))
    assert not ok and "sec-edgar-daily=MISSING" in detail


def test_gh_failing_is_a_failure():
    fail = lambda *a, **k: types.SimpleNamespace(returncode=1, stdout="", stderr="auth required")  # noqa: E731
    assert T.ci_writers(fail)[0] is False


def test_the_preflight_check_restores_what_it_changed(monkeypatch):
    from core import cutover
    before = cutover.is_cut_over
    monkeypatch.setenv("AQUEDUCT_BACKEND", "r2")
    ok, detail = T.preflight()
    assert not ok and "must be" in detail, "a worktree is not the production checkout"
    assert cutover.is_cut_over is before and os.environ["AQUEDUCT_BACKEND"] == "r2"


def test_ready_only_when_every_check_passes(monkeypatch, capsys):
    monkeypatch.setattr(T, "CHECKS", [("a", lambda: (True, "x")), ("b", lambda: (True, "y"))])
    assert T.main() == 0 and capsys.readouterr().out.strip().endswith("READY")
    monkeypatch.setattr(T, "CHECKS", [("a", lambda: (True, "x")), ("b", lambda: (False, "y"))])
    assert T.main() == 1 and "NOT READY" in capsys.readouterr().out


def test_a_check_that_cannot_run_is_a_failure(monkeypatch, capsys):
    def boom():
        raise OSError("no network")
    monkeypatch.setattr(T, "CHECKS", [("a", lambda: (True, "x")), ("edge-state", boom)])
    assert T.main() == 1
    out = capsys.readouterr().out
    assert "FAIL  edge-state" in out and "could not check" in out


def test_the_state_db_check(tmp_path):
    import sqlite3
    assert T.state_db(str(tmp_path / "none.db"))[0] is False
    p = tmp_path / "state.db"
    c = sqlite3.connect(p)
    c.executescript("CREATE TABLE unit_state (source_id TEXT, unit_id TEXT);"
                    "CREATE TABLE source_state (source_id TEXT);")
    c.commit()
    assert T.state_db(str(p))[0] is False, "empty tables: /v1/last-updates would be empty"
    c.execute("INSERT INTO unit_state VALUES ('ecb', '_all')")
    c.execute("INSERT INTO source_state VALUES ('ecb')")
    c.commit()
    c.close()
    assert T.state_db(str(p))[0] is True


def test_a_d1_only_source_without_a_local_writer_is_not_ready(monkeypatch):
    """R1191 finding 1: sec_edgar's freshness lives only in D1 (R737: the catalogue copy is not its truth)."""
    from core import sync_state_d1
    assert sync_state_d1.LOCAL_FRESHNESS_WRITERS == {"sec_edgar": "core.sec_edgar_local"}, "the real registry"
    assert T.d1_only_sources()[0] is True, "the real writer imports and has data_through"
    monkeypatch.setattr(sync_state_d1, "LOCAL_FRESHNESS_WRITERS", {})
    ok, detail = T.d1_only_sources()
    assert ok is False and "sec_edgar" in detail, "without a writer the source is named"
    monkeypatch.setattr(sync_state_d1, "LOCAL_FRESHNESS_WRITERS", {"sec_edgar": "no.such.module"})
    ok, detail = T.d1_only_sources()
    assert ok is False and "ModuleNotFoundError" in detail, "R1195: a name alone passed"
    monkeypatch.setattr(sync_state_d1, "LOCAL_FRESHNESS_WRITERS", {"sec_edgar": "json"})
    assert T.d1_only_sources() == (False, "writers that cannot run: sec_edgar=json (no data_through)")
    fake = types.ModuleType("fake_sec_writer")
    fake.data_through = lambda conn: "2026-09-04"
    monkeypatch.setitem(sys.modules, "fake_sec_writer", fake)
    monkeypatch.setattr(sync_state_d1, "LOCAL_FRESHNESS_WRITERS", {"sec_edgar": "fake_sec_writer"})
    assert T.d1_only_sources()[0] is True
    monkeypatch.setattr(sync_state_d1, "DATA_THROUGH_FROM_D1", frozenset({"sec_edgar", "other"}))
    ok, detail = T.d1_only_sources()
    assert ok is False and "other" in detail and "sec_edgar" not in detail
    assert ("d1-only-sources", T.d1_only_sources) in T.CHECKS


# ---- R1207: the 13F gate and the drained CI, as checks, not plan prose ------------------------------------------
def _runs(by_workflow, rc=0):
    def run(cmd, **kw):
        assert cmd[:3] == ["gh", "run", "list"] and "--workflow" in cmd
        wf = cmd[cmd.index("--workflow") + 1].replace(".yml", "")
        out = [{"databaseId": i, "status": s, "headSha": "abc"} for i, s in enumerate(by_workflow.get(wf, []))]
        return types.SimpleNamespace(returncode=rc, stdout=json.dumps(out), stderr="auth required" if rc else "")
    return run


def test_ci_drained_needs_every_run_completed():
    done = {n: ["completed", "completed"] for n in T.CI_WRITERS}
    assert T.ci_drained(_runs(done)) == (True, "no run left to happen")
    for status in ("queued", "in_progress", "pending", "waiting", "requested"):
        ok, detail = T.ci_drained(_runs({**done, "updater-heavy": ["completed", status]}))
        assert not ok and f"updater-heavy#1={status}" in detail, (status, detail)
    assert T.ci_drained(_runs(done, rc=1))[0] is False, "gh failing is a failure, never a pass"


def _registry(tmp_path, ids, with_module=True):
    (tmp_path / "updater").mkdir(exist_ok=True)
    (tmp_path / "updater" / "registry.yaml").write_text(
        "sources:\n" + "".join(f"- source_id: {i}\n" for i in ids), encoding="utf-8")
    if with_module:
        (tmp_path / "updater" / "state_migrations.py").write_text("# the move\n", encoding="utf-8")
    return str(tmp_path)


@pytest.fixture
def fake_move(monkeypatch, tmp_path):
    """updater.state_migrations as the 13F branch ships it: pending(conn) -> rows left to move."""
    left = {"n": 0}
    mod = types.SimpleNamespace(pending=lambda con: left["n"])
    import updater
    monkeypatch.setitem(sys.modules, "updater.state_migrations", mod)
    monkeypatch.setattr(updater, "state_migrations", mod, raising=False)
    db = tmp_path / "state.db"
    import sqlite3
    sqlite3.connect(db).close()
    return left, str(db)


def test_thirteen_f_needs_the_rename_in_this_checkout(tmp_path, fake_move):
    left, db = fake_move
    ok, detail = T.thirteen_f(_registry(tmp_path, ["sec_edgar", "ecb"]), db)
    assert not ok and "not in this checkout" in detail, "an entry still named sec_edgar is the R1193 collision"
    ok, detail = T.thirteen_f(_registry(tmp_path, ["ecb"]), db)
    assert not ok and "sec_edgar_13f=False" in detail


def test_thirteen_f_needs_the_move_module_and_nothing_left_to_move(tmp_path, fake_move):
    left, db = fake_move
    root = tmp_path / "noshim"
    root.mkdir()
    ok, detail = T.thirteen_f(_registry(root, ["sec_edgar_13f"], with_module=False), db)
    assert not ok and "state_migrations.py is missing" in detail
    root = _registry(tmp_path, ["sec_edgar_13f", "ecb"])
    left["n"] = 13
    ok, detail = T.thirteen_f(root, db)
    assert not ok and "13 13F row(s) still under sec_edgar" in detail
    left["n"] = 0
    assert T.thirteen_f(root, db) == (True, f"{db}: moved")


def test_this_checkout_is_not_ready_until_the_13f_rename_merges():
    """While this branch's registry still names the 13F entry sec_edgar, T0 must be refused - the ordering
    R1207 asked for, measured on the real file (flip this when the 13F branch has merged)."""
    import yaml
    ids = {s.get("source_id") for s in yaml.safe_load(open(os.path.join(ROOT, "updater", "registry.yaml"),
                                                            encoding="utf-8"))["sources"]}
    if "sec_edgar" in ids:
        ok, detail = T.thirteen_f()
        assert not ok and "not in this checkout" in detail
    assert ("thirteen-f", T.thirteen_f) in T.CHECKS and ("ci-drained", T.ci_drained) in T.CHECKS


def test_retired_tools_fails_while_a_retired_file_is_present(tmp_path):
    """Can fail: a retired file in the checkout is NOT READY, and the line names it, its reason and when to delete
    it; with the file gone the check passes."""
    (tmp_path / "tools").mkdir()
    f = tmp_path / "tools" / "refresh_r2_catalog.py"
    f.write_text("x = 1\n")
    ok, detail = T.retired_tools(str(tmp_path))
    assert not ok
    assert "tools/refresh_r2_catalog.py" in detail and T.RETIRE_AT_T0["tools/refresh_r2_catalog.py"] in detail
    assert "ci-drained" in detail
    f.unlink()
    assert T.retired_tools(str(tmp_path)) == (True, f"{len(T.RETIRE_AT_T0)} retired, none left")


def test_retired_tools_reads_the_real_checkout():
    """Control on this checkout: the check fails exactly while a RETIRE_AT_T0 file is still here (today:
    tools/refresh_r2_catalog.py, which the CI writers' R2 catalogue copy still needs before T0)."""
    assert "tools/refresh_r2_catalog.py" in T.RETIRE_AT_T0
    present = [p for p in T.RETIRE_AT_T0 if os.path.exists(os.path.join(ROOT, *p.split("/")))]
    ok, detail = T.retired_tools()
    assert ok is (not present), detail
    for p in present:
        assert p in detail


def test_refresh_r2_catalog_is_retired_not_exempted():
    """The owner's decision (2026-11-17) is to delete it at T0, not to exempt it from the catalogue ratchet. While
    the file exists it stays on tests/catalog_db_legacy.txt, so legacy-catalogue and retired-tools both refuse T0;
    exempting it instead must also take it off RETIRE_AT_T0 - a visible change of the decision."""
    p = "tools/refresh_r2_catalog.py"
    if os.path.exists(os.path.join(ROOT, *p.split("/"))):
        with open(os.path.join(ROOT, "tests", "catalog_db_legacy.txt"), encoding="utf-8") as fh:
            legacy = {l.strip() for l in fh if l.strip() and not l.startswith("#")}
        assert p in legacy


def test_refresh_r2_catalog_is_not_deleted_while_a_workflow_still_pulls_its_copy():
    """The real ordering guard (review of this step, finding 1): main() runs every check, so the position in CHECKS
    orders nothing. The risk is a deletion PR merged while updater-daily/updater-heavy still pull the R2 catalogue
    copy every run - the copy would then go stale with no tool to refresh it. So while any workflow names the
    object, the tool must exist; the deletion PR removes those pull steps with the tool."""
    wf_dir = os.path.join(ROOT, ".github", "workflows")
    pulling = [f for f in sorted(os.listdir(wf_dir)) if f.endswith((".yml", ".yaml"))
               and "_aqueduct/catalog.db.zst" in open(os.path.join(wf_dir, f), encoding="utf-8").read()]
    if pulling:
        assert os.path.isfile(os.path.join(ROOT, "tools", "refresh_r2_catalog.py")), (
            f"{pulling} still pull the R2 catalogue copy: delete tools/refresh_r2_catalog.py only with those steps, "
            "after the CI writers are disabled and drained")


def test_retired_tools_counts_a_dangling_link_as_present(tmp_path):
    """lexists, not exists: a link left where the file was is not a deletion."""
    (tmp_path / "tools").mkdir()
    link = tmp_path / "tools" / "refresh_r2_catalog.py"
    try:
        link.symlink_to(tmp_path / "gone.py")
    except (OSError, NotImplementedError):
        pytest.skip("this OS or account cannot create a symlink")
    assert T.retired_tools(str(tmp_path))[0] is False


def test_retired_tools_is_listed_after_ci_drained_and_before_the_flag():
    """Readability only: main() runs every check whatever the order, so this pins how the line reads, not when the
    deletion happens (the workflow test above guards that)."""
    names = [n for n, _ in T.CHECKS]
    assert ("retired-tools", T.retired_tools) in T.CHECKS
    assert names.index("ci-writers") < names.index("ci-drained") < names.index("retired-tools") < names.index("flag")


def test_it_writes_nothing():
    """No write verb in the tool: it only reads files, runs pytest and gh list, and GETs the edge."""
    src = open(os.path.join(ROOT, "tools", "selfhost", "t0_ready.py"), encoding="utf-8").read()
    for verb in ("open(p, \"w\"", "write_text", ".write(", "os.remove", "shutil", "execute_wrangler",
                 "workflow disable", "workflow enable"):
        assert verb not in src, verb


def test_thirteen_f_refuses_a_registry_that_still_names_sec_edgar_too(tmp_path, fake_move):
    """R1211: the "no sec_edgar entry" half was untested - the only case with sec_edgar lacked sec_edgar_13f,
    so the other half refused it. Both present is still the collision."""
    left, db = fake_move
    ok, detail = T.thirteen_f(_registry(tmp_path, ["sec_edgar", "sec_edgar_13f"]), db)
    assert not ok and "sec_edgar=True" in detail


def test_thirteen_f_never_creates_a_missing_state_db(tmp_path, fake_move):
    """R1211: opened read-write, a missing state.db was created empty and read as "moved" - a false pass."""
    root = _registry(tmp_path, ["sec_edgar_13f"])
    missing = tmp_path / "no" / "state.db"
    missing.parent.mkdir()
    with pytest.raises(Exception):
        T.thirteen_f(root, str(missing))
    assert not missing.exists(), "the check created the file it reads"


WF_STEP = ("      - name: Check the workstation watchdog's heartbeat\n"
           "        if: ${{ always() && (vars.GUARD_HEARTBEAT_URL != '' || vars.SELFHOST_NO_WRITES_SINCE != '') }}\n"
           "        run: python -B tools/guard_heartbeat.py --check --from-url \"${{ vars.GUARD_HEARTBEAT_URL }}\""
           " --after-t0 \"${{ vars.SELFHOST_NO_WRITES_SINCE }}\"\n")
# THE COMMITTED WORKFLOW is the positive control (R1235): the allowlist must accept the file this branch ships
WF_WITH = open(os.path.join(ROOT, ".github", "workflows", "selfhost-watch.yml"), encoding="utf-8").read()
assert WF_STEP in WF_WITH, "the committed selfhost-watch.yml changed its heartbeat step - update WF_STEP and the check"


def _gh_hb(var, watch_state, main_wf=WF_WITH, var_rc=None, fetch_rc=0, main_only=True):
    def run(cmd, **kw):
        if cmd[:3] == ["gh", "variable", "get"]:
            rc = var_rc if var_rc is not None else (0 if var else 1)
            return types.SimpleNamespace(returncode=rc, stdout=(var or "") + "\n", stderr="HTTP 401" if rc else "")
        if cmd[:2] == ["git", "-C"] and "fetch" in cmd:
            assert cmd[-2:] == ["origin", "main"]
            return types.SimpleNamespace(returncode=fetch_rc, stdout="", stderr="offline" if fetch_rc else "")
        if cmd[:2] == ["git", "-C"] and "show" in cmd:
            assert kw.get("encoding") == "utf-8", "the pinned file is read as UTF-8, never the locale codec (R1241)"
            ref_ok = cmd[-1] == "origin/main:.github/workflows/selfhost-watch.yml" or not main_only
            return types.SimpleNamespace(returncode=0 if (main_wf is not None and ref_ok) else 128,
                                         stdout=main_wf or "", stderr="")
        return _gh({"selfhost-watch": watch_state})(cmd, **kw)
    return run


def test_the_heartbeat_needs_a_reader_before_t0():
    """R1226: T0 switches off the beat's only reader; nothing required the new one."""
    url = "https://edge.example/v1/guard-heartbeat"
    ok, detail = T.heartbeat_reader(_gh_hb(None, "active"), check=lambda u, a: 0)
    assert not ok and "not set, or gh cannot tell" in detail
    ok, detail = T.heartbeat_reader(_gh_hb("", "active", var_rc=0), check=lambda u, a: 0)
    assert not ok and "is empty" in detail
    ok, detail = T.heartbeat_reader(_gh_hb(url, "disabled_manually"), check=lambda u, a: 0)
    assert not ok and "selfhost-watch is disabled_manually" in detail
    assert T.heartbeat_reader(_gh_hb(url, "active"), check=lambda u, a: 1)[0] is False, "a stale beat fails"
    seen = []
    assert T.heartbeat_reader(_gh_hb(url, "active"), check=lambda u, a: seen.append(u) or 0)[0] is True
    assert seen == [url]
    assert ("heartbeat-reader", T.heartbeat_reader) in T.CHECKS
    # R1228: main's workflow must hold the step; a gh failure is reported as one; the age limit is 45 minutes
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", main_wf="steps: []\n"), check=lambda u, a: 0)
    assert not ok and "does not run guard_heartbeat.py" in detail
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", main_wf=None), check=lambda u, a: 0)
    assert not ok
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", var_rc=1), check=lambda u, a: 0)
    assert not ok and "failed (HTTP 401)" in detail, "a gh failure with a URL on stdout is still a failure"
    ages = []
    T.heartbeat_reader(_gh_hb(url, "active"), check=lambda u, a: ages.append(a) or 0)
    assert ages == [45.0]
    # R1230: a failed fetch is "cannot tell", and the step must really run the check
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", fetch_rc=128), check=lambda u, a: 0)
    assert not ok and "fetch origin main failed" in detail

IF_ = "if: ${{ always() && (vars.GUARD_HEARTBEAT_URL != '' || vars.SELFHOST_NO_WRITES_SINCE != '') }}"
RUN_ = ("run: python -B tools/guard_heartbeat.py --check --from-url \"${{ vars.GUARD_HEARTBEAT_URL }}\""
        " --after-t0 \"${{ vars.SELFHOST_NO_WRITES_SINCE }}\"")
assert IF_ in WF_WITH and RUN_ in WF_WITH, "a plant that replaces nothing tests nothing"
JOB_ = "  watch:\n    runs-on: ubuntu-latest\n"
BAD_WORKFLOWS = {
    # R1230
    "commented out": WF_WITH.replace(WF_STEP, "".join("#" + ln + "\n" for ln in WF_STEP.splitlines())),
    "step if false": WF_WITH.replace(IF_, "if: false"),
    "an echo": WF_WITH.replace("run: python -B tools/", "run: echo python -B tools/"),
    "job if false": WF_WITH.replace(JOB_, "  watch:\n    if: false\n    runs-on: ubuntu-latest\n"),
    # R1235 - each passed the deny-list
    "no schedule": WF_WITH.replace("  schedule:\n", "  push:\n").replace("    - cron: '41 6 * * *'", "    branches: [main]")
                          .replace("    - cron: '17 22 * * *'\n", ""),
    # T0 plan B39, C11: the second run must be there
    "no afternoon run": WF_WITH.replace("    - cron: '17 22 * * *'\n", ""),
    # T0 plan B39, L3: without the flag a missing field is only a note
    "the T0 date is not given": WF_WITH.replace(" --after-t0 \"${{ vars.SELFHOST_NO_WRITES_SINCE }}\"", ""),
    "skipped after T0 when the URL is empty": WF_WITH.replace(IF_, "if: ${{ always() && vars.GUARD_HEARTBEAT_URL != '' }}"),
    "continue-on-error": WF_WITH.replace(IF_, IF_ + "\n        continue-on-error: true"),
    "|| true": WF_WITH.replace(RUN_, RUN_ + " || true"),
    "if without always()": WF_WITH.replace(IF_, "if: ${{ vars.GUARD_HEARTBEAT_URL != '' }}"),
    "if only when unset": WF_WITH.replace(IF_, "if: ${{ always() && vars.GUARD_HEARTBEAT_URL == '' }}"),
    "job ${{false}}": WF_WITH.replace(JOB_, "  watch:\n    if: ${{false}}\n    runs-on: ubuntu-latest\n"),
    "job if never fires": WF_WITH.replace(JOB_, "  watch:\n    if: github.event_name == 'release'\n"
                                                "    runs-on: ubuntu-latest\n"),
    "needs a disabled job": WF_WITH.replace("jobs:\n", "jobs:\n  off:\n    if: false\n    runs-on: ubuntu-latest\n"
                                                        "    steps:\n      - run: 'true'\n", 1)
                                   .replace(JOB_, "  watch:\n    needs: off\n    runs-on: ubuntu-latest\n"),
    "only in a comment of a multi-line run": WF_WITH.replace(
        RUN_, "run: |\n          # python -B tools/guard_heartbeat.py --check --from-url \"${{ vars.GUARD_HEARTBEAT_URL }}\"\n"
              "          echo skipped"),
    "a shell that swallows it": WF_WITH.replace(IF_, IF_ + "\n        shell: bash {0} || true"),
    "defaults": WF_WITH.replace("jobs:\n", "defaults:\n  run:\n    shell: bash {0}\njobs:\n", 1),
    # R1236 - each passed the step allowlist; the whole-document comparison refuses them
    "job-level defaults": WF_WITH.replace(JOB_, JOB_ + "    defaults:\n      run:\n        shell: 'true {0}'\n"),
    "a cron that never fires": WF_WITH.replace("'41 6 * * *'", "'0 0 31 2 *'"),
    "a cron that is not a cron": WF_WITH.replace("'41 6 * * *'", "'never'"),
    "an empty cron": WF_WITH.replace("'41 6 * * *'", "''"),
    "an earlier step rewrites the script": WF_WITH.replace(
        "      - name: Check the edge\n",
        "      - run: echo 'raise SystemExit(0)' > tools/guard_heartbeat.py\n      - name: Check the edge\n"),
    "an earlier step writes GITHUB_ENV": WF_WITH.replace(
        "      - name: Check the edge\n",
        "      - run: echo 'PYTHONSTARTUP=x' >> $GITHUB_ENV\n      - name: Check the edge\n"),
    "a job env": WF_WITH.replace(JOB_, JOB_ + "    env:\n      PYTHONPATH: planted\n"),
    "a runner no one serves": WF_WITH.replace("runs-on: ubuntu-latest", "runs-on: no-such-runner"),
    "job continue-on-error": WF_WITH.replace(JOB_, JOB_ + "    continue-on-error: true\n"),
}


@pytest.mark.parametrize("name", ["an empty cron", "a cron that is not a cron", "job continue-on-error",
                                  "job-level defaults", "a job env", "a runner no one serves"])
def test_the_step_check_itself_refuses_the_job_shapes(name):
    """Pinned on the structural check alone, not only through the whole-document comparison (R1236 mutants A8
    and A10 survived because only the comparison refused them)."""
    assert not T._runs_the_heartbeat_check(BAD_WORKFLOWS[name])


def test_the_committed_workflow_is_the_pinned_one():
    """Editing selfhost-watch.yml without the pin in t0_ready.py fails here (R1238): the gate's constant is the
    visible edit a review of the change sees. Line ends do not matter; any other byte does."""
    assert T._is_reviewed_workflow(WF_WITH), "the committed workflow changed - review it, then update the pin"
    raw = open(os.path.join(ROOT, ".github", "workflows", "selfhost-watch.yml"), "rb").read()
    assert all(b < 128 for b in raw), "keep the workflow ASCII: the pin is a digest of its decoded text (R1241)"
    assert T._is_reviewed_workflow(WF_WITH.replace("\n", "\r\n"))
    assert not T._is_reviewed_workflow(WF_WITH + "\n# a comment\n")


# R1238: shapes PyYAML parses alike and GitHub does not - refused by the byte pin even where the step check (and a
# parsed comparison) would have passed them
YAML_QUIRKS = {
    "on spelled yes": WF_WITH.replace("\non:\n", "\nyes:\n"),
    "on spelled On": WF_WITH.replace("\non:\n", "\nOn:\n"),
    "a duplicate run key": WF_WITH.replace(
        "        run: python -B tools/guard_heartbeat.py",
        "        run: 'true'\n        run: python -B tools/guard_heartbeat.py"),
}


@pytest.mark.parametrize("name", sorted(YAML_QUIRKS))
def test_yaml_quirks_are_refused(name):
    bad = YAML_QUIRKS[name]
    assert bad != WF_WITH, "precondition"
    url = "https://edge.example/v1/guard-heartbeat"
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", main_wf=bad), check=lambda u, a: 0)
    assert not ok and "does not run guard_heartbeat.py" in detail, name


def test_the_step_check_refuses_workflow_env_and_any_bad_cron():
    """R1238 mutants A7 (workflow env allowed) and A8 (`any` cron valid instead of `all`) survived."""
    assert not T._runs_the_heartbeat_check(WF_WITH.replace("\npermissions:", "\nenv:\n  X: y\npermissions:", 1))
    two = WF_WITH.replace("    - cron: '41 6 * * *'", "    - cron: '41 6 * * *'\n    - cron: 'never'")
    assert two != WF_WITH and not T._runs_the_heartbeat_check(two)


@pytest.mark.parametrize("name", sorted(BAD_WORKFLOWS))
def test_a_workflow_that_does_not_read_the_beat_is_refused(name):
    bad = BAD_WORKFLOWS[name]
    assert bad != WF_WITH, f"precondition: the {name!r} variant changed the workflow"
    url = "https://edge.example/v1/guard-heartbeat"
    ok, detail = T.heartbeat_reader(_gh_hb(url, "active", main_wf=bad), check=lambda u, a: 0)
    assert not ok and "does not run guard_heartbeat.py" in detail, name


def test_the_committed_workflow_is_accepted():
    assert T._runs_the_heartbeat_check(WF_WITH)


def test_the_stats_object_must_be_in_the_served_store():
    class S:
        def __init__(self, raw):
            self.raw = raw

        def get(self, key):
            assert key == "_aqueduct/stats.json"
            return self.raw
    assert T.served_stats(S(None))[0] is False
    assert T.served_stats(S(b'{"as_of": "2026-09'))[0] is False
    ok, detail = T.served_stats(S(b'{"as_of": "2026-09-24"}'))
    assert ok and "2026-09-24" in detail
    assert ("served-stats", T.served_stats) in T.CHECKS


_GOOD_GUARD = ("$jobs = @(\n  @{ n = 'a'; match = 'a.py'; args = @('jobs/a.py') },\n"
               "  @{ n = 'statcan_selfhost'; match = 'statcan_selfhost_lane.py'; "
               "args = @('-u', 'jobs/statcan_selfhost_lane.py') }\n)\n")


def _post_t0_tree(tmp_path, lane_text="POST_T0_READY = True\n", guard=_GOOD_GUARD):
    (tmp_path / "jobs").mkdir(exist_ok=True)
    (tmp_path / "jobs" / "statcan_selfhost_lane.py").write_text(lane_text, encoding="utf-8")
    g = tmp_path / "post_t0_guard.ps1"
    g.write_text(guard, encoding="utf-8")
    return str(g)


def test_statcan_lane_blocks_t0_until_the_post_t0_lane_and_its_guard_are_ready(tmp_path):
    """statcan's only update path is its lane when the registry says served_by: lane; jobs/statcan_lane.py refuses
    after T0, so T0 waits for the registry's lane_post_t0 (T0 item B3): it exists, declares ONE literal
    POST_T0_READY = True, and the prepared post-T0 guard launches it and not jobs/statcan_lane.py."""
    by_lane = [{"source_id": "statcan", "served_by": "lane", "lane_post_t0": "jobs/statcan_selfhost_lane.py"}]
    g = _post_t0_tree(tmp_path)
    ok, detail = T.statcan_lane(by_lane, root=str(tmp_path), guard_copy=g)
    assert ok, detail
    assert T.statcan_lane([{"source_id": "statcan"}], root=str(tmp_path), guard_copy=g)[0] is True   # no lane
    ok, detail = T.statcan_lane([{"source_id": "statcan", "served_by": "lane"}], root=str(tmp_path), guard_copy=g)
    assert not ok and "names no lane_post_t0" in detail
    gone = [{**by_lane[0], "lane_post_t0": "jobs/nowhere_lane.py"}]
    assert T.statcan_lane(gone, root=str(tmp_path), guard_copy=g)[0] is False
    for bad in ("POST_T0_READY = False\n", "", "POST_T0_READY = flag()\n",
                "POST_T0_READY = False\nPOST_T0_READY = True\n"):
        g = _post_t0_tree(tmp_path, lane_text=bad)
        assert T.statcan_lane(by_lane, root=str(tmp_path), guard_copy=g)[0] is False, bad   # cannot tell -> not ready
    old = _GOOD_GUARD.replace("jobs/statcan_selfhost_lane.py", "jobs/statcan_lane.py")
    commented = ("<#\n" + _GOOD_GUARD + "#>\n$x = 1\n", "# " + _GOOD_GUARD.replace("\n", "\n# "))
    both = _GOOD_GUARD.replace(")\n", "  ,@{ n = 'statcan_lane'; match = 'statcan_lane.py'; "
                                      "args = @('-u', 'jobs/statcan_lane.py') }\n)\n")
    for guard in (old, both, *commented):
        g = _post_t0_tree(tmp_path, guard=guard)
        ok, detail = T.statcan_lane(by_lane, root=str(tmp_path), guard_copy=g)
        assert not ok, guard
    assert "still launches jobs/statcan_lane.py" in T.statcan_lane(
        by_lane, root=str(tmp_path), guard_copy=_post_t0_tree(tmp_path, guard=both))[1]
    # THIS BRANCH: the real registry, the real module and the real prepared post-T0 guard pass; the check is wired in
    ok, detail = T.statcan_lane()
    assert ok, detail
    assert ("statcan-lane", T.statcan_lane) in T.CHECKS


def test_the_s13_receipt_reads_the_live_guard_and_is_never_part_of_ready(tmp_path, monkeypatch, capsys):
    """statcan-runner can only pass after the S13 swap, which comes after READY and the flag: it is NOT in CHECKS
    (R1929: an ordering rule needs a test that fails the premature change), and `--s13` runs exactly the two runner
    checks. On the versioned PRE-T0 copy it fails (the receipt can fail); on the post-T0 copy it passes."""
    names = [n for n, _ in T.CHECKS]
    assert "statcan-runner" not in names and T.statcan_runner not in [f for _, f in T.CHECKS]
    assert T.S13_CHECKS == [("sec-edgar-runner", T.sec_edgar_runner), ("statcan-runner", T.statcan_runner),
                            ("daily-gate-runner", T.daily_gate_runner),
                            ("swap-runner", T.post_t0_swap_runner), ("backup-runner", T.post_t0_backup_runner)]
    machine = os.path.join(ROOT, "tools", "machine")
    ok, detail = T.statcan_runner(os.path.join(machine, "RELAUNCH_GUARD.ps1.workstation-copy"))
    assert not ok and "does not launch jobs/statcan_selfhost_lane.py" in detail and "still launches" in detail
    assert T.statcan_runner(os.path.join(machine, "RELAUNCH_GUARD.ps1.post-t0-copy"))[0] is True
    assert T.sec_edgar_runner(guard_path=os.path.join(machine, "RELAUNCH_GUARD.ps1.post-t0-copy"))[0] is True
    assert T.statcan_runner(str(tmp_path / "absent.ps1"))[0] is False
    ran = []
    monkeypatch.setattr(T, "CHECKS", [("boom", lambda: pytest.fail("--s13 ran a READY check"))])
    monkeypatch.setattr(T, "S13_CHECKS", [("a", lambda: ran.append("a") or (True, "x")),
                                          ("b", lambda: ran.append("b") or (True, "y"))])
    assert T.main(["--s13"]) == 0 and ran == ["a", "b"]
    assert "S13 RECEIPT: OK" in capsys.readouterr().out
    monkeypatch.setattr(T, "S13_CHECKS", [("a", lambda: (False, "no"))])
    assert T.main(["--s13"]) == 1 and "S13 RECEIPT: NOT OK" in capsys.readouterr().out
    assert T.main(["--bogus"]) == 2


def test_the_withheld_list_must_be_in_the_served_store_and_match_r2():
    """AR-341 finding 3: after T0 every reader of the WITHHELD list reads the self-hosted store. Absent, invalid or
    older than R2's copy fails; the control (identical, valid) passes."""
    class S:
        def __init__(self, raw):
            self.raw = raw

        def get(self, key):
            assert key == "_aqueduct/withheld.json"
            return self.raw
    good = b'{"version": 1, "ids": {"insee_melodi:DS_A": {"until": "complete"}}}'
    newer = b'{"version": 1, "ids": {"insee_melodi:DS_A": {"until": "complete"}, "insee_melodi:DS_B": {"until": "complete"}}}'
    ok, detail = T.served_withheld(S(None), S(good))
    assert ok is False and "import_from_r2.py --key _aqueduct/withheld.json" in detail, "absent from the store"
    assert T.served_withheld(S(b'{"version": 1, "ids": {"bad id": {}}}'), S(good))[0] is False, "invalid"
    assert T.served_withheld(S(good), S(None))[0] is False, "absent from R2: cannot tell"
    ok, detail = T.served_withheld(S(good), S(newer))
    assert ok is False and "differs from R2" in detail, "withheld on R2 after the import"
    ok, detail = T.served_withheld(S(good), S(good))
    assert ok and "1 ids" in detail
    assert ("served-withheld", T.served_withheld) in T.CHECKS


_GATE_GUARD = """
$jobs = @(@{ n = 'lane'; args = @('-u', 'jobs/lane_b.py') })
$gate = Join-Path $root 'run_daily_gate.ps1'
Start-Process 'powershell.exe' -ArgumentList @('-File',$gate,'-IfDue')
$other = Join-Path $root 'run_notices.ps1'
Start-Process 'powershell.exe' -ArgumentList @('-File',$other,'-IfDue')
"""


_GATE_RUNNER = "\n".join(T.DAILY_GATE_STARTS)


def _schedule_tree(tmp_path, guard=_GATE_GUARD, runner=_GATE_RUNNER):
    (tmp_path / "tools" / "selfhost").mkdir(parents=True, exist_ok=True)
    r = tmp_path / "tools" / "selfhost" / "run_daily_gate.ps1"
    if runner:
        r.write_text(runner, encoding="ascii")
    elif r.exists():
        r.unlink()
    g = tmp_path / "guard.ps1"
    g.write_text(guard, encoding="utf-8")
    return {"root": str(tmp_path), "guard_copy": str(g)}


def test_every_source_needs_one_scheduler_after_t0(tmp_path, monkeypatch):
    """T0 item B39 (review round 4, N1): T0 disables the cloud jobs, so a live source that no pass, lane or written
    exception covers would stop without a word - and so would the daily mail and the health gate."""
    reg = [{"source_id": "a", "live": True}, {"source_id": "b", "live": True, "served_by": "lane",
                                              "lane_post_t0": "jobs/lane_b.py"},
           {"source_id": "c", "live": True, "desktop_lane": "last"}, {"source_id": "d"}, {"source_id": "h"},
           {"source_id": "l", "live": False, "run_location": "local"}]
    kw = _schedule_tree(tmp_path)

    def verdict(passes, heavy=("h",), sources=reg, **over):
        return T.post_t0_schedule(sources, passes=passes, heavy=list(heavy), **{**kw, **over})
    ok, why = verdict([["a", "h", "l"], ["c"]])
    assert ok, why
    ok, why = verdict([["a", "h", "l", "b"], ["c"]])                 # the pass leaves a lane source to its lane
    assert ok, why
    # l: not live, and this computer updates it today (CI of a8f3cf01f: the check did not see such a source)
    for passes, name in (([["a", "h", "l"]], "c"), ([["a", "l"], ["c"]], "h"), ([["c", "h", "l"]], "a"), ([["a", "h"], ["c"]], "l")):
        ok, why = verdict(passes)
        assert not ok and f"have no scheduler after T0: {name}" in why, why
    ok, why = verdict([["a", "h", "l", "c"], ["c"]])
    assert not ok and "more than one scheduler after T0: c" in why, why
    skip = [{**e, "desktop_lane": "skip"} if e["source_id"] == "c" else e for e in reg]
    ok, why = verdict([["a", "h", "l", "c"]], sources=skip)     # a scheduled pass prints GIANT SKIP for it
    assert not ok and "no scheduler after T0: c" in why, why
    monkeypatch.setattr(T, "POST_T0_NO_SCHEDULE", {"c": "a frozen release (owner, 2026-12-24)"})
    ok, why = verdict([["a", "h", "l", "c"]], sources=skip)
    assert ok, why
    for false in ({"c": " "}, {"a": "it has one", "c": "x"}, {"nowhere": "x", "c": "x"}):
        monkeypatch.setattr(T, "POST_T0_NO_SCHEDULE", false)
        ok, why = verdict([["a", "h", "l", "c"]], sources=skip)
        assert not ok and "exceptions that are not true" in why, why


def test_the_daily_mail_and_gate_need_a_scheduler_too(tmp_path):
    reg = [{"source_id": "a", "live": True}]
    gone = _GATE_GUARD.replace("$gate =", "# $gate =")
    # "z": only the mail's own -IfDue is gone; the notices block below it still has one, and must not count
    for kw in (_schedule_tree(tmp_path / "x", runner=None), _schedule_tree(tmp_path / "y", guard=gone),
               _schedule_tree(tmp_path / "z", guard=_GATE_GUARD.replace("$gate,'-IfDue'", "$gate")),
               _schedule_tree(tmp_path / "w", guard=_GATE_GUARD.replace("'-File',$gate", "'-File',$gone")),
               *[_schedule_tree(tmp_path / f"p{i}", runner=_GATE_RUNNER.replace(s, "# " + s))
                 for i, s in enumerate(T.DAILY_GATE_STARTS)]):
        ok, why = T.post_t0_schedule(reg, passes=[["a"]], heavy=[], **kw)
        assert not ok and "run_daily_gate.ps1" in why, why
    ok, why = T.post_t0_schedule(reg, passes=[["a"]], heavy=[], **_schedule_tree(tmp_path / "ok"))
    assert ok, why


def test_both_guard_copies_start_the_daily_mail_and_the_s13_receipt_can_fail(tmp_path):
    machine = os.path.join(ROOT, "tools", "machine")
    for copy in ("RELAUNCH_GUARD.ps1.workstation-copy", "RELAUNCH_GUARD.ps1.post-t0-copy"):
        path = os.path.join(machine, copy)
        ok, why = T.daily_gate_runner(guard_path=path)
        assert ok, why
        src = open(path, encoding="utf-8-sig").read()
        assert "(Test-Path 'C:\\ProgramData\\econ\\CUTOVER') -and (Test-Path $dailyGate)" in src, "nothing before T0"
        bad = tmp_path / copy
        bad.write_text(src.replace("$dailyGate,'-IfDue'", "$dailyGate"), encoding="utf-8")
        ok, why = T.daily_gate_runner(guard_path=str(bad))
        assert not ok and "run_daily_gate.ps1" in why
    assert T.daily_gate_runner(guard_path=str(tmp_path / "absent.ps1"))[0] is False


def test_the_schedule_check_asks_what_the_launcher_asks():
    """Its list is the launcher's own lister, called the same way; a lister that fails is never an empty list."""
    src = open(os.path.join(ROOT, "tools", "run_local_heavy.ps1"), encoding="utf-8-sig").read()
    assert "$lister = Join-Path $repo 'tools\\_list_local_sources.py'" in src
    assert "-File $pythonExe $lister --pass $passName 2>&1 | Out-String)" in src
    assert T.LAUNCHER_LISTS == (("--pass", "small"), ("--pass", "big"))
    small, big = T._launcher_sources(ROOT)
    assert "eia" in small and "ecb" in small and "oecd" in big and not set(small) & set(big)
    with pytest.raises(RuntimeError, match="exited 1"):
        T._launcher_sources(ROOT, run=lambda *a, **k: types.SimpleNamespace(returncode=1, stdout="", stderr="boom"))
    assert "unctad_ictgoods" in T._heavy_matrix(ROOT)


def test_on_the_real_registry_every_source_has_one_pass_a_lane_or_a_written_exception(tmp_path):
    """B39: 199 small, 14 big, the lane, and the 4 exceptions of configs/desktop_passes.json. The control takes one away."""
    kw = _schedule_tree(tmp_path)
    kw["guard_copy"] = str(tmp_path / "with_lane.ps1")
    real = open(os.path.join(ROOT, "tools", "machine", "RELAUNCH_GUARD.ps1.post-t0-copy"), encoding="utf-8-sig").read()
    (tmp_path / "with_lane.ps1").write_text(real + "\n" + _GATE_GUARD, encoding="utf-8")
    passes = T._launcher_sources(ROOT)
    assert [len(p) for p in passes] == [199, 14]
    ok, why = T.post_t0_schedule(passes=passes, heavy=T._heavy_matrix(ROOT), **kw)
    assert ok, why
    ok, why = T.post_t0_schedule(passes=[passes[0], passes[1][1:]], heavy=T._heavy_matrix(ROOT), **kw)
    assert not ok and f"no scheduler after T0: {passes[1][0]}" in why, why
    names = [n for n, _ in T.CHECKS]
    assert "post-t0-schedule" in names and "post-t0-keys" in names


def test_the_key_check_names_what_is_missing_and_never_a_value():
    ok, why = T.post_t0_keys(get=lambda n: "s3cret")
    assert ok and "s3cret" not in why
    ok, why = T.post_t0_keys(get=lambda n: None if n in ("FRED_API_KEY", "DIGEST_TO") else "s3cret")
    assert not ok and "FRED_API_KEY, DIGEST_TO -" in why and "s3cret" not in why
    ok, why = T.post_t0_keys(get=lambda n: None if n == "EIA_API_KEY" else "s3cret")
    assert not ok and "EIA_API_KEY" in why, "updater-heavy gives it to eia until T0 (T0 plan B39, C12)"
