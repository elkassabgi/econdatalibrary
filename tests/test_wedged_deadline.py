"""The WEDGED alarm of run_local_heavy.ps1 -IfDue fires only past the pass's OWN hard stop plus a margin.

The old rule fired at any live lock older than 8 h ("run budget <= 274 min"). The budget defaults to 2880 and is
clamped to the time until the next cloud writer, so the 2026-11-29 pass held the lock 13:43Z -> 11-30 01:23Z
(~11.7 h, budget ~682 min), ended by its own hard stop (rc 124), and the tick printed WEDGED every 5 minutes for
hours. An alarm that cries wolf hides the real wedge it exists for (R446).

Now the pass writes logs/local_heavy.deadline = "<lock pid>,<lock start ticks>,<hard stop UTC>" and the tick asks
Test-LockWedged (tools/cadence_decision.ps1): WEDGED only past hard stop + 30 min; with no valid side file (missing,
unreadable, or another pass's), the old 8 h lock-age rule as the fallback.

After T0 every pass is UNCLAMPED: its hard stop is about 48 h after its start (P7). It is WEDGED only past that hard
stop too, and has a second answer, Stalled ("LONG STEP" in the log): held over 8 h and no unit opened or closed for
8 h, read from logs/local_heavy.step. That line does not say WEDGED and does not advise to delete the lock.

Three layers:
  * the decision, in real PowerShell, case by case (skipped where there is no PowerShell: CI is Linux);
  * planted mutants of the decision, each of which the same cases MUST catch (the receipt can fail);
  * the real runner tick in a temp copy of the layout, with a live lock owned by a sleeping powershell.exe
    (Windows only), and statement-order checks of the runner that run everywhere.
"""
import json
import os
import shutil
import subprocess
import time
from datetime import datetime, timedelta, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DECISION = os.path.join(ROOT, "tools", "cadence_decision.ps1")
RUNNER = os.path.join(ROOT, "tools", "run_local_heavy.ps1")
POWERSHELL = shutil.which("powershell") or shutil.which("pwsh")
WINPS = shutil.which("powershell")          # the runner's live-lock check matches ProcessName 'powershell'

LOCK = "4242,638999999999999999"
FOREIGN = "4242,638999999999999998"         # same pid, other start ticks: a reused pid
# The 2026-11-29 pass: lock taken 13:43Z; its hard stop (budget ~682 + grace) about 01:15Z the next day.
LW_1129 = "2026-11-29T13:43:00Z"
HS_1129 = "2026-11-30T01:15:00Z"
UNCLAMPED = LOCK + ",2026-12-01T13:53:00Z"  # start + 2880 + 10 min

# name -> (now, lock write, deadline line or None, expected Wedged, expected Basis)
CASES = {
    "1129_at_8h_old_rule_would_fire": ("2026-11-29T21:43:30Z", LW_1129, LOCK + "," + HS_1129, False, "deadline"),
    "1129_at_11h": ("2026-11-30T00:43:00Z", LW_1129, LOCK + "," + HS_1129, False, "deadline"),
    "1129_released_0123": ("2026-11-30T01:23:00Z", LW_1129, LOCK + "," + HS_1129, False, "deadline"),
    "deadline_plus_29": ("2026-11-30T01:44:00Z", LW_1129, LOCK + "," + HS_1129, False, "deadline"),
    "deadline_plus_31": ("2026-11-30T01:46:00Z", LW_1129, LOCK + "," + HS_1129, True, "deadline"),
    "deadline_plus_6h": ("2026-11-30T07:15:00Z", LW_1129, LOCK + "," + HS_1129, True, "deadline"),
    # A value without a zone is read as UTC (the watchdog compares it with UtcNow as it is).
    "no_zone_deadline_plus_31": ("2026-11-30T01:46:00Z", LW_1129, LOCK + ",2026-11-30T01:15:00.0000000", True,
                                 "deadline"),
    "no_zone_deadline_plus_29": ("2026-11-30T01:44:00Z", LW_1129, LOCK + ",2026-11-30T01:15:00.0000000", False,
                                 "deadline"),
    # Fallback: no side file -> lock age > 8 h.
    "missing_7_9h": ("2026-11-29T21:37:00Z", LW_1129, None, False, "fallback"),
    "missing_8_1h": ("2026-11-29T21:49:00Z", LW_1129, None, True, "fallback"),
    "empty_8_1h": ("2026-11-29T21:49:00Z", LW_1129, "", True, "fallback"),
    # Another pass's file is ignored in BOTH directions: a far deadline does not silence an 8.1 h lock ...
    "foreign_far_deadline_8_1h": ("2026-11-29T21:49:00Z", LW_1129, FOREIGN + ",2026-11-30T12:00:00Z", True,
                                  "fallback"),
    # ... and a long-past deadline does not raise the alarm on a 1 h lock.
    "foreign_past_deadline_1h": ("2026-11-29T14:43:00Z", LW_1129, FOREIGN + ",2026-11-20T00:00:00Z", False,
                                 "fallback"),
    "garbage_8_1h": ("2026-11-29T21:49:00Z", LW_1129, "not a deadline", True, "fallback"),
    "bad_date_8_1h": ("2026-11-29T21:49:00Z", LW_1129, LOCK + ",tomorrow", True, "fallback"),
    "bad_date_1h": ("2026-11-29T14:43:00Z", LW_1129, LOCK + ",tomorrow", False, "fallback"),
    # A lock line that cannot be read matches no side file.
    "no_lock_line_8_1h": ("2026-11-29T21:49:00Z", LW_1129, LOCK + ",2026-11-30T12:00:00Z", True, "fallback",
                          ""),
    # AN UNCLAMPED PASS (-SkipCiCheck, after T0) records start + 2880 + 10 min: never WEDGED before that hard stop,
    # but Stalled (STEPS below) when it is held over 8 h and shows no step, so the R446 case - a 19 h livelock - is
    # not silent for two days.
    "unclamped_19h_no_step": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_step_2h_ago": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_step_7_9h_ago": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_step_8_1h_ago": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_foreign_step": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_future_step": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_19h_garbage_step": ("2026-11-30T08:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_7h_no_step": ("2026-11-29T20:43:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_hard_stop_plus_29": ("2026-12-01T14:22:00Z", LW_1129, UNCLAMPED, False, "unclamped"),
    "unclamped_hard_stop_plus_31": ("2026-12-01T14:24:00Z", LW_1129, UNCLAMPED, True, "unclamped"),
    # A clamped pass is judged by its deadline alone, whatever its steps say.
    "clamped_11h_old_step": ("2026-11-30T00:43:00Z", LW_1129, LOCK + "," + HS_1129, False, "deadline"),
    # A deadline no pass can have (over 50 h after the lock) is set aside: the 8 h fallback holds, step or no step.
    "deadline_50_1h_after_lock_at_19h": ("2026-11-30T08:43:00Z", LW_1129, LOCK + ",2026-12-01T15:49:00Z", True,
                                         "fallback"),
    "year_9999_deadline_8_1h": ("2026-11-29T21:49:00Z", LW_1129, LOCK + ",9999-12-31T00:00:00Z", True, "fallback"),
    # NO DEADLINE RECORD, but the pass goes on (review round 4, L1): a step of this lock in the last 8 h, up to 50 h.
    "missing_19h_step_2h_ago": ("2026-11-30T08:43:00Z", LW_1129, None, False, "step"),
    "foreign_deadline_19h_step_2h_ago": ("2026-11-30T08:43:00Z", LW_1129, FOREIGN + ",2026-11-30T12:00:00Z", False,
                                         "step"),
    "missing_19h_step_8_1h_ago": ("2026-11-30T08:43:00Z", LW_1129, None, True, "fallback"),
    "missing_19h_foreign_step": ("2026-11-30T08:43:00Z", LW_1129, None, True, "fallback"),
    "missing_7h_step": ("2026-11-29T20:43:00Z", LW_1129, None, False, "fallback"),
    "missing_50_1h_step_1h_ago": ("2026-12-01T15:49:00Z", LW_1129, None, True, "fallback"),
    # A deadline just under the ceiling (23.9 h after the lock) is still trusted.
    "deadline_23_9h_after_lock_at_20h": ("2026-11-30T09:43:00Z", LW_1129, LOCK + ",2026-11-30T13:37:00Z", False,
                                         "deadline"),
    "deadline_24_1h_after_lock_at_20h": ("2026-11-30T09:43:00Z", LW_1129, LOCK + ",2026-11-30T13:49:00Z", False,
                                         "unclamped"),
}

# name -> (the line of local_heavy.step, expected Stalled). A case that is not here has no step file and is not Stalled.
STEPS = {
    "unclamped_19h_no_step": (None, True),
    "unclamped_19h_step_2h_ago": (LOCK + ",2026-11-30T06:43:00.0000000Z", False),
    "unclamped_19h_step_7_9h_ago": (LOCK + ",2026-11-30T00:49:00.0000000Z", False),
    "unclamped_19h_step_8_1h_ago": (LOCK + ",2026-11-30T00:37:00.0000000Z", True),
    "unclamped_19h_foreign_step": (FOREIGN + ",2026-11-30T06:43:00.0000000Z", True),
    "unclamped_19h_future_step": (LOCK + ",2026-11-30T09:43:00.0000000Z", True),
    "unclamped_19h_garbage_step": ("not a step", True),
    "unclamped_hard_stop_plus_29": (None, True),
    "clamped_11h_old_step": (LOCK + ",2026-11-29T13:44:00.0000000Z", False),
    "deadline_50_1h_after_lock_at_19h": (LOCK + ",2026-11-30T06:43:00.0000000Z", False),
    "deadline_24_1h_after_lock_at_20h": (None, True),
    "missing_19h_step_2h_ago": (LOCK + ",2026-11-30T06:43:00.0000000Z", False),
    "foreign_deadline_19h_step_2h_ago": (LOCK + ",2026-11-30T06:43:00.0000000Z", False),
    "missing_19h_step_8_1h_ago": (LOCK + ",2026-11-30T00:37:00.0000000Z", False),
    "missing_19h_foreign_step": (FOREIGN + ",2026-11-30T06:43:00.0000000Z", False),
    "missing_7h_step": (LOCK + ",2026-11-29T20:00:00.0000000Z", False),
    "missing_50_1h_step_1h_ago": (LOCK + ",2026-12-01T14:49:00.0000000Z", False),
}

_PS = r"""
$ErrorActionPreference = 'Stop'
. '{decision}'
$cases = ConvertFrom-Json @'
{cases}
'@
function U($s) {{
    [DateTime]::Parse($s, [Globalization.CultureInfo]::InvariantCulture,
        [Globalization.DateTimeStyles]::AdjustToUniversal -bor [Globalization.DateTimeStyles]::AssumeUniversal)
}}
$out = @{{}}
foreach ($p in $cases.PSObject.Properties) {{
    $c = $p.Value
    $r = Test-LockWedged -NowUtc (U $c.now) -LockWriteUtc (U $c.lw) -LockLine $c.lock -DeadlineLine $c.dl `
             -StepLine $c.step
    $out[$p.Name] = @{{ wedged = [bool]$r.Wedged; stalled = [bool]$r.Stalled; basis = [string]$r.Basis; why = [string]$r.Why }}
}}
Write-Output 'JSON-BEGIN'
Write-Output ($out | ConvertTo-Json -Depth 4 -Compress)
"""


def _case_json():
    out = {}
    for name, c in CASES.items():
        out[name] = {"now": c[0], "lw": c[1], "dl": c[2], "lock": c[5] if len(c) > 5 else LOCK,
                     "step": STEPS.get(name, (None, False))[0]}
    return json.dumps(out)


def _run_cases(decision_text, tmp_dir):
    path = os.path.join(tmp_dir, "cadence_decision.ps1")
    with open(path, "w", encoding="ascii", newline="\r\n") as f:
        f.write(decision_text)
    script = _PS.format(decision=path.replace("'", "''"), cases=_case_json())
    r = subprocess.run([POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", script],
                       capture_output=True, text=True, cwd=ROOT, timeout=300)
    out = (r.stdout or "") + (r.stderr or "")
    assert r.returncode == 0 and "JSON-BEGIN" in r.stdout, out[-3000:]
    return json.loads(r.stdout.split("JSON-BEGIN", 1)[1].strip())


def _decision_text():
    with open(DECISION, encoding="ascii") as f:
        return f.read()


def _mismatches(res):
    bad = []
    for name, c in CASES.items():
        got = res[name]
        if (got["wedged"] is not c[3] or got["basis"] != c[4]
                or got["stalled"] is not STEPS.get(name, (None, False))[1]):
            bad.append((name, got))
    return bad


@pytest.fixture(scope="module")
def results(tmp_path_factory):
    if POWERSHELL is None:
        pytest.skip("no PowerShell on this host")
    return _run_cases(_decision_text(), str(tmp_path_factory.mktemp("wedged_real")))


@pytest.mark.parametrize("name", sorted(CASES))
def test_decision_case(results, name):
    c = CASES[name]
    got = results[name]
    assert got["wedged"] is c[3], (name, got)
    assert got["stalled"] is STEPS.get(name, (None, False))[1], (name, got)
    assert got["basis"] == c[4], (name, got)


def test_the_why_names_the_basis(results):
    assert "hard stop was 2026-11-30 01:15Z" in results["deadline_plus_31"]["why"], results["deadline_plus_31"]
    assert results["missing_8_1h"]["why"].startswith("no deadline file for this lock"), results["missing_8_1h"]
    assert "belongs to another pass" in results["foreign_far_deadline_8_1h"]["why"]
    assert "unreadable" in results["garbage_8_1h"]["why"]
    assert results["missing_19h_step_2h_ago"]["why"].startswith("no deadline record (no deadline file), but it goes on")


# --- planted must-fail: each mutant of the decision must break at least one case ---------------------------------

MUTANTS = {
    # the side file is trusted whoever wrote it
    "identity_ignored": ("elseif ([string]::IsNullOrEmpty($lockId) -or (($p[0] + ',' + $p[1]) -ne $lockId)) {",
                         "elseif ($false) {"),
    # no margin for the recorder and push-state
    "margin_dropped": ("$o.Wedged = ($past -gt $MarginMin)", "$o.Wedged = ($past -gt 0)"),
    # the old fixed-age rule, whatever the deadline says (the 2026-11-29 false alarm)
    "old_fixed_age": ("$o.Wedged = ($past -gt $MarginMin)",
                      "$o.Wedged = (($NowUtc - $LockWriteUtc).TotalHours -gt $FallbackHours)"),
    # no fallback alarm: a pass with no deadline is never reported (the R446 silence)
    "fallback_silent": ("$o.Wedged = ($ageH -gt $FallbackHours)", "$o.Wedged = $false"),
    # an unclamped pass is taken for a clamped one: its ~48 h hard stop silences a 19 h livelock (review F1)
    "ceiling_removed": ("($deadline - $LockWriteUtc).TotalHours -gt $DeadlineMaxHours)", "$false)"),
    # any far deadline is believed (year 9999)
    "bad_value_believed": ("($deadline - $LockWriteUtc).TotalHours -gt $UnclampedMaxHours)", "$false)"),
    # P7: the long step is never said, said of a pass that goes on, or said on the first hours
    "stall_silent": ("$o.Stalled = ($heldH -gt $FallbackHours -and", "$o.Stalled = ($false -and"),
    "stall_ignores_the_steps": ("($null -eq $stepH -or $stepH -gt $FallbackHours)", "$true"),
    "stall_from_the_start": ("$o.Stalled = ($heldH -gt $FallbackHours -and", "$o.Stalled = ($true -and"),
    "no_step_record_is_fine": ("($null -eq $stepH -or $stepH -gt $FallbackHours)",
                               "($null -ne $stepH -and $stepH -gt $FallbackHours)"),
    "step_of_another_pass": ("if ($p.Count -ne 3 -or (($p[0] + ',' + $p[1]) -ne $LockId)) { return $null }",
                             "if ($p.Count -ne 3) { return $null }"),
    "future_step_believed": ("$h = ($NowUtc - $t.ToUniversalTime()).TotalHours",
                             "$h = [math]::Abs(($NowUtc - $t.ToUniversalTime()).TotalHours)"),
    # L1: a healthy pass without a deadline record is called wedged, or any step (old, or after 50 h) silences the alarm
    "step_not_asked": ("if ($ageH -gt $FallbackHours -and $ageH -le $UnclampedMaxHours -and", "if ($false -and"),
    "old_step_is_enough": ("$null -ne $stepH -and $stepH -le $FallbackHours)", "$null -ne $stepH)"),
    "step_for_ever": ("-and $ageH -le $UnclampedMaxHours -and", "-and"),
    "step_excuses_a_bad_value": ("-and -not $badValue -and", "-and"),
    # a deadline without a zone read as local time
    "no_zone_as_local": ("$d = [DateTime]::SpecifyKind($d, [DateTimeKind]::Utc)",
                         "$d = [DateTime]::SpecifyKind($d, [DateTimeKind]::Local)"),
}


@pytest.mark.parametrize("mutant", sorted(MUTANTS))
def test_a_planted_mutant_is_caught(tmp_path, mutant):
    if POWERSHELL is None:
        pytest.skip("no PowerShell on this host")
    old, new = MUTANTS[mutant]
    if mutant == "no_zone_as_local" and datetime.now().astimezone().utcoffset() == timedelta(0):
        pytest.skip("local time is UTC on this host, so reading a zoneless value as local changes nothing")
    text = _decision_text()
    assert text.count(old) == 1, ("the mutant's anchor must exist exactly once, or the mutant is not real", old)
    res = _run_cases(text.replace(old, new), str(tmp_path))
    assert _mismatches(res), ("mutant " + mutant + " passed every case: the cases cannot fail")


def test_the_unmutated_decision_has_no_mismatch(results):
    """The negative control of the mutant test: the same comparison on the real file finds nothing."""
    assert _mismatches(results) == []


# --- the runner, read as text (runs everywhere) -----------------------------------------------------------------

def _runner():
    return open(RUNNER, encoding="utf-8-sig", errors="replace").read()


def test_the_tick_asks_the_tested_decision_and_the_fixed_age_rule_is_gone():
    body = _runner()
    assert body.count("Test-LockWedged -NowUtc") == 1
    ifdue = body.index("if ($IfDue) {")
    call = body.index("$wedge = Test-LockWedged -NowUtc ([DateTime]::UtcNow)")
    say = body.index("WEDGED: local_heavy lock held by pid")
    live_exit = body.index("exit 0", say)
    floor = body.index("$script:SinceLastHours -lt $MinHours")
    assert ifdue < call < say < live_exit < floor
    branch = body[call:live_exit]
    assert "-LockLine ($lockParts -join ',') -DeadlineLine $dlLine -StepLine $stepRead" in branch
    assert "if ($wedge.Wedged) {" in branch
    # the tick feeds the decision the SIDE FILE, not the lock (review W1: the live-tick tests that would
    # catch a swap are Windows-only and skip on CI, so pin the wiring as text here)
    # Statements only (a commented-out read must not count), and adjacent: nothing may reassign $dlLine
    # between the side-file read and the call (review C1 of #362).
    stmts = [ln.strip() for ln in body[ifdue:floor].splitlines()
             if ln.strip() and not ln.strip().startswith("#")]
    i = stmts.index("$dlLine = $null")
    assert stmts[i + 1:i + 3] == [
        "if (Test-Path $deadlineFile) { $dlLine = Get-Content $deadlineFile -First 1 }",
        "$wedge = Test-LockWedged -NowUtc ([DateTime]::UtcNow) `",
    ]
    assert "$deadlineFile = Join-Path $logDir 'local_heavy.deadline'" in body
    assert stmts[i - 2:i] == [
        "$stepRead = $null",
        "if (Test-Path $stepFile) { $stepRead = Get-Content $stepFile -First 1 }",
    ]
    assert "$stepFile = Join-Path $logDir 'local_heavy.step'" in body
    # P7: the long step is a branch of its own, without the word and without the advice of the alarm
    long_step = branch[branch.index("} elseif ($wedge.Stalled) {"):]
    long_code = "\n".join(ln for ln in long_step.splitlines() if not ln.strip().startswith("#"))
    assert "LONG STEP: the pass of pid" in long_code and "do NOT delete its" in long_code
    assert "WEDGED:" not in long_code and "then delete" not in long_code
    # statements only: the comment above the check still tells the history of the old rule
    code = "\n".join(ln for ln in body[ifdue:floor].splitlines() if not ln.strip().startswith("#"))
    for forbidden in ("$lockAgeH", "-gt 8)", "274 min", "Remove-Item", "Release-LocalHeavyLock", "Stop-Process"):
        assert forbidden not in code, forbidden


def test_the_pass_writes_its_hard_stop_bound_to_its_lock_before_the_updater_starts():
    body = _runner()
    take = body.index("[System.IO.FileMode]::CreateNew")
    hard = body.index("if ($null -ne $postHardStopUtc) { $hardDeadlineUtc = $postHardStopUtc }")
    write = body.index("Set-Content -Path $deadlineFile")
    launch = body.index("Start-Process -FilePath $pythonExe")
    assert take < hard < write < launch
    # and once more in the watchdog loop, until it is written (review round 4, L1)
    assert body.count("Set-Content -Path $deadlineFile") == 2
    loop, again = body.index("while (-not $proc.HasExited) {"), body.rindex("Set-Content -Path $deadlineFile")
    assert loop < body.index("if (-not $deadlineKept) {", loop) < again < body.index("$stepLast =", loop)
    for at in (write, again):
        seg = body[at:at + 260]
        assert "-Value ($lockText + ',' + $hardDeadlineUtc.ToString('o'" in seg and "$deadlineKept = $true" in \
            body[at:at + 330]


def test_the_watchdog_writes_the_step_only_when_a_new_one_is_read():
    """The loop reads the END of the log, in this process, after the hard-stop check, and a failure never leaves it."""
    body = _runner()
    first = body.index("Set-Content -Path $stepFile")
    loop = body.index("while (-not $proc.HasExited) {")
    stop = body.index("if ([DateTime]::UtcNow -gt $hardDeadlineUtc)", loop)
    read = body.index("$stepLast = Get-LastStepLine (Get-Content $updaterLog -Tail 2000 -ErrorAction Stop)", loop)
    test = body.index("if ($stepLast -ne '' -and $stepLast -cne $stepSeen) {", loop)
    write = body.index("Set-Content -Path $stepFile", loop)
    seen = body.index("$stepSeen = $stepLast", loop)
    assert body.index("Start-Process -FilePath $pythonExe") < first < loop < stop < read < test < write < seen
    assert seen < body.index("} catch { }", seen) < body.index("$tailClass =")
    assert body.count("Set-Content -Path $stepFile") == 2
    for at in (first, write):
        assert "-Value ($lockText + ',' + $" in body[at:at + 200]
    fn = body[body.index("function Release-LocalHeavyLock {"):]
    assert "if ($d[0] -eq $PID.ToString()) { Remove-Item $script:stepFile" in fn[:fn.index("\n}")]


def test_release_removes_the_side_file_after_the_lock_and_only_if_ours():
    body = _runner()
    start = body.index("function Release-LocalHeavyLock {")
    fn = body[start:body.index("\n}", start)]
    rm_lock = fn.index("if ($mine) { Remove-Item $script:lockFile")
    rm_dl = fn.index("Remove-Item $script:deadlineFile")
    assert rm_lock < rm_dl
    assert "if ($d[0] -eq $PID.ToString()) { Remove-Item $script:deadlineFile" in fn
    # the pass's normal end still releases through the function
    assert body.rstrip().endswith("exit $rc")
    assert "Release-LocalHeavyLock\n" in body[body.index("$progressSnap -ErrorAction SilentlyContinue }"):] \
        or "Release-LocalHeavyLock\r\n" in body[body.index("$progressSnap -ErrorAction SilentlyContinue }"):]


def test_the_margin_and_fallback_are_named_constants():
    text = _decision_text()
    assert "$script:WedgedMarginMin         = 30" in text
    assert "$script:WedgedFallbackHours     = 8" in text
    assert "$script:WedgedDeadlineMaxHours  = 24" in text
    assert "$script:WedgedUnclampedMaxHours = 50" in text      # over the 2880 min budget + 10 min grace = 48.2 h
    assert "{ $env:AQUEDUCT_RUN_BUDGET_MIN      = '2880' }" in _runner()


# --- the real tick, in a temp copy of the layout, with a LIVE lock (Windows PowerShell only) ---------------------

def _layout(base):
    tools = base / "tools"
    tools.mkdir(parents=True)
    for name in ("run_local_heavy.ps1", "pass_priority.ps1", "cadence_decision.ps1", "desktop_pass_plan.ps1"):
        shutil.copyfile(os.path.join(ROOT, "tools", name), tools / name)
    (tools / "_list_local_sources.py").write_text("", encoding="ascii")
    (base / "logs").mkdir()
    return base


@pytest.fixture(scope="module")
def owner(tmp_path_factory):
    """A sleeping powershell.exe that the lock names: its own pid and start ticks, written by itself. It writes them under
    another name and then renames the file: while Set-Content has a file open, a read of it is refused, and an open read can
    refuse Set-Content. So id.txt is there only when it is complete."""
    if WINPS is None:
        pytest.skip("no Windows PowerShell on this host (the live-lock check matches ProcessName 'powershell')")
    d = tmp_path_factory.mktemp("wedged_owner")
    idf = d / "id.txt"
    new = str(d / "id.new").replace("'", "''")
    cmd = ("$p = Get-Process -Id $PID; Set-Content -LiteralPath '" + new + "' -Encoding ascii "
           "-Value ($PID.ToString() + ',' + $p.StartTime.ToUniversalTime().Ticks.ToString()); "
           "Rename-Item -LiteralPath '" + new + "' -NewName 'id.txt'; Start-Sleep 900")
    proc = subprocess.Popen([WINPS, "-NoProfile", "-Command", cmd])
    try:
        for _ in range(300):
            if idf.exists():
                break
            time.sleep(0.1)
        line = idf.read_text(encoding="ascii").strip()
        assert line.count(",") == 1, line
        yield line
    finally:
        proc.kill()
        proc.wait(timeout=60)


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _tick(tmp_path, lock_line, age_h, deadline_line, step_line=None):
    base = _layout(tmp_path)
    lock = base / "logs" / "local_heavy.lock"
    lock.write_bytes((lock_line + "\r\n").encode("ascii"))
    t = time.time() - age_h * 3600
    os.utime(lock, (t, t))
    dl = base / "logs" / "local_heavy.deadline"
    if deadline_line is not None:
        dl.write_bytes((deadline_line + "\r\n").encode("ascii"))
    if step_line is not None:
        (base / "logs" / "local_heavy.step").write_bytes((step_line + "\r\n").encode("ascii"))
    r = subprocess.run([WINPS, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                        str(base / "tools" / "run_local_heavy.ps1"), "-IfDue"],
                       capture_output=True, text=True, cwd=str(base), timeout=300)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "WEDGED CHECK FAILED" not in r.stdout, r.stdout
    assert "local heavy updater starting" not in r.stdout, r.stdout     # the live lock stood the tick down
    assert lock.read_bytes() == (lock_line + "\r\n").encode("ascii")   # the tick touches neither file
    if deadline_line is not None:
        assert dl.read_bytes() == (deadline_line + "\r\n").encode("ascii")
    return [ln for ln in r.stdout.splitlines() if "WEDGED" in ln or "LONG STEP" in ln or "no deadline record" in ln]


def _now():
    return datetime.now(timezone.utc)


def test_tick_inside_the_margin_is_silent_although_the_lock_is_12h_old(tmp_path, owner):
    """The 2026-11-29 shape: a long legitimate pass just past its hard stop, in its push-state tail."""
    assert _tick(tmp_path, owner, 12, owner + "," + _iso(_now() - timedelta(minutes=10))) == []


def test_tick_before_the_deadline_is_silent_although_the_lock_is_20h_old(tmp_path, owner):
    assert _tick(tmp_path, owner, 20, owner + "," + _iso(_now() + timedelta(hours=3))) == []


def test_tick_past_deadline_plus_margin_says_wedged(tmp_path, owner):
    lines = _tick(tmp_path, owner, 2, owner + "," + _iso(_now() - timedelta(minutes=45)))
    assert len(lines) == 1, lines
    assert "WEDGED: local_heavy lock held by pid " + owner.split(",")[0] + " - its own hard stop was" in lines[0]
    assert "local_heavy.deadline" in lines[0]


def test_tick_without_a_side_file_falls_back_to_8h(tmp_path, owner):
    assert _tick(tmp_path / "young", owner, 2, None) == []
    lines = _tick(tmp_path / "old", owner, 9, None)
    assert len(lines) == 1 and "no deadline file for this lock" in lines[0], lines


def test_tick_with_a_foreign_side_file_falls_back(tmp_path, owner):
    pid, ticks = owner.split(",")
    foreign = pid + "," + str(int(ticks) + 1)
    lines = _tick(tmp_path / "old", owner, 9, foreign + "," + _iso(_now() + timedelta(days=5)))
    assert len(lines) == 1 and "belongs to another pass" in lines[0], lines
    assert _tick(tmp_path / "young", owner, 1, foreign + "," + _iso(_now() - timedelta(days=5))) == []


def test_tick_on_an_unclamped_pass_never_says_wedged_before_its_hard_stop(tmp_path, owner):
    """P7: a pass after T0 may hold the lock for 48 h. While it goes on from unit to unit the tick says nothing; with
    no step for 8 h it says LONG STEP (the R446 case, review F1), and never to delete the lock of a live pass."""
    dl = owner + "," + _iso(_now() + timedelta(hours=29))
    assert _tick(tmp_path / "goes_on", owner, 19, dl, owner + "," + _iso(_now() - timedelta(hours=2))) == []
    lines = _tick(tmp_path / "stands", owner, 19, dl, owner + "," + _iso(_now() - timedelta(hours=9)))
    assert len(lines) == 1 and "LONG STEP" in lines[0] and "do NOT delete its lock" in lines[0], lines
    assert "WEDGED" not in lines[0], lines
    lines = _tick(tmp_path / "no_record", owner, 19, dl)
    assert len(lines) == 1 and "there is no record of its steps" in lines[0], lines


def test_tick_on_a_pass_without_a_deadline_record_that_goes_on(tmp_path, owner):
    """L1: the side file could not be written, but the watchdog loop of this lock wrote a step 2 h ago."""
    lines = _tick(tmp_path, owner, 19, None, owner + "," + _iso(_now() - timedelta(hours=2)))
    assert len(lines) == 1 and "but it goes on" in lines[0] and "Do NOT delete its lock" in lines[0], lines
    assert "WEDGED" not in lines[0], lines


def test_tick_past_the_hard_stop_of_an_unclamped_pass_says_wedged(tmp_path, owner):
    lines = _tick(tmp_path, owner, 49, owner + "," + _iso(_now() - timedelta(minutes=45)),
                  owner + "," + _iso(_now() - timedelta(minutes=50)))
    assert len(lines) == 1 and "WEDGED: local_heavy lock held by pid" in lines[0], lines
