"""The WEDGED alarm of run_local_heavy.ps1 -IfDue fires only past the pass's OWN hard stop plus a margin.

The old rule fired at any live lock older than 8 h ("run budget <= 274 min"). The budget defaults to 2880 and is
clamped to the time until the next cloud writer, so the 2026-11-29 pass held the lock 13:43Z -> 11-30 01:23Z
(~11.7 h, budget ~682 min), ended by its own hard stop (rc 124), and the tick printed WEDGED every 5 minutes for
hours. An alarm that cries wolf hides the real wedge it exists for (R446).

Now the pass writes logs/local_heavy.deadline = "<lock pid>,<lock start ticks>,<hard stop UTC>" and the tick asks
Test-LockWedged (tools/cadence_decision.ps1): WEDGED only past hard stop + 30 min; with no valid side file (missing,
unreadable, or another pass's), the old 8 h lock-age rule as the fallback.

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
    # THE CEILING (review F1/F2). An unclamped pass (-SkipCiCheck, after T0) records start + 2880 + 10 min: that
    # deadline is set aside and the 8 h fallback holds, so the R446 case - a 19 h livelock - is WEDGED.
    "unclamped_48h_deadline_19h_lock": ("2026-11-30T08:43:00Z", LW_1129, LOCK + ",2026-12-01T13:53:00Z", True,
                                        "fallback"),
    "unclamped_48h_deadline_7h_lock": ("2026-11-29T20:43:00Z", LW_1129, LOCK + ",2026-12-01T13:53:00Z", False,
                                       "fallback"),
    "year_9999_deadline_8_1h": ("2026-11-29T21:49:00Z", LW_1129, LOCK + ",9999-12-31T00:00:00Z", True, "fallback"),
    # A deadline just under the ceiling (23.9 h after the lock) is still trusted.
    "deadline_23_9h_after_lock_at_20h": ("2026-11-30T09:43:00Z", LW_1129, LOCK + ",2026-11-30T13:37:00Z", False,
                                         "deadline"),
    "deadline_24_1h_after_lock_at_20h": ("2026-11-30T09:43:00Z", LW_1129, LOCK + ",2026-11-30T13:49:00Z", True,
                                         "fallback"),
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
    $r = Test-LockWedged -NowUtc (U $c.now) -LockWriteUtc (U $c.lw) -LockLine $c.lock -DeadlineLine $c.dl
    $out[$p.Name] = @{{ wedged = [bool]$r.Wedged; basis = [string]$r.Basis; why = [string]$r.Why }}
}}
Write-Output 'JSON-BEGIN'
Write-Output ($out | ConvertTo-Json -Depth 4 -Compress)
"""


def _case_json():
    out = {}
    for name, c in CASES.items():
        out[name] = {"now": c[0], "lw": c[1], "dl": c[2], "lock": c[5] if len(c) > 5 else LOCK}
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
        if got["wedged"] is not c[3] or got["basis"] != c[4]:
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
    assert got["basis"] == c[4], (name, got)


def test_the_why_names_the_basis(results):
    assert "hard stop was 2026-11-30 01:15Z" in results["deadline_plus_31"]["why"], results["deadline_plus_31"]
    assert results["missing_8_1h"]["why"].startswith("no deadline file for this lock"), results["missing_8_1h"]
    assert "belongs to another pass" in results["foreign_far_deadline_8_1h"]["why"]
    assert "unreadable" in results["garbage_8_1h"]["why"]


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
    # no ceiling on the deadline: an unclamped pass's ~48 h hard stop silences a 19 h livelock (review F1)
    "ceiling_removed": ("($deadline - $LockWriteUtc).TotalHours -gt $DeadlineMaxHours)", "$false)"),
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
    assert "-LockLine ($lockParts -join ',') -DeadlineLine $dlLine" in branch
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
    seg = body[write:launch]
    assert "-Value ($lockText + ',' + $hardDeadlineUtc.ToString('o'" in seg
    # ONE more write, only after T0 and after the updater: the bls step has its own hard limit, its minutes and 15 more (60 at
    # most). It never makes the bound earlier, and the bound is that limit and no more.
    assert body.count("Set-Content -Path $deadlineFile") == 2
    second = body.index("Set-Content -Path $deadlineFile", write + 1)
    step = body.index("$null = Invoke-BlsSync ")
    gate = body.rindex("$syncEndUtc = [DateTime]::UtcNow.AddMinutes($syncMin + 15)", 0, second)
    assert launch < body.rindex("\nif ($selfHosted) {", 0, second) < gate < second < step < body.rindex("Release-LocalHeavyLock")
    assert "if ($syncEndUtc -gt $hardDeadlineUtc) {" in body[gate:second]
    assert "-Value ($lockText + ',' + $syncEndUtc.ToString('o'" in body[second:step]
    assert body.count("$syncEndUtc = ") == 1 and "-Minutes $syncMin -HardSeconds (60 * ($syncMin + 15))" in body[step:step + 600]
    assert body.count("$syncMin = ") == 1 and "$syncMin = Get-BlsSyncPlan -NowUtc" in body[write:gate]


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
    assert "$script:WedgedMarginMin        = 30" in text
    assert "$script:WedgedFallbackHours    = 8" in text
    assert "$script:WedgedDeadlineMaxHours = 24" in text


# --- the real tick, in a temp copy of the layout, with a LIVE lock (Windows PowerShell only) ---------------------

def _layout(base):
    tools = base / "tools"
    tools.mkdir(parents=True)
    for name in ("run_local_heavy.ps1", "pass_priority.ps1", "cadence_decision.ps1"):
        shutil.copyfile(os.path.join(ROOT, "tools", name), tools / name)
    (tools / "_list_local_sources.py").write_text("", encoding="ascii")
    (base / "logs").mkdir()
    return base


@pytest.fixture(scope="module")
def owner(tmp_path_factory):
    """A sleeping powershell.exe that the lock names: its own pid and start ticks, written by itself."""
    if WINPS is None:
        pytest.skip("no Windows PowerShell on this host (the live-lock check matches ProcessName 'powershell')")
    d = tmp_path_factory.mktemp("wedged_owner")
    idf = d / "id.txt"
    cmd = ("$p = Get-Process -Id $PID; Set-Content -Path '" + str(idf).replace("'", "''") + "' -Encoding ascii "
           "-Value ($PID.ToString() + ',' + $p.StartTime.ToUniversalTime().Ticks.ToString()); Start-Sleep 900")
    proc = subprocess.Popen([WINPS, "-NoProfile", "-Command", cmd])
    try:
        line = ""
        for _ in range(300):                      # 30 s at most
            try:
                line = idf.read_text(encoding="ascii").strip() if idf.exists() else ""
            except PermissionError:               # PowerShell still writes it: only this error, and only inside the 30 s
                line = ""
            if line:
                break
            time.sleep(0.1)
        assert line.count(",") == 1, line
        yield line
    finally:
        proc.kill()
        proc.wait(timeout=60)


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _tick(tmp_path, lock_line, age_h, deadline_line):
    base = _layout(tmp_path)
    lock = base / "logs" / "local_heavy.lock"
    lock.write_bytes((lock_line + "\r\n").encode("ascii"))
    t = time.time() - age_h * 3600
    os.utime(lock, (t, t))
    dl = base / "logs" / "local_heavy.deadline"
    if deadline_line is not None:
        dl.write_bytes((deadline_line + "\r\n").encode("ascii"))
    r = subprocess.run([WINPS, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                        str(base / "tools" / "run_local_heavy.ps1"), "-IfDue"],
                       capture_output=True, text=True, cwd=str(base), timeout=300)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "WEDGED CHECK FAILED" not in r.stdout, r.stdout
    assert "local heavy updater starting" not in r.stdout, r.stdout     # the live lock stood the tick down
    assert lock.read_bytes() == (lock_line + "\r\n").encode("ascii")   # the tick touches neither file
    if deadline_line is not None:
        assert dl.read_bytes() == (deadline_line + "\r\n").encode("ascii")
    return [ln for ln in r.stdout.splitlines() if "WEDGED" in ln]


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


def test_tick_with_an_unclamped_48h_deadline_on_a_19h_lock_says_wedged(tmp_path, owner):
    """The R446 case under an unclamped pass (review F1): the ~48 h deadline is set aside, the 8 h fallback holds."""
    lines = _tick(tmp_path, owner, 19, owner + "," + _iso(_now() + timedelta(hours=29)))
    assert len(lines) == 1 and "more than 24 h after the lock" in lines[0], lines
