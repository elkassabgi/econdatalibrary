# Exercise the cadence decision against real PowerShell. Exits 0 on success, 1 on any mismatch.
#
# The two defects this pins are LANGUAGE facts that reading the script cannot catch:
#   * `[int]$null` is 0 and does not throw, so empty stdout used to become a confident 0;
#   * "unknown is not permission" applied only under a hard stop, not on every exit code.
# Both shipped, twice, in a guard whose whole job is to refuse a 20-hour stand-down (R630/R634).

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'cadence_decision.ps1')

$fail = 0
function Check($what, $got, $want) {
    if ("$got" -ne "$want") {
        Write-Output ("FAIL  {0}: got '{1}', want '{2}'" -f $what, $got, $want)
        $script:fail++
    } else {
        Write-Output ("ok    {0} -> {1}" -f $what, $got)
    }
}

# --- Read-ProbeNumber: what the caller can and cannot believe --------------------------------
Check 'null stdout is unknown'            (Read-ProbeNumber $null)             ''
Check 'empty string is unknown'           (Read-ProbeNumber '')                ''
Check 'whitespace is unknown'             (Read-ProbeNumber "  `t ")           ''
Check 'a warning line is unknown'         (Read-ProbeNumber 'warning: blah')   ''
Check 'a sentinel is unknown by default'  (Read-ProbeNumber '-1')              ''
Check 'a negative is read when allowed'   (Read-ProbeNumber '-1' -AllowNegative) '-1'
Check 'zero reads as zero'                (Read-ProbeNumber '0')               '0'
Check 'a count reads as itself'           (Read-ProbeNumber '3')               '3'
Check 'surrounding space is tolerated'    (Read-ProbeNumber ' 12 ')            '12'

# THE FACT THAT BIT TWICE, asserted rather than described.
Check 'the raw cast would have said 0'    ([int]$null)                         '0'

# --- Test-CadenceShouldStamp: the composition -----------------------------------------------
Check 'advanced 3, clean push'   (Test-CadenceShouldStamp -PushRc 0 -Crashed $false -Advanced 3).Stamp   'True'
Check 'advanced 0'               (Test-CadenceShouldStamp -PushRc 0 -Crashed $false -Advanced 0).Stamp   'False'
Check 'unknown on a clean exit'  (Test-CadenceShouldStamp -PushRc 0 -Crashed $false -Advanced $null).Stamp 'False'
Check 'unknown after a crash'    (Test-CadenceShouldStamp -PushRc 0 -Crashed $true  -Advanced $null).Stamp 'False'
Check 'push failed, work done'   (Test-CadenceShouldStamp -PushRc 2 -Crashed $false -Advanced 5).Stamp   'False'
Check 'crash, work done'         (Test-CadenceShouldStamp -PushRc 0 -Crashed $true  -Advanced 5).Stamp   'False'
# THE TWO "NO" ANSWERS READ DIFFERENTLY. A pass that saved its state and moved no progress field said "nothing
# was committed" - the same thing a failed push means - and was read as a lost push.
$why0 = (Test-CadenceShouldStamp -PushRc 0 -Crashed $false -Advanced 0).Why
$whyP = (Test-CadenceShouldStamp -PushRc 2 -Crashed $false -Advanced 0).Why
Check 'advanced 0 says no progress field moved'  ($why0 -like '*no progress field moved*')  'True'
Check 'advanced 0 no longer says nothing committed' ($why0 -like '*nothing was committed*') 'False'
Check 'a push failure names the push'            ($whyP -like 'push-state failed*')        'True'
Check 'the two reasons differ'                   ($why0 -ne $whyP)                          'True'

# The end-to-end shape the runner uses: probe output -> decision. A native command that writes
# to stderr becomes a TERMINATING error under `$ErrorActionPreference = 'Stop'` in PS 5.1, so
# the preference is relaxed for exactly this block - which is also how the runner behaves,
# since it never sets Stop around its probe calls.
$prev = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
$raw = ( & python (Join-Path $PSScriptRoot 'no_such_probe_script.py') 2>$null ) | Select-Object -Last 1
$ErrorActionPreference = $prev
$n = Read-ProbeNumber $raw
Check 'a probe that cannot run is unknown' ($null -eq $n) 'True'
Check 'and therefore does not stamp' (Test-CadenceShouldStamp -PushRc 0 -Crashed $false -Advanced $n).Stamp 'False'

# --- D3: the no-progress back-off --------------------------------------------------------------
# "Advanced nothing" is ONE predicate, shared with the cadence verdict above.
Check 'advanced 0 is nothing'              (Test-PassAdvancedNothing 0)     'True'
Check 'advanced 3 is something'            (Test-PassAdvancedNothing 3)     'False'
Check 'unknown is not nothing'             (Test-PassAdvancedNothing $null) 'False'

# The hold decision. Planted cases, each with the answer worked out by hand; MaxHours 36, WantBlockMin 150,
# back-off 8 h. "Past 36 h" = 40 h since the last pass that advanced something.
function Hold($until, $since, $age) {
    (Test-WindowShouldHold -UntilCronMin $until -WantBlockMin 150 -SinceLastHours $since -MaxHours 36 `
        -NoProgressAgeHours $age -NoProgressBackoffH 8).Hold
}
Check 'D3: stamp 2 h old, 60-min window, past 36 h -> HOLD'      (Hold 60 40 2)      'True'
Check 'D3: stamp 2 h old, 200-min window, past 36 h -> START'    (Hold 200 40 2)     'False'
Check 'D3: stamp 9 h old, 60-min window, past 36 h -> START'     (Hold 60 40 9)      'False'
Check 'D3: stamp exactly 8 h old -> START (strict <, as the replay)' (Hold 60 40 8)  'False'
Check 'D3: stamp 2 h old, exactly 150 min -> START'              (Hold 150 40 2)     'False'
# No stamp: today's behaviour, both sides of MaxHours.
Check 'no stamp, 60-min window, past 36 h -> START (today)'      (Hold 60 40 $null)  'False'
Check 'no stamp, 60-min window, 10 h since -> HOLD (today)'      (Hold 60 10 $null)  'True'
Check 'no stamp, 200-min window, 10 h since -> START (today)'    (Hold 200 10 $null) 'False'
# The old hold is unchanged whatever the stamp says.
Check 'stamp 9 h old, 60-min window, 10 h since -> HOLD (old rule)' (Hold 60 10 9)   'True'

# Which passes may write the stamp. Only a pulled, pushed, scheduled, orderly pass that advanced nothing.
function NoProg($push, $crash, $hard, $manual, $pulled, $adv) {
    (Test-NoProgressShouldStamp -PushRc $push -Crashed $crash -HardStopped $hard -Manual $manual `
        -PulledState $pulled -Advanced $adv).Stamp
}
Check 'pushed, advanced 0 -> write'                    (NoProg 0 $false $false $false $true 0)     'True'
Check 'pushed, ADVANCED 3 -> no stamp'                 (NoProg 0 $false $false $false $true 3)     'False'
Check 'pushed, advanced unknown -> no stamp'           (NoProg 0 $false $false $false $true $null) 'False'
Check 'push FAILED, advanced 0 -> no stamp'            (NoProg 2 $false $false $false $true 0)     'False'
Check 'CRASHED, advanced 0 -> no stamp'                (NoProg 0 $true  $false $false $true 0)     'False'
Check 'HARD STOP rc 124, advanced 0 -> no stamp'       (NoProg 0 $false $true  $false $true 0)     'False'
Check 'manual -Only/-Force, advanced 0 -> no stamp'    (NoProg 0 $false $false $true  $true 0)     'False'
Check 'no state pull (after T0), advanced 0 -> no stamp' (NoProg 0 $false $false $false $false 0) 'False'

# AFTER T0 (P7): which passes make the next scheduled pass wait. Everything that showed no progress, except a manual pass.
function Empty($manual, $adv) { (Test-EmptyPassShouldStamp -Manual $manual -Advanced $adv -Opened 5 -Rc 0 -Before 0).Stamp }
function EmptyFull($adv, $opened, $rc, $before) {
    $r = Test-EmptyPassShouldStamp -Manual $false -Advanced $adv -Opened $opened -Rc $rc -Before $before
    return ('' + $r.Stamp + ' ' + $r.Clear + ' ' + $r.Count + ' ' + $r.Kind)
}
Check 'empty pass: the first'                          (EmptyFull 0 5 0 0)        'True False 1 empty'
Check 'empty pass: the third'                          (EmptyFull 0 5 1 2)        'True False 3 empty'
Check 'empty pass: a hard stop counts'                 (EmptyFull 0 1 124 0)      'True False 1 empty'
Check 'empty pass: progress sets the count to zero'    (EmptyFull 4 5 1 3)        'False True 0 empty'
Check 'no unit opened, exit 1 (lock held) -> nothing'  (EmptyFull 0 0 1 2)        'False False 2 empty'
Check 'no unit opened, probe unknown, crash -> nothing' (EmptyFull $null 0 3 0)   'False False 0 empty'
Check 'no unit opened, exit 0 -> nothing was due'      (EmptyFull 0 0 0 2)        'True False 2 idle'
Check 'log unreadable -> counts as an empty pass'      (EmptyFull 0 $null 1 1)    'True False 2 empty'
foreach ($c in @(@(0, 0.5), @(1, 0.5), @(2, 1), @(3, 2), @(4, 4), @(5, 8), @(6, 8), @(900, 8))) {
    Check ('the wait after ' + $c[0] + ' empty passes') (Get-EmptyPassWaitHours -Count $c[0] -Kind 'empty' -MaxHours 8) ([string]$c[1])
}
Check 'the wait when nothing was due'                  (Get-EmptyPassWaitHours -Count 5 -Kind 'idle' -MaxHours 8) '0.5'
Check 'after T0: advanced 0 -> wait'              (Empty $false 0)     'True'
Check 'after T0: advanced unknown -> wait'        (Empty $false $null) 'True'
Check 'after T0: advanced 3 -> no wait'           (Empty $false 3)     'False'
Check 'after T0: manual, advanced 0 -> no wait'   (Empty $true 0)      'False'
Check 'after T0: manual, unknown -> no wait'      (Empty $true $null)  'False'

# The step lines of the updater log (Test-LockWedged reads their age through local_heavy.step).
$openL = '[orchestrator] >>> bea/nipa (strategy=full, cadence=daily)'
$doneL = '[orchestrator] <<< bea/nipa took 24,480s'
Check 'step: the last of two'                     (Get-LastStepLine @('x', $openL, 'y', $doneL, 'z')) $doneL
Check 'step: a skip line is not a step'           (Get-LastStepLine @('[orchestrator] NOT DUE bea/nipa', 'x')) ''
Check 'step: text inside a line is not a step'    (Get-LastStepLine @("note $openL")) ''
Check 'step: an empty log has none'               (Get-LastStepLine $null) ''
Check 'step: one line, not a list'                (Get-LastStepLine $openL) $openL

# Reading the stamp. Planted files in a scratch directory; $Now is fixed so the ages are exact.
$tmpDir = Join-Path ([IO.Path]::GetTempPath()) ('d3_' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tmpDir | Out-Null
try {
    $now = [DateTime]::Parse('2026-10-28T12:00:00.0000000Z', [Globalization.CultureInfo]::InvariantCulture,
                             [Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime()
    $f = Join-Path $tmpDir 'local_heavy.last_noprogress'
    Check 'missing stamp file -> no age'   ($null -eq (Get-StampAgeHours -Path $f -Now $now)) 'True'
    $e = Join-Path $tmpDir 'local_heavy.last_empty'
    Check 'after T0: no empty-pass stamp -> start'     (Get-EmptyPassHold -Path $e -BackoffH 8 -Now $now).Hold 'False'
    Check 'no stamp -> no empty pass' (Get-EmptyPassRecord -Path $e).Count '0'
    foreach ($c in @(@(0, 5, 'empty', 'True'), @(7.9, 5, 'empty', 'True'), @(8, 5, 'empty', 'False'), @(30, 9, 'empty', 'False'),
                     @(-1, 5, 'empty', 'False'), @(0.4, 1, 'empty', 'True'), @(0.6, 1, 'empty', 'False'),
                     @(0.9, 2, 'empty', 'True'), @(1.1, 2, 'empty', 'False'), @(0.4, 5, 'idle', 'True'),
                     @(0.6, 5, 'idle', 'False'))) {
        Set-Content -Path $e -Value @($now.AddHours(-$c[0]).ToString('o'), $c[1], $c[2]) -Encoding ascii
        Check ('after T0: pass ' + $c[1] + ' (' + $c[2] + ') ' + $c[0] + ' h ago -> hold ' + $c[3]) `
              (Get-EmptyPassHold -Path $e -BackoffH 8 -Now $now).Hold $c[3]
    }
    Set-Content -Path $e -Value $now.ToString('o') -Encoding ascii
    Check 'a stamp of the first form is one empty pass' (Get-EmptyPassRecord -Path $e).Count '1'
    $u = Join-Path $tmpDir 'updater.log'
    Check 'no updater log -> opened unknown'           ($null -eq (Get-OpenedUnitCount -Path $u)) 'True'
    Set-Content -Path $u -Value @('refused: another process holds the catalogue writer lock') -Encoding ascii
    Check 'one line, no unit'                          (Get-OpenedUnitCount -Path $u) '0'
    Set-Content -Path $u -Value @($openL, 'x', $doneL, ('note ' + $openL), $openL) -Encoding ascii
    Check 'two units opened'                           (Get-OpenedUnitCount -Path $u) '2'
    Set-Content -Path $e -Value 'garbage' -Encoding ascii
    Check 'after T0: unreadable stamp -> start'        (Get-EmptyPassHold -Path $e -BackoffH 8 -Now $now).Hold 'False'
    Set-Content -Path $f -Value $now.AddHours(-2).ToString('o') -Encoding ascii
    Check 'stamp written 2 h ago -> 2 h'   ([math]::Round((Get-StampAgeHours -Path $f -Now $now), 6)) '2'
    Set-Content -Path $f -Value $now.AddHours(-9).ToString('o') -Encoding ascii
    Check 'stamp written 9 h ago -> 9 h'   ([math]::Round((Get-StampAgeHours -Path $f -Now $now), 6)) '9'
    Set-Content -Path $f -Value 'not a date' -Encoding ascii
    Check 'garbage stamp -> no age'        ($null -eq (Get-StampAgeHours -Path $f -Now $now)) 'True'
    Set-Content -Path $f -Value '' -Encoding ascii
    Check 'empty stamp -> no age'          ($null -eq (Get-StampAgeHours -Path $f -Now $now)) 'True'
    Set-Content -Path $f -Value $now.AddHours(5).ToString('o') -Encoding ascii
    Check 'FUTURE stamp -> no age (would hold forever)' ($null -eq (Get-StampAgeHours -Path $f -Now $now)) 'True'
    # End to end from a planted file: 2 h old stamp, 60-min window, past 36 h -> HOLD; 9 h -> START.
    Set-Content -Path $f -Value $now.AddHours(-2).ToString('o') -Encoding ascii
    Check 'planted 2 h stamp -> HOLD'  (Hold 60 40 (Get-StampAgeHours -Path $f -Now $now)) 'True'
    Set-Content -Path $f -Value $now.AddHours(-9).ToString('o') -Encoding ascii
    Check 'planted 9 h stamp -> START' (Hold 60 40 (Get-StampAgeHours -Path $f -Now $now)) 'False'
} finally {
    Remove-Item -Recurse -Force $tmpDir -ErrorAction SilentlyContinue
}

# --- G2 (AR-405): budget and hard stop re-derived AFTER pull-state, from the block INSTANT -------------
# Timeline in minutes from the instant untilBlock is read (t=0). The TRUE block can be up to one gate step
# (5 min) earlier than untilBlock says. Pull ends at P; the updater may run to the hard stop H; the kill and
# the recorder take up to K; push-state takes up to U. Safe = the updater is not started, or
# H + K + U <= untilBlock - 5.
$t0 = [DateTime]::Parse('2026-10-31T01:57:34.0000000Z', [Globalization.CultureInfo]::InvariantCulture,
                        [Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime()
function Post($until, $pull, [double]$current = -1) {
    if ($current -lt 0) { $current = $until - 25 }   # what the pre-pull clamp set
    Get-PostPullBudget -UntilReadAtUtc $t0 -UntilBlockMin $until -NowUtc $t0.AddMinutes($pull) -CurrentBudgetMin $current
}
function HardMin($r) { ($r.HardStopUtc - $t0).TotalMinutes }
# What main does: budget fixed before the pull, hard stop = pull end + budget + 10.
function OldPushEnd($until, $pull, $push) { $pull + ($until - 25) + 10 + (1/3) + $push }

# THE SUM AR-415 ASKED FOR: pull 36.1, deadline from pull end, hard stop, kill lag 20 s, push 18.7, gate step 5.
foreach ($until in @(65, 120, 200, 300)) {
    $r = Post $until 36.1
    if ($r.Run) {
        $end = (HardMin $r) + (1/3) + 18.7
        Check ("sum: untilBlock $until, pull 36.1, push 18.7 -> push ends before untilBlock - 5") ($end -le ($until - 5)) 'True'
        # The soft deadline the orchestrator gets leaves the 10-min overrun before the hard stop.
        Check ("sum: untilBlock $until -> pull end + budget + 10 <= hard stop") ((36.1 + $r.BudgetMin + 10) -le ((HardMin $r) + 1e-9)) 'True'
    } else {
        Check ("sum: untilBlock $until, pull 36.1 -> updater skipped") $r.Run 'False'
    }
}
# The 2026-10-31 01:57Z pass itself: untilBlock 65, pull 36.1, push 7.9.
Check '10-31: OLD rule pushes AFTER the block (negative control)' ((OldPushEnd 65 36.1 7.9) -gt 65) 'True'
Check '10-31: NEW rule skips the updater' (Post 65 36.1).Run 'False'
# A slow pull in a long window: the budget SHRINKS by the pull.
Check 'slow pull, 200-min window: budget 200-5-19-1-10-36.1 = 128' (Post 200 36.1).BudgetMin '128'
Check 'slow pull, 200-min window: hard stop at t+175' (HardMin (Post 200 36.1)) '175'
Check 'slow pull, 200-min window, push 18.7: OLD rule late (negative control)' ((OldPushEnd 200 36.1 18.7) -gt 195) 'True'
# Ordinary pull (2.9 min, the slowest of the 11 ordinary passes in AR-414's 12).
Check 'usual pull, 150-min window -> 112' (Post 150 2.9).BudgetMin '112'
Check 'no elapsed time, 150-min window -> 115' (Post 150 0).BudgetMin '115'
# A budget a caller set LOWER is kept, and its own hard stop (budget + 10 from now) is the earlier one.
$r = Post 300 3 60
Check 'a lower budget already set is kept' $r.BudgetMin '60'
Check 'and its hard stop is now + 60 + 10' (HardMin $r) '73'
# Rounds DOWN; the minimum is inclusive; a pull longer than the window skips.
Check 'remaining 20.9 rounds down to 20 and runs'  (Post 60 4.1 100).Run 'True'
Check 'remaining 19.9 rounds down to 19 and skips' (Post 60 5.1 100).Run 'False'
Check 'a pull longer than the window -> skip'      (Post 65 70).Run 'False'
# Time zones: the function works on the instants it is given; a local-kind Now would be a caller bug, so
# the runner passes [DateTime]::UtcNow (pinned in tests/test_cadence_decision_ps.py).
# THE PROPERTY, over a grid: untilBlock 45..300 (every window the runner can start), pull 0..60 min in
# 0.5-min steps, push 18.7 (the slowest of 118 measured), kill lag 20 s, true block 5 min early.
$bad = 0; $cases = 0; $minHead = 999.0; $oldBad = 0
foreach ($until in 45..300) {
    foreach ($pull2 in 0..120) {
        $pull = $pull2 / 2.0
        $r = Post $until $pull
        $cases++
        if ($r.Run) {
            $head = ($until - 5) - ((HardMin $r) + (1/3) + 18.7)
            if ($head -lt $minHead) { $minHead = $head }
            if ($head -lt 0) { $bad++ }
            if ((36.1 -ge 0) -and (($pull + $r.BudgetMin + 10) -gt ((HardMin $r) + 1e-9))) { $bad++ }
        }
        if ((OldPushEnd $until $pull 18.7) -gt ($until - 5)) { $oldBad++ }
    }
}
Check ("grid of " + $cases + " windows x pulls: no started pass pushes after the true block") $bad '0'
Check ('grid: worst-case headroom ' + [math]::Round($minHead, 3) + ' min is at least 0.9') ([math]::Round($minHead, 6) -ge 0.9) 'True'
Check 'grid, OLD rule: passes push after the block (negative control)' ($oldBad -gt 0) 'True'

if ($fail -gt 0) { Write-Output "$fail check(s) FAILED"; exit 1 }
Write-Output 'all cadence-decision checks passed'
exit 0
