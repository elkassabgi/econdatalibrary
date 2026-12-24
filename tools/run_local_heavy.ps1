<#
    run_local_heavy.ps1 - update the databases the cloud cannot process, on this workstation.

    ASCII ONLY, DELIBERATELY. Windows PowerShell 5.1 reads a .ps1 that has no BOM using the
    system ANSI codepage, not UTF-8. A single em-dash or smart quote is then mis-decoded and
    can corrupt the token stream MID-FILE - the first version of this script silently skipped
    lines 67-120 and exited 0 with no error at all. Keep every character in this file ASCII.

    WHY THIS EXISTS. A 16 GB GitHub runner cannot update every database here.
    updater.merge.merge_and_write reads the WHOLE existing parquet on every call, so the peak
    for one merge is set by the biggest single FILE a source holds. Measured by
    tools/audit_cloud_capacity.py:

        oecd        1,792,000,000 rows in one file   ~125 GB decoded
        statcan       962,150,400                     ~67 GB
        gus_dbw       358,524,120                     ~25 GB
        noaa          262,514,152                     ~18 GB
        cepii_baci    242,914,764                     ~17 GB
        ... 16 sources in total, down to abs at ~2.1 GB

    Five of those need more memory than an entire runner HAS, so no amount of cloud isolation
    fixes them: a matrix job gives a source its own runner, not a bigger one. Owner's standing
    rule - a database too big for the cloud is updated here instead.

    THE SOURCE LIST IS NOT HARDCODED. It is read from updater/registry.yaml
    (run_location: local), so routing a new database is a registry edit and this picks it up.
    Assess new databases with tools/audit_cloud_capacity.py.

    Usage (this workstation has Windows PowerShell 5.1, not pwsh 7):
        powershell -File tools\run_local_heavy.ps1
        powershell -File tools\run_local_heavy.ps1 -Only abs
        powershell -File tools\run_local_heavy.ps1 -WhatIf
#>
param(
    [string[]] $Only,
    [switch]   $WhatIf,
    [switch]   $SkipCiCheck,
    # -IfDue makes this safe to call on a tight loop (the 5-minute reboot guard calls it that
    # way). It exits 0 QUIETLY unless a run is actually due, so the guard needs no cadence
    # logic of its own and there is exactly one place that decides when this runs.
    [switch]   $IfDue,
    # -Force passes --force to the updater so a MANUAL PROOF of a not-due source actually
    # exercises the fetcher (2026-08-06: `-Only census` on a monthly cadence printed
    # "NOT DUE ... 0 unit(s) processed" and exited green having proven nothing - the exact
    # R35/R50 false-green this repo already documents for the CLOUD dispatch path, which
    # is why updater-daily.yml grew its own force input). Only meaningful with -Only.
    [switch]   $Force,
    [int]      $MinHours = 20,
    # How long to keep waiting for a window worth using before taking whatever is free. Swept against 14 days
    # of real history: at 30 h the runner settles for a short pass at a busy hour and its end time re-anchors
    # the cadence there, which cost 4 collisions against 0 at 36 h. That comparison counts a collision as a
    # cloud run STARTING inside the pass; under a stricter definition - interval overlap including the
    # 10-minute hard-stop grace - both 30 and 36 show one, so 36 is the better of the two rather than a
    # proven zero. See R1037 and `python tools/measure_ci_lag.py sweep`.
    [int]      $MaxHours = 36,
    # Usable minutes wanted before starting, when not yet past $MaxHours. Swept on 14 days of real history:
    # 120 and 150 measure identically (13 passes, 0 collisions), 160-170 drop to 11 passes, and 180 costs 4
    # collisions. The flat part is narrow and the cliff is 30 min away, so do not raise this without re-running
    # `python tools/measure_ci_lag.py sweep`.
    [int]      $WantBlockMin = 150,
    # CPU priority class for the pass's heavy children: pull-state and the updater with everything it starts.
    # Below normal by default, to yield the CPU to other interactive or batch work on
    # the host. The gate, the progress snapshot and diff, the hard-stop watchdog, the killed-unit recorder and
    # push-state keep this runner's own class: they are the R5 safety tail. See tools/pass_priority.ps1.
    [ValidateSet('Normal', 'BelowNormal', 'Idle')]
    [string]   $Priority = 'BelowNormal',
    # D3, the no-progress back-off. Past $MaxHours the hold above is dropped, and a pass that advances nothing
    # writes no success stamp (R625/R630, correct in itself), so before D3 every window of 20+ usable minutes
    # started another pass that pulled and pushed the whole state store to do nothing. A pushed pass that
    # advanced nothing now writes local_heavy.last_noprogress, and while that stamp is younger than this many
    # hours a window below $WantBlockMin is HELD even past $MaxHours; a window of $WantBlockMin or more still
    # starts. 8, NEVER 12: in the replay (measure_ci_lag.py replay61, compared per unit by AR-393 round 10) no
    # unit loses an attempt at 4 h or 8 h in any setting, while at 12 h bea falls from 15 attempts to 1 and istat
    # loses 2-3. Do not raise this without re-running that comparison.
    [double]   $NoProgressBackoffH = 8
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo

$stamp  = (Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmmss')
$logDir = Join-Path $repo 'logs'
if (-not (Test-Path $logDir)) { New-Item -ItemType Directory -Path $logDir | Out-Null }
$log = Join-Path $logDir "local_heavy_$stamp.log"

# A LINE OF THE LOG NEVER ENDS THIS RUNNER. Add-Content fails while any other program has the file open, also one that only
# reads, and under Stop that ended the pass (2026-12-24, tools/test_launcher_passes.ps1 -Case log). So: open the file in the
# way that lets readers stay, try for 2 s, then go on. A lost line is counted, and the next line that is written says how
# many are missing. While lines are being lost each one gets 0.2 s, so a held file cannot hold up the end of the pass.
$script:logLost = 0
function Say($msg) {
    $time = '[' + (Get-Date).ToUniversalTime().ToString('HH:mm:ss') + '] '
    $line = $time + $msg
    Write-Output $line
    $text = $line + "`r`n"
    $wait = 2.0
    if ($script:logLost -gt 0) {
        $wait = 0.2
        $text = $time + 'LOG: ' + $script:logLost + ' line(s) before this one are missing here: another program held this file open' + "`r`n" + $text
    }
    $until = [DateTime]::UtcNow.AddMinutes($wait / 60)
    while ($true) {
        try {
            $fs = [System.IO.File]::Open($log, [System.IO.FileMode]::Append, [System.IO.FileAccess]::Write,
                                         ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
            try {
                if ($fs.Length -eq 0) { $fs.Write([byte[]](0xEF, 0xBB, 0xBF), 0, 3) }      # the mark that Add-Content wrote too
                $bytes = [System.Text.Encoding]::UTF8.GetBytes($text)
                $fs.Write($bytes, 0, $bytes.Length)
            } finally { $fs.Dispose() }
            $script:logLost = 0
            return
        } catch { if ([DateTime]::UtcNow -ge $until) { break } }
        Start-Sleep -Milliseconds 100
    }
    $script:logLost++
}

# --- CADENCE + MUTEX (only consulted for -IfDue) --------------------------------------
# WHY THIS EXISTS AT ALL. run_location: local is now ENFORCED (updater/orchestrate.py), so
# these sources are excluded from the cloud run. That fixed the runner-killing, and created a
# worse failure in its place: excluded from the cloud and invoked by nothing here, they would
# simply never update, silently. Scheduled Tasks are blocked by policy on this machine, so the
# only durable, reboot-surviving mechanism is the Startup guard loop - which is built to keep
# long-running jobs ALIVE, not to run a job on a cadence. -IfDue bridges that.
$stampFile = Join-Path $logDir 'local_heavy.last_success'
# D3: written only by a pushed whole-route pass that advanced nothing (Test-NoProgressShouldStamp). It never
# moves the 20-hour clock above; it only lets the window choice below hold short windows for a while.
$noProgFile = Join-Path $logDir 'local_heavy.last_noprogress'
# AFTER T0 ONLY (T0 plan B39): the small pass, turn 2 and the big pass. One record for each, logs/desktop_pass_<pass>.last.json;
# the updater's own lists, desktop_pass_units.json; and "no pass is due before", desktop_pass.next.
$passFile = Join-Path $repo 'configs\desktop_passes.json'
$passUnitsFile = Join-Path $logDir 'desktop_pass_units.json'
$passQuietFile = Join-Path $logDir 'desktop_pass.next'
# The decisions this runner takes are pure functions in cadence_decision.ps1, tested against real PowerShell
# (tools/test_cadence_decision.ps1). Loaded here, before the first decision that uses one.
. (Join-Path $PSScriptRoot 'cadence_decision.ps1')
# Enter-PassPriority / Exit-PassPriority: lower this runner's class only around the lines that start a heavy
# child, so the child inherits it at creation (tools/pass_priority.ps1 says why that, and not the child).
. (Join-Path $PSScriptRoot 'pass_priority.ps1')
# After T0: which pass is due, until when, and what its end means (tools/desktop_pass_plan.ps1).
. (Join-Path $PSScriptRoot 'desktop_pass_plan.ps1')

$lockFile = Join-Path $logDir 'local_heavy.lock'
# The pass's hard stop, for the WEDGED alarm below: "<lock pid>,<lock start ticks>,<hard stop UTC>". A SIDE
# file, so the lock's own format (other tools and tests read the lock) does not change.
$deadlineFile = Join-Path $logDir 'local_heavy.deadline'
# When the updater last went on to another step: "<lock pid>,<lock start ticks>,<UTC>". Written by the watchdog loop
# below, read by the tick for a pass without a cloud clamp (after T0), whose hard stop is about 48 h away.
$stepFile = Join-Path $logDir 'local_heavy.step'

if ($IfDue) {
    # Already running? The guard fires every 5 minutes and a real pass takes hours.
    #
    # A PID LOCKFILE, NOT A COMMAND-LINE SCAN. The first version of this searched for another
    # powershell.exe whose command line contained 'run_local_heavy', excluding $PID. That
    # matches the LAUNCHER as well as the job: invoke it from any shell whose own command
    # line names this script and the child sees a phantom sibling, so it stands down every
    # single time. Measured: the gate exited 0 in all three test cases, including the two that
    # were genuinely due. Ledger R49 is the same rule - a process query matches your own shell.
    # A lock keyed on a PID we WROTE cannot be confused by how the job was invoked.
    if (Test-Path $lockFile) {
        $stale = $true
        try {
            $lockParts = (Get-Content $lockFile -First 1) -split ','
            $lockPid   = [int]$lockParts[0]
            $proc = Get-Process -Id $lockPid -ErrorAction SilentlyContinue
            # PID ALONE IS NOT AN IDENTITY. Windows reuses process ids, so a lock left behind by
            # a run that aborted could later name a live, unrelated powershell.exe - and this
            # job would then stand down for ever, silently, which is exactly the failure this
            # whole cadence exists to prevent. Match the recorded start time as well.
            if ($proc -and $proc.ProcessName -eq 'powershell' -and $lockParts.Count -ge 2 -and
                $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $lockParts[1]) {
                $stale = $false
            }
        } catch { }
        if (-not $stale) {
            # A LIVE LOCK IS NOT AUTOMATICALLY A HEALTHY ONE. On 2026-08-23 a manual
            # `-Only <giant> -Force` run livelocked and held it for NINETEEN HOURS: the guard
            # stood down every 5 minutes, silently, and the whole local route - statcan,
            # census, oecd, bea, eia - did not run at all. Nothing anywhere reported it,
            # because updater/health.py's route_silence needs THREE DAYS and its own
            # docstring says a short outage on a ~20h cadence is invisible by construction.
            # So say it here, loudly, where the lock actually is (ledger R446).
            #
            # MEASURED AGAINST THE PASS'S OWN HARD STOP, NOT A FIXED AGE. The old rule (lock
            # older than 8 h, "run budget <= 274 min") was stale: the budget defaults to 2880
            # and is clamped to the time until the next cloud writer, so the 2026-11-29 pass
            # legitimately held the lock ~11.7 h and this line cried WEDGED for hours. The
            # rule, its margin and its fallback are Test-LockWedged in cadence_decision.ps1.
            try {
                $stepRead = $null
                if (Test-Path $stepFile) { $stepRead = Get-Content $stepFile -First 1 }
                $dlLine = $null
                if (Test-Path $deadlineFile) { $dlLine = Get-Content $deadlineFile -First 1 }
                $wedge = Test-LockWedged -NowUtc ([DateTime]::UtcNow) `
                             -LockWriteUtc (Get-Item $lockFile).LastWriteTimeUtc `
                             -LockLine ($lockParts -join ',') -DeadlineLine $dlLine -StepLine $stepRead
                if ($wedge.Wedged) {
                    Say ('WEDGED: local_heavy lock held by pid ' + $lockPid + ' - ' + $wedge.Why +
                         '. The local route is NOT updating. Investigate that pid; stop it and its updater FIRST, ' +
                         'then delete ' +
                         $lockFile + ' and ' + $deadlineFile)
                } elseif ($wedge.Stalled) {
                    # LOUD, BUT NOT THE LINE ABOVE: this pass still has its own hard stop in front of it, and deleting
                    # the lock of a live pass starts a second one beside it (R556).
                    Say ('LONG STEP: the pass of pid ' + $lockPid + ' is alive, but ' + $wedge.Why +
                         '. Read the newest local_heavy_updater log. The pass stops itself; do NOT delete its ' +
                         'lock while that pid lives.')
                } elseif ($wedge.Basis -eq 'step') {
                    Say ('the pass of pid ' + $lockPid + ' has ' + $wedge.Why + '. Do NOT delete its lock.')
                }
            } catch {
                Say ('WEDGED CHECK FAILED for the live lock of pid ' + $lockPid + ': ' +
                     $_.Exception.Message)
            }
            exit 0
        }
        # A crashed or rebooted run leaves the lock behind; a stale lock must never wedge this
        # permanently, so fall through and take it over.
    }

    # After T0 the last tick wrote until when no pass is due: leave without a word, 5-minute tick after tick.
    if (Test-PassQuiet -Path $passQuietFile -SettingsPath $passFile -NowUtc ([DateTime]::UtcNow)) { exit 0 }

    # Ran recently enough? Stamp is written ONLY after a pass that actually executed, so an
    # abort on a busy CI does not push the next attempt 20 hours out.
    #
    # $MinHours is a FLOOR, not the schedule. How long it has been is carried forward to the window choice
    # below, because the cadence alone decided when passes ran and it locked onto the busiest hour of the day
    # (R1037): the stamp is written at the END of a pass, so a pass clamped short re-anchors the next one.
    $script:SinceLastHours = 9999
    # After T0 (the launcher has written $passQuietFile) the clock of the pass records decides, and not this floor.
    if ((Test-Path $stampFile) -and -not (Test-Path $passQuietFile)) {
        try {
            $last = [DateTime]::Parse((Get-Content $stampFile -First 1),
                                      [Globalization.CultureInfo]::InvariantCulture,
                                      [Globalization.DateTimeStyles]::RoundtripKind)
            $script:SinceLastHours = ((Get-Date).ToUniversalTime() - $last.ToUniversalTime()).TotalHours
            if ($script:SinceLastHours -lt $MinHours) {
                exit 0
            }
        } catch { }   # unreadable stamp: treat as due rather than never running again
    }
    # D3: how long since the last pushed pass that advanced nothing. Read only here, under -IfDue, so a manual
    # invocation is never held by it. $null (missing, unreadable or future-dated) means no back-off.
    $script:NoProgressAgeHours = Get-StampAgeHours -Path $noProgFile
    # THE NIGHTLY BACKUP WINDOW (owner, 2026-11-12): a pass that is due between 02:00 and 06:00 America/Chicago
    # waits and starts on the first tick from 06:00. Asked HERE, after the live-lock check above, so a tick that
    # finds a pass running has already left and a running pass is never touched; and before this runner takes
    # the lock, so a held tick holds nothing. Under -IfDue only: a manual run is the owner's own call. The rule
    # and its DST handling are Get-BackupWindowHold in cadence_decision.ps1. ONE line per window, not per tick:
    # the guard keeps every non-empty guard_localheavy_*.log, so a line every 5 minutes would be 48 files a night.
    $bw = Get-BackupWindowHold -NowUtc ([DateTime]::UtcNow)
    if ($bw.Hold) {
        $bwMark = Join-Path $logDir 'local_heavy.backup_hold'
        $bwSeen = $null
        try { if (Test-Path $bwMark) { $bwSeen = (Get-Content $bwMark -First 1) } } catch { }
        if ($bwSeen -ne $bw.WindowKey) {
            Write-Output ('[' + (Get-Date).ToUniversalTime().ToString('HH:mm:ss') + '] BACKUP WINDOW: a pass is ' +
                          'due but will not start now - ' + $bw.Why + '. It starts on the first tick from ' +
                          $bw.ResumeUtc.ToString('yyyy-MM-ddTHH:mm') + 'Z (06:00 local). A running pass is ' +
                          'never stopped by this.')
            try { Set-Content -Path $bwMark -Value $bw.WindowKey -Encoding ascii } catch { }
        }
        exit 0
    }
    if ($bw.Why) { Write-Output ('[' + (Get-Date).ToUniversalTime().ToString('HH:mm:ss') + '] WARNING: ' + $bw.Why) }
}

Say "local heavy updater starting; log -> $log"
# The runner's own class at the start, before anything is lowered: the R5 tail is checked against it below.
$runnerClass = [System.Diagnostics.Process]::GetCurrentProcess().PriorityClass
Say ("CPU priority: " + $Priority + " for pull-state and the updater with everything it starts; " +
     "the gate, the progress snapshot and diff, the hard-stop watchdog, the killed-unit recorder and push-state " +
     "stay at this runner's own class (" + $runnerClass + ")")

# --- which sources are routed here? read the registry, never a second copy of the list ---
$lister = Join-Path $repo 'tools\_list_local_sources.py'
# PINNED INTERPRETER, same value and reason as RELAUNCH_GUARD.ps1: bare "python"
# resolves through PATH and can land on a 3.11 with no pyyaml (measured 2026-08-23),
# or on the WindowsApps store shim.
# The path is in configs/desktop_passes.json, the one file with the paths and hours of a computer.
try { $passSettings = Get-PassSettings -Path $passFile } catch {
    Say ("FATAL: " + $_.Exception.Message)
    exit 1
}
$pythonExe = $passSettings.python
if (-not (Test-Path $pythonExe)) { $pythonExe = 'python' }

# --- AFTER T0 (econ self-hosted, docs/ECON_SELF_HOSTING_PLAN.md): no cloud state writer exists, state.db is
# --- local (no pull, no push), the store is the self-hosted one (AQUEDUCT_BACKEND=selfhost), and the updater
# --- holds the single-writer lock for its whole run. Asked of core.cutover - the ONE rule, which counts an
# --- unreadable flag as cut over - never re-derived here. An answer that is not 0 or 1 stops the pass.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
try {
    $cutOut = (Invoke-PassChild -LimitSec 120 -File $pythonExe -c "import sys; sys.path.insert(0, r'$repo'); from core import cutover; print(int(cutover.is_cut_over()))" 2>&1 | Out-String).Trim()
    $cutRc = $LASTEXITCODE
} finally {
    $ErrorActionPreference = $prevEap
}
if ($cutRc -ne 0 -or ($cutOut -ne '0' -and $cutOut -ne '1')) {
    Say ("ABORT: cannot tell whether econ is past T0 (exit " + $cutRc + ": " + ($cutOut -replace '\s+', ' ') + ")")
    exit 2
}
$selfHosted = ($cutOut -eq '1')
if ($selfHosted) { Say "after T0: self-hosted - no CI gate, no state pull/push, store = the self-hosted one" }

# --- AFTER T0: WHICH PASS (tools/desktop_pass_plan.ps1, T0 plan section (h)) ---
$passName = ''; $passDay = ''; $passEnd = $null; $passRecs = @{}
if ($selfHosted) {
    foreach ($p in 'small', 'second', 'big') {
        $passRecs[$p] = Get-PassRecord -Path (Join-Path $logDir ('desktop_pass_' + $p + '.last.json'))
    }
    $passPlan = Get-PassPlan -NowUtc ([DateTime]::UtcNow) -Settings $passSettings -Small $passRecs['small'] `
                    -Second $passRecs['second'] -Big $passRecs['big'] -Manual ([bool]$Only)
    $passName = $passPlan.Pass; $passDay = $passPlan.Day; $passEnd = $passPlan.EndUtc
    if (-not $WhatIf) { Save-PassQuiet -Path $passQuietFile -UntilUtc ([DateTime]::UtcNow) }
    Say ("after T0: " + $passPlan.Why)
}
if ($passName -eq 'none') {
    if (-not $WhatIf) { Save-PassQuiet -Path $passQuietFile -UntilUtc $passPlan.NextUtc }
    exit 0
}
$inPass = ($passName -eq 'small' -or $passName -eq 'second' -or $passName -eq 'big')
if ($inPass -and -not $WhatIf) {
    # THE CATALOGUE SWAP FIRST: a night whose swap is still owed is done before the first big pass of the day (at most 1 h).
    if ($passName -eq 'big') {
        $swapWait = Get-PassSwapWait -NowUtc ([DateTime]::UtcNow) -Day $passDay -Big $passRecs['big'] `
                        -SwapPath (Join-Path $logDir 'catalogue_swap.last.json') `
                        -HoldPath (Join-Path $logDir 'catalogue_swap.HOLD') -WaitPath (Join-Path $logDir 'desktop_pass_big.wait')
        if ($swapWait.Wait) {
            Say ("the big pass waits: " + $swapWait.Why)
            Save-PassQuiet -Path $passQuietFile -UntilUtc ([DateTime]::UtcNow.AddMinutes(10))
            exit 0
        }
    }
    # MEMORY: another load of this computer (the hf update) keeps what it has. This pass waits, and stops nothing.
    $passMem = Get-PassMemoryWait -FreeGb (Get-PassFreeGb) -Settings $passSettings -Pass $passName
    Say ("memory: " + $passMem.Why)
    if ($passMem.Wait) {
        Say "the pass waits for memory; asked again in 15 min"
        Save-PassQuiet -Path $passQuietFile -UntilUtc ([DateTime]::UtcNow.AddMinutes(15))
        exit 0
    }
}
# 2>&1 ON A NATIVE COMMAND UNDER $ErrorActionPreference = 'Stop' TERMINATES Windows PowerShell 5.1
# as soon as the child writes one line to stderr (measured 2026-09-15: RemoteException), so a
# crashing lister never reached the FATAL branch below. Relax the preference for this call only.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = 'Continue'
try {
    if ($inPass) { $routed = (Invoke-PassChild -LimitSec 120 -File $pythonExe $lister --pass $passName 2>&1 | Out-String).Trim() }
    elseif ($passName -eq 'manual') { $routed = (Invoke-PassChild -LimitSec 120 -File $pythonExe $lister --pass any 2>&1 | Out-String).Trim() }
    else { $routed = (Invoke-PassChild -LimitSec 120 -File $pythonExe $lister 2>&1 | Out-String).Trim() }
    $listerRc = $LASTEXITCODE
} finally {
    $ErrorActionPreference = $prevEap
}
# A CRASHING LISTER MUST NOT LOOK LIKE AN EMPTY REGISTRY. Before this gate an
# ImportError printed a traceback, produced no stdout, and fell straight into the
# branch below - so the guard announced "nothing to do" and exited 0 while all 21
# local-routed sources silently stopped updating, reporting success for ever.
# Ledger R261's class: a listing that returns [] instead of failing.
if ($listerRc -ne 0) {
    Say "FATAL: _list_local_sources.py exited $listerRc - refusing to treat that as an empty registry"
    Say ('  output: ' + ($routed -replace '\s+', ' '))
    exit 1
}
if (-not $routed) {
    Say "no sources carry run_location: local - nothing to do"
    exit 0
}
$all = @($routed -split ',' | Where-Object { $_ })
Say ("registry routes " + $all.Count + " source(s) to this machine: " + ($all -join ', '))

$targets = $all
if ($Only) {
    $bad = @($Only | Where-Object { $all -notcontains $_ })
    if ($bad.Count -gt 0) {
        Say ("REFUSING: not routed local -> " + ($bad -join ', '))
        exit 1
    }
    $targets = @($Only)
}
# A source whose unit was stopped today is left out for the rest of the day; turn 2 leaves out those of the small pass too.
if ($inPass) {
    $passOut = @()
    foreach ($p in @($passName, 'small')) {
        if ($passRecs[$p].day -eq $passDay -and ($p -eq $passName -or $passName -eq 'second')) { $passOut += @($passRecs[$p].stopped) }
    }
    if ($passOut.Count) { Say ("left out, stopped earlier today: " + ($passOut -join ', ')) }
    $targets = @($targets | Where-Object { $passOut -notcontains $_ })
}
Say ("this run will process " + $targets.Count + " source(s): " + ($targets -join ', '))

if ($WhatIf) {
    Say "-WhatIf given: stopping before any work"
    exit 0
}

if ($inPass -and $targets.Count -eq 0) {
    Say "every source of this pass was stopped today: the pass is over for the day"
    $passRecs[$passName].day = $passDay
    $passRecs[$passName].done = $true
    try { Save-PassRecord -Path (Join-Path $logDir ('desktop_pass_' + $passName + '.last.json')) -Record $passRecs[$passName] }
    catch { Say ("WARNING: could not write the record of the " + $passName + " pass (" + $_.Exception.Message + ")") }
    exit 0
}

# --- DO NOT RACE CI. Both writers compare-and-swap on the state ETag, so an overlap makes
# --- one of them lose its entire run (push_state exits 2, "another writer won"). Ledger R5.
if ($selfHosted) {
    Say "after T0: the CI writer gate is not asked (the cloud updater workflows are disabled at T0)"
} elseif (-not $SkipCiCheck) {
    # EVERY CLOUD STATE WRITER, AND A CRON GITHUB HAS NOT STARTED YET (tools/ci_writer_gate.py).
    # This used to ask only whether an updater-daily run was in flight. GitHub now starts the
    # scheduled runs hours late (06:00Z daily at 10:07-12:06Z, measured 2026-09-03..15), so on
    # 2026-09-15 a pass started at 10:38Z with nothing in flight, the 06:00Z run started under it at
    # 11:18Z, and the cloud run's push was refused; on 09-08 and 09-13 this pass lost instead.
    $gate = Join-Path $repo 'tools\ci_writer_gate.py'
    # Continue for this call only: see the lister above (stderr under Stop terminates PS 5.1).
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $gateOut = (& $pythonExe $gate 2>&1 | Out-String).Trim()
        $gateRc = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    Say ("CI writer gate: " + ($gateOut -replace '\s+', ' '))
    if ($gateRc -eq 3) {
        # SILENT STARVATION IS THE FAILURE MODE OF THIS WHOLE MECHANISM (R1032): a gate that refuses every tick
        # looks exactly like a gate that is working, and the desktop ran 0 passes in 112 attempts on 2026-09-16
        # before anyone noticed. A refusal is normal; going a day and a half without a pass is not.
        if ($null -ne $script:SinceLastHours -and $script:SinceLastHours -ge (2 * $MinHours)) {
            Say ("WARNING: no desktop pass has completed for " + [int]$script:SinceLastHours + " h. The gate " +
                 "has refused every attempt. Local-route sources advance ONLY on these passes, so they are " +
                 "not updating. Run 'python tools/measure_ci_lag.py replay' to see how much clear time the " +
                 "rule is actually leaving, and 'ci_writer_gate.py --until-block' for what it sees now.")
        }
        Say "ABORT: a cloud state writer is running or its scheduled run has not started yet."
        Say "       Both writers compare-and-swap on the state ETag, so overlapping means one"
        Say "       run's bookkeeping is thrown away (R5). Next tick will check again."
        Say "       If you know CI is idle, re-run with -SkipCiCheck."
        exit 2
    }
    if ($gateRc -ne 0) {
        Say ("WARNING: could not tell whether CI is busy (gate exit " + $gateRc + "). Re-run with " +
             "-SkipCiCheck if you know it is idle.")
        exit 2
    }
    Say "CI idle and no scheduled run pending - safe to proceed"
}

if ($selfHosted) { $env:AQUEDUCT_BACKEND = 'selfhost' } else { $env:AQUEDUCT_BACKEND = 'r2' }
# CI sets this; without it a multi-hour local run shows almost nothing until a buffer fills,
# and "silent" is indistinguishable from "hung" on a job that legitimately takes hours.
$env:PYTHONUNBUFFERED = '1'

# This machine is not a 16 GB shared runner. Every per-source BUDGET_MIN in the fetcher
# package was sized so one source could not eat the 240-minute CI job; here we are processing
# ONLY the routed sources on 382 GB, so those caps just defer work - abs deferred 805 of its
# 1,222 flows in CI purely because of its 35-minute budget. Raise both, loudly.
if (-not $env:AQUEDUCT_BUDGET_MIN_OVERRIDE) { $env:AQUEDUCT_BUDGET_MIN_OVERRIDE = '360' }
if (-not $env:AQUEDUCT_RUN_BUDGET_MIN)      { $env:AQUEDUCT_RUN_BUDGET_MIN      = '2880' }
if ($inPass) {
    # The small pass and turn 2 keep each source's own budget: 6 h for one source would cost the others their day (C6).
    if ($passName -ne 'big') { $env:AQUEDUCT_BUDGET_MIN_OVERRIDE = '' }
    # The updater stops opening units 10 min before the hard end of the pass, which the watchdog below keeps.
    $env:AQUEDUCT_RUN_BUDGET_MIN = "$([math]::Max(1, [int][math]::Floor(($passEnd - [DateTime]::UtcNow).TotalMinutes) - 10))"
}

# THE CI CHECK ABOVE IS A CHECK AT ONE INSTANT; THE BUDGET IS 48 HOURS. Those two facts
# together are the bug this block fixes. "CI idle - safe to proceed" is true when it is
# printed and says nothing about 06:00 UTC, when updater-daily starts on its cron. A local
# pass that is still running then puts TWO writers on one state store: both pull, both push,
# and the ETag compare-and-swap means the second push is rejected outright. The loser does not
# lose a little - it loses the whole run's bookkeeping (cursors, last_success, vintages),
# while its DATA sits in R2 unrecorded, so the next gate reads healthy sources as never-run.
# That is R5 exactly: never run a local updater job concurrently with CI.
#
# So the run budget is clamped to the time remaining before the cron window opens, minus a
# margin for the push-state and D1 sync that follow the updater. A pass that cannot finish
# simply stops early and resumes tomorrow - every fetcher here rotates (R190), so stopping
# early defers work rather than discarding it, and the sources left over are the stalest
# tomorrow so they go first.
# FOUR CI state writers, not two. Every one of them runs --pull-state ... --push-state, so a
# local pass must not let its own pull->push interval overlap ANY of them:
#     updater-heavy.yml  cron 03:00Z and 15:00Z   (03:00Z and 12:00Z since 2026-11-04)
#     updater-daily.yml  cron 06:00Z and 18:00Z   (06:00Z only since 2026-11-04)
# (The schedule of 2026-11-04 is the owner's decision to give this pass a nightly window. The live
# table is WRITERS in tools/ci_writer_gate.py, which tests check against the workflow files; this
# script reads it only through the gate and holds no cron times of its own.)
# The previous model listed only the two DAILY crons and stored them ALREADY GUARD-ADJUSTED
# (05:40 standing for a 06:00 cron). Two defects followed from that. It was blind to the heavy
# workflow entirely, and because the stored value was the guard rather than the cron, crossing
# 17:40 made it conclude the window had PASSED while the 18:00Z run had not yet started: at
# 17:41:37 on 2026-08-23 it announced "CI idle - safe to proceed" and launched an 11.5 h pass
# against a run that fired at 18:17. Two writers on one state store, one of them guaranteed to
# lose its entire bookkeeping to the compare-and-swap - R5, the very thing this clamp exists to
# prevent. That pass was also budgeted to 05:15Z, straight through the 03:00Z heavy window, so
# no scenario existed in which it could have pushed successfully.
#
# A window is an INTERVAL, not an instant - but it is no longer ours to guess.
#
# This block used to build a static blackout list from the NOMINAL cron times, with ends measured on
# 2026-08-23 when GitHub's start lag was 13-55 min. That lag now has a weekly median of 301 min (2026-W38;
# it was 25 min in W34), so the list had drifted out of phase with the system it modelled: it blocked
# 01:00-07:00Z, which no cloud writer occupied on any of the last 15 days, and left open 10:30-14:40Z, which
# a writer was in flight inside on 14 of the last 14. All three recorded state-store collisions began 1-9 min
# after it lifted at 10:30Z. Two models of one schedule, and the one holding the budget could not see the runs.
# See R1035/R1037 and `python tools/measure_ci_lag.py windows`.
#
# So ask the gate, which reads real run state. A clamped pass is still a useful pass: the giants resume
# part-by-part (R190), so stopping on budget defers work rather than discarding it.
$marginMin = 25
$untilReadAt = $null   # set only when the clamp below runs; the post-pull recompute keys on it
if ($null -eq $script:SinceLastHours) { $script:SinceLastHours = 9999 }
if ($selfHosted) {
    Say "after T0: the run budget is not clamped to a CI schedule (no cloud writer; the updater holds the lock)"
} elseif ($SkipCiCheck) {
    Say ("-SkipCiCheck: the run budget is NOT clamped to the CI schedule either. You are asserting the " +
         "state store is yours for this whole pass (R5).")
} else {
    # Continue for this call only: see the lister above (stderr under Stop terminates PS 5.1).
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    # The instant untilBlock is measured FROM, taken before the call so the post-pull recompute below
    # never credits the gate's own run time to the pass.
    $untilReadAt = [DateTime]::UtcNow   # UTC: a DST fall-back during the pull must not shorten elapsed
    try {
        $untilOut = (& $pythonExe $gate --until-block 2>&1 | Out-String).Trim()
        $untilRc  = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    $untilBlock = 0
    if ($untilRc -ne 0 -or -not [int]::TryParse($untilOut, [ref]$untilBlock)) {
        Say ("ABORT: could not read how long the state store stays free (gate exit " + $untilRc + ": " +
             ($untilOut -replace '\s+', ' ') + "). Not starting a pass that cannot be bounded. If this " +
             "repeats for hours the desktop is silently not updating - check the gh credential first.")
        exit 2
    }
    $untilCron = $untilBlock - $marginMin
    if ($untilCron -lt 20) {
        Say ("ABORT: only " + $untilCron + " usable min before a cloud state writer is due - too little to " +
             "be worth a state pull/push cycle. Next tick will pick this up.")
        exit 0
    }
    # THE SAME RULE THE POST-PULL RECOMPUTE APPLIES (AR-405 G2), asked now with an ordinary 3-min pull
    # (p90 of the last 30 pulls is 2.9 min), so a window that rule would refuse never costs a state pull.
    $pre = Get-PostPullBudget -UntilReadAtUtc $untilReadAt -UntilBlockMin $untilBlock `
               -NowUtc ([DateTime]::UtcNow.AddMinutes(3)) -CurrentBudgetMin ([int]$env:AQUEDUCT_RUN_BUDGET_MIN)
    if (-not $pre.Run) {
        Say ("ABORT: even after an ordinary 3-min pull-state the updater would get " + $pre.Why +
             ". Not pulling the state store for a pass that would be skipped. Next tick will pick this up.")
        exit 0
    }
    # WAIT FOR A WINDOW WORTH USING. Without this the runner takes the first gap it is offered, and because
    # the stamp is written at the END of a pass, a short pass at a busy hour re-anchors every later one there.
    # D3 adds one reason to hold a SHORT window: a pushed pass advanced nothing less than $NoProgressBackoffH
    # hours ago. The rule is Test-WindowShouldHold, the replay's own predicate term for term.
    $hold = Test-WindowShouldHold -UntilCronMin $untilCron -WantBlockMin $WantBlockMin `
                -SinceLastHours $script:SinceLastHours -MaxHours $MaxHours `
                -NoProgressAgeHours $script:NoProgressAgeHours -NoProgressBackoffH $NoProgressBackoffH
    if ($hold.Hold) {
        Say ("HOLDING: " + $untilCron + " usable min is less than the " + $WantBlockMin + " min wanted, and " +
             $hold.Why + ". Waiting for a longer window. Past " + $MaxHours + " h this preference is dropped " +
             "unless the last pushed pass advanced nothing within " + $NoProgressBackoffH + " h (D3) - and a " +
             "window of " + $WantBlockMin + " min or more always starts. That only relaxes THIS check: while " +
             "the gate itself says BLOCKED the pass still cannot start, however long it has been. A multi-day " +
             "silence means the gate, not this hold.")
        exit 0
    }
    if ([int]$env:AQUEDUCT_RUN_BUDGET_MIN -gt $untilCron) {
        Say ("whole-run budget clamped " + $env:AQUEDUCT_RUN_BUDGET_MIN + " -> " + $untilCron +
             " min so this pass ENDS before the next cloud state writer (R5: one writer at a time)")
        $env:AQUEDUCT_RUN_BUDGET_MIN = "$untilCron"
    }
}
Say ("per-source budget override: " + $env:AQUEDUCT_BUDGET_MIN_OVERRIDE +
     " min; whole-run budget: " + $env:AQUEDUCT_RUN_BUDGET_MIN + " min")

# Take the lock only now. Everything above can exit early (not due, no routed sources, CI in
# flight) and those paths must leave no lock behind - the first version held one from the very
# start, so every CI-collision abort dropped a stale lock for the next tick to clean up.
if (-not $lockFile) { $lockFile = Join-Path $logDir 'local_heavy.lock' }

# NEVER STEAL A LIVE LOCK, AND NEVER RELEASE SOMEONE ELSE'S.
#
# The lock was written here unconditionally and removed unconditionally on both exit paths,
# so it protected only the -IfDue caller. Observed 2026-09-01: a pass launched WITHOUT -IfDue
# skipped the gate above, reached this line and OVERWROTE the live lock held by the legitimate
# 10:30 pass, stamping its own pid; when that intruder then aborted, the unconditional
# `Remove-Item` deleted the lock outright. The legitimate pass was still running with no lock
# to show for it, so every subsequent 5-minute guard tick started ANOTHER full pass  -  each one
# pulling the 11.28 GB state store, and each intending to push it back (R5: one writer).
#
# The gate at the top is the CADENCE decision and stays -IfDue-only. Ownership is not a
# cadence question: it applies to every invocation, however the job was started.
$lockHeldByOther = $false
if (Test-Path $lockFile) {
    try {
        $lp = (Get-Content $lockFile -First 1) -split ','
        $op = Get-Process -Id ([int]$lp[0]) -ErrorAction SilentlyContinue
        if ($op -and $op.ProcessName -eq 'powershell' -and [int]$lp[0] -ne $PID -and
            $lp.Count -ge 2 -and
            $op.StartTime.ToUniversalTime().Ticks.ToString() -eq $lp[1]) {
            $lockHeldByOther = $true
        }
    } catch { }
}
if ($lockHeldByOther) {
    Say ('REFUSING TO START: local_heavy.lock is held by a LIVE pass (pid ' + $lp[0] +
         '). Two passes would each pull and push the state store and one run would be ' +
         'thrown away on the ETag compare-and-swap. If you meant to run anyway, stop that ' +
         'pass first.')
    exit 0
}
# >>> LOCK-THEN-REREAD (tests/test_slot_dispatch.py runs the lines between these two markers)
# TAKE THE LOCK ATOMICALLY (review AR-470 H1). The desktop slot dispatcher (tools/econ_dispatch.py) writes its
# marker, then reads this lock, then dispatches. Test-Path then Set-Content left a gap in which both could pass;
# FileMode.CreateNew either creates the file or fails because it exists. A stale lock (checked above: no live
# owner) is removed first; a CreateNew that still fails means another pass took it in between - refuse.
if (Test-Path $lockFile) {
    # remove only the STALE lock read above, never one another pass wrote since
    $now1 = (Get-Content $lockFile -First 1 -ErrorAction SilentlyContinue)
    if ($null -ne $lp -and ([string]$now1) -eq ([string]($lp -join ','))) {
        Remove-Item $lockFile -Force -ErrorAction SilentlyContinue
    }
}
$lockText = $PID.ToString() + ',' + (Get-Process -Id $PID).StartTime.ToUniversalTime().Ticks.ToString()
try {
    $lockFs = [System.IO.File]::Open($lockFile, [System.IO.FileMode]::CreateNew, [System.IO.FileAccess]::Write,
                                     [System.IO.FileShare]::Read)
    try {
        $lockBytes = [System.Text.Encoding]::ASCII.GetBytes($lockText + "`r`n")
        $lockFs.Write($lockBytes, 0, $lockBytes.Length)
    } finally { $lockFs.Dispose() }
} catch {
    Say ('REFUSING TO START: local_heavy.lock appeared while this pass was taking it (' +
         $_.Exception.Message + '). Another pass holds it.')
    exit 0
}

function Release-LocalHeavyLock {
    # Only if it is still OURS. An aborting run must not free the lock of whoever owns it now.
    # Another program can have the lock open at this moment: try for 5 s. A lock that stays names a pid that has ended, and
    # every reader of it takes that for free.
    $until = [DateTime]::UtcNow.AddMinutes(5 / 60)
    while (Test-Path $script:lockFile) {
        $mine = $false; $known = $false
        try {
            $p = (Get-Content $script:lockFile -First 1) -split ','
            $known = $true
            if ([int]$p[0] -eq $PID) { $mine = $true }
        } catch { }
        if ($mine) { Remove-Item $script:lockFile -ErrorAction SilentlyContinue }
        if (($known -and -not $mine) -or [DateTime]::UtcNow -ge $until) { break }
        if (Test-Path $script:lockFile) { Start-Sleep -Milliseconds 100 }
    }
    # The hard-stop side file goes too, AFTER the lock (a tick never sees this lock without its deadline), and
    # only if it is OURS. It is removed even when the lock is already gone, so no stale file is left behind.
    try {
        if (Test-Path $script:deadlineFile) {
            $d = (Get-Content $script:deadlineFile -First 1) -split ','
            if ($d[0] -eq $PID.ToString()) { Remove-Item $script:deadlineFile -ErrorAction SilentlyContinue }
        }
    } catch { }
    try {
        if (Test-Path $script:stepFile) {
            $d = (Get-Content $script:stepFile -First 1) -split ','
            if ($d[0] -eq $PID.ToString()) { Remove-Item $script:stepFile -ErrorAction SilentlyContinue }
        }
    } catch { }
}

# ASK THE GATE AGAIN, NOW THAT THE LOCK IS HELD (review AR-470 H1). The first answer was read before the lock; in
# between, the desktop slot dispatcher may have written its marker (it writes the marker, THEN reads this lock, THEN
# dispatches). Lock first, then this read, so of the two orders exactly one side backs off. Anything but CLEAR
# releases the lock and stops before the pull.
if (-not $selfHosted -and -not $SkipCiCheck) {
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $gateOut2 = (& $pythonExe (Join-Path $repo 'tools\ci_writer_gate.py') 2>&1 | Out-String).Trim()
        $gateRc2 = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    if ($gateRc2 -ne 0) {
        Say ("ABORT AFTER TAKING THE LOCK: the CI writer gate no longer says CLEAR (exit " + $gateRc2 + "): " +
             ($gateOut2 -replace '\s+', ' '))
        Release-LocalHeavyLock
        exit 2
    }
    Say "CI writer gate re-read with the lock held: CLEAR"
}
# <<< LOCK-THEN-REREAD

if ($selfHosted) {
    Say "after T0: no state pull - state.db is local (updater.run refuses a state pull after T0)"
} else {
    Say "pull-state ..."
    # NO TIME LIMIT on the state pull, the state push and the questions to the CI gate, on purpose: they do not run after T0
    # (no cloud writer, state.db is local). A push that is ended in the middle could lose the state of a whole pass.
    # At -Priority: a pull slowed by other work on the host is SAFE - the post-pull recompute below is anchored to
    # the block instant read before the pull, and skips the updater (nothing pushed) when too little is left.
    $prio = Enter-PassPriority $Priority
    try { & $pythonExe -m updater.run --pull-state } finally { Exit-PassPriority $prio }
    if ($LASTEXITCODE -ne 0) {
        Say ("pull-state FAILED (" + $LASTEXITCODE + ") - aborting before any write")
        Release-LocalHeavyLock
        exit 1
    }
}

# RE-DERIVE THE BUDGET AFTER PULL-STATE (AR-405 G2). The clamp above ran BEFORE the pull, but the
# orchestrator starts its clock only when the updater launches, so the pull's duration was added to the
# end of the pass. On 2026-10-31 01:57Z the pull took 36.1 min of a 65-min window (budget 40): a pass
# that used its budget would have pushed ~29 min after the next cloud writer's block time (R5). Both the
# budget AND the hard stop are now derived from the block INSTANT (Get-PostPullBudget states the formula):
#   hard stop = readAt + untilBlock - 5 (gate step) - 19 (push-state allowance) - 1 (kill/poll lag)
#   budget    = hard stop - 10 (post-deadline overrun) - now
# 19 min push allowance: the slowest of 118 measured push-states was 18.7 min (review AR-414,
# measured from the logs/local_heavy_*.log push-state -> cadence lines). Only when the clamp ran (no -SkipCiCheck, not after T0).
$postHardStopUtc = $null
if ($null -ne $untilReadAt) {
    $post = Get-PostPullBudget -UntilReadAtUtc $untilReadAt -UntilBlockMin $untilBlock -NowUtc ([DateTime]::UtcNow) `
                -CurrentBudgetMin ([int]$env:AQUEDUCT_RUN_BUDGET_MIN)
    if (-not $post.Run) {
        # Nothing has been written: pull-state only replaced the local state.db with the remote copy, so
        # there is nothing to push. No updater, no push, no stamp; the next guard tick asks the gate again.
        Say ("SKIPPING UPDATER AFTER PULL-STATE: " + $post.Why + ". Nothing changed, so nothing is pushed " +
             "(R5: the push must end before the cloud writer's block time).")
        Release-LocalHeavyLock
        exit 0
    }
    if ($post.BudgetMin -ne [int]$env:AQUEDUCT_RUN_BUDGET_MIN) {
        Say ("whole-run budget re-derived after pull-state " + $env:AQUEDUCT_RUN_BUDGET_MIN + " -> " +
             $post.Why)
        $env:AQUEDUCT_RUN_BUDGET_MIN = "$($post.BudgetMin)"
    }
    $postHardStopUtc = $post.HardStopUtc
}

# NOT $args - that is a reserved automatic variable and assigning to it breaks arg passing.
$srcArgs = @()
foreach ($t in $targets) { $srcArgs += '--source'; $srcArgs += $t }
# THE SCHEDULED PASS SAYS SO. Every routed source goes in as --source either way, so the updater cannot tell
# this pass from a manual one by its arguments; --scheduled is how it knows. It skips (and announces) every
# registry desktop_lane: skip source - a windowless whole-release pull whose turns held this pass to its hard
# stop and wrote no progress (review AR-467). -Only <sid> still attempts such a source (no --scheduled), under
# the same clamp and hard stop as this pass, so it is not a route that can finish one.
if (-not $Only) { $srcArgs += '--scheduled'; Say 'SCHEDULED pass: registry desktop_lane: skip sources are not attempted (orchestrator prints GIANT SKIP)' }
if ($inPass) { $srcArgs += '--desktop-pass'; $srcArgs += $passName; $srcArgs += '--pass-day'; $srcArgs += $passDay }
if ($Force) { $srcArgs += '--force'; Say 'FORCE: cadence gate overridden (manual proof)' }
Say ("running updater for " + $targets.Count + " source(s) ...")

# HARD WALL CLOCK. The budget above is a REQUEST, not a limit: the orchestrator checks it
# BETWEEN units, and its per-unit SIGALRM is a documented no-op on Windows ("POSIX only ...
# where this is a no-op by design"). So one long unit runs as long as it likes and the pass
# sails past the window the clamp was calculated to respect. Measured 2026-08-24: a pass
# clamped to 220 min was still running 45 minutes past its deadline, mid-unit, with the
# 03:00Z heavy cron about to fire - the exact collision R448 exists to prevent, defeated by
# the budget being unenforceable rather than by the arithmetic being wrong.
#
# Killing mid-unit is safe for DATA: merge_and_write publishes through write_table_atomic,
# so a half-written store is unreachable. And stopping here is strictly better than running
# on, because push-state still executes afterwards - the pass records what it actually
# finished instead of losing the whole run's bookkeeping to a compare-and-swap it was always
# going to lose.
$graceMin = 10
# UTC throughout, so a DST change mid-pass cannot move the stop. When the post-pull recompute ran, the stop
# is its block-derived instant (AR-405 G2); otherwise (-SkipCiCheck, after T0) budget + grace as before.
$hardDeadlineUtc = [DateTime]::UtcNow.AddMinutes([int]$env:AQUEDUCT_RUN_BUDGET_MIN + $graceMin)
if ($null -ne $postHardStopUtc) { $hardDeadlineUtc = $postHardStopUtc }
if ($inPass) { $hardDeadlineUtc = $passEnd }
Say ("hard stop at " + $hardDeadlineUtc.ToString('yyyy-MM-dd HH:mm:ss') + "Z")
# RECORD THE HARD STOP FOR THE WEDGED ALARM (the -IfDue tick, Test-LockWedged): bound to this lock by its pid and
# start ticks. No ToUniversalTime here: the watchdog below compares UtcNow with this value as it is, and so does
# the reader (a value without a zone is read as UTC). A failed write only costs the alarm its precision: the tick
# then uses the conservative fallback.
$deadlineKept = $false
try {
    Set-Content -Path $deadlineFile -Encoding ascii -ErrorAction Stop `
        -Value ($lockText + ',' + $hardDeadlineUtc.ToString('o', [Globalization.CultureInfo]::InvariantCulture))
    $deadlineKept = $true
} catch {
    Say ("WARNING: could not write " + $deadlineFile + " (" + $_.Exception.Message + "); the watchdog loop tries " +
         "again every 10 min, and until then the WEDGED alarm uses the last step and the lock age")
}
# Captured for the killed-unit recorder below: the elapsed it attributes is measured from the
# moment the updater is launched, matching the log the parser reads.
$updaterStart = [DateTime]::UtcNow
$hardStopped = $false
# CAPTURE THE UPDATER'S OUTPUT. -NoNewWindow with no redirection sends it to the parent's
# console, and this script runs unattended from the guard, so the console is nowhere: every
# line the updater printed was discarded.
#
# Measured 2026-08-30, and it is why an alarm could not be answered. The 06:00Z health gate
# reported "ROUTE 'local' SILENT - 18 live source(s) run there and NOT ONE has succeeded
# within 3d (newest success: 6.0d ago)". The corresponding local log is 1,776 bytes and holds
# NOTHING between "running updater for 29 source(s)" at 00:44:19 and "HARD STOP" at 02:29:23
# -- 105 minutes of work with no record of which sources were attempted, which finished, or
# where the budget went. The one question the gate asked was unanswerable from our own logs.
#
# `-u` because Python block-buffers stdout the moment it is redirected, so a long job writes
# nothing for hours and the log reads as a hang (R290 -- that has already cost one false
# progress report). Separate stderr, and the same Start-Process redirection pattern
# run_guarded_job.ps1 already uses, whose logs have always been live and readable: the child
# writes the file with its own handle, so there is no pipeline to buffer and no re-encoding.
$updaterLog = Join-Path $logDir ("local_heavy_updater_{0}.log" -f $stamp)
$updaterErr = Join-Path $logDir ("local_heavy_updater_{0}.err.log" -f $stamp)
Say ("updater output -> " + $updaterLog)
# SNAPSHOT WHAT THE STORE KNOWS, so the cadence decision below can ask what this pass ADVANCED
# rather than how the updater exited or how many rows it wrote. A hard stop still stamped the
# 20-hour clock, so a pass that finished nothing cost a whole day - and the last ten passes all
# ended in a hard stop (R625).
#
# NOT A ROW COUNT. Three rounds of this guard counted `runs` rows and all three were inert on
# the motivating pass, because a row records that a unit was ATTEMPTED: the 2026-09-01 pass
# wrote `istat partial` whose own note says every ISTAT host was unusable and whose
# last_success_utc has not moved since 2026-07-14, and that row was read as work. `partial` is
# a bucket - it covers eia merging 235 million rows and istat reaching no host at all - so no
# partition of it can carry this decision. The probe diffs `unit_state.last_success_utc` and
# `upstream_vintage`, which are written only on real progress (R630).
$progressSnap = Join-Path $logDir ("local_heavy_progress_{0}.json" -f $stamp)
# NOT LOWERED: the snapshot is cheap and runs after the budget is computed, so a starved one would only
# shorten the updater's time, to no gain.
# After its limit it is ended, the progress of this pass is unknown, and the updater starts all the same.
$snapRaw = ( Invoke-PassChild -LimitSec 300 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --snapshot $progressSnap 2>$null ) | Select-Object -Last 1
# EMPTY STDOUT IS NOT ZERO. In PowerShell 5.1 `[int]$null` is 0 and does NOT throw, so a
# sentinel the helper prints from its own except-branch cannot cover the case where the helper
# never runs at all - a missing script or an interpreter that fails to start prints nothing,
# and the cast then yields a confident 0 (R630).
#
# THE PATTERN IS THE GUARD, not the comparison beside it: '^\d+$' rejects an empty string, a
# warning line and the -1 sentinel alike, so `-ge 0` can only ever see a non-negative number
# (R634). It is kept because it states the intent, not because it can fire.
# (cadence_decision.ps1, which defines Read-ProbeNumber, is dot-sourced near the top.)
$snapshotOk = ($null -ne (Read-ProbeNumber $snapRaw))
if (-not $snapshotOk) {
    Say ("PROGRESS UNKNOWN: the snapshot before the updater gave no answer (exit " + $LASTEXITCODE + "; 124 = ended " +
         "after its limit). The updater starts, but this pass cannot count as good")
}
if ($inPass) {
    # Written BEFORE the updater starts: after a power cut this record has a start and no end, and the next tick goes on.
    $passRec = Start-PassRecord -Before $passRecs[$passName] -Day $passDay -NowUtc ([DateTime]::UtcNow) -EndUtc $passEnd
    $passRecFile = Join-Path $logDir ('desktop_pass_' + $passName + '.last.json')
    try { Save-PassRecord -Path $passRecFile -Record $passRec } catch { Say ("WARNING: could not write " + $passRecFile + " (" + $_.Exception.Message + ")") }
}
# The updater is created while this runner is at -Priority, so it and every process it starts inherit that
# class; the runner then returns to its own class for the watchdog loop below, which must not be starved
# past the hard stop.
$prio = Enter-PassPriority $Priority
try {
    $proc = Start-Process -FilePath $pythonExe -ArgumentList (@('-u','-m','updater.run') + $srcArgs) `
            -PassThru -NoNewWindow `
            -RedirectStandardOutput $updaterLog -RedirectStandardError $updaterErr
    $null = $proc.Handle
} finally { Exit-PassPriority $prio }
# Cache the handle: that is the line directly after the start, with nothing between them. PS 5.1 gives no ExitCode for a
# program that ended before its handle was read. Until 2026-12-24 the class of this runner was put back first; on a busy
# computer an updater that ended early was then reported as 124, a timeout. The same null-ExitCode defect had RELAUNCH_GUARD
# resurrecting a finished derive_noaa 975 times (e9587cb8f). A code that is missing all the same is 125, "unknown" (below).
# THE LAST STEP, FOR THE TICK (Test-LockWedged). The updater runs its units one after the other and prints one line when
# it opens a unit and one when it closes it. Every 10 minutes this loop reads the end of its log; when the last such line
# is a new one, it writes the time. In this process and from the end of the file, so it cannot hold up the hard stop. A
# failed read or write only makes the tick say "no step" too early, never too late.
$stepSeen = ''
$stepReadAt = $updaterStart
try {
    Set-Content -Path $stepFile -Encoding ascii `
        -Value ($lockText + ',' + $updaterStart.ToString('o', [Globalization.CultureInfo]::InvariantCulture))
} catch { Say ("WARNING: could not write " + $stepFile + " (" + $_.Exception.Message + ")") }
$passKind = ''
$stillThere = ''
$passWatch = New-PassWatch -NowUtc $updaterStart -NoStepMinutes ([double]$passSettings.stop_unit.no_step_minutes)
while (-not $proc.HasExited) {
    if ($inPass) {
        # C6: a unit without a step for too long, or an updater that takes too much memory, is stopped here; the next guard
        # tick starts a new updater for the others. ONE time for the whole look, taken before the log is read: the time that
        # the look itself takes (the memory question) is not time in which the updater made no step.
        $passNow = [DateTime]::UtcNow
        Update-PassWatch -Watch $passWatch -Path $updaterLog -NowUtc $passNow
        Update-PassMemory -Watch $passWatch -RootPid $proc.Id -NowUtc $passNow
        $passVerdict = Get-PassWatchVerdict -Watch $passWatch -NowUtc $passNow `
                           -MaxGb ([double]$passSettings.memory.max_pass.$passName)
        if ($passVerdict.Kind -ne '') {
            $passKind = $passVerdict.Kind
            Say ("STOPPING THE UPDATER in unit " + $passWatch.Open + ": " + $passVerdict.Why)
            $hardDeadlineUtc = [DateTime]::MinValue
        }
    }
    if ([DateTime]::UtcNow -gt $hardDeadlineUtc) {
        if ($passKind -eq '') { $passKind = 'end' }
        Say ("HARD STOP: the updater passed its " + $env:AQUEDUCT_RUN_BUDGET_MIN +
             "-min budget and its overrun allowance and is still running. Terminating so " +
             "push-state happens BEFORE the CI window (R448). Data is safe - stores are " +
             "written atomically - and every fetcher resumes.")
        # Continue for this call only: 2>&1 under Stop terminates PS 5.1 on the first stderr line.
        $prevEap = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try { Invoke-PassChild -LimitSec 20 -File taskkill /PID $proc.Id /T /F 2>&1 | Out-Null } finally { $ErrorActionPreference = $prevEap }
        Start-Sleep -Seconds 5
        # Nobody may say "stopped" about an updater that still runs: look, and end that one process here if taskkill did not.
        $stillThere = Stop-PassProcess -Process $proc
        if ($stillThere -eq 'ended') { Say "WARNING: the updater still ran after taskkill; this runner has ended that one process" }
        if ($stillThere -eq 'runs') {
            $passKind = 'runs'
            Say ("STILL RUNNING: the updater (pid " + $proc.Id + ") could NOT be ended, so it is not recorded as stopped. Its " +
                 "writer lock keeps a second updater out. End it by hand")
        }
        $hardStopped = $true
        break
    }
    if (([DateTime]::UtcNow - $stepReadAt).TotalMinutes -ge 10) {
        $stepReadAt = [DateTime]::UtcNow
        if (-not $deadlineKept) {
            try {
                Set-Content -Path $deadlineFile -Encoding ascii -ErrorAction Stop `
                    -Value ($lockText + ',' + $hardDeadlineUtc.ToString('o', [Globalization.CultureInfo]::InvariantCulture))
                $deadlineKept = $true
            } catch { }
        }
        try {
            $stepLast = Get-LastStepLine (Get-Content $updaterLog -Tail 2000 -ErrorAction Stop)
            if ($stepLast -ne '' -and $stepLast -cne $stepSeen) {
                Set-Content -Path $stepFile -Encoding ascii -ErrorAction Stop `
                    -Value ($lockText + ',' + $stepReadAt.ToString('o', [Globalization.CultureInfo]::InvariantCulture))
                $stepSeen = $stepLast
            }
        } catch { }
    }
    Start-Sleep -Seconds 15
}
# Set 124 EXPLICITLY on a hard stop. A process terminated by taskkill reports HasExited
# true but leaves ExitCode unpopulated, so reading it yields $null - the run would then
# print "updater exit code: " with nothing after it and hand $null to every downstream
# comparison. Caught by testing the kill path rather than only the timer.
# 124 = this runner stopped it, and nothing else. 125 = the updater ended by itself and Windows gave no code: EXIT CODE UNKNOWN.
# That is never read as success and never as a timeout: no cadence stamp, and a record that is not good.
if ($hardStopped) { $rc = 124 }
else { $proc.Refresh(); $rc = $proc.ExitCode }
if ($null -eq $rc) { $rc = 125 }
if ($stillThere -eq 'runs') { $rc = 125 }      # it has no code yet
if ($rc -eq 125) { Say "updater exit code: UNKNOWN (125) - Windows gave no code; this pass does not count as good" }
else { Say ("updater exit code: " + $rc) }
# CPU TIME AGAINST WALL TIME, so the effect of -Priority can be measured pass by pass: a pass yielding to
# other work on the host shows a low ratio. The updater process only (its own children are not included; fetch, merge
# and derive run inside it). Read through the handle cached above; a failure to read never stops the pass.
try {
    $cpuS = [math]::Round($proc.TotalProcessorTime.TotalSeconds, 1)
    $wallS = [math]::Round(([DateTime]::UtcNow - $updaterStart).TotalSeconds, 1)
    Say ("updater CPU time: " + $cpuS + " s over " + $wallS + " s wall at priority " + $Priority)
} catch {
    Say ("updater CPU time: unreadable (" + $_.Exception.Message + ")")
}

# READ BACK THIS RUNNER'S OWN CLASS for the R5 tail: the killed-unit recorder and push-state below must run
# at the class the runner started with, not at -Priority (tools/pass_priority.ps1 says why). Every lowered
# child above is wrapped in Enter/Exit-PassPriority; this line is the runtime proof that each Exit put the
# class back. If one did not, say so loudly and put it back here, before the tail runs.
$tailClass = [System.Diagnostics.Process]::GetCurrentProcess().PriorityClass
Say ("CPU priority for the R5 tail (recorder, push-state): " + $tailClass + " (runner started at " +
     $runnerClass + ")")
if ($tailClass -ne $runnerClass) {
    Say ("WARNING: the runner is at " + $tailClass + ", not " + $runnerClass + ", after its lowered " +
         "children - a priority restore failed; restoring " + $runnerClass + " before the recorder and push-state")
    Exit-PassPriority $runnerClass
}

# RECORD THE UNIT THE KILL UN-RECORDED, before push-state carries the state away. A unit
# killed by the taskkill above dies without writing its `runs` row, so run_cost_estimate
# never learns its true cost: the giant keeps a stale cheap estimate, re-enters the cheap
# band, and eats the NEXT night's whole budget too. Measured 2026-08-30/31 -
# unctad_tradefoodcatbyproc consumed ~154 min of a 153-min pass, left no row, and 18 live
# local sources went a 7th day unattempted while it led the queue again. The tool attributes
# the pass's unaccounted elapsed to the in-flight unit as status=killed_external, which
# MAX(dur_s) then sees. It must run HERE - between the run and push-state - because
# pull-state replaces local state wholesale (R340), so a row written any other time is lost.
#
# Output goes through Say and a nonzero exit is announced LOUDLY: the adversarial review's
# core point was that a recorder failing silently in this path re-opens the starvation while
# everyone believes it fixed. It never aborts the pass - push-state must still run.
$recRc = 0
if ($hardStopped -and $stillThere -ne 'runs') {
    $elapsedS = [int]([DateTime]::UtcNow - $updaterStart).TotalSeconds
    Say ("recording externally-killed unit (elapsed " + $elapsedS + "s) ...")
    # Continue for this call only: it runs after the lock is taken and before push-state, and 2>&1
    # under Stop terminates PS 5.1 on the first stderr line, which would skip push-state.
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $recOut = Invoke-PassChild -LimitSec 60 -File $pythonExe (Join-Path $PSScriptRoot 'record_killed_unit.py') `
                    $updaterLog $elapsedS --apply 2>&1
        $recRc = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prevEap
    }
    foreach ($ln in @($recOut)) { Say ("  recorder: " + $ln) }
    if ($recRc -ne 0) {
        Say ("RECORDER FAILED (exit " + $recRc + "; 124 = ended after its limit), open source '" + $passWatch.Open +
             "' - the killed unit keeps its " +
             "stale cheap cost estimate and may starve the fleet again; investigate " +
             "record_killed_unit.py against " + $updaterLog)
    }
}

# Push state even on a non-zero exit: the updater is built to fail one source while having
# honestly refreshed the others, and discarding that is the opposite of the honest-status
# contract. push_state's compare-and-swap is what makes this safe - it cannot overwrite a
# newer remote state, it refuses with exit 2.
if ($selfHosted) {
    # the updater wrote the local state.db itself, under the writer lock: committed as it went
    Say "after T0: no push-state - the run's state is already in the local state.db"
    $pushRc = 0
} else {
    Say "push-state ..."
    # no time limit, on purpose: see the state pull above
    & $pythonExe -m updater.run --push-state
    $pushRc = $LASTEXITCODE
    if ($pushRc -ne 0) {
        Say ("push-state FAILED (" + $pushRc + ") - state NOT committed")
    }
}

# Stamp the cadence clock ONLY IF THE RUN'S WORK WAS RECORDED. "Genuinely ran" is not the
# bar - "genuinely committed" is. The 2026-08-01 pass crashed inside ons_uk with
# 0xC0000005 after 8h56m and its push-state then lost the compare-and-swap, yet this line
# stamped success anyway and the guard stood down for 20 hours over a run whose entire
# record had been lost. That is stamping success on a failure, the exact dishonesty the
# updater's own status contract forbids everywhere else.
#
# A non-zero updater rc alone is NOT disqualifying: the design is to fail one source while
# honestly refreshing the others, and those runs deserve their cadence. A failed push IS
# disqualifying, because nothing durable came of the pass - the next tick must redo it.
# Round-trip format ('o') so it parses back as UTC regardless of locale; a bare local-time
# string re-parsed as UTC is a 5-hour error and hid a healthy run once already (R198).
# 125 (unknown) is with them: a crash cannot be ruled out.
$crashed = ($rc -lt 0) -or ($rc -eq 125) -or ($rc -eq 134) -or ($rc -eq 137) -or ($rc -eq 139)
# A PASS THAT ADVANCED NOTHING IS NOT A PASS, whatever its exit code. On 2026-09-01 a single
# source consumed 177.6 minutes of a 168-minute budget, was killed, and the clock was stamped
# anyway; the last ten passes have all ended that way (R625). The question is answered from the
# state store's own progress fields, not from an exit code and not from a count of attempts.
$advanced = $null            # $null is UNKNOWN, and unknown is not permission
if ($snapshotOk) {
    # Not at -Priority since 2026-12-24: it is short and it has a limit, and below normal on a full computer the limit could
    # turn a good pass into one with unknown progress.
    $diffRaw = ( Invoke-PassChild -LimitSec 300 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --diff $progressSnap 2>$null ) | Select-Object -Last 1
    $diffRc = $LASTEXITCODE
    $advanced = Read-ProbeNumber $diffRaw -AllowNegative
    if ($null -ne $advanced -and $advanced -lt 0) { $advanced = $null }   # the probe's sentinel
    if ($null -eq $advanced) {
        Say ("PROGRESS UNKNOWN: the progress check gave no answer (exit " + $diffRc + "; 124 = ended after its limit). " +
             "This pass does not count as good")
    }
}
# UNKNOWN IS NOT PERMISSION, WHATEVER THE EXIT CODE. The previous version applied that rule only
# under a hard stop, so an unreadable probe still stamped on rc=0 - narrower than its own
# comment claimed (R630). A pass that advanced nothing has nothing for the next tick to wait
# 20 hours to repeat, and a pass whose progress cannot be read has not shown that it did.
# ONE decision, in a function that is TESTED against real PowerShell (tools/cadence_decision.ps1
# and its test beside it). Two of the three defects this guard shipped were language facts -
# `[int]$null` is 0 and does not throw - which reading the script cannot catch (R630/R634).
$decision = Test-CadenceShouldStamp -PushRc $pushRc -Crashed $crashed -Advanced $advanced
if ($decision.Stamp) {
    $stampFault = Invoke-PassWrite { Set-Content -Path $stampFile -Value ((Get-Date).ToUniversalTime().ToString('o')) -Encoding ascii -ErrorAction Stop }
    if ($stampFault) { Say ("WARNING: cadence NOT stamped: could not write " + $stampFile + " (" + $stampFault + ")") }
    else { Say ("cadence stamped - state committed (" + $decision.Why + ")") }
} else {
    # After T0 the next start depends on the record of the pass: the line below says it, so say it once.
    if ($selfHosted) {
        Say ("cadence NOT stamped: " + $decision.Why + ". The pass line below says when the next pass may start")
    } else {
        Say ("cadence NOT stamped: " + $decision.Why + " - this pass is due again on the next guard tick")
    }
}
# D3: a SEPARATE stamp, written only by a scheduled whole-route pass that pulled the state, pushed it, and
# advanced nothing (Test-NoProgressShouldStamp). Never on a push failure, a crash, a hard stop or a manual
# -Only/-Force proof. The 20-hour clock above is untouched by it.
$noProg = Test-NoProgressShouldStamp -PushRc $pushRc -Crashed $crashed -HardStopped ($hardStopped -or $rc -eq 124) `
              -Manual ([bool]$Only -or [bool]$Force) -PulledState (-not $selfHosted) -Advanced $advanced
if ($noProg.Stamp) {
    $noProgFault = Invoke-PassWrite { Set-Content -Path $noProgFile -Value ((Get-Date).ToUniversalTime().ToString('o')) -Encoding ascii -ErrorAction Stop }
    if ($noProgFault) { Say ("WARNING: could not write " + $noProgFile + " (" + $noProgFault + ")") }
    else {
        Say ("no-progress stamp written (" + $noProg.Why + "): windows under " + $WantBlockMin + " min are held for " +
             $NoProgressBackoffH + " h, even past " + $MaxHours + " h")
    }
} else {
    Say ("no-progress stamp not written: " + $noProg.Why)
}
if ($inPass) {
    # what the updater wrote after the last look of the watchdog
    do { $passAt = $passWatch.Offset; Update-PassWatch -Watch $passWatch -Path $updaterLog -NowUtc ([DateTime]::UtcNow) } while ($passWatch.Offset -gt $passAt)
    $opened = Get-OpenedUnitCount -Path $updaterLog
    $passUnits = Get-PassUnits -Path $passUnitsFile -Day $passDay -Pass $passName -SinceUtc $passRec.started
    $passRec = Complete-PassRecord -Record $passRec -Units $passUnits -Settings $passSettings -Kind $passKind -Rc $rc `
                   -OpenSource $passWatch.Open -Opened $opened -Advanced $advanced -PeakGb $passWatch.PeakGb -NowUtc ([DateTime]::UtcNow)
    # A stop that the recorder could not write into the state store is named in the record, and the mail reads it there.
    if ($recRc -ne 0) { $passRec.unrecorded = @($passWatch.Open | Where-Object { $_ }) }
    try { Save-PassRecord -Path $passRecFile -Record $passRec -Seconds 10 } catch { Say ("WARNING: could not write " + $passRecFile + " (" + $_.Exception.Message + ")") }
    Say ("the " + $passName + " pass of " + $passDay + ": " + $passRec.why + "; done for the day: " + $passRec.done + "; good: " + $passRec.good +
         "; units opened " + $opened + ", advanced " + $advanced + ", peak memory " + $passWatch.PeakGb + " GB; not reached: " +
         (@($passRec.not_reached) -join ', '))
    Say ("peak memory in GB while each source was open, one look a minute: " + (Get-PassPeakText -Watch $passWatch))
}
if (Test-Path $progressSnap) { Remove-Item $progressSnap -ErrorAction SilentlyContinue }
Release-LocalHeavyLock

# PUBLISH WHAT THE LOCAL CRAWLERS FINISHED (tools/publish_local_crawl.py, THE ROUND). Nothing else sends cbs_nl and gus_dbw to
# the users. AFTER the lock is released: the tool waits before every table while a heavy pass holds local_heavy.lock, so
# inside this pass it would wait for its own parent. It is its own process with its own lock (logs/publish_<source>.lock), it
# touches no state store, and it does nothing until F:\work\publish_local_crawl\ENABLED exists. A -Only proof run
# does not start it.
if (-not $Only) {
    $pubHours = '6'
    if ($selfHosted) { $pubHours = '2' }     # after T0 it holds the single writer lock from its first write to its end
    $pubLog = Join-Path $logDir ('publish_local_crawl_' + (Get-Date -Format 'yyyyMMdd_HHmmss') + '.log')
    try {
        $pubArgs = @('-u', '-B', 'tools\publish_local_crawl.py', '--source', 'all', '--round', '--apply', '--max-hours', $pubHours)
        $prio = Enter-PassPriority $Priority
        try {
            $pub = Start-Process -FilePath $pythonExe -ArgumentList $pubArgs -WorkingDirectory $repo -WindowStyle Hidden `
                   -PassThru -RedirectStandardOutput $pubLog -RedirectStandardError ($pubLog + '.err')
            $null = $pub.Handle
        } finally { Exit-PassPriority $prio }
        Say ("local publish started: pid " + $pub.Id + ", log " + $pubLog)
        # It works for hours after this runner has ended, so this runner does not wait for it. Its time limit is its own:
        # --max-hours, and the tool ends itself by force HANG_GRACE_S after that. An end within the first 10 s is read here,
        # the way the code of the updater is read: a missing code is "unknown", never a success and never a timeout.
        $pubEnd = Get-PassEarlyEnd -Process $pub -Seconds 10
        if ($pubEnd -eq 'unknown') { Say "LOCAL PUBLISH ENDED AT ONCE, exit code UNKNOWN: read its log" }
        elseif ($pubEnd -ne 'runs' -and $pubEnd -ne '0') { Say ("LOCAL PUBLISH FAILED AT ONCE, exit code " + $pubEnd + ": read its log") }
    } catch {
        Say ("LOCAL PUBLISH NOT STARTED: " + $_.Exception.Message)
    }
}

Say ("done (updater rc=" + $rc + "). Full log: " + $log)
exit $rc
