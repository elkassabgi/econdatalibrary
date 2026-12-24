# The step of run_local_heavy.ps1 after a pass (after T0 only): tools/bls_publish.py sync, from this folder.
#
# After T0 it makes every bls CSV that the updater left on the owed mark, many from one read of a survey, and it makes new
# bls series public (updater/bls_waiting.py). The lock of the pass is held during this step.
# It stops itself after -Minutes; the hard limit is for one that hangs. A kill is safe: an id leaves the mark only after its CSV is
# in the store, and the rows are one transaction.
#
# Returns the code of the tool: 0 all made; 5 not finished, a later pass goes on; 3 a person must act; 1 failed; 124 killed at the
# hard limit; -1 could not run. It never throws, and it never changes the result of the pass: the caller only says the code.
# What stays owed is counted by the health check and the daily mail, from the mark itself. They also read the result file
# (logs/bls_sync.last, one line "start,end,code,why"): codes 1 and 3 can owe no CSV, and a start without an end was cut off.
#
# THE TIME (Get-BlsSyncPlan). A pass must not wait for this step, because the step holds the lock, and the nightly backup must
# not either. So the step runs only after the small pass, and its end comes from the plan of the passes (desktop_pass_plan.ps1 and
# configs/desktop_passes.json). There is no hour in this file. The launcher loads the plan and cadence_decision.ps1 before it.
# WHAT THAT COSTS. The bls survey files come in the big pass, so their CSVs are made after the small pass of the next day. And the
# sync holds the lock then, so on each day with owed CSVs the big pass starts up to 60 minutes later.
$script:BlsSyncMaxMinutes  = 45
$script:BlsSyncMinMinutes  = 10
$script:BlsWordSeconds     = 120       # for one question to the tool: the lock of the pass is held
$script:BlsOldDebtHours    = 20        # once a day: with 24, a small pass that ends at its hard end each day is some seconds too early
$script:BlsSyncWhy         = ''
$script:BlsSyncTailMinutes = 15        # from the end of its own time to its hard limit: the end of the small pass, or some minutes later after slow questions

function Get-BlsSyncNotAfter {
    # Why the sync never starts after this pass, or empty text. Only the small pass has an end that is far from the backup. After
    # the big pass or turn 2 the sync could hold the lock when the nightly backup wants to start.
    param([string] $Pass)
    if ($Pass -ceq 'small') { return '' }
    if ($Pass -eq '') { return 'bls sync: NOT STARTED, this launcher has no plan of the passes after T0' }
    return ('bls sync: not after the ' + $Pass + ' pass, only after the small pass: the nightly backup must find the lock free')
}

function Get-BlsSyncMinutes {
    <#
      The minutes for the sync: the smaller of 45 and the time to the hard end of the small pass less 15; 0 = do not start, under 10
      are left, or the small pass is not done for the day, so the next guard tick starts it again.
    #>
    param(
        [Parameter(Mandatory = $true)] [DateTime] $NowUtc,
        [Parameter(Mandatory = $true)] [bool] $Done,
        [Parameter(Mandatory = $true)] [DateTime] $EndUtc
    )
    if (-not $Done) { return 0 }
    $left = [Math]::Floor(($EndUtc - $NowUtc).TotalMinutes) - $script:BlsSyncTailMinutes
    if ($left -lt $script:BlsSyncMinMinutes) { return 0 }
    return [int][Math]::Min($script:BlsSyncMaxMinutes, $left)
}

function Stop-BlsTree {
    param([int] $Id)
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'            # 2>&1 under Stop ends PS 5.1 on a stderr line
    try { & taskkill /PID $Id /T /F 2>&1 | Out-Null } finally { $ErrorActionPreference = $prevEap }
}

function Get-BlsToolWord {
    # The last line that a small question to bls_publish.py prints; empty when it could not run. The lock of the pass is held
    # here, so the question has a time limit: after it the program is killed, the answer is empty and the reason is 'hung'.
    param([string] $Exe, [string] $Script, [string] $Word, [string] $OutFile, [scriptblock] $Say)
    try {
        $proc = Start-Process -FilePath $Exe -ArgumentList @('-u', ('"' + $Script + '"'), $Word) -PassThru -NoNewWindow `
                    -RedirectStandardOutput $OutFile -RedirectStandardError ($OutFile + '.err')
        $null = $proc.Handle
        if (-not $proc.WaitForExit($script:BlsWordSeconds * 1000)) {
            Stop-BlsTree $proc.Id
            $script:BlsSyncWhy = 'hung'
            $null = & $Say ("BLS SYNC: the question '$Word' had no answer in $script:BlsWordSeconds s and was killed")
            return ''
        }
        return "$(Get-Content $OutFile -ErrorAction Stop | Select-Object -Last 1)".Trim()
    } catch {
        $null = & $Say ("  bls sync: the question '$Word' could not be asked: " + $_.Exception.Message)
        return ''
    }
}

function Test-BlsPassGone {
    <#
      After a pass that was killed at its hard stop: $true only when no process of its updater lives and the writer lock is free
      ("bls_publish.py free" says FREE: it takes the lock and gives it back). The lock of the pass itself, local_heavy.lock, is
      held by the launcher during this step and is not asked. What cannot be told counts as not gone.

      The processes are found by their parents, from the updater down, and only those that started after it: a process whose
      parent died before it is not found, and then only the writer lock can show it.
    #>
    param([int] $UpdaterId, [DateTime] $SinceUtc, [string] $Exe, [string] $Script, [string] $OutFile, [scriptblock] $Say)
    try {
        $all = @(Get-CimInstance Win32_Process -OperationTimeoutSec 60 -ErrorAction Stop | Where-Object {
                $null -ne $_.CreationDate -and $_.CreationDate.ToUniversalTime() -ge $SinceUtc.AddSeconds(-5) })
        $tree = @($UpdaterId)
        do {
            $n = $tree.Count
            $tree += @($all | Where-Object { $tree -contains $_.ParentProcessId -and $tree -notcontains $_.ProcessId } |
                       ForEach-Object { [int]$_.ProcessId })
        } while ($tree.Count -gt $n)
        $live = @($all | Where-Object { $tree -contains $_.ProcessId } | ForEach-Object { $_.ProcessId })
    } catch {
        $null = & $Say ('  bls sync: cannot tell which processes live: ' + $_.Exception.Message)
        return $false
    }
    if ($live.Count) {
        $null = & $Say ('  bls sync: the killed pass still has process(es) ' + ($live -join ', '))
        return $false
    }
    if ((Get-BlsToolWord -Exe $Exe -Script $Script -Word 'free' -OutFile $OutFile -Say $Say) -eq 'FREE') { return $true }
    $null = & $Say '  bls sync: the writer lock is not free after the killed pass, or nobody can tell'
    return $false
}

function Get-BlsSyncPlan {
    <#
      The minutes for the sync after the small pass, 0 = do not start. After a pass that was killed at its hard stop, 0 while
      anything of it is left (Test-BlsPassGone). Then Get-BlsSyncMinutes, and one exception, so that small passes which use all of
      their time for days cannot hold back data that is here. When no time is left and the oldest owed CSV is more than 48 hours old
      ("bls_publish.py owed" says OLD), the sync gets its full time, one time a day (20 hours after the last), and the big pass starts later.
      Also then its time and 15 minutes more end before the start of turn 2 (second.start of the plan). The mark of that is on the disk BEFORE
      the sync starts, so a sync that crashes is not started again and again. No mark, no start.

      $Done and $EndUtc: the record and the hard end of the small pass; $Day, $Settings: its day and configs/desktop_passes.json.
    #>
    param(
        [Parameter(Mandatory = $true)] [DateTime] $NowUtc,
        [Parameter(Mandatory = $true)] [bool] $Done,
        [Parameter(Mandatory = $true)] [DateTime] $EndUtc,
        [Parameter(Mandatory = $true)] [string] $Day,
        [Parameter(Mandatory = $true)] [object] $Settings,
        [Parameter(Mandatory = $true)] [string] $Exe,
        [Parameter(Mandatory = $true)] [string] $Script,
        [Parameter(Mandatory = $true)] [string] $OverdueFile,
        [Parameter(Mandatory = $true)] [bool] $HardStopped,
        [Parameter(Mandatory = $true)] [int] $UpdaterId,
        [Parameter(Mandatory = $true)] [DateTime] $SinceUtc,
        [Parameter(Mandatory = $true)] [scriptblock] $Say
    )
    $script:BlsSyncWhy = ''
    $ask = @{ Exe = $Exe; Script = $Script; OutFile = ($OverdueFile + '.word'); Say = $Say }
    if ($HardStopped -and -not (Test-BlsPassGone -UpdaterId $UpdaterId -SinceUtc $SinceUtc @ask)) {
        if (-not $script:BlsSyncWhy) { $script:BlsSyncWhy = 'alive' }
        return 0
    }
    $minutes = Get-BlsSyncMinutes -NowUtc $NowUtc -Done $Done -EndUtc $EndUtc
    if ($minutes -gt 0) { return $minutes }
    $second = Get-PassClock -Day $Day -Clock $Settings.second.start -Zone (Get-PassTimeZone -Name $Settings.timezone)
    if ($NowUtc.AddMinutes($script:BlsSyncMaxMinutes + $script:BlsSyncTailMinutes) -gt $second) { return 0 }
    $age = Get-StampAgeHours -Path $OverdueFile -Now $NowUtc
    if ($null -ne $age -and $age -lt $script:BlsOldDebtHours) { return 0 }
    $word = Get-BlsToolWord -Word 'owed' @ask
    if ($word -ne 'OLD') {
        if ($word -ne 'NOT OLD' -and -not $script:BlsSyncWhy) { $script:BlsSyncWhy = 'unasked' }
        return 0
    }
    try {
        Set-Content -Path $OverdueFile -Encoding ascii -ErrorAction Stop `
            -Value $NowUtc.ToString('o', [Globalization.CultureInfo]::InvariantCulture)
    } catch {
        $null = & $Say ('  bls sync: its once-a-day mark was not written, so it does not start: ' + $_.Exception.Message)
        return 0
    }
    $script:BlsSyncWhy = 'overdue'
    $null = & $Say 'bls sync: STARTS WITHOUT TIME LEFT IN THE SMALL PASS, because the oldest owed CSV is more than 48 hours old - the big pass starts later'
    return $script:BlsSyncMaxMinutes
}

function Get-BlsSyncUtc { return [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ', [Globalization.CultureInfo]::InvariantCulture) }

function Write-BlsSyncResult {
    param([string] $Path, [string] $Line, [scriptblock] $Say)
    try { Set-Content -Path $Path -Value $Line -Encoding ascii -ErrorAction Stop }
    catch { $null = & $Say ('  bls sync: WARNING, its result file was not written: ' + $_.Exception.Message) }
}

function Write-BlsSyncLate {
    # A file of its own: it must not hide the result of the last sync. The next sync that starts removes it.
    param([string] $Path, [scriptblock] $Say)
    Write-BlsSyncResult -Path ($Path + '.late') -Line ((Get-BlsSyncUtc) + ',' + $script:BlsSyncWhy) -Say $Say
    $text = switch ($script:BlsSyncWhy) {
        'alive' { 'BLS SYNC NOT STARTED: the pass was killed, and a process of it still lives or the writer lock is not free' }
        'hung'  { 'BLS SYNC NOT STARTED: a question to its tool hung and was killed' }
        'unasked' { 'BLS SYNC NOT STARTED: its tool gave no usable answer about the oldest owed CSV - read logs/bls_sync.overdue.word.err' }
        default { 'bls sync: NOT STARTED, too little time is left in the small pass, or it goes on - a later small pass does it' }
    }
    $null = & $Say $text
}

function Invoke-BlsSync {
    param(
        [Parameter(Mandatory = $true)] [string] $Exe,
        [Parameter(Mandatory = $true)] [string] $Script,
        [Parameter(Mandatory = $true)] [string] $LogFile,
        [Parameter(Mandatory = $true)] [string] $ResultFile,
        [Parameter(Mandatory = $true)] [scriptblock] $Say,
        [string] $Priority = 'BelowNormal',
        [int] $Minutes = 45,
        [int] $HardSeconds = 3600
    )
    $rc = -1
    $began = Get-BlsSyncUtc
    $why = ',' + $script:BlsSyncWhy
    Write-BlsSyncResult -Path $ResultFile -Line ($began + ',,' + $why) -Say $Say
    if (Test-Path ($ResultFile + '.late')) { Remove-Item ($ResultFile + '.late') -ErrorAction SilentlyContinue }
    try {
        $prio = Enter-PassPriority $Priority
        try {
            $proc = Start-Process -FilePath $Exe -ArgumentList @('-u', ('"' + $Script + '"'), 'sync', '--apply', '--minutes', "$Minutes") `
                        -PassThru -NoNewWindow -RedirectStandardOutput $LogFile -RedirectStandardError ($LogFile + '.err')
        } finally { Exit-PassPriority $prio }
        $null = $proc.Handle                       # cached before the wait, or PS 5.1 leaves ExitCode $null
        if ($proc.WaitForExit($HardSeconds * 1000)) {
            if ($null -ne $proc.ExitCode) { $rc = $proc.ExitCode }
        } else {
            $rc = 124
            Stop-BlsTree $proc.Id
        }
        foreach ($ln in @(Get-Content $LogFile, ($LogFile + '.err') -ErrorAction SilentlyContinue)) { $null = & $Say ('  bls_publish: ' + $ln) }
    } catch { $null = & $Say ('  bls_publish: could not run: ' + $_.Exception.Message) }
    Write-BlsSyncResult -Path $ResultFile -Line ($began + ',' + (Get-BlsSyncUtc) + ',' + $rc + $why) -Say $Say
    $null = & $Say (Get-BlsSyncText $rc)
    return $rc
}

function Get-BlsSyncText {
    param([int] $Rc)
    switch ($Rc) {
        0       { return 'bls sync: every owed CSV is made (code 0)' }
        5       { return 'bls sync: NOT FINISHED in its time (code 5) - the rest stays owed, is counted in health and mail, and a later pass goes on' }
        3       { return 'BLS SYNC NEEDS A PERSON (code 3): read the bls_publish lines above' }
        124     { return 'BLS SYNC WAS KILLED at its hard limit (code 124) - what it did not make stays owed' }
        default { return ('BLS SYNC FAILED (code ' + $Rc + ') - what it did not make stays owed; read the bls_publish lines above') }
    }
}
