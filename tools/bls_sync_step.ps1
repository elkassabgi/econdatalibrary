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
# THE TIME (Get-BlsSyncMinutes). A pass must not wait for this step, because the step holds the lock.
$script:BlsSyncMaxMinutes  = 45
$script:BlsSyncMinMinutes  = 10
$script:BlsSyncWhy         = ''
$script:BlsSyncTailMinutes = 15        # from the end of its own time to its hard limit, which is before the next pass

function Get-BlsSyncMinutes {
    <#
      The minutes for the sync: the smaller of 45 and the time to the next pass less 15; 0 = do not start, under 10 are left.

      The next pass is the first that the -IfDue tick can start: $MinHours after the stamp of this pass, or now when this pass
      wrote no stamp. In the nightly backup window a pass waits until the window ends (Get-BackupWindowHold).
    #>
    param(
        [Parameter(Mandatory = $true)] [DateTime] $NowUtc,
        [Parameter(Mandatory = $true)] [bool] $Stamped,
        [Parameter(Mandatory = $true)] [double] $MinHours
    )
    $next = $NowUtc
    if ($Stamped) { $next = $NowUtc.AddHours($MinHours) }
    $window = Get-BackupWindowHold -NowUtc $next
    if ($window.Hold) { $next = $window.ResumeUtc }
    $left = [Math]::Floor(($next - $NowUtc).TotalMinutes) - $script:BlsSyncTailMinutes
    if ($left -lt $script:BlsSyncMinMinutes) { return 0 }
    return [int][Math]::Min($script:BlsSyncMaxMinutes, $left)
}

function Get-BlsSyncPlan {
    <#
      The minutes for the sync after this pass, 0 = do not start: Get-BlsSyncMinutes, and one exception, so that passes which
      write no stamp for days cannot hold back data that is here. After a pass without a stamp, when the oldest owed CSV is more
      than 48 hours old ("bls_publish.py owed" says OLD), the sync gets its full time, one time in 24 hours, and the repeated
      pass starts late once. The mark of that is on the disk BEFORE the sync starts, so a sync that crashes is not started again
      and again. No mark, no start.
    #>
    param(
        [Parameter(Mandatory = $true)] [DateTime] $NowUtc,
        [Parameter(Mandatory = $true)] [bool] $Stamped,
        [Parameter(Mandatory = $true)] [double] $MinHours,
        [Parameter(Mandatory = $true)] [string] $Exe,
        [Parameter(Mandatory = $true)] [string] $Script,
        [Parameter(Mandatory = $true)] [string] $OverdueFile,
        [Parameter(Mandatory = $true)] [scriptblock] $Say
    )
    $script:BlsSyncWhy = ''
    $minutes = Get-BlsSyncMinutes -NowUtc $NowUtc -Stamped $Stamped -MinHours $MinHours
    if ($minutes -gt 0 -or $Stamped) { return $minutes }
    $age = Get-StampAgeHours -Path $OverdueFile -Now $NowUtc
    if ($null -ne $age -and $age -lt 24) { return 0 }
    $said = ''
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'            # a stderr line under Stop ends PS 5.1
    try { $said = "$(& $Exe $Script owed 2>$null | Select-Object -Last 1)".Trim() } catch { } finally { $ErrorActionPreference = $prevEap }
    if ($said -ne 'OLD') { return 0 }
    try {
        Set-Content -Path $OverdueFile -Encoding ascii -ErrorAction Stop `
            -Value $NowUtc.ToString('o', [Globalization.CultureInfo]::InvariantCulture)
    } catch {
        $null = & $Say ('  bls sync: its once-a-day mark was not written, so it does not start: ' + $_.Exception.Message)
        return 0
    }
    $script:BlsSyncWhy = 'overdue'
    $null = & $Say 'bls sync: STARTS AFTER A PASS WITHOUT A STAMP, because the oldest owed CSV is more than 48 hours old - the repeated pass starts late once'
    return $script:BlsSyncMaxMinutes
}

function Get-BlsSyncUtc { return [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ', [Globalization.CultureInfo]::InvariantCulture) }

function Write-BlsSyncResult {
    param([string] $Path, [string] $Line, [scriptblock] $Say)
    try { Set-Content -Path $Path -Value $Line -Encoding ascii -ErrorAction Stop }
    catch { $null = & $Say ('  bls sync: WARNING, its result file was not written: ' + $_.Exception.Message) }
}

function Write-BlsSyncLate {
    param([string] $Path, [scriptblock] $Say)
    # A file of its own: it must not hide the result of the last sync. The next sync that starts removes it.
    Write-BlsSyncResult -Path ($Path + '.late') -Line (Get-BlsSyncUtc) -Say $Say
    $null = & $Say 'bls sync: NOT STARTED, too little time is left before the next pass can start - a later pass does it'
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
            $prevEap = $ErrorActionPreference
            $ErrorActionPreference = 'Continue'    # 2>&1 under Stop ends PS 5.1 on a stderr line
            try { & taskkill /PID $proc.Id /T /F 2>&1 | Out-Null } finally { $ErrorActionPreference = $prevEap }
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
