<#
    run_nightly_backup.ps1 - after T0: starts tools/selfhost/backup_restore.py one time each night (T0 plan item B43).

    ASCII ONLY (see tools/run_local_heavy.ps1: Windows PowerShell 5.1 reads a BOM-less .ps1 as ANSI).

    WHO STARTS IT. The guard loop, every 5-minute tick, with -IfDue (tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy).

    THE ORDER OF A NIGHT: big pass, BACKUP, catalogue swap. The swap waits for the line that the tool writes, and starts at
    02:00 without it. The hours are in configs/desktop_passes.json, "backup": a start from first_start to last_start, the
    tool ends itself by end_by, and at "starts" (02:00, when the copy to the outside begins) this script ends the tool.
    A NIGHT has the Chicago date of its evening, also after midnight.

    NEVER BESIDE A PASS, A SWAP OR A BACKUP THAT A PERSON STARTED. It asks if their lock is HELD; that a lock file is there
    proves nothing. Behind that stands the writer lock, for which the tool waits.

    NOT BESIDE THE VALUE CHECK of the daily gate (run_daily_gate.ps1): it writes files that the backup copies. It is the first
    part of the gate. While it runs, each tick writes SKIPPED gate_runs and the next one looks again, until $GATE_WAIT_UNTIL.
    A later part of the gate writes nothing that is copied, so it delays nothing, also when it hangs. After the limit the
    backup is made beside the value check: an old set is worse than one doubtful record. Then a line with ATTENTION is in the log, beside_gate is
    true in the record, and the mail is red. My mark logs\nightly_backup.run is written before the look, and the gate does
    the same with its lock. A mark of a process that is gone (id and start time) blocks nothing.

    ONE RUN AT A TIME, by a lock of this script (logs\nightly_backup.lock, held open). A second start of the tool would write
    a SKIPPED line, and the swap would read it as "the backup has ended" while the first one still works.

    RECORD: logs\nightly_backup.last.json: night, started, ended, exit, result, last_good_utc, seconds, bytes, reason, beside_gate,
    runs_line (true, or false = a lasting line of this night could not be written; the mail is red).
    Written at the start (without an end) and at the end, also when the tool refused or was ended. result and reason:
      OK       good
      SKIPPED  busy (a pass, a swap or a backup by hand runs), gate_runs (the value check of the gate runs), tool_skipped (exit 3: the lock, the clock or the disk)
      REFUSED  folder_not_set (ECON_BACKUP_ROOT is not set), tool_refused (exit 2)
      FAILED   tool_failed (exit 1), old_sets_not_removed (the set is good, exit 1), not_started, tool_crashed (another exit)
      ENDED    time_limit (ended at 02:00), cut (this script stopped without an end: power, a restart)
      by_hand, with OK, SKIPPED or FAILED: a person ran the tool in this night; the tool's line gives the result.
    busy, gate_runs, folder_not_set and cut do not end the night: until last_start a later tick tries again.
    updater/backup_state.py reads it for the daily mail. No text of the tool and no name of a folder is in it.

    LASTING LINES: nightly_runs.jsonl in the folder of the sets, beside the tool's own backup_log.jsonl. One line for each run of
    the tool that ended: set (its name, or null = no set is known), night, started, ended, result, reason, beside_gate (yes, no,
    unknown = made by hand). Lines are only added. The record above holds one night only; before a restore a person looks HERE:
    in a set with beside_gate yes the record of the value check can be of two runs. A set that no line names, or one with
    unknown, is not known to be free of that. A set can have two lines (a cut run is seen twice): one yes is enough.

    THE FOLDER of the sets is private: ECON_BACKUP_ROOT of the USER environment (the guard loop can be older than the setting).
    It is handed to the tool and never written here. The tool's own words go to logs\nightly_backup.out.log, on this computer only.

    STOP: a file logs\nightly_backup.STOP, made by a person, holds every start.
#>
param(
    [switch] $IfDue,
    # Overrides FOR TESTS ONLY (tools/selfhost/test_nightly_backup.ps1). The guard passes none of them.
    [string] $FlagPath = 'C:\ProgramData\econ\CUTOVER',
    [string] $Folder   = '',
    [string] $NowUtc   = ''
)
$ErrorActionPreference = 'Stop'
if (-not $IfDue) { Write-Output 'refused: use -IfDue. By hand: python tools\selfhost\backup_restore.py backup --live --kind nightly'; exit 2 }
# Absent = before T0. A flag that cannot be read counts as set, as in core/cutover.py; the tool asks again.
$cut = $true
try { $null = [IO.File]::GetAttributes($FlagPath) }
catch [IO.FileNotFoundException] { $cut = $false }
catch [IO.DirectoryNotFoundException] { $cut = $false }
catch { $cut = $true }
if (-not $cut) { exit 0 }

$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$logs = Join-Path $root 'logs'
$recFile = Join-Path $logs 'nightly_backup.last.json'
$pidFile = Join-Path $logs 'nightly_backup.pid'
$outFile = Join-Path $logs 'nightly_backup.out.log'
$runFile = Join-Path $logs 'nightly_backup.run'
$gateLock = Join-Path $logs 'daily_gate.lock'
$gateStatus = Join-Path $logs 'daily_gate.last.json'
# Chicago, after midnight. The value check has ended by 23:16 by its own limit, so one that runs at 23:30 did not end when it
# was killed, and a longer wait gives nothing. 110 min are left to end_by.
$GATE_WAIT_UNTIL = '00:00'
$beside = $false; $runsLine = $null
if (-not (Test-Path $logs)) { New-Item -ItemType Directory -Path $logs | Out-Null }
if (Test-Path (Join-Path $logs 'nightly_backup.STOP')) { exit 0 }

. (Join-Path $root 'tools\desktop_pass_plan.ps1')                  # the settings and the Chicago clock
$cfg = Get-PassSettings -Path (Join-Path $root 'configs\desktop_passes.json')
$zone = Get-PassTimeZone -Name $cfg.timezone
$shift = [TimeSpan]::Zero
if ($NowUtc) { $shift = (ConvertTo-PassUtc $NowUtc) - [DateTime]::UtcNow }
function Get-Now { return [DateTime]::UtcNow + $shift }

# the night that began last, and its hours as UTC
$now = Get-Now
$night = Get-PassDay -NowUtc $now -Zone $zone
if ($now -lt (Get-PassClock -Day $night -Clock $cfg.backup.first_start -Zone $zone)) { $night = Add-PassDays $night -1 }
$morning = Add-PassDays $night 1
$lastStart = Get-PassClock -Day $morning -Clock $cfg.backup.last_start -Zone $zone
$hardEnd = Get-PassClock -Day $morning -Clock $cfg.backup.starts -Zone $zone

try {
    $mine = [IO.File]::Open((Join-Path $logs 'nightly_backup.lock'), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
} catch [IO.IOException] { exit 0 }                                 # the run of an earlier tick still works

function Read-Record {
    try { return ([IO.File]::ReadAllText($recFile) | ConvertFrom-Json) } catch { return $null }
}
function Save-Record {
    param([string] $Night, $Started, $Ended, $Exit, $Result, $LastGood, $Seconds, $Bytes, $Reason)
    $r = [ordered]@{ night = $Night; started = $Started; ended = $Ended; exit = $Exit; result = $Result; last_good_utc = $LastGood
                     seconds = $Seconds; bytes = $Bytes; reason = $Reason; beside_gate = [bool]$beside; runs_line = $runsLine }
    $tmp = $recFile + '.tmp'
    [IO.File]::WriteAllText($tmp, (ConvertTo-Json $r), (New-Object System.Text.ASCIIEncoding))
    if (Test-Path $recFile) { [IO.File]::Replace($tmp, $recFile, [NullString]::Value) } else { [IO.File]::Move($tmp, $recFile) }
}
# the log of this computer. If it cannot be written, the backup and its record go on without the text
function Add-Log { param($Text) try { Add-Content -LiteralPath $outFile -Encoding ascii -Value $Text } catch { } }
function Add-RunLine {
    # written BEFORE the record: a cut between the two gives a second line, never a missing one. An error does not spoil the
    # record of the backup; the log and the mail say it (runs_line), and the set then has no line, which counts as "not known".
    param([string] $Night, $Started, $Ended, $Result, $Reason, $Line, [string] $Beside)
    try {
        $set = $null
        if ($null -ne $Line -and $Line.result -ceq 'OK' -and [string]$Line.set -cmatch '^set-\d{8}T\d{6}Z-nightly$') { $set = [string]$Line.set }
        $j = ConvertTo-Json -Compress ([ordered]@{ set = $set; night = $Night; started = $Started; ended = $Ended; result = $Result; reason = $Reason; beside_gate = $Beside })
        $fs = [IO.File]::Open((Join-Path $Folder 'nightly_runs.jsonl'), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::Read)
        try {
            $torn = $false                                              # a line that a cut left half written is closed first
            if ($fs.Length -gt 0) { $null = $fs.Seek(-1, [IO.SeekOrigin]::End); $torn = ($fs.ReadByte() -ne 10) }
            $null = $fs.Seek(0, [IO.SeekOrigin]::End)
            $b = [Text.Encoding]::ASCII.GetBytes($(if ($torn) { "`n" } else { '' }) + $j + "`n")
            $fs.Write($b, 0, $b.Length); $fs.Flush($true)
        } finally { $fs.Dispose() }
        if ($null -eq $runsLine) { $script:runsLine = $true }           # one that is missing stays missing in this night
    } catch {
        $script:runsLine = $false
        Add-Log ("ATTENTION: night $Night, the line of this run is not in nightly_runs.jsonl (" + $_.Exception.GetType().Name + "). beside_gate was: $Beside")
    }
}
function Get-Text { param($Time) $t = ConvertTo-PassUtc $Time; if ($null -eq $t) { return $null }; return ConvertFrom-PassUtc $t }

function Test-OwnerAlive {
    # "<process id>,<start time in ticks>": the id alone is no identity, Windows uses it again
    param([string] $Path)
    if (-not (Test-Path $Path)) { return $false }
    try { $p = ([string](Get-Content $Path -First 1)) -split ',' } catch { return $true }      # cannot tell: held
    if ($p.Count -lt 2) { return $true }
    $proc = Get-Process -Id ([int]$p[0]) -ErrorAction SilentlyContinue
    if ($null -eq $proc) { return $false }
    try { return ($proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $p[1].Trim()) } catch { return $true }
}
function Test-MarkAlive {
    # the same rule as in run_daily_gate.ps1: exact id and start time; a file without that form is held for one minute only
    param([string] $Path)
    if (-not (Test-Path -LiteralPath $Path)) { return $false }
    try {
        $x = ([string](Get-Content -LiteralPath $Path -First 1 -ErrorAction Stop)).Trim() -split ','
        if ($x.Count -eq 2 -and $x[0] -match '^\d+$' -and $x[1] -match '^\d+$') {
            $proc = Get-Process -Id ([int]$x[0]) -ErrorAction SilentlyContinue
            return [bool]($proc -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $x[1])
        }
    } catch { }
    try { return (([DateTime]::UtcNow - (Get-Item -LiteralPath $Path -ErrorAction Stop).LastWriteTimeUtc).TotalSeconds -lt 60) }
    catch { return $false }
}
function Test-ValueCheckRuns {
    # The gate runs (its lock) and its value check is not over. The gate writes each part that ended into its status file. That
    # file counts only when it is of the run that holds the lock (its id, and no end). What cannot be told is "it runs".
    if (-not (Test-MarkAlive $gateLock)) { return $false }
    try {
        $id = ([string](Get-Content -LiteralPath $gateLock -First 1 -ErrorAction Stop)).Trim().Split(',')[0]
        $g = [IO.File]::ReadAllText($gateStatus) | ConvertFrom-Json
        if ([string]$g.pid -ne $id -or $null -ne $g.ended) { return $true }
        # 95 = the program still lived after the kill. LIMIT: this is seen only while the gate holds its lock. If the gate has
        # ended, a value check that still lives is not seen here, the backup does not wait for it, and beside_gate is false.
        return (@($g.parts | Where-Object { $_.name -eq 'value check' -and $_.rc -ne 95 }).Count -eq 0)
    } catch { return $true }
}
function Test-ByteLocked {
    # tools/selfhost/swap.py swap_lock holds the first byte of the file; the file itself stays after each swap
    param([string] $Path)
    if (-not (Test-Path $Path)) { return $false }
    try {
        $fs = [IO.File]::Open($Path, [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, ([IO.FileShare]::ReadWrite -bor [IO.FileShare]::Delete))
        try { $fs.Lock(0, 1); $fs.Unlock(0, 1) } finally { $fs.Dispose() }
        return $false
    } catch { return $true }
}
function Get-NightLine {
    # the tool's newest line of kind nightly that began at $SinceUtc or later (and before $BeforeUtc), or $null
    param([string] $Folder, [DateTime] $SinceUtc, [DateTime] $BeforeUtc = [DateTime]::MaxValue)
    try { $lines = @(Get-Content -LiteralPath (Join-Path $Folder 'backup_log.jsonl') -Tail 50 -ErrorAction Stop) } catch { return $null }
    for ($i = $lines.Count - 1; $i -ge 0; $i--) {
        try { $j = $lines[$i] | ConvertFrom-Json } catch { continue }
        $at = ConvertTo-PassUtc $j.utc
        if ($j.kind -eq 'nightly' -and $j.live -eq $true -and $null -ne $at -and $at -ge $SinceUtc -and $at -lt $BeforeUtc) { return $j }
    }
    return $null
}
function Save-End {
    # the record of a run that ended, from the exit code and the tool's own line (its numbers and its result word only)
    param([string] $Night, $Started, [DateTime] $Ended, $Exit, $Line, $LastGood, [switch] $ByHand)
    $result = 'FAILED'; $reason = 'tool_crashed'; $good = $LastGood
    if ($Exit -eq 0) { $result = 'OK'; $reason = 'good' }
    if ($Exit -eq 1) { $reason = 'tool_failed' }
    if ($Exit -eq 1 -and $null -ne $Line -and $Line.result -ceq 'OK') { $reason = 'old_sets_not_removed' }
    if ($Exit -eq 2) { $result = 'REFUSED'; $reason = 'tool_refused' }
    if ($Exit -eq 3) { $result = 'SKIPPED'; $reason = 'tool_skipped' }
    if ($result -eq 'OK' -or $reason -eq 'old_sets_not_removed') { $good = ConvertFrom-PassUtc $Ended }
    if ($ByHand) { $reason = 'by_hand' }
    $seconds = $null; $bytes = $null
    if ($null -ne $Line -and $Line.result -ceq 'OK') { $seconds = $Line.seconds; $bytes = $Line.bytes }
    Add-RunLine -Night $Night -Started $Started -Ended (ConvertFrom-PassUtc $Ended) -Result $result -Reason $reason -Line $Line `
                -Beside $(if ($ByHand) { 'unknown' } elseif ($beside) { 'yes' } else { 'no' })
    Save-Record -Night $Night -Started $Started -Ended (ConvertFrom-PassUtc $Ended) -Exit $Exit -Result $result -LastGood $good `
                -Seconds $seconds -Bytes $bytes -Reason $reason
}

try {
    $rec = Read-Record
    $good = $null
    if ($null -ne $rec) { $good = Get-Text $rec.last_good_utc; $beside = ($rec.beside_gate -eq $true); $runsLine = $rec.runs_line }     # of the run in the record

    if (-not $Folder) { $Folder = [Environment]::GetEnvironmentVariable('ECON_BACKUP_ROOT', 'User') }

    # a run whose script is gone (it held the lock that is mine now)
    if ($null -ne $rec -and $null -ne $rec.started -and $null -eq $rec.ended) {
        if (Test-OwnerAlive $pidFile) {
            $over = Get-PassClock -Day (Add-PassDays $rec.night 1) -Clock $cfg.backup.starts -Zone $zone
            if ($now -lt $over) { exit 0 }                             # the tool still works: leave it alone until its end
            $id = [int](([string](Get-Content $pidFile -First 1)) -split ',')[0]
            $ErrorActionPreference = 'Continue'
            & taskkill.exe /T /F /PID $id 2>&1 | Out-Null
            $ErrorActionPreference = 'Stop'
            $reason = 'time_limit'
        } else { $reason = 'cut' }
        # its set can be complete: the tool's line that began with this run (a later one can be a run by hand)
        $from = ConvertTo-PassUtc $rec.started
        $line = $null
        if ($null -ne $from) { $line = Get-NightLine -Folder $Folder -SinceUtc $from.AddSeconds(-1) -BeforeUtc $from.AddMinutes(10) }
        Add-RunLine -Night $rec.night -Started (Get-Text $rec.started) -Ended (ConvertFrom-PassUtc $now) -Result 'ENDED' -Reason $reason -Line $line -Beside $(if ($beside) { 'yes' } else { 'no' })
        Save-Record -Night $rec.night -Started (Get-Text $rec.started) -Ended (ConvertFrom-PassUtc $now) -Result 'ENDED' -LastGood $good -Reason $reason
        $rec = Read-Record
    }

    if ($null -eq $rec -or $rec.night -ne $night) { $beside = $false; $runsLine = $null }
    if ($now -ge $lastStart) { exit 0 }
    $open = @('busy', 'gate_runs', 'folder_not_set', 'cut')
    if ($null -ne $rec -and $rec.night -ge $night -and $open -notcontains [string]$rec.reason) { exit 0 }

    if (-not $Folder) {
        Save-Record -Night $night -Ended (ConvertFrom-PassUtc $now) -Result 'REFUSED' -LastGood $good -Reason 'folder_not_set'
        exit 0
    }
    # A line of this night: the swap has read it already, so no second one. After a cut it is the line of the run that was cut.
    $line = Get-NightLine -Folder $Folder -SinceUtc (Get-PassClock -Day $night -Clock $cfg.backup.first_start -Zone $zone).AddMinutes(-30)
    if ($null -ne $line) {
        $code = @{ OK = 0; SKIPPED = 3; FAILED = 1 }[[string]$line.result]
        $wasCut = ($null -ne $rec -and $rec.night -eq $night -and $rec.reason -eq 'cut')
        $end = $now
        if ($null -ne $line.seconds) { $end = (ConvertTo-PassUtc $line.utc).AddSeconds([double]$line.seconds) }
        Save-End -Night $night -Started (Get-Text $line.utc) -Ended $end -Exit $code -Line $line -LastGood $good -ByHand:(-not $wasCut)
        exit 0
    }
    if ((Test-OwnerAlive (Join-Path $logs 'local_heavy.lock')) -or (Test-ByteLocked $cfg.backup.swap_lock) -or
        (Test-ByteLocked (Join-Path $Folder 'backup.lock'))) {            # the lock of the tool itself (backup_restore.py)
        Save-Record -Night $night -Ended (ConvertFrom-PassUtc $now) -Result 'SKIPPED' -LastGood $good -Reason 'busy'
        exit 0
    }

    $me = Get-Process -Id $PID
    [IO.File]::WriteAllText($runFile, ($PID.ToString() + ',' + $me.StartTime.ToUniversalTime().Ticks.ToString()))     # first my mark, then the look
    $beside = $false
    if (Test-ValueCheckRuns) {
        if ($now -lt (Get-PassClock -Day $morning -Clock $GATE_WAIT_UNTIL -Zone $zone)) {
            Save-Record -Night $night -Ended (ConvertFrom-PassUtc $now) -Result 'SKIPPED' -LastGood $good -Reason 'gate_runs'
            exit 0
        }
        $beside = $true
        Add-Log ("ATTENTION: night $night, " + (ConvertFrom-PassUtc $now) + ': the value check of the ' +
            "daily gate still runs at $GATE_WAIT_UNTIL Chicago. The backup does not wait longer: the record of the value check in this set can be of two runs.")
    }

    $started = Get-Now
    $startedText = ConvertFrom-PassUtc $started
    Save-Record -Night $night -Started $startedText -LastGood $good
    $env:ECON_BACKUP_ROOT = $Folder
    $out = Join-Path $logs ("nightly_backup.{0}.stdout" -f $PID)
    $err = Join-Path $logs ("nightly_backup.{0}.stderr" -f $PID)
    try {
        $p = Start-Process -FilePath $cfg.python -NoNewWindow -PassThru -WorkingDirectory $root -RedirectStandardOutput $out -RedirectStandardError $err `
            -ArgumentList @('-I', '-B', ('"{0}"' -f (Join-Path $PSScriptRoot 'backup_restore.py')), 'backup', '--live', '--kind', 'nightly', '--end-by', $cfg.backup.end_by)
        $null = $p.Handle            # PS 5.1: without a handle read now, ExitCode is $null after WaitForExit
    } catch {
        Save-Record -Night $night -Started $startedText -Ended (ConvertFrom-PassUtc (Get-Now)) -Result 'FAILED' -LastGood $good -Reason 'not_started'
        exit 0
    }
    try { [IO.File]::WriteAllText($pidFile, $p.Id.ToString() + ',' + $p.StartTime.ToUniversalTime().Ticks.ToString()) } catch { }
    try { $p.PriorityClass = 'BelowNormal' } catch { }                    # a run that ended at once has no handle
    if ($p.WaitForExit([int][math]::Max(1000, ($hardEnd - (Get-Now)).TotalMilliseconds))) {
        $p.WaitForExit()
        Save-End -Night $night -Started $startedText -Ended (Get-Now) -Exit $p.ExitCode -Line (Get-NightLine -Folder $Folder -SinceUtc $started.AddSeconds(-1)) -LastGood $good
    } else {
        $ErrorActionPreference = 'Continue'
        & taskkill.exe /T /F /PID $p.Id 2>&1 | Out-Null
        $ErrorActionPreference = 'Stop'
        $null = $p.WaitForExit(20000)
        Add-RunLine -Night $night -Started $startedText -Ended (ConvertFrom-PassUtc (Get-Now)) -Result 'ENDED' -Reason 'time_limit' `
                    -Line (Get-NightLine -Folder $Folder -SinceUtc $started.AddSeconds(-1)) -Beside $(if ($beside) { 'yes' } else { 'no' })
        Save-Record -Night $night -Started $startedText -Ended (ConvertFrom-PassUtc (Get-Now)) -Result 'ENDED' -LastGood $good -Reason 'time_limit'
    }
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    $text = @("=== night $night, started $startedText") + @(foreach ($f in $out, $err) { if (Test-Path -LiteralPath $f) { Get-Content -LiteralPath $f } })
    Add-Log $text
    Remove-Item -LiteralPath $out, $err -Force -ErrorAction SilentlyContinue
} finally {
    Remove-Item -LiteralPath $runFile -Force -ErrorAction SilentlyContinue          # mine, or of a script that is gone
    $mine.Dispose()
}
exit 0
