<#
    run_daily_gate.ps1 - after T0: the value check, the health gate, three data checks and the daily report mail, on this
    workstation. The value check is FIRST: the health gate and the mail read its result. No answer of it stops them.

    ASCII ONLY (see tools/run_local_heavy.ps1: Windows PowerShell 5.1 reads a BOM-less .ps1 as ANSI).

    WHY. Until T0 the GitHub workflow updater-daily runs these checks and mails the daily report. T0 disables that
    workflow (T0 plan B39, conditions C10, C12). A new check of it must get a part here, or a written reason:
    tests/test_daily_gate_runner.py compares the two lists.

    WHO STARTS IT. The guard loop, every 5-minute tick, with -IfDue (tools/machine/RELAUNCH_GUARD.ps1 copies).
    Before T0 it does nothing and writes nothing.

    ITS OWN PROCESS. It takes no writer lock and reads state.db read-only (health --read-only, send_digest), so a pass
    that hangs with the lock cannot stop the mail.

    -IfDue: exit 0 at once, writing nothing, unless the mail of today (CHICAGO calendar day) is due:
      * no confirmed mail for today yet;
      * and today's small update pass is finished (logs\desktop_pass_small.last.json: day = today, done = true),
        or it is 14:00 Chicago or later. Never before 06:00 (the backup window).
        A machine that was off at 14:00 sends at the first tick after it starts, if it is still the same day;
      * and no attempt started in the last 2 h (a failed day is retried every 2 h, not every 5 minutes);
      * and no other run holds logs\daily_gate.lock (PID and start time of the runner);
      * and it is before 23:00 Chicago ($NO_START_HOUR; by hand: not from 23:00 to 02:00), and no backup runs. See NEVER BESIDE THE BACKUP.

    NEVER BESIDE THE BACKUP. The value check writes the three files of its record while the backup copies them, so a set
    could hold files of two runs. This script writes its lock first and then looks for a backup;
    run_nightly_backup.ps1 writes its mark first and then looks for this lock. So two starts at the same moment see each
    other. A mark of a process that is gone (PID and start time) blocks nothing. A day whose mail is missed by this rule
    has no mail, and the heartbeat and selfhost-watch say so, as when the computer was off.

    EACH PART HAS ITS OWN TIME LIMIT. A part that hangs is killed with its process tree, and the mail NAMES it. The
    next parts and the mail still run. If the full report itself hangs or crashes, a short plain mail goes instead,
    and it says so. All the limits together stay under 110 minutes
    (15 + 20 + 25 + 20 + 10 + 12 + 3 = 105): from 14:05 that is before 16:00, when tools/guard_heartbeat.py wants the mail.

    ONE MAIL A DAY. The day is stamped only after the mail service confirmed the mail. daily_mail.py writes
    logs\daily_gate.result.json directly after the send; the next start reads it too, so a runner that was killed
    between the send and its own stamp does not mail twice. A kill between the service's answer and that file can
    still give a second mail (never a lost one).

    WHERE TO LOOK. logs\daily_gate.last.json: {day, started, ended, pid, parts, gate, mail, last_sent_day,
    last_sent_utc, note}. tools/guard_heartbeat.py publishes and judges it. logs\daily_gate_<UTC stamp>_<part>.log
    holds the output of each part.
#>
param(
    [switch] $IfDue,
    # Overrides FOR TESTS ONLY (tests/test_daily_gate_runner.py). The guard passes none of them.
    [string] $Python   = 'C:\Users\aelkassabgi\AppData\Local\Programs\Python\Python314\python.exe',
    [string] $FlagPath = 'C:\ProgramData\econ\CUTOVER',
    [string] $NowUtc   = '',
    [double] $LimitMin = 0,           # 0 = each part's own limit
    [double] $KillWaitS = 20,
    [string] $BackupFolder = ''       # '' = ECON_BACKUP_ROOT of the user. It is private: never written or said here
)
$ErrorActionPreference = 'Continue'
$root    = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$logsDir = Join-Path $root 'logs'
$status  = Join-Path $logsDir 'daily_gate.last.json'
$result  = Join-Path $logsDir 'daily_gate.result.json'
$partsF  = Join-Path $logsDir 'daily_gate.parts.json'
$lock    = Join-Path $logsDir 'daily_gate.lock'
$small   = Join-Path $logsDir 'desktop_pass_small.last.json'      # updater/desktop_passes.py has the same name

$DUE_HOUR   = 14        # Chicago: the mail goes at the latest now, finished pass or not
$FIRST_HOUR = 6         # Chicago: the end of the nightly backup window
$RETRY_H    = 2
# Chicago: no start from 23:00 to 02:00, the hours of the backup (by hand too; -IfDue never starts before 06:00). NOT MEASURED:
# worked out from the time limit of the value check, which writes what the backup copies. A start before 23:00 has ended it by
# 23:16, and the backup starts at 23:30 or later. A later part that hangs delays no backup.
$NO_START_HOUR = 23
$NO_START_END  = 2

# name, time limit in minutes, arguments of python. The order is the order they run in.
$PARTS = @(
    @{ name = 'value check';         min = 15; py = @('-m', 'updater.value_check', '--save', '--minutes', '12') },
    @{ name = 'health gate';         min = 20; py = @('-m', 'updater.health', '--read-only', '--fail-past-2x-sla') },
    @{ name = 'csv freshness probe'; min = 25; py = @('tools\probe_csv_freshness.py', '--sources', '6', '--sample', '8') },
    @{ name = 'source counts';       min = 20; py = @('tools\selfhost\check_served_counts.py') },
    # its result is also its memory (since when a note is false), and send_digest.py reads the same file. Its exit 4, "could not
    # be measured now", is the state unmeasured here: ATTENTION in the mail, and selfhost-watch is red.
    @{ name = 'part notes';          min = 10; py = @('tools\check_part_notes.py', '--out', 'data\_aqueduct\part_notes.json') }
)
$MAIL_MIN  = 12
$PLAIN_MIN = 3

function Utc([string]$s) {
    if (-not $s) { return $null }
    try { return [DateTimeOffset]::Parse($s, [Globalization.CultureInfo]::InvariantCulture).UtcDateTime } catch { return $null }
}
function Iso($d) { if ($null -eq $d) { return $null } return $d.ToString('yyyy-MM-ddTHH:mm:ssZ') }
function Read-Json([string]$p) {
    if (-not (Test-Path -LiteralPath $p)) { return $null }
    try { return (Get-Content -LiteralPath $p -Raw -ErrorAction Stop | ConvertFrom-Json) } catch { return $null }
}
function Write-Json([string]$p, $o) {
    $tmp = $p + '.tmp'
    Set-Content -LiteralPath $tmp -Encoding ascii -Value ($o | ConvertTo-Json -Compress -Depth 5)
    for ($i = 1; $i -le 10; $i++) {
        try { Move-Item -LiteralPath $tmp -Destination $p -Force -ErrorAction Stop; return }
        catch { Start-Sleep -Milliseconds (100 * $i) }
    }
    Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
}

function Test-MarkAlive([string]$p) {
    # "<process id>,<start time in ticks>". The id alone is no identity: Windows uses it again. A mark without this form is
    # held for one minute only (somebody writes it now): a file cut by a power failure must not block for ever.
    if (-not (Test-Path -LiteralPath $p)) { return $false }
    try {
        $x = ([string](Get-Content -LiteralPath $p -First 1 -ErrorAction Stop)).Trim() -split ','
        if ($x.Count -eq 2 -and $x[0] -match '^\d+$' -and $x[1] -match '^\d+$') {
            $proc = Get-Process -Id ([int]$x[0]) -ErrorAction SilentlyContinue
            return [bool]($proc -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $x[1])
        }
    } catch { }
    try { return (((Get-Date).ToUniversalTime() - (Get-Item -LiteralPath $p -ErrorAction Stop).LastWriteTimeUtc).TotalSeconds -lt 60) }
    catch { return $false }
}
function Test-BackupRuns {
    # nightly_backup.run = its script, nightly_backup.pid = the tool (it can outlive the script). A backup that a person
    # started has neither, so the lock of the tool itself is tried too: held only if Windows says so (32, 33). A folder that
    # cannot be read is no backup that runs, and it must not cost the mail.
    foreach ($n in 'nightly_backup.run', 'nightly_backup.pid') { if (Test-MarkAlive (Join-Path $logsDir $n)) { return $true } }
    $folder = $BackupFolder
    if (-not $folder) { $folder = [Environment]::GetEnvironmentVariable('ECON_BACKUP_ROOT', 'User') }
    if (-not $folder) { return $false }
    try {
        $f = [IO.Path]::Combine($folder, 'backup.lock')
        if (-not [IO.File]::Exists($f)) { return $false }
        $fs = [IO.File]::Open($f, [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, ([IO.FileShare]::ReadWrite -bor [IO.FileShare]::Delete))
        try { $fs.Lock(0, 1); $fs.Unlock(0, 1) } finally { $fs.Dispose() }
        return $false
    } catch { return (@(32, 33) -contains ($_.Exception.GetBaseException().HResult -band 0xFFFF)) }
}

# T0 GATE. Absent = before T0. A flag whose state cannot be read counts as set, as in core/cutover.py.
$cut = $true
try { $null = [IO.File]::GetAttributes($FlagPath) }
catch [IO.FileNotFoundException] { $cut = $false }
catch [IO.DirectoryNotFoundException] { $cut = $false }
catch { $cut = $true }
if (-not $cut) {
    if ($IfDue) { exit 0 }
    Write-Output "refused: not cut over ($FlagPath absent) - updater-daily on GitHub mails the report until T0"
    exit 4
}

$now = if ($NowUtc) { Utc $NowUtc } else { (Get-Date).ToUniversalTime() }
if ($null -eq $now) { Write-Output "refused: -NowUtc is not a time: $NowUtc"; exit 2 }
$tz = $null
foreach ($id in @('America/Chicago', 'Central Standard Time')) {
    try { $tz = [TimeZoneInfo]::FindSystemTimeZoneById($id); break } catch { }
}
$local = if ($tz) { [TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::SpecifyKind($now, 'Utc'), $tz) } else { $now.AddHours(-6) }
$day = $local.ToString('yyyy-MM-dd')

$prev = Read-Json $status
$sentDay = if ($prev) { [string]$prev.last_sent_day } else { '' }
$sentUtc = if ($prev) { [string]$prev.last_sent_utc } else { '' }
$res = Read-Json $result
if ($res -and $res.sent -eq $true -and [string]$res.day -eq $day -and $sentDay -ne $day) {
    $sentDay = [string]$res.day; $sentUtc = [string]$res.utc           # sent, but the runner died before its stamp
}
$prevStarted = if ($prev) { Utc $prev.started } else { $null }

if ($IfDue) {
    if ($sentDay -eq $day) {
        if ($prev -and [string]$prev.last_sent_day -ne $day) {         # repair the stamp from the result file
            $prev.last_sent_day = $sentDay; $prev.last_sent_utc = $sentUtc
            Write-Json $status $prev
        }
        exit 0
    }
    if ($local.Hour -lt $FIRST_HOUR) { exit 0 }
    if ($local.Hour -lt $DUE_HOUR) {
        $sp = Read-Json $small
        if (-not ($sp -and [string]$sp.day -eq $day -and $sp.done -eq $true)) { exit 0 }
    }
    if ($prevStarted -and $prevStarted -le $now -and ($now - $prevStarted).TotalHours -lt $RETRY_H) { exit 0 }
}
if ($local.Hour -ge $NO_START_HOUR -or $local.Hour -lt $NO_START_END) {
    if (-not $IfDue) { Write-Output "refused: no start from ${NO_START_HOUR}:00 to 0${NO_START_END}:00 Chicago, the time of the backup"; exit 3 }
    exit 0
}

New-Item -ItemType Directory -Force -Path $logsDir | Out-Null
if (Test-Path -LiteralPath $lock) {
    $held = $false; $other = 'unknown'; $readOk = $false
    try {
        $p2 = ((Get-Content -LiteralPath $lock -First 1 -ErrorAction Stop) -as [string]).Trim() -split ','
        if ($p2.Count -eq 2) {
            $readOk = $true; $other = $p2[0]
            $proc = Get-Process -Id ([int]$p2[0]) -ErrorAction SilentlyContinue
            if ($proc -and $proc.Id -ne $PID -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $p2[1]) { $held = $true }
        }
    } catch { $readOk = $false }
    if (-not $readOk) {                    # a lock that is seconds old is another run writing it, not a stale one
        try {
            $age = ((Get-Date).ToUniversalTime() - (Get-Item -LiteralPath $lock -ErrorAction Stop).LastWriteTimeUtc).TotalSeconds
            if ($age -lt 10) { $held = $true }
        } catch { $held = $true }
    }
    if ($held) {
        if (-not $IfDue) { Write-Output "refused: another run holds $lock (pid $other)"; exit 3 }
        exit 0
    }
}
$me = Get-Process -Id $PID
Set-Content -LiteralPath $lock -Encoding ascii -Value ("{0},{1}" -f $PID, $me.StartTime.ToUniversalTime().Ticks)
if (Test-BackupRuns) {                     # after my own lock is there: see NEVER BESIDE THE BACKUP
    Remove-Item -LiteralPath $lock -Force -ErrorAction SilentlyContinue
    if (-not $IfDue) { Write-Output 'refused: a backup runs'; exit 3 }
    exit 0
}

$stamp = $now.ToString('yyyyMMddTHHmmssZ')
$rec = [ordered]@{ day = $day; started = (Iso $now); ended = $null; pid = $PID; parts = @(); gate = $null; mail = $null
                   last_sent_day = $sentDay; last_sent_utc = $sentUtc; note = $null }
Write-Json $status $rec            # the attempt is on record before anything runs

$env:PYTHONIOENCODING = 'utf-8'
$env:PYTHONDONTWRITEBYTECODE = '1'
# The store after T0, whatever this process inherited. With r2 the health gate would call itself the cloud's and leave
# out every source of this machine (updater/health.py execution_location). The .env file cannot change a value set here.
$env:AQUEDUCT_BACKEND = 'selfhost'
# One number for all parts of this run. The health gate and the mail take a value result with this number only, so a
# check that never started cannot show the result of an earlier try. GITHUB_RUN_ID would go before it (value_check.this_run),
# and an inherited one would give two tries one number.
$env:AQUEDUCT_GATE_RUN = $stamp
Remove-Item Env:GITHUB_RUN_ID -ErrorAction SilentlyContinue

function Invoke-Part([string]$name, [string[]]$pyArgs, [double]$min) {
    # one child with its own limit -> {name, state, rc, minutes, limit_min, log}. state: ok (exit 0), red (exit 1, the
    # check's own "I found something"), unmeasured (any other exit, or a program that python could not run to its end: a
    # traceback, a module that is not there and a syntax error also exit 1), hung (killed)
    $slug = $name -replace '[^a-z]', '_'
    $log = Join-Path $logsDir ("daily_gate_{0}_{1}.log" -f $stamp, $slug)
    $err = $log + '.stderr'
    $limit = if ($LimitMin -gt 0) { $LimitMin } else { $min }
    $r = [ordered]@{ name = $name; state = 'unmeasured'; rc = $null; minutes = 0; limit_min = $limit
                     log = (Split-Path -Leaf $log) }
    $t = [Diagnostics.Stopwatch]::StartNew()
    try {
        $p = Start-Process -FilePath $Python -NoNewWindow -PassThru -WorkingDirectory $root `
            -ArgumentList (@('-B', '-u') + $pyArgs) -RedirectStandardOutput $log -RedirectStandardError $err -ErrorAction Stop
        $null = $p.Handle            # PS 5.1: without a handle read now, ExitCode is $null after WaitForExit
        try { $p.PriorityClass = 'BelowNormal' } catch { }
        if ($p.WaitForExit([int]($limit * 60 * 1000))) {
            $p.WaitForExit()
            $r.rc = $p.ExitCode
            if ($r.rc -eq 0) { $r.state = 'ok' } elseif ($r.rc -eq 1) { $r.state = 'red' }
        } else {
            $r.state = 'hung'
            & taskkill.exe /T /F /PID $p.Id 2>&1 | Out-Null
            $r.rc = if ($p.WaitForExit([int]($KillWaitS * 1000))) { 96 } else { 95 }     # 95 = still alive after the kill
        }
    } catch { $r.rc = 98 }
    $r.minutes = [Math]::Round($t.Elapsed.TotalMinutes, 1)
    try {
        if ((Test-Path -LiteralPath $err) -and (Get-Item -LiteralPath $err).Length -gt 0) {
            $e = Get-Content -LiteralPath $err -ErrorAction Stop
            if ($r.state -eq 'red' -and ($e -match '^Traceback \(most recent call last\)|python[^:]*: (No module named |Error while finding module specification)|^(Syntax|Indentation|Tab)Error: ')) { $r.state = 'unmeasured' }
            Add-Content -LiteralPath $log -Value (@('---- stderr ----') + $e) -ErrorAction Stop
        }
        Remove-Item -LiteralPath $err -Force -ErrorAction SilentlyContinue
    } catch { }                      # a child that survived the kill still holds its files
    return $r
}

$code = 1
try {
    Remove-Item -LiteralPath $result -Force -ErrorAction SilentlyContinue
    $done = @()
    foreach ($part in $PARTS) {
        $done += (Invoke-Part $part.name $part.py $part.min)
        $rec.parts = $done
        Write-Json $status $rec
    }
    $gate = @($done | Where-Object { $_.name -eq 'health gate' })          # by name: it is not the first part
    $rec.gate = if ($gate.Count -eq 1) { $gate[0].state } else { 'missing' }
    Write-Json $partsF ([ordered]@{ day = $day; started = (Iso $now); parts = $done })

    $margs = @('tools\selfhost\daily_mail.py', '--parts', 'logs\daily_gate.parts.json',
               '--result', 'logs\daily_gate.result.json')
    $m = Invoke-Part 'report mail' $margs $MAIL_MIN
    $res = Read-Json $result
    if (-not $res) {
        # No answer from the full report: it hung or crashed. The short mail says which, and names every part.
        $why = if ($m.state -eq 'hung') { 'hung' } else { 'crashed' }
        $rec.note = "the full report $why; the short mail was tried"
        $m = Invoke-Part 'short mail' ($margs + @('--plain', $why)) $PLAIN_MIN
        $res = Read-Json $result
    }
    $rec.mail = if ($res) { [string]$res.path } else { 'no answer' }
    if ($res -and $res.sent -eq $true -and [string]$res.day -eq $day) {
        $rec.last_sent_day = $day; $rec.last_sent_utc = [string]$res.utc
        $code = 0
    }
} catch {
    $rec.note = ("runner error: {0}" -f $_.Exception.Message)
    $code = 98
} finally {
    $rec.ended = if ($NowUtc) { Iso $now } else { Iso (Get-Date).ToUniversalTime() }
    Write-Json $status $rec
    Remove-Item -LiteralPath $lock -Force -ErrorAction SilentlyContinue
}
Get-ChildItem -Path $logsDir -Filter 'daily_gate_*.log*' -File -ErrorAction SilentlyContinue |
    Sort-Object Name -Descending | Select-Object -Skip 240 | Remove-Item -Force -ErrorAction SilentlyContinue
exit $code
