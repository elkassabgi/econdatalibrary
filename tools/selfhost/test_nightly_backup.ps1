# tools/selfhost/run_nightly_backup.ps1 from start to end, in a folder of its own, against a stand-in for python.exe (a
# small C# program that plays backup_restore.py). It starts no Python and reads no data. About 3 minutes; -Part 1 and -Part 2 are its two halves.
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\selfhost\test_nightly_backup.ps1 [-Runner <file>] [-FirstOnly: end at the first wrong one] [-Part 1|2]
param([string] $Runner = (Join-Path $PSScriptRoot 'run_nightly_backup.ps1'), [switch] $FirstOnly, [int] $Part = 0)
$ErrorActionPreference = 'Stop'
$script:bad = 0; $script:n = 0
function Check([string]$what, $got, $want) {
    $script:n++
    if ("$got" -cne "$want") { $script:bad++; Write-Output ('WRONG | ' + $what + ' | got: ' + $got + ' | wanted: ' + $want); if ($FirstOnly) { exit 1 } }
    else { Write-Output ('ok    | ' + $what) }
}
$base = Join-Path ([IO.Path]::GetTempPath()) ('nightly_backup_' + [guid]::NewGuid().ToString('N'))
foreach ($d in 'r\tools\selfhost', 'r\configs', 'r\logs', 'sets') { New-Item -ItemType Directory -Path (Join-Path $base $d) -Force | Out-Null }
$r = Join-Path $base 'r'; $logs = Join-Path $r 'logs'; $sets = Join-Path $base 'sets'; $calls = Join-Path $base 'calls.txt'
$stub = Join-Path $base 'python.exe'
Add-Type -OutputAssembly $stub -OutputType ConsoleApplication -TypeDefinition @'
using System; using System.IO; using System.Threading;
class Stub {
    static int Main(string[] a) {
        string root = Environment.GetEnvironmentVariable("ECON_BACKUP_ROOT"), how = Environment.GetEnvironmentVariable("STUB_HOW");
        File.AppendAllText(Environment.GetEnvironmentVariable("STUB_CALLS"), string.Join(" ", a, 3, a.Length - 3) + "|" + (root != null) + "\r\n");
        if (root == null) return 9;
        Console.WriteLine("a text with a secret place");
        if (how == "hang") Thread.Sleep(600000);
        if (how == "slow") Thread.Sleep(4000);
        int rc = how == "refused" ? 2 : how == "skipped" ? 3 : how == "failed" || how == "notremoved" ? 1 : how == "crash" ? 77 : 0;
        string word = rc == 0 || how == "notremoved" ? "OK" : rc == 3 ? "SKIPPED" : "FAILED";
        if (rc != 2 && rc != 77) File.AppendAllText(Path.Combine(root, "backup_log.jsonl"), "{\"utc\": \"" + Environment.GetEnvironmentVariable("STUB_UTC") +
            "\", \"kind\": \"nightly\", \"live\": true, \"result\": \"" + word + "\"" + (word == "OK" ? ", \"set\": \"set-" + Environment.GetEnvironmentVariable("STUB_UTC").Replace("-", "").Replace(":", "") + "-nightly\", \"bytes\": 123, \"seconds\": 4.5" : ", \"why\": \"X:\\\\secret\"") + "}\n");
        return rc;
    }
}
'@
$env:STUB_CALLS = $calls
. (Join-Path $PSScriptRoot '..\desktop_pass_plan.ps1')          # ConvertTo-PassUtc
Copy-Item $Runner (Join-Path $r 'tools\selfhost\run_nightly_backup.ps1')
Copy-Item (Join-Path $PSScriptRoot '..\desktop_pass_plan.ps1') (Join-Path $r 'tools')
$swapLock = Join-Path $base 'swap.lock'; $flag = Join-Path $base 'flag'
$s = [IO.File]::ReadAllText((Join-Path $PSScriptRoot '..\..\configs\desktop_passes.json')) | ConvertFrom-Json
$s.python = $stub; $s.backup.swap_lock = $swapLock
[IO.File]::WriteAllText((Join-Path $r 'configs\desktop_passes.json'), (ConvertTo-Json $s -Depth 6))
$recFile = Join-Path $logs 'nightly_backup.last.json'; $logFile = Join-Path $sets 'backup_log.jsonl'; $runsFile = Join-Path $sets 'nightly_runs.jsonl'; $outLog = Join-Path $logs 'nightly_backup.out.log'

function Clear-All { Remove-Item (Join-Path $logs '*') -Force -ErrorAction SilentlyContinue; Remove-Item $logFile, $runsFile, $calls, $swapLock -Force -ErrorAction SilentlyContinue }
function Args-Of([string]$at) {
    return @('-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', (Join-Path $r 'tools\selfhost\run_nightly_backup.ps1'),
             '-IfDue', '-FlagPath', $flag, '-Folder', $sets, '-NowUtc', $at)
}
function Tick([string]$at, [string]$how) {
    # the tool writes a time after its start; with $at itself a slow computer makes the line older than the run, and it is not read
    $env:STUB_HOW = $how; $env:STUB_UTC = ConvertFrom-PassUtc (ConvertTo-PassUtc $at).AddMinutes(1)
    $ErrorActionPreference = 'Continue'
    $a = Args-Of $at
    $script:said = (& powershell @a 2>&1 | Out-String).Trim()
    $ErrorActionPreference = 'Stop'
}
function Rec { try { return ([IO.File]::ReadAllText($recFile) | ConvertFrom-Json) } catch { return $null } }
function Say-Rec { $x = Rec; if ($null -eq $x) { return 'none' }; return ('' + $x.night + ' ' + $x.result + ' ' + $x.reason + ' exit=' + $x.exit + ' open=' + ($null -eq $x.ended)) }
function Runs {
    # the lasting lines, each as: set night result reason beside
    if (-not (Test-Path $runsFile)) { return 'none' }
    return (@([IO.File]::ReadAllLines($runsFile) | ForEach-Object { try { $x = $_ | ConvertFrom-Json; '' + $x.set + ' ' + $x.night + ' ' + $x.result + ' ' + $x.reason + ' ' + $x.beside_gate } catch { 'torn' } }) -join '; ')
}
function Starts { if (Test-Path $calls) { return @([IO.File]::ReadAllLines($calls)).Count }; return 0 }
# winter: 23:30 Chicago of the 28th is 05:30Z of the 29th
$T2330 = '2026-12-29T05:30:30Z'; $T0050 = '2026-12-29T06:50:00Z'; $T0125 = '2026-12-29T07:25:00Z'

try {
  if ($Part -ne 2) {
    Clear-All; Tick $T2330 'ok'
    Check 'before T0 nothing'                                ((Say-Rec) + ' ' + (Starts)) 'none 0'
    [IO.File]::WriteAllText($flag, 'x')
    Tick '2026-12-29T05:20:00Z' 'ok'
    Check 'before 23:30 nothing'                             ((Say-Rec) + ' ' + (Starts)) 'none 0'
    Tick $T0125 'ok'
    Check 'after 01:20 nothing'                              ((Say-Rec) + ' ' + (Starts)) 'none 0'
    Tick $T2330 'ok'
    Check 'a normal night'                                   ((Say-Rec) + ' ' + (Starts) + ' [' + $said + ']') '2026-12-28 OK good exit=0 open=False 1 []'
    Check 'a normal night: its lasting line'                 (Runs) 'set-20261229T053130Z-nightly 2026-12-28 OK good no'
    Check 'the command line and the folder'                  ([IO.File]::ReadAllText($calls).Trim()) 'backup --live --kind nightly --end-by 01:50|True'
    Check 'size, minutes, last good'                         ('' + (Rec).bytes + ' ' + (Rec).seconds + ' ' + ("$((Rec).last_good_utc)" -eq "$((Rec).ended)")) '123 4.5 True'
    Tick $T0050 'ok'
    Check 'one time each night, also after midnight'         (Starts) '1'
    Tick '2026-12-30T05:31:00Z' 'failed'
    Check 'the next night: it failed, the last good stays'   ((Say-Rec) + ' ' + (Starts) + ' ' + ("$((Rec).last_good_utc)" -ne '' -and "$((Rec).last_good_utc)" -ne "$((Rec).ended)")) '2026-12-29 FAILED tool_failed exit=1 open=False 2 True'
    Check 'no word of the tool and no folder in the record'  ([IO.File]::ReadAllText($recFile) -match 'secret|sets|\\|/') 'False'
    foreach ($c in @(@('refused', 'REFUSED tool_refused exit=2'), @('skipped', 'SKIPPED tool_skipped exit=3'), @('crash', 'FAILED tool_crashed exit=77'), @('notremoved', 'FAILED old_sets_not_removed exit=1'))) {
        Clear-All; Tick $T0050 $c[0]
        Check ('the tool: ' + $c[0])                         (Say-Rec) ('2026-12-28 ' + $c[1] + ' open=False')
        Tick '2026-12-29T07:00:00Z' 'ok'
        Check ('no second try after: ' + $c[0])              (Starts) '1'
        Check ('one lasting line, with the set or none: ' + $c[0]) ((Runs) -creplace '^set-\d{8}T\d{6}Z-nightly ', 'SET ') ($(if ($c[1] -like '*old_sets_not_removed*') { 'SET ' } else { ' ' }) + '2026-12-28 ' + ($c[1] -creplace ' exit=.*$', '') + ' no')
    }
    Check 'the good set of old_sets_not_removed counts'      ("$((Rec).last_good_utc)" -ne '') 'True'

    # never beside a pass or a swap; a lock file that nobody holds proves nothing
    Clear-All
    $me = Get-Process -Id $PID
    [IO.File]::WriteAllText((Join-Path $logs 'local_heavy.lock'), ('' + $PID + ',' + $me.StartTime.ToUniversalTime().Ticks))
    Tick $T2330 'ok'
    Check 'a pass runs: no start, said'                      ((Say-Rec) + ' ' + (Starts) + ' [' + (Rec).started + ']') '2026-12-28 SKIPPED busy exit= open=False 0 []'
    [IO.File]::WriteAllText((Join-Path $logs 'local_heavy.lock'), ('' + $PID + ',1'))
    [IO.File]::WriteAllText($swapLock, '')
    $fs = [IO.File]::Open($swapLock, 'Open', 'ReadWrite', 'ReadWrite'); $fs.Lock(0, 1)
    Tick $T0050 'ok'
    Check 'the pass is over, a swap runs: no start'          ((Say-Rec) + ' ' + (Starts)) '2026-12-28 SKIPPED busy exit= open=False 0'
    $fs.Unlock(0, 1); $fs.Dispose()
    Tick '2026-12-29T07:15:00Z' 'ok'
    Check 'both files are there, nobody holds them: start'   ((Say-Rec) + ' ' + (Starts)) '2026-12-28 OK good exit=0 open=False 1'

    # a person started the tool before 23:30 and it still works (review R1): no second start, no SKIPPED line for the swap
    Clear-All; $handLock = Join-Path $sets 'backup.lock'
    $fs = [IO.File]::Open($handLock, 'OpenOrCreate', 'ReadWrite', 'ReadWrite'); $fs.Lock(0, 1)
    Tick $T2330 'ok'
    Check 'a backup by hand still works: no start'           ((Say-Rec) + ' ' + (Starts) + ' ' + (Test-Path $logFile)) '2026-12-28 SKIPPED busy exit= open=False 0 False'
    $fs.Unlock(0, 1); $fs.Dispose()
    Tick $T0050 'ok'
    Check 'it ended without a line, its lock file stays: start' ((Say-Rec) + ' ' + (Starts)) '2026-12-28 OK good exit=0 open=False 1'

    # the value check of the daily gate runs: wait, and from 00:00 on make the backup beside it, loudly
    Clear-All; $gate = Join-Path $logs 'daily_gate.lock'; $runMark = Join-Path $logs 'nightly_backup.run'
    $alive = '' + $PID + ',' + $me.StartTime.ToUniversalTime().Ticks
    $gateStatus = Join-Path $logs 'daily_gate.last.json'
    function Gate-Says([string]$id, [string]$ended, [string]$parts) { [IO.File]::WriteAllText($gateStatus, '{"day": "2026-12-28", "pid": ' + $id + ', "ended": ' + $ended + ', "parts": [' + $parts + ']}') }
    $over = '{"name": "value check", "state": "ok", "rc": 0}'
    [IO.File]::WriteAllText($gate, $alive); Gate-Says $PID 'null' ''
    foreach ($at in $T2330, '2026-12-29T05:59:00Z') {
        Tick $at 'ok'
        Check ('the value check runs, at ' + $at + ': it waits')    ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate + ' ' + (Test-Path $runMark) + ' ' + (Test-Path $outLog)) '2026-12-28 SKIPPED gate_runs exit= open=False 0 False False False'
    }
    Tick '2026-12-29T06:00:30Z' 'ok'
    Check 'the limit: the backup is made, the record says it' ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate) '2026-12-28 OK good exit=0 open=False 1 True'
    Check 'the limit: one loud line in the log'              (@([IO.File]::ReadAllLines($outLog) | Where-Object { $_ -like 'ATTENTION*value check*still runs*' }).Count) '1'
    Tick '2026-12-30T05:31:00Z' 'ok'
    Check 'the next night the gate still runs: it waits, the old word is gone' ((Say-Rec) + ' ' + (Rec).beside_gate) '2026-12-29 SKIPPED gate_runs exit= open=False False'
    Remove-Item $gate
    Tick '2026-12-30T05:36:00Z' 'ok'
    Check 'the lasting line of the night before is still there' (Runs) 'set-20261229T060130Z-nightly 2026-12-28 OK good yes; set-20261230T053700Z-nightly 2026-12-29 OK good no'
    Check 'the gate ended: the next tick starts, nothing loud' ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate) '2026-12-29 OK good exit=0 open=False 2 False'
    # the value check is over and a later part hangs: no wait. What does not prove that it is over: a wait
    foreach ($c in @(@('a later part of the gate hangs: no wait', $PID, 'null', $over, 'OK good exit=0', 1),
                     @('the value check was killed and is gone: no wait', $PID, 'null', '{"name": "value check", "state": "hung", "rc": 96}', 'OK good exit=0', 1),
                     @('the value check lives on after the kill', $PID, 'null', '{"name": "value check", "state": "hung", "rc": 95}', 'SKIPPED gate_runs exit=', 0),
                     @('the status is of another run', 1, 'null', $over, 'SKIPPED gate_runs exit=', 0),
                     @('the status is of a run that ended', $PID, '"2026-12-28T20:10:00Z"', $over, 'SKIPPED gate_runs exit=', 0),
                     @('only another part is over', $PID, 'null', '{"name": "health gate", "state": "ok", "rc": 0}', 'SKIPPED gate_runs exit=', 0))) {
        Clear-All; [IO.File]::WriteAllText($gate, $alive); Gate-Says $c[1] $c[2] $c[3]
        Tick $T2330 'ok'
        Check $c[0]                                          ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate) ('2026-12-28 ' + $c[4] + ' open=False ' + $c[5] + ' False')
    }
    Clear-All; [IO.File]::WriteAllText($gate, ('' + $PID + ',1'))
    Tick $T2330 'ok'
    Check 'the lock of a gate that is gone: start'           ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate) '2026-12-28 OK good exit=0 open=False 1 False'
    Clear-All; [IO.File]::WriteAllText($gate, '')
    Tick $T2330 'ok'
    Check 'an empty lock, seconds old: it waits'             (Say-Rec) '2026-12-28 SKIPPED gate_runs exit= open=False'
    [IO.File]::SetLastWriteTimeUtc($gate, [DateTime]::UtcNow.AddMinutes(-2))
    Tick '2026-12-29T05:36:00Z' 'ok'
    Check 'an empty lock, minutes old: start'                ((Say-Rec) + ' ' + (Starts)) '2026-12-28 OK good exit=0 open=False 1'
    # what the gate reads: the mark of the script and the mark of the tool are there while the backup runs, and gone after it
    Clear-All; $env:STUB_HOW = 'slow'; $env:STUB_UTC = $T2330
    $one = Start-Process powershell -ArgumentList (Args-Of $T2330) -PassThru -WindowStyle Hidden
    $null = $one.Handle; $want = '' + $one.Id + ',' + $one.StartTime.ToUniversalTime().Ticks; $toolMark = Join-Path $logs 'nightly_backup.pid'
    for ($i = 0; $i -lt 300 -and -not ((Test-Path $calls) -and (Test-Path $toolMark)) -and -not $one.HasExited; $i++) { Start-Sleep -Milliseconds 100 }
    $seen = 'none'; try { $seen = [IO.File]::ReadAllText($runMark) } catch { }
    Check 'the mark while it runs: id and start time'        ('' + ($seen -eq $want) + ' ' + (Test-Path $toolMark)) 'True True'
    $one.WaitForExit()
    Check 'no mark is left'                                  ('' + (Test-Path $runMark) + ' ' + (Test-Path $toolMark) + ' ' + (Say-Rec)) 'False False 2026-12-28 OK good exit=0 open=False'
  }
  if ($Part -ne 1) {
    [IO.File]::WriteAllText($flag, 'x')
    # by hand in this night: taken over, not made again; the line of the night before does not count
    Clear-All
    [IO.File]::WriteAllText($logFile, '{"utc": "2026-12-29T05:05:00+00:00", "kind": "nightly", "live": true, "result": "OK", "set": "set-20261229T050500Z-nightly", "bytes": 9, "seconds": 1}' + "`n")
    Tick $T2330 'ok'
    Check 'made by hand at 23:05: no second one'             ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).bytes) '2026-12-28 OK by_hand exit=0 open=False 0 9'
    Check 'made by hand: beside the gate is not known'       (Runs) 'set-20261229T050500Z-nightly 2026-12-28 OK by_hand unknown'
    Clear-All
    [IO.File]::WriteAllText($logFile, '{"utc": "2026-12-28T05:40:00+00:00", "kind": "nightly", "live": true, "result": "OK"}' + "`n" + '{"utc": "2026-12-29T05:31:00+00:00", "kind": "pinned", "live": true, "result": "OK"}' + "`n")
    Tick $T0050 'ok'
    Check 'the line of last night and a pinned set do not count' (Starts) '1'

    # cut by a power failure: again in the same night, and said when there is no time left
    foreach ($c in @(@($T0050, 'OK good exit=0', 1), @($T0125, 'ENDED cut exit=', 0))) {
        Clear-All
        [IO.File]::WriteAllText($recFile, '{"night": "2026-12-28", "started": "2026-12-29T05:31:00Z", "ended": null, "exit": null, "result": null, "last_good_utc": "2026-12-28T06:00:00Z", "reason": null}')
        [IO.File]::WriteAllText((Join-Path $logs 'nightly_backup.pid'), ('' + $PID + ',1'))
        Tick $c[0] 'ok'
        Check ('cut, next look at ' + $c[0])                 ((Say-Rec) + ' ' + (Starts)) ('2026-12-28 ' + $c[1] + ' open=False ' + $c[2])
    }
    # cut after the tool had ended, beside the gate, looked at when no time is left: the set gets its line, not the later set by hand
    Clear-All
    [IO.File]::WriteAllText($recFile, '{"night": "2026-12-28", "started": "2026-12-29T06:01:00Z", "ended": null, "exit": null, "result": null, "last_good_utc": null, "reason": null, "beside_gate": true}')
    [IO.File]::WriteAllText((Join-Path $logs 'nightly_backup.pid'), ('' + $PID + ',1'))
    [IO.File]::WriteAllText($logFile, (@('2026-12-29T06:01:02', '2026-12-29T06:40:00' | ForEach-Object { '{"utc": "' + $_ + '+00:00", "kind": "nightly", "live": true, "result": "OK", "set": "set-' + ($_ -replace '[-:]', '') + 'Z-nightly"}' + "`n" }) -join ''))
    [IO.File]::WriteAllText($runsFile, '{"set": "se')
    Tick $T0125 'ok'
    Check 'cut beside the gate: the line, after a torn one'  (Runs) 'torn; set-20261229T060102Z-nightly 2026-12-28 ENDED cut yes'
    # a start time that cannot be read: the runner goes on, and makes the backup
    Clear-All
    [IO.File]::WriteAllText($recFile, '{"night": "2026-12-28", "started": "soon", "ended": null, "last_good_utc": null, "reason": null}')
    Tick $T0050 'ok'
    Check 'a start time that cannot be read: it goes on'     ((Say-Rec) + ' ' + (Starts)) '2026-12-28 OK good exit=0 open=False 1'
    # the lasting file is held: the backup and its record are good, and the log says it
    Clear-All; $held = [IO.File]::Open($runsFile, [IO.FileMode]::Create, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
    try { Tick $T2330 'ok' } finally { $held.Dispose() }
    Check 'the lasting file is held: said, the record is good' ((Say-Rec) + ' ' + @([IO.File]::ReadAllLines($outLog) | Where-Object { $_ -like 'ATTENTION*not in nightly_runs.jsonl*was: no' }).Count + ' ' + (Rec).runs_line) '2026-12-28 OK good exit=0 open=False 1 False'
    Tick '2026-12-30T05:31:00Z' 'ok'
    Check 'the next night the line is written: the word is gone' ((Say-Rec) + ' ' + (Rec).runs_line) '2026-12-29 OK good exit=0 open=False True'
    # the log is held too, and the gate still runs at the limit: the backup is made and its record is closed
    Clear-All; [IO.File]::WriteAllText((Join-Path $logs 'daily_gate.lock'), ('' + $PID + ',' + (Get-Process -Id $PID).StartTime.ToUniversalTime().Ticks))
    $held = @($runsFile, $outLog | ForEach-Object { [IO.File]::Open($_, [IO.FileMode]::Create, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None) })
    try { Tick $T0050 'ok' } finally { $held | ForEach-Object { $_.Dispose() } }
    Check 'the log is held too: the record is good and closed' ((Say-Rec) + ' ' + (Starts) + ' ' + (Rec).beside_gate + ' ' + (Rec).runs_line) '2026-12-28 OK good exit=0 open=False 1 True False'

    # two starts at the same minute: one run
    Clear-All; $env:STUB_HOW = 'slow'; $env:STUB_UTC = $T2330
    $two = @(1..2 | ForEach-Object { Start-Process powershell -ArgumentList (Args-Of $T2330) -PassThru -WindowStyle Hidden })
    $two | ForEach-Object { $_.WaitForExit() }
    Check 'two starts at the same minute: one run, one line' ('' + (Starts) + ' ' + @([IO.File]::ReadAllLines($logFile)).Count + ' ' + (Say-Rec)) '1 1 2026-12-28 OK good exit=0 open=False'

    # the end at 02:00. A test cannot wait from 01:20, so its copy of the settings has a later last_start
    Clear-All
    $s.backup.last_start = '02:00'
    [IO.File]::WriteAllText((Join-Path $r 'configs\desktop_passes.json'), (ConvertTo-Json $s -Depth 6))
    Tick '2026-12-29T07:59:45Z' 'hang'
    $left = @(Get-Process python -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $stub }).Count
    $late = ((ConvertTo-PassUtc (Rec).ended) - (ConvertTo-PassUtc '2026-12-29T08:00:00Z')).TotalSeconds
    Check 'ended from outside at 02:00, no process is left'  ((Say-Rec) + ' ' + $left + ' ' + ($late -ge 0 -and $late -lt 45)) '2026-12-28 ENDED time_limit exit= open=False 0 True'
    Check 'ended at 02:00: a line without a set'             (Runs) ' 2026-12-28 ENDED time_limit no'

    # a stop by a person
    Clear-All; [IO.File]::WriteAllText((Join-Path $logs 'nightly_backup.STOP'), 'x')
    Tick $T2330 'ok'
    Check 'STOP holds it'                                    ((Say-Rec) + ' ' + (Starts)) 'none 0'
    # summer time: 23:30 Chicago is 04:30Z
    Clear-All; Tick '2027-07-02T04:25:00Z' 'ok'
    Check 'summer: 23:25 is too early'                       (Starts) '0'
    Tick '2027-07-02T04:31:00Z' 'ok'
    Check 'summer: 23:31 is the night of the 1st'            ((Rec).night + ' ' + (Starts)) '2027-07-01 1'
  }
} finally {
    Get-Process python -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $stub } | Stop-Process -Force
    Start-Sleep -Milliseconds 300
    Remove-Item -Recurse -Force $base -ErrorAction SilentlyContinue
}
Write-Output ("" + ($script:n - $script:bad) + " of " + $script:n + " as wanted")
if ($script:bad) { exit 1 }
exit 0
