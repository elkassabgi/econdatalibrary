# The real tools/run_local_heavy.ps1 AFTER T0, run from start to end in a folder of its own, against a stand-in for
# python.exe (a small C# program: it answers the T0 question, the lister and the probe, and plays the updater).
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\test_launcher_passes.ps1 [-Launcher <file>] [-Functions <file>] [-Case <name>]
#
# Windows PowerShell 5.1 only (the C# compiler of Add-Type). It starts no Python, reads no data and stops only the
# stand-in that it started. The hour of the day is chosen by the time zone in the copied settings, not by the clock.
#
# ONLY A RUN WITH ITS CLOSING LINE ("n of m as wanted") COUNTS. The launcher starts the updater below normal priority, so on a
# busy computer the stand-in can wait for a processor; a time limit that ends the test then prints a WRONG that is no fault.
param([string] $Launcher = (Join-Path $PSScriptRoot 'run_local_heavy.ps1'), [string] $Case = '',
      [string] $Functions = (Join-Path $PSScriptRoot 'desktop_pass_plan.ps1'))
$ErrorActionPreference = 'Stop'
$script:bad = 0; $script:n = 0
function Check([string]$what, $got, $want) {
    $script:n++
    if ("$got" -cne "$want") { $script:bad++; Write-Output ('WRONG | ' + $what + ' | got: ' + $got + ' | wanted: ' + $want) }
    else { Write-Output ('ok    | ' + $what) }
}
$base = Join-Path ([IO.Path]::GetTempPath()) ('launcher_passes_' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $base | Out-Null
$stub = Join-Path $base 'python.exe'
Add-Type -OutputAssembly $stub -OutputType ConsoleApplication -TypeDefinition @'
using System; using System.IO; using System.Linq; using System.Threading; using System.Collections.Generic;
class Stub {
    static string E(string n) { return Environment.GetEnvironmentVariable(n) ?? ""; }
    static string Q(IEnumerable<string> a) { return "[" + string.Join(",", a.Select(x => "\"" + x + "\"")) + "]"; }
    // STUB_HOLD = "<when>|<pattern in logs>|<None or Read>|<seconds>": a program of its own that keeps a file open
    static void Hold(string when) {
        string[] h = E("STUB_HOLD").Split('|');
        if (h.Length != 4 || h[0] != when) return;
        string f = Directory.GetFiles("logs", h[1]).Where(x => !x.Contains("updater")).OrderBy(x => x).Last();
        var i = new System.Diagnostics.ProcessStartInfo(System.Reflection.Assembly.GetExecutingAssembly().Location, "hold \"" + Path.GetFullPath(f) + "\" " + h[2] + " " + h[3]);
        i.UseShellExecute = true; i.WindowStyle = System.Diagnostics.ProcessWindowStyle.Hidden;
        System.Diagnostics.Process.Start(i);
        for (int k = 0; k < 100 && !File.Exists(f + ".held"); k++) Thread.Sleep(50);
        File.AppendAllText(E("STUB_LOG"), "HELD " + File.Exists(f + ".held") + "\r\n");
    }
    // STUB_STUCK names one program: it gives no answer for 45 s, and it has started another one that keeps its output open
    static void Stuck(string name) {
        if (E("STUB_STUCK") != name) return;
        var i = new System.Diagnostics.ProcessStartInfo(System.Reflection.Assembly.GetExecutingAssembly().Location, "sleep 45");
        i.UseShellExecute = false; System.Diagnostics.Process.Start(i);
        Thread.Sleep(45000);
    }
    static int Main(string[] a) {
        if (E("STUB_CODE") != "") return int.Parse(E("STUB_CODE"));
        string all = string.Join(" ", a);
        if (a[0] == "sleep") { Thread.Sleep(int.Parse(a[1]) * 1000); File.AppendAllText(E("STUB_LOG"), "SLEPT TO ITS END\r\n"); return 0; }
        if (a[0] == "hold") {
            using (new FileStream(a[1], FileMode.Open, FileAccess.Read, (FileShare)Enum.Parse(typeof(FileShare), a[2]))) {
                File.WriteAllText(a[1] + ".held", ""); Thread.Sleep(int.Parse(a[3]) * 1000);
            }
            File.Delete(a[1] + ".held"); return 0;
        }
        if (all.Contains("publish_local_crawl")) {
            File.AppendAllText(E("STUB_LOG"), "PUBLISH " + all + "\r\n");
            if (E("STUB_PUB") == "runs") { Thread.Sleep(40000); File.AppendAllText(E("STUB_LOG"), "SLEPT TO ITS END\r\n"); return 0; }
            return int.Parse("0" + E("STUB_PUB"));
        }
        if (all.Contains("cutover")) { Console.WriteLine(E("STUB_CUT")); return 0; }
        File.AppendAllText(E("STUB_LOG"), Path.GetFileName(all.Contains("updater.run") ? "UPDATER" : a[0]) + " " + all + " |over=" + E("AQUEDUCT_BUDGET_MIN_OVERRIDE") +
            "|run=" + E("AQUEDUCT_RUN_BUDGET_MIN") + "|backend=" + E("AQUEDUCT_BACKEND") + "\r\n");
        if (all.Contains("_list_local_sources")) {
            Hold("lister"); Stuck("lister");
            string p = a.Contains("--pass") ? a[Array.IndexOf(a, "--pass") + 1] : "";
            Console.WriteLine(p == "small" ? "aa,bb,cc" : p == "second" ? "aa,bb" : p == "big" ? "xx,yy" : p == "any" ? "aa,zz" : "pre");
            return 0;
        }
        if (all.Contains("--snapshot")) Stuck("snapshot");
        if (all.Contains("--diff")) { Hold("diff"); Stuck("diff"); }
        if (all.Contains("record_killed_unit")) Stuck("recorder");
        if (all.Contains("unit_progress_probe")) { Console.WriteLine(all.Contains("--diff") ? E("STUB_ADV") : "3"); return 0; }
        if (!all.Contains("updater.run")) return 0;
        string how = E("STUB_RUN");
        if (how == "refused") return 1;
        var src = new List<string>();
        for (int i = 0; i < a.Length - 1; i++) if (a[i] == "--source") src.Add(a[i + 1]);
        int k = Array.IndexOf(a, "--desktop-pass"), d = Array.IndexOf(a, "--pass-day");
        bool stops = how == "hang" || how == "crash", held = how == "held";
        var tried = held ? src.Take(1).ToList() : stops ? src.TakeWhile(s => s != "bb").Concat(new[] { "bb" }).ToList() : src;
        if (k > 0) File.WriteAllText(Path.Combine("logs", "desktop_pass_units.json"), "{\"since\":\"" + a[d + 1] + "\",\"daily\":[\"aa\"],\"days\":{\"" + a[d + 1] +
            "\":{\"" + a[k + 1] + "\":{\"due\":" + Q(src) + ",\"attempted\":" + Q(tried) + ",\"complete\":" + (stops ? "false" : "true") + ",\"held\":" + (held ? "true" : "false") + ",\"written\":\"" + DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ") + "\"}}}}");
        foreach (string s in tried) {
            Console.WriteLine("[orchestrator] >>> " + s + "/_all (strategy=full, cadence=daily)"); Console.Out.Flush();
            if (s == "bb" && how == "hang") { File.WriteAllText(Path.Combine("logs", "HANGS"), ""); Thread.Sleep(int.Parse("0" + E("STUB_HANG")) * 1000); File.AppendAllText(E("STUB_LOG"), "SLEPT TO ITS END\r\n"); }
            if (s == "bb" && how == "crash") return 3;
            Console.WriteLine("[orchestrator] <<< " + s + "/_all took 1s"); Console.Out.Flush();
        }
        return 0;
    }
}
'@

function New-Place([string]$name, [int]$hour, [string]$more) {
    # a copy of the launcher with its settings; the time zone is one where it is $hour o'clock now
    $r = Join-Path $base $name
    foreach ($d in 'tools', 'configs', 'logs', 'core') { New-Item -ItemType Directory -Path (Join-Path $r $d) -Force | Out-Null }
    foreach ($f in 'cadence_decision.ps1', 'pass_priority.ps1') { Copy-Item (Join-Path $PSScriptRoot $f) (Join-Path $r 'tools') }
    $l = [IO.File]::ReadAllText($Launcher)
    if ($more -match 'hang') {
        # THE ORDER OF EVENTS, NOT THE CLOCK, decides about the hung unit, with the real limit: when the stand-in has said that it
        # hangs (it has opened bb), each look comes 10 h after the one before it. The first look reads the step, the second finds
        # none. How long the computer needs for a look or for a start does not matter. (Until 2026-12-24 the limit was 18 s of
        # wall time from the start of the updater; beside 10 other tests that stopped an updater that did not hang.)
        $a = '$passNow = [DateTime]::UtcNow'
        if (($l -split [regex]::Escape($a)).Count -ne 2) { throw ('not found once: ' + $a) }
        $l = $l.Replace($a, "if (Test-Path (Join-Path `$logDir 'HANGS')) { `$testLooks++ }; `$passNow = [DateTime]::UtcNow.AddHours(10 * [int]`$testLooks)")
    }
    if ($more -match 'nokill|noend') {
        # taskkill does nothing
        $a = 'Invoke-PassChild -LimitSec 20 -File taskkill /PID $proc.Id /T /F 2>&1'
        if (($l -split [regex]::Escape($a)).Count -ne 2) { throw ('not found once: ' + $a) }
        $l = $l.Replace($a, '$null')
    }
    if ($more -eq 'nocode') {
        # an updater that has ended before its handle is read
        $a = '    $null = $proc.Handle'
        if (($l -split [regex]::Escape($a)).Count -ne 2) { throw ('not found once: ' + $a) }
        $l = $l.Replace($a, '    while (Get-Process -Id $proc.Id -ErrorAction SilentlyContinue) { Start-Sleep -Milliseconds 50 }')
    }
    if ($more -match 'stuck') { $l = $l -replace '-LimitSec (120|300|60) ', '-LimitSec 4 ' }        # the real limits are too long for a test
    [IO.File]::WriteAllText((Join-Path $r 'tools\run_local_heavy.ps1'), $l, (New-Object Text.UTF8Encoding($true)))
    # too long for a test: 15 min before an end no pass starts
    $p = [IO.File]::ReadAllText($Functions)
    if (($p -split [regex]::Escape('$MinMinutes = 15')).Count -ne 2) { throw 'not found once: $MinMinutes = 15' }
    $p = $p.Replace('$MinMinutes = 15', '$MinMinutes = 0')
    if ($more -match 'noend') {
        # and the updater cannot be ended at all
        $a = 'try { $Process.Kill() } catch { }'
        if (($p -split [regex]::Escape($a)).Count -ne 2) { throw ('not found once: ' + $a) }
        $p = $p.Replace($a, '')
    }
    [IO.File]::WriteAllText((Join-Path $r 'tools\desktop_pass_plan.ps1'), $p)
    $now = [DateTime]::UtcNow
    $zone = @([TimeZoneInfo]::GetSystemTimeZones() | Where-Object { $l = [TimeZoneInfo]::ConvertTimeFromUtc($now, $_); $l.Hour -eq $hour -and $l.Minute -lt 57 })[0]
    if ($null -eq $zone) { $zone = @([TimeZoneInfo]::GetSystemTimeZones() | Where-Object { [TimeZoneInfo]::ConvertTimeFromUtc($now, $_).Hour -eq $hour })[0] }
    $s = [IO.File]::ReadAllText((Join-Path $PSScriptRoot '..\configs\desktop_passes.json')) | ConvertFrom-Json
    $s.timezone = $zone.Id; $s.python = $stub
    foreach ($k in 'small', 'second', 'big') { $s.memory.min_free_to_start.$k = 1 }
    if ($more -eq 'short') { $s.small.end = [TimeZoneInfo]::ConvertTimeFromUtc($now, $zone).AddMinutes(1.6).ToString('HH:mm') }
    if ($more -eq 'memory') { $s.memory.min_free_to_start.small = 4096 }
    [IO.File]::WriteAllText((Join-Path $r 'configs\desktop_passes.json'), (ConvertTo-Json $s -Depth 6))
    $script:day = [TimeZoneInfo]::ConvertTimeFromUtc($now, $zone).ToString('yyyy-MM-dd')
    [IO.File]::WriteAllText((Join-Path $r 'calls.txt'), '')
    return $r
}
function Invoke-Launcher([string]$r, [string]$run, [string]$adv, [string[]]$more) {
    $env:STUB_CUT = '1'; $env:STUB_RUN = $run; $env:STUB_ADV = $adv; $env:STUB_LOG = (Join-Path $r 'calls.txt')
    if ($run -eq 'before T0') { $env:STUB_CUT = '0' }
    [IO.File]::WriteAllText($env:STUB_LOG, '')
    if (-not $env:STUB_HANG) { $env:STUB_HANG = '300' }
    $env:AQUEDUCT_BUDGET_MIN_OVERRIDE = $null; $env:AQUEDUCT_RUN_BUDGET_MIN = $null
    $ErrorActionPreference = 'Continue'
    $script:out = (& powershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File (Join-Path $r 'tools\run_local_heavy.ps1') @more 2>&1 | Out-String)
    $script:rc = $LASTEXITCODE
    $script:upd = @([IO.File]::ReadAllLines($env:STUB_LOG) | Where-Object { $_ -match '^UPDATER' })
    $script:calls = [IO.File]::ReadAllText($env:STUB_LOG)
}
function Wait-Free([string]$r) {
    # the program that holds a file (STUB_HOLD) can live longer than the launcher
    for ($i = 0; $i -lt 100 -and @(Get-ChildItem (Join-Path $r 'logs\*.held')).Count; $i++) { Start-Sleep -Milliseconds 200 }
}
# A program that was left behind keeps the output of this call open, so the call comes back when it has ended: then its line is there.
function Left { return @(Get-Process python -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $stub }).Count + [regex]::Matches($calls, 'SLEPT').Count }
function Rec([string]$r, [string]$pass) {
    $f = Join-Path $r ('logs\desktop_pass_' + $pass + '.last.json')
    if (-not (Test-Path $f)) { return $null }
    return ([IO.File]::ReadAllText($f) | ConvertFrom-Json)
}
function Say-Rec($x) { if ($null -eq $x) { return 'none' }; return ('' + $x.day + ' done=' + $x.done + ' end=' + $x.end + ' good=' + $x.good + ' stopped=' + (@($x.stopped) -join ',') + ' starts=' + $x.starts) }

try {
if (-not $Case -or $Case -eq 'day') {
    # a full day: the small pass, then the big one behind the swap, then silence
    $r = New-Place 'day' 8
    Invoke-Launcher $r 'ok' '2' @()
    Check 'the small pass runs'                         $rc '0'
    Check 'its record'                                  (Say-Rec (Rec $r 'small')) ($day + ' done=True end=done good=True stopped= starts=1')
    Check 'the lister is asked for the small pass'      ($calls -match '_list_local_sources.py --pass small ') 'True'
    Check 'the updater gets the pass and the day'       ($upd[0] -match ('--source aa --source bb --source cc --scheduled --desktop-pass small --pass-day ' + $day + ' \|')) 'True'
    Check 'no 6 h budget in the small pass'             ($upd[0] -match '\|over=\|') 'True'
    Check 'the run budget ends 10 min before 14:00'     ([int]([regex]::Match($upd[0], '\|run=(\d+)').Groups[1].Value) -le 350 -and [int]([regex]::Match($upd[0], '\|run=(\d+)').Groups[1].Value) -ge 290) 'True'
    Check 'the self-hosted store'                       ($upd[0] -match 'backend=selfhost') 'True'
    Check 'the lock is given back'                      (Test-Path (Join-Path $r 'logs\local_heavy.lock')) 'False'
    Invoke-Launcher $r 'ok' '2' @()
    Check 'the big pass waits for the catalogue swap'   ('' + $rc + ' ' + ($out -match 'the big pass waits') + ' ' + $upd.Count) '0 True 0'
    Invoke-Launcher $r 'ok' '2' @('-IfDue')
    Check 'the next tick is silent'                     ('' + $rc + ' [' + $out.Trim() + '] [' + $calls + ']') '0 [] []'
    [IO.File]::WriteAllText((Join-Path $r 'logs\catalogue_swap.HOLD'), 'x')
    Invoke-Launcher $r 'ok' '0' @()
    Check 'with HOLD the big pass runs'                 ($upd[0] -match '--source xx --source yy --scheduled --desktop-pass big ') 'True'
    Check 'the big pass keeps the 6 h of a source'      ($upd[0] -match '\|over=360\|') 'True'
    Check 'it advanced nothing: done, not good'         (Say-Rec (Rec $r 'big')) ($day + ' done=True end=done good=False stopped= starts=1')
    Check 'the small record stays'                      (Say-Rec (Rec $r 'small')) ($day + ' done=True end=done good=True stopped= starts=1')
    Invoke-Launcher $r 'ok' '2' @()
    Check 'nothing more is due'                         ('' + $rc + ' ' + ($out -match 'no pass is due before') + ' ' + $upd.Count) '0 True 0'
    Invoke-Launcher $r 'ok' '2' @('-IfDue')
    Check 'and the ticks are silent'                    ('' + $rc + ' [' + $out.Trim() + '] [' + $calls + ']') '0 [] []'
    Invoke-Launcher $r 'ok' '2' @('-Only', 'zz')
    Check 'a manual run takes any source'               ('' + ($calls -match '--pass any ') + ' ' + ($upd[0] -match 'updater.run --source zz \|') + ' ' + (Rec $r 'small').starts) 'True True 1'
    Invoke-Launcher $r 'before T0' '2' @('-WhatIf')
    Check 'before T0 the lister gets no argument'       ('' + $rc + ' ' + ($calls -match '_list_local_sources.py \|') + ' ' + ($out -match 'process 1 source\(s\): pre')) '0 True True'
}
if (-not $Case -or $Case -eq 'hang') {
    # C6: one source hangs; it is stopped and written down, and the next start goes on without it
    $r = New-Place 'hang' 8 'hang'
    Invoke-Launcher $r 'hang' '1' @()
    Check 'the hung unit is stopped'                    ('' + ($out -match 'STOPPING THE UPDATER in unit bb') + ' ' + $rc) 'True 124'
    Check 'the kill is recorded in the state'           ($calls -match 'record_killed_unit.py') 'True'
    Check 'its record: not done, the source is out'     (Say-Rec (Rec $r 'small')) ($day + ' done=False end=failed good=True stopped=bb starts=1')
    Check 'no stand-in is left'                         (@(Get-Process python -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $stub }).Count) '0'
    Remove-Item (Join-Path $r 'logs\HANGS')
    Invoke-Launcher $r 'ok' '1' @()
    Check 'the new process has the others'              ($upd[0] -match 'updater.run --source aa --source cc --scheduled') 'True'
    Check 'and ends the pass'                           (Say-Rec (Rec $r 'small')) ($day + ' done=True end=done good=True stopped=bb starts=2')
}
if (-not $Case -or $Case -eq 'kill') {
    # taskkill does not end the updater: the launcher sees it, and ends that one process before it says "stopped"
    $r = New-Place 'nokill' 8 'hang nokill'
    $env:STUB_HANG = '90'
    Invoke-Launcher $r 'hang' '1' @()
    Check 'the updater still runs after taskkill: seen, ended, said' ('' + $rc + ' ' + ($out -match 'WARNING: the updater still ran after taskkill') + ' ' + (Left)) '124 True 0'
    Check 'then the record is that of a stop, the lock given back' ((Say-Rec (Rec $r 'small')) + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock'))) ($day + ' done=False end=failed good=True stopped=bb starts=1 False')
    $r = New-Place 'noend' 8 'hang noend'
    Invoke-Launcher $r 'hang' '1' @()
    $env:STUB_HANG = ''
    Check 'it cannot be ended: never recorded as stopped, not good' ('' + $rc + ' ' + (Say-Rec (Rec $r 'small')) + ' rc=' + (Rec $r 'small').rc + ' ' + ($calls -match 'record_killed_unit')) ('125 ' + $day + ' done=False end=failed good=False stopped= starts=1 rc=unknown False')
    Check 'and that is said, loud' ('' + ($out -match 'STILL RUNNING: the updater \(pid \d+\)') + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.last_success'))) 'True False'
}
if (-not $Case -or $Case -eq 'code') {
    # the start and the reading of the exit code, both as they are in the launcher, for a program that ends at once
    . (Join-Path $PSScriptRoot 'pass_priority.ps1')
    $l = [IO.File]::ReadAllText($Launcher).Replace("`r`n", "`n")
    $a = $l.IndexOf('$prio = Enter-PassPriority $Priority' + "`ntry {`n" + '    $proc = Start-Process'); $b = $l.IndexOf('# Cache the handle', $a)
    $c = $l.IndexOf('if ($hardStopped) { $rc = 124 }', $b); $e = $l.IndexOf('# CPU TIME AGAINST WALL TIME', $c)
    if ($a -lt 0 -or $b -lt 0 -or $c -lt 0 -or $e -lt 0) { throw 'the start or the reading of the exit code was not found' }
    $begin = [scriptblock]::Create($l.Substring($a, $b - $a)); $finish = [scriptblock]::Create($l.Substring($c, $e - $c))
    function Say([string] $t) { }
    $pythonExe = $stub; $srcArgs = @(); $Priority = 'BelowNormal'; $hardStopped = $false
    $updaterLog = Join-Path $base 'code.out'; $updaterErr = Join-Path $base 'code.err'
    function Codes([string] $code, [int] $times) {
        $env:STUB_CODE = $code
        $got = @(for ($i = 0; $i -lt $times; $i++) { . $begin; while (-not $proc.HasExited) { Start-Sleep -Milliseconds 20 }; . $finish; $rc })
        $env:STUB_CODE = ''
        return ($got -join ' ')
    }
    Check 'an updater that ends at once, 20 times code 0' (Codes '0' 20) ((@('0') * 20) -join ' ')
    Check 'an updater that ends at once with code 3'      (Codes '3' 1) '3'
    # the whole launcher, when Windows has no code: the pass did everything, and it is red all the same
    $r = New-Place 'nocode' 8 'nocode'
    Invoke-Launcher $r 'ok' '2' @()
    Check 'no exit code: 125, unknown and not good, never 124' ('' + $rc + ' ' + (Say-Rec (Rec $r 'small')) + ' rc=' + (Rec $r 'small').rc) ('125 ' + $day + ' done=True end=done good=False stopped= starts=1 rc=unknown')
    Check 'no exit code: said, no stamp, lock given back' ('' + ($out -match 'updater exit code: UNKNOWN') + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.last_success')) + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock'))) 'True False False'
}
if (-not $Case -or $Case -eq 'publish') {
    # the publish round: started after the lock is given back, not waited for, and an end at once is read
    foreach ($c in @(@('0', 'False False'), @('3', 'True False'), @('nohandle', 'False True'), @('runs', 'False False'))) {
        $r = New-Place ('publish_' + $c[0]) 8
        if ($c[0] -eq 'nohandle') {
            $f = Join-Path $r 'tools\run_local_heavy.ps1'; $l = [IO.File]::ReadAllText($f); $a = '            $null = $pub.Handle'
            if (($l -split [regex]::Escape($a)).Count -ne 2) { throw ('not found once: ' + $a) }
            [IO.File]::WriteAllText($f, $l.Replace($a, 'while (Get-Process -Id $pub.Id -ErrorAction SilentlyContinue) { Start-Sleep -Milliseconds 50 }'), (New-Object Text.UTF8Encoding($true)))
        }
        $env:STUB_PUB = $c[0] -replace 'nohandle', '0'
        Invoke-Launcher $r 'ok' '2' @()
        $env:STUB_PUB = ''
        $at = @([regex]::Matches($out, '(?m)^\[(\d\d:\d\d:\d\d)\] (?:local publish started|done )') | ForEach-Object { [TimeSpan]::Parse($_.Groups[1].Value) })
        $took = if ($at.Count -eq 2) { ($at[1] - $at[0]).TotalSeconds } else { -999 }; if ($took -lt 0) { $took += 86400 }
        Check ('publish, ' + $c[0] + ': one start with 2 h, after the updater') ('' + [regex]::Matches($calls, 'PUBLISH .*--source all --round --apply --max-hours 2').Count + ' ' + ($calls.IndexOf('UPDATER') -lt $calls.IndexOf('PUBLISH'))) '1 True'
        Check ('publish, ' + $c[0] + ': what is said, and the pass keeps its own code') ('' + ($out -match 'LOCAL PUBLISH FAILED AT ONCE, exit code 3') + ' ' + ($out -match 'LOCAL PUBLISH ENDED AT ONCE, exit code UNKNOWN') + ' ' + $rc + ' ' + (Rec $r 'small').good) ($c[1] + ' 0 True')
        if ($c[0] -eq 'runs') { Check 'publish, runs: the launcher does not wait for it' ('' + ($took -ge 9 -and $took -le 30) + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock'))) 'True False' }
    }
}
if (-not $Case -or $Case -eq 'crash') {
    # a crash in a unit, a power cut, a refused start
    $r = New-Place 'crash' 8
    Invoke-Launcher $r 'crash' '1' @()
    Check 'a crash in a unit leaves that source out'    (Say-Rec (Rec $r 'small')) ($day + ' done=False end=failed good=True stopped=bb starts=1')
    $x = Rec $r 'small'; $x.ended = $null; $x.stopped = @(); $x.why = 'running'
    [IO.File]::WriteAllText((Join-Path $r 'logs\desktop_pass_small.last.json'), (ConvertTo-Json $x))
    Invoke-Launcher $r 'ok' '1' @()
    Check 'after a power cut the same day goes on'      ((Say-Rec (Rec $r 'small')) + ' cuts=' + (Rec $r 'small').cuts) ($day + ' done=True end=done good=True stopped= starts=2 cuts=1')
    $r = New-Place 'refused' 8
    Invoke-Launcher $r 'refused' '0' @()
    Check 'a refused start waits'                       ((Say-Rec (Rec $r 'small')) + ' ' + ($null -ne (Rec $r 'small').not_before)) ($day + ' done=False end=failed good=False stopped= starts=1 True')
    Invoke-Launcher $r 'ok' '1' @()
    Check 'and is not started again at once'            ('' + $upd.Count + ' ' + ($out -match 'no pass is due before')) '0 True'
}
if (-not $Case -or $Case -eq 'turn2') {
    # 19:00: a big pass that was held goes on after turn 2
    $r = New-Place 'turn2' 19
    [IO.File]::WriteAllText((Join-Path $r 'logs\desktop_pass_small.last.json'), ('{"day":"' + $day + '","done":true,"stopped":["bb"]}'))
    [IO.File]::WriteAllText((Join-Path $r 'logs\desktop_pass_big.last.json'), ('{"day":"' + $day + '","done":false,"starts":1}'))
    Invoke-Launcher $r 'ok' '1' @()
    Check 'turn 2 goes first, without a stopped source' ($upd[0] -match 'updater.run --source aa --scheduled --desktop-pass second ') 'True'
    Invoke-Launcher $r 'ok' '1' @()
    Check 'then the big pass goes on'                   (($upd[0] -match '--desktop-pass big ') -and (Rec $r 'big').starts -eq 2) 'True'
}
if (-not $Case -or $Case -eq 'held') {
    $r = New-Place 'held' 15
    [IO.File]::WriteAllText((Join-Path $r 'logs\catalogue_swap.HOLD'), 'x')
    [IO.File]::WriteAllText((Join-Path $r 'logs\desktop_pass_small.last.json'), ('{"day":"' + $day + '","done":true}'))
    Invoke-Launcher $r 'held' '1' @()
    Check 'a held big pass is not done'                 (Say-Rec (Rec $r 'big')) ($day + ' done=False end=clock good=True stopped= starts=1')
    # Q1: the next big process dies before it writes its lists
    Start-Sleep -Seconds 2
    Invoke-Launcher $r 'refused' '0' @()
    Check 'Q1: a big pass that dies at its start waits'  ((Say-Rec (Rec $r 'big')) + ' ' + ($null -ne (Rec $r 'big').not_before)) ($day + ' done=False end=failed good=False stopped= starts=2 True')
    $r = New-Place 'late' 15
    [IO.File]::WriteAllText((Join-Path $r 'logs\catalogue_swap.HOLD'), 'x')
    Invoke-Launcher $r 'ok' '1' @()
    Check 'C5: at 15:00 the big pass starts without a small one' ($upd[0] -match '--desktop-pass big ') 'True'
}
if (-not $Case -or $Case -eq 'log') {
    # another program has a file of the launcher open; it then neither ends nor keeps its lock, and it says what is missing
    foreach ($share in 'None', 'Read') {
        $r = New-Place ('log' + $share) 8
        $env:STUB_HOLD = 'lister|local_heavy_*.log|' + $share + '|6'
        Invoke-Launcher $r 'ok' '2' @()
        $env:STUB_HOLD = ''; Wait-Free $r
        $text = [IO.File]::ReadAllText((@(Get-ChildItem (Join-Path $r 'logs\local_heavy_2*.log'))[0].FullName))
        $said = @($out -split "\r?\n" | Where-Object { $_ -match '^\[\d\d:\d\d:\d\d\] ' })
        $lost = @($said | Where-Object { -not $text.Contains($_) }).Count
        $told = 0; foreach ($m in [regex]::Matches($text, 'LOG: (\d+) line\(s\) before this one are missing')) { $told += [int]$m.Groups[1].Value }
        Check ('the log held open, ' + $share + ': the pass runs to its end') ('' + ($calls -match 'HELD True') + ' ' + $rc + ' ' + (Say-Rec (Rec $r 'small'))) ('True 0 ' + $day + ' done=True end=done good=True stopped= starts=1')
        Check ('the log held open, ' + $share + ': the gap is counted in the log') ('' + ($lost -gt 0) + ' ' + ($lost -eq $told) + ' ' + ($text -match 'done \(updater rc=0\)')) 'True True True'
        Check ('the log held open, ' + $share + ': the lock is given back') (Test-Path (Join-Path $r 'logs\local_heavy.lock')) 'False'
    }
    # a reader that lets others write takes nothing away
    $r = New-Place 'logTail' 8
    $env:STUB_HOLD = 'lister|local_heavy_*.log|ReadWrite|6'
    Invoke-Launcher $r 'ok' '2' @()
    $env:STUB_HOLD = ''; Wait-Free $r
    $text = [IO.File]::ReadAllText((@(Get-ChildItem (Join-Path $r 'logs\local_heavy_2*.log'))[0].FullName))
    Check 'a reader that lets others write: no line is lost' ('' + ($calls -match 'HELD True') + ' ' + ($text -cmatch 'LOG: ') + ' ' + ($text -match 'running updater for')) 'True False True'
    foreach ($f in @(@('local_heavy.lock', 'the lock'), @('desktop_pass_small.last.json', 'the record of the pass'))) {
        $r = New-Place ('held_' + $f[0]) 8
        $env:STUB_HOLD = 'diff|' + $f[0] + '|Read|3'
        Invoke-Launcher $r 'ok' '2' @()
        $env:STUB_HOLD = ''; Wait-Free $r
        Check ($f[1] + ' held open for 3 s at the end') ('' + ($calls -match 'HELD True') + ' ' + $rc + ' ' + (Say-Rec (Rec $r 'small')) + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock'))) ('True 0 ' + $day + ' done=True end=done good=True stopped= starts=1 False')
    }
    $r = New-Place 'held_stamp' 8
    [IO.File]::WriteAllText((Join-Path $r 'logs\local_heavy.last_success'), 'x')
    $env:STUB_HOLD = 'diff|local_heavy.last_success|Read|8'
    Invoke-Launcher $r 'ok' '2' @()
    $env:STUB_HOLD = ''; Wait-Free $r
    Check 'the success stamp held open: said, and the pass ends' ('' + ($calls -match 'HELD True') + ' ' + $rc + ' ' + ($out -match 'WARNING: cadence NOT stamped') + ' ' + (Rec $r 'small').good + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock'))) 'True 0 True True False'
}
if (-not $Case -or $Case -eq 'stuck') {
    # a program that the launcher waits for gives no answer: it is ended with what it started, and the lock is given back
    foreach ($p in 'diff', 'snapshot') {
        $r = New-Place ('stuck_' + $p) 8 'stuck'
        $env:STUB_STUCK = $p
        Invoke-Launcher $r 'ok' '2' @()
        $env:STUB_STUCK = ''
        Check ('no answer of ' + $p + ': the pass ends, not good') ('' + $rc + ' ' + $upd.Count + ' ' + (Say-Rec (Rec $r 'small')) + ' [' + (Rec $r 'small').advanced + ']') ('0 1 ' + $day + ' done=True end=done good=False stopped= starts=1 []')
        Check ('no answer of ' + $p + ': said, lock given back, nothing left') ('' + ($out -match 'PROGRESS UNKNOWN: .*exit 124') + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock')) + ' ' + (Left)) 'True False 0'
    }
    $r = New-Place 'stuck_recorder' 8 'stuck hang'
    $env:STUB_STUCK = 'recorder'
    Invoke-Launcher $r 'hang' '1' @()
    $env:STUB_STUCK = ''
    Check 'no answer of the recorder: the stop stays named' ('' + $rc + ' ' + (Say-Rec (Rec $r 'small')) + ' ' + (@((Rec $r 'small').unrecorded) -join ',') + ' ' + ($out -match "RECORDER FAILED \(exit 124.*open source 'bb'")) ('124 ' + $day + ' done=False end=failed good=True stopped=bb starts=1 bb True')
    Check 'no answer of the recorder: lock given back, nothing left' ('' + (Test-Path (Join-Path $r 'logs\local_heavy.lock')) + ' ' + (Left)) 'False 0'
    $r = New-Place 'stuck_lister' 8 'stuck'
    $env:STUB_STUCK = 'lister'
    Invoke-Launcher $r 'ok' '2' @()
    $env:STUB_STUCK = ''
    Check 'no answer of the lister: no pass, no lock, nothing left' ('' + $rc + ' ' + $upd.Count + ' ' + ($out -match 'FATAL: _list_local_sources.py exited 124') + ' ' + (Test-Path (Join-Path $r 'logs\local_heavy.lock')) + ' ' + (Left)) '1 0 True False 0'
}
if (-not $Case -or $Case -eq 'end') {
    $r = New-Place 'memory' 8 'memory'
    Invoke-Launcher $r 'ok' '1' @()
    Check 'C9: too little free memory: the pass waits'  ('' + $upd.Count + ' ' + ($out -match 'the pass waits for memory') + ' ' + (Say-Rec (Rec $r 'small'))) '0 True none'
    # the hard end comes 1 to 2 minutes from now, in the middle of a unit
    $r = New-Place 'short' 8 'short'
    Invoke-Launcher $r 'hang' '1' @()
    Check 'D3: the hard end with progress: done and good' (Say-Rec (Rec $r 'small')) ($day + ' done=True end=clock good=True stopped= starts=1')
}
} finally {
    Get-Process python -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $stub } | Stop-Process -Force
    Start-Sleep -Milliseconds 300
    Remove-Item -Recurse -Force $base -ErrorAction SilentlyContinue
}
Write-Output ("" + ($script:n - $script:bad) + " of " + $script:n + " as wanted")
if ($script:bad) { exit 1 }
exit 0
