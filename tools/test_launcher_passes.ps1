# The real tools/run_local_heavy.ps1 AFTER T0, run from start to end in a folder of its own, against a stand-in for
# python.exe (a small C# program: it answers the T0 question, the lister and the probe, and plays the updater).
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\test_launcher_passes.ps1 [-Launcher <file>] [-Case <name>]
#
# Windows PowerShell 5.1 only (the C# compiler of Add-Type). It starts no Python, reads no data and stops only the
# stand-in that it started. The hour of the day is chosen by the time zone in the copied settings, not by the clock.
#
# ONLY A RUN WITH ITS CLOSING LINE ("n of m as wanted") COUNTS. The launcher starts the updater below normal priority, so on a
# busy computer the stand-in can wait for a processor; a time limit that ends the test then prints a WRONG that is no fault.
param([string] $Launcher = (Join-Path $PSScriptRoot 'run_local_heavy.ps1'), [string] $Case = '')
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
    static int Main(string[] a) {
        string all = string.Join(" ", a);
        if (all.Contains("cutover")) { Console.WriteLine(E("STUB_CUT")); return 0; }
        File.AppendAllText(E("STUB_LOG"), Path.GetFileName(all.Contains("updater.run") ? "UPDATER" : a[0]) + " " + all + " |over=" + E("AQUEDUCT_BUDGET_MIN_OVERRIDE") +
            "|run=" + E("AQUEDUCT_RUN_BUDGET_MIN") + "|backend=" + E("AQUEDUCT_BACKEND") + "\r\n");
        if (all.Contains("_list_local_sources")) {
            string p = a.Contains("--pass") ? a[Array.IndexOf(a, "--pass") + 1] : "";
            Console.WriteLine(p == "small" ? "aa,bb,cc" : p == "second" ? "aa,bb" : p == "big" ? "xx,yy" : p == "any" ? "aa,zz" : "pre");
            return 0;
        }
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
            if (s == "bb" && how == "hang") Thread.Sleep(600000);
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
    Copy-Item $Launcher (Join-Path $r 'tools\run_local_heavy.ps1')
    # two limits are too long for a test: 15 min before an end no pass starts, and the watchdog waits at least 10 min
    $p = [IO.File]::ReadAllText((Join-Path $PSScriptRoot 'desktop_pass_plan.ps1'))
    foreach ($c in @(@('$MinMinutes = 15', '$MinMinutes = 0'), @("'stop_unit.no_step_minutes', 10, 480", "'stop_unit.no_step_minutes', 0, 480"))) {
        if (($p -split [regex]::Escape($c[0])).Count -ne 2) { throw ('not found once: ' + $c[0]) }
        $p = $p.Replace($c[0], $c[1])
    }
    [IO.File]::WriteAllText((Join-Path $r 'tools\desktop_pass_plan.ps1'), $p)
    $now = [DateTime]::UtcNow
    $zone = @([TimeZoneInfo]::GetSystemTimeZones() | Where-Object { $l = [TimeZoneInfo]::ConvertTimeFromUtc($now, $_); $l.Hour -eq $hour -and $l.Minute -lt 57 })[0]
    if ($null -eq $zone) { $zone = @([TimeZoneInfo]::GetSystemTimeZones() | Where-Object { [TimeZoneInfo]::ConvertTimeFromUtc($now, $_).Hour -eq $hour })[0] }
    $s = [IO.File]::ReadAllText((Join-Path $PSScriptRoot '..\configs\desktop_passes.json')) | ConvertFrom-Json
    $s.timezone = $zone.Id; $s.python = $stub
    foreach ($k in 'small', 'second', 'big') { $s.memory.min_free_to_start.$k = 1 }
    if ($more -eq 'hang') { $s.stop_unit.no_step_minutes = 0.3 }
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
    $env:AQUEDUCT_BUDGET_MIN_OVERRIDE = $null; $env:AQUEDUCT_RUN_BUDGET_MIN = $null
    $ErrorActionPreference = 'Continue'
    $script:out = (& powershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File (Join-Path $r 'tools\run_local_heavy.ps1') @more 2>&1 | Out-String)
    $script:rc = $LASTEXITCODE
    $script:upd = @([IO.File]::ReadAllLines($env:STUB_LOG) | Where-Object { $_ -match '^UPDATER' })
    $script:calls = [IO.File]::ReadAllText($env:STUB_LOG)
}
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
    Invoke-Launcher $r 'ok' '1' @()
    Check 'the new process has the others'              ($upd[0] -match 'updater.run --source aa --source cc --scheduled') 'True'
    Check 'and ends the pass'                           (Say-Rec (Rec $r 'small')) ($day + ' done=True end=done good=True stopped=bb starts=2')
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
