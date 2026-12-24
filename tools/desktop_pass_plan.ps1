# desktop_pass_plan.ps1 - which update pass is due AFTER T0, until when, and what its end means (T0 plan item B39).
#
# Dot-sourced by tools/run_local_heavy.ps1. Every decision here is a function of its arguments, tested with the real
# PowerShell by tools/test_desktop_pass_plan.ps1. The hours, limits and paths are in configs/desktop_passes.json only.
# ASCII ONLY (Windows PowerShell 5.1 reads a file without a BOM as ANSI).
#
# THREE PASSES, ONE LOCK. small: every source but the big ones, daily sources first. second: turn 2, the daily sources
# again. big: the sources of the registry key desktop_pass: big. Each has ONE record, logs/desktop_pass_<pass>.last.json,
# with the Chicago day the pass STARTED for. A pass is due when its record is not "done" for the day of now; there is no
# "at least 20 hours since the last end", so a late end does not move the next start.
#
# A NEW START IS THE ONLY WAY A PASS GOES ON. After a hung unit, a crash, a power cut or a restart of the computer, the
# record of the day is not "done", so the next guard tick (5 minutes) starts a new updater process with the time that is
# left. That is why the launcher has no loop round its one start of the updater.

function Get-PassSettings {
    <#
      .SYNOPSIS
      configs/desktop_passes.json, checked. Throws with the name of the bad value: a pass with a wrong hour must not run.
    #>
    param([string] $Path)
    $s = [System.IO.File]::ReadAllText($Path) | ConvertFrom-Json
    foreach ($p in @(@('small', 'start'), @('small', 'end'), @('second', 'start'), @('second', 'publish_later_since'),
                     @('big', 'start'), @('big', 'end'), @('backup', 'starts'), @('backup', 'first_start'),
                     @('backup', 'last_start'), @('backup', 'end_by'))) {
        $v = $s.($p[0]).($p[1])
        if ("$v" -notmatch '^([01]\d|2[0-3]):[0-5]\d$') {
            throw ("configs/desktop_passes.json: " + ($p -join '.') + " is not HH:MM: '" + $v + "'")
        }
    }
    if (-not ($s.small.start -lt $s.small.end -and $s.small.end -le $s.big.start -and $s.big.start -lt $s.second.start -and
              $s.second.publish_later_since -lt $s.second.start -and $s.second.start -lt $s.big.end)) {
        throw ("configs/desktop_passes.json: the hours are not in this order: small.start, small.end, big.start, " +
               "second.start, big.end (and second.publish_later_since before second.start)")
    }
    $numbers = @(@($s.backup.margin_minutes, 'backup.margin_minutes', 0, 240),
                 @($s.stop_unit.no_step_minutes, 'stop_unit.no_step_minutes', 10, 480),
                 @($s.stop_unit.restarts_per_day, 'stop_unit.restarts_per_day', 0, 10))
    foreach ($k in 'small', 'second', 'big') {
        $numbers += , @($s.memory.min_free_to_start.$k, "memory.min_free_to_start.$k", 1, 4096)
        $numbers += , @($s.memory.max_pass.$k, "memory.max_pass.$k", 1, 4096)
    }
    foreach ($p in $numbers) {
        # [double]$null is 0 and does not throw, so a missing value is refused by its type
        if (-not ($p[0] -is [int] -or $p[0] -is [long] -or $p[0] -is [decimal] -or $p[0] -is [double]) -or
            [double]$p[0] -lt $p[2] -or [double]$p[0] -gt $p[3]) {
            throw ("configs/desktop_passes.json: " + $p[1] + " must be a number from " + $p[2] + " to " + $p[3] + ", not '" + $p[0] + "'")
        }
    }
    if (-not $s.backup.PSObject.Properties['minutes'] -or ($null -ne $s.backup.minutes -and
            (-not ($s.backup.minutes -is [int] -or $s.backup.minutes -is [long]) -or $s.backup.minutes -lt 1 -or $s.backup.minutes -gt 480))) {
        throw "configs/desktop_passes.json: backup.minutes must be null or a whole number from 1 to 480"
    }
    if ($null -ne $s.backup.minutes) {
        # A measured time moves the end of the big pass. The backup starts until last_start only, so a short time left no
        # start, and a long one no end before end_by. Minutes after the midnight before 'starts'.
        $m = @{}
        foreach ($k in 'starts', 'last_start', 'end_by') {
            $m[$k] = [int]$s.backup.$k.Substring(0, 2) * 60 + [int]$s.backup.$k.Substring(3, 2)
            if ($m[$k] -ge 720) { $m[$k] -= 1440 }                    # an hour of the evening
        }
        if ($m.starts - $s.backup.minutes - $s.backup.margin_minutes + 15 -gt $m.last_start) {
            throw ('configs/desktop_passes.json: backup.minutes = ' + $s.backup.minutes + ': the big pass would end less than 15 min before ' +
                   'backup.last_start (' + $s.backup.last_start + '), so no backup would start')
        }
        if ($m.last_start + $s.backup.minutes -gt $m.end_by) {
            throw ('configs/desktop_passes.json: backup.minutes = ' + $s.backup.minutes + ': a backup that starts at backup.last_start (' +
                   $s.backup.last_start + ') would end after backup.end_by (' + $s.backup.end_by + ')')
        }
    }
    if ("$($s.python)" -notmatch '^[A-Za-z]:\\[^"''$]*\\python\.exe$') {
        throw "configs/desktop_passes.json: python must be the full path of a python.exe"
    }
    $null = Get-PassTimeZone -Name $s.timezone
    return $s
}

function Get-PassTimeZone {
    param([string] $Name)
    # Windows PowerShell 5.1 knows only the Windows name of the zone; a newer .NET knows both
    foreach ($id in @($Name, @{ 'America/Chicago' = 'Central Standard Time' }[$Name])) {
        if (-not $id) { continue }
        try { return [TimeZoneInfo]::FindSystemTimeZoneById($id) } catch { }
    }
    throw ("configs/desktop_passes.json: this computer does not know the time zone '" + $Name + "'")
}

function Get-PassClock {
    <#
      .SYNOPSIS
      The UTC instant of HH:MM on the local date $Day ("yyyy-MM-dd").

      An hour that the clock skips in spring is moved one hour on. An hour that comes twice in autumn is the FIRST of the
      two (daylight time), so an end is never late.
    #>
    param([string] $Day, [string] $Clock, [object] $Zone)
    $t = [DateTime]::ParseExact($Day + ' ' + $Clock, 'yyyy-MM-dd HH:mm', [Globalization.CultureInfo]::InvariantCulture)
    if ($Zone.IsInvalidTime($t)) { $t = $t.AddHours(1) }
    if ($Zone.IsAmbiguousTime($t)) {
        $off = @($Zone.GetAmbiguousTimeOffsets($t) | Sort-Object -Descending)[0]
        return [DateTime]::SpecifyKind($t - $off, [DateTimeKind]::Utc)
    }
    return [TimeZoneInfo]::ConvertTimeToUtc($t, $Zone)
}

function Get-PassDay {
    param([DateTime] $NowUtc, [object] $Zone)
    return [TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::SpecifyKind($NowUtc, [DateTimeKind]::Utc), $Zone).ToString(
        'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)
}

function Add-PassDays {
    param([string] $Day, [int] $Days)
    return [DateTime]::ParseExact($Day, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture).AddDays($Days).ToString(
        'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)
}

function Get-BigPassEnd {
    <#
      .SYNOPSIS
      The hard end of the big pass that started on $Day: big.end while the backup time is not measured, else the start of
      the backup (the morning after) minus its time minus the margin.
    #>
    param([object] $Settings, [string] $Day, [object] $Zone)
    if ($null -eq $Settings.backup.minutes) { return Get-PassClock -Day $Day -Clock $Settings.big.end -Zone $Zone }
    $b = Get-PassClock -Day (Add-PassDays $Day 1) -Clock $Settings.backup.starts -Zone $Zone
    return $b.AddMinutes(-([double]$Settings.backup.minutes + [double]$Settings.backup.margin_minutes))
}

function ConvertTo-PassUtc {
    # a time of a record, or $null
    param([AllowNull()][object] $Value)
    if ($null -eq $Value -or "$Value" -eq '') { return $null }
    if ($Value -is [DateTime]) { return $Value.ToUniversalTime() }
    try {
        return [DateTime]::Parse("$Value", [Globalization.CultureInfo]::InvariantCulture,
                                 [Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime()
    } catch { return $null }
}

function ConvertFrom-PassUtc {
    param([DateTime] $Value)
    return $Value.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", [Globalization.CultureInfo]::InvariantCulture)
}

function Invoke-PassWrite {
    <#
      .SYNOPSIS
      Do one write to a file that a person or a tool can have open: try again for $Seconds, and never throw.

      Returns nothing when it was written, or the text of the last error; the caller says it.
    #>
    param([scriptblock] $Do, [double] $Seconds = 2)
    $passWriteUntil = [DateTime]::UtcNow.AddSeconds($Seconds)
    while ($true) {
        try { $null = & $Do; return } catch { if ([DateTime]::UtcNow -ge $passWriteUntil) { return $_.Exception.Message } }
        Start-Sleep -Milliseconds 100
    }
}

function Invoke-PassChild {
    <#
      .SYNOPSIS
      Run a program and wait for it as "& file arguments" does, but not longer than $LimitSec.

      The lines of its output come out, its errors go to the error stream (2>&1 and 2>$null work as with "&"), and
      $LASTEXITCODE is its exit code. After the limit the program and everything it started is ended, nothing comes out, and
      $LASTEXITCODE is 124. A program that cannot be started gives 127. Only a process that was started here is ended.
      At the worst it takes the limit + 30 s (taskkill 20 s and 5 s to end it, then 5 s for the program itself).
    #>
    param([string] $File, [double] $LimitSec)
    $quoted = foreach ($a in $args) { $t = [string]$a; if ($t -eq '' -or $t -match '[\s"]') { '"' + $t.Replace('"', '\"') + '"' } else { $t } }
    $child = New-Object System.Diagnostics.Process
    $child.StartInfo.FileName = $File
    $child.StartInfo.Arguments = (@($quoted) -join ' ')
    $child.StartInfo.WorkingDirectory = (Get-Location).ProviderPath
    $child.StartInfo.UseShellExecute = $false
    $child.StartInfo.CreateNoWindow = $true
    $child.StartInfo.RedirectStandardOutput = $true
    $child.StartInfo.RedirectStandardError = $true
    try { $null = $child.Start() } catch {
        Write-Error -Message ('cannot start ' + $File + ': ' + $_.Exception.Message) -ErrorAction Continue
        $global:LASTEXITCODE = 127
        return
    }
    $clock = [System.Diagnostics.Stopwatch]::StartNew()
    $texts = [System.Threading.Tasks.Task[]]@($child.StandardOutput.ReadToEndAsync(), $child.StandardError.ReadToEndAsync())
    $whole = $child.WaitForExit([int]($LimitSec * 1000))
    # a program that it left behind can keep the output open: that counts against the same limit
    if ($whole) { $whole = [System.Threading.Tasks.Task]::WaitAll($texts, [int][math]::Max(1000, $LimitSec * 1000 - $clock.ElapsedMilliseconds)) }
    if (-not $whole) {
        # its children first (/T), then the program itself, also when taskkill gave no answer
        if ($File -ne 'taskkill') { $null = Invoke-PassChild -LimitSec 20 -File taskkill /PID $child.Id /T /F 2>$null }
        try { $child.Kill() } catch { }
        $null = $child.WaitForExit(5000)
        $global:LASTEXITCODE = 124
        return
    }
    if ($texts[0].Result) { $texts[0].Result.TrimEnd() -split "\r?\n" }
    if ($texts[1].Result) { Write-Error -Message $texts[1].Result.TrimEnd() -ErrorAction Continue }
    $global:LASTEXITCODE = $child.ExitCode
}

function Get-PassRecord {
    <#
      .SYNOPSIS
      One record of a pass. No file, or a file that is not a record (a power cut in the middle of a write): an empty
      record, so the pass is due. That costs one more start, and the other direction would cost the day.
    #>
    param([string] $Path)
    $o = [pscustomobject]@{ day = ''; started = $null; ended = $null; done = $false; rc = $null; advanced = $null
        stopped = @(); not_reached = @(); last_ok_ended = $null; end = $null; good = $false; later = @(); first_started = $null
        starts = 0; restarts = 0; cuts = 0; empty = 0; not_before = $null; planned_end = $null; peak_gb = $null; unrecorded = @(); why = '' }
    if (-not (Test-Path $Path)) { return $o }
    try { $r = [System.IO.File]::ReadAllText($Path) | ConvertFrom-Json } catch { return $o }
    if ($null -eq $r -or "$($r.day)" -notmatch '^\d{4}-\d{2}-\d{2}$') { return $o }
    foreach ($p in @($o.PSObject.Properties | ForEach-Object { $_.Name })) {
        if ($null -ne $r.PSObject.Properties[$p]) { $o.$p = $r.$p }
    }
    $o.stopped = @($o.stopped | Where-Object { $_ })
    $o.not_reached = @($o.not_reached | Where-Object { $_ })
    $o.later = @($o.later | Where-Object { $_ })
    $o.unrecorded = @($o.unrecorded | Where-Object { $_ })
    return $o
}

function Save-PassRecord {
    # written beside the old one and moved over it, so a reader never sees half a record. A reader that has the old one open
    # stops the move: tried again for $Seconds, and then it throws, so the caller must catch it and say it.
    param([string] $Path, [object] $Record, [double] $Seconds = 2)
    $tmp = $Path + '.tmp'
    $fault = Invoke-PassWrite -Seconds $Seconds {
        [System.IO.File]::WriteAllText($tmp, (ConvertTo-Json $Record -Depth 4), (New-Object System.Text.ASCIIEncoding))
        if (Test-Path $Path) { [System.IO.File]::Replace($tmp, $Path, [NullString]::Value) } else { [System.IO.File]::Move($tmp, $Path) }
    }
    if ($fault) { throw $fault }
}

function Test-PassDone {
    param([object] $Record, [string] $Day)
    return ($Record.day -eq $Day -and $Record.done -eq $true)
}

function Get-PassPlan {
    <#
      .SYNOPSIS
      Which pass may start now: Pass = small, second, big, manual or none; Day; EndUtc (its hard end); NextUtc (for none:
      do not ask again before it).

      small   from small.start to small.end.
      second  turn 2, from second.start to the end of the big pass, before the big pass. A big pass that is running opens
              no new unit from second.start (updater/pass_plan.py, opens_until), so turn 2 starts when its open unit ends.
      big     from the moment the small pass of the day is done, and from big.start in every case, to its hard end.
      A big pass that ends after midnight (a measured backup time) still belongs to the day it started.
    #>
    param(
        [DateTime] $NowUtc, [object] $Settings, [object] $Small, [object] $Second, [object] $Big,
        [bool] $Manual, [int] $MinMinutes = 15
    )
    $zone = Get-PassTimeZone -Name $Settings.timezone
    $day = Get-PassDay -NowUtc $NowUtc -Zone $zone
    $o = [pscustomobject]@{ Pass = 'none'; Day = $day; EndUtc = $null; NextUtc = $null; Why = '' }
    if ($Manual) { $o.Pass = 'manual'; $o.Why = 'a manual run of named sources'; return $o }
    $smallStart = Get-PassClock -Day $day -Clock $Settings.small.start -Zone $zone
    $smallEnd = Get-PassClock -Day $day -Clock $Settings.small.end -Zone $zone
    $bigStart = Get-PassClock -Day $day -Clock $Settings.big.start -Zone $zone
    $secondStart = Get-PassClock -Day $day -Clock $Settings.second.start -Zone $zone
    $bigEnd = Get-BigPassEnd -Settings $Settings -Day $day -Zone $zone
    $tomorrow = Get-PassClock -Day (Add-PassDays $day 1) -Clock $Settings.small.start -Zone $zone

    # what may run now, the first one first: name, day, hard end, record
    $may = @()
    $yesterday = Add-PassDays $day (-1)
    $lateEnd = Get-BigPassEnd -Settings $Settings -Day $yesterday -Zone $zone
    if ($NowUtc -lt $lateEnd) { $may += , @('big', $yesterday, $lateEnd, $Big) }
    if ($NowUtc -ge $smallStart -and $NowUtc -lt $smallEnd) { $may += , @('small', $day, $smallEnd, $Small) }
    if ($NowUtc -ge $secondStart -and $NowUtc -lt $bigEnd) { $may += , @('second', $day, $bigEnd, $Second) }
    if ($NowUtc -lt $bigEnd -and ($NowUtc -ge $bigStart -or
            ($NowUtc -ge $smallStart -and (Test-PassDone -Record $Small -Day $day)))) { $may += , @('big', $day, $bigEnd, $Big) }
    $wait = $null
    foreach ($m in $may) {
        if (Test-PassDone -Record $m[3] -Day $m[1]) { continue }
        if (($m[2] - $NowUtc).TotalMinutes -lt $MinMinutes) { continue }
        $nb = $null
        if ($m[3].day -eq $m[1]) { $nb = ConvertTo-PassUtc $m[3].not_before }
        # a wait never reaches past the end of its own pass, so a bad value cannot hold more than that
        if ($null -ne $nb -and $NowUtc -lt $nb) {
            if ($nb -gt $m[2]) { $nb = $m[2] }
            if ($null -eq $wait -or $nb -lt $wait) { $wait = $nb }
            continue
        }
        $o.Pass = $m[0]; $o.Day = $m[1]; $o.EndUtc = $m[2]
        $o.Why = ($m[0] + ' pass of ' + $m[1] + ', hard end ' + (ConvertFrom-PassUtc $m[2]))
        return $o
    }
    $next = @(@($smallStart, $bigStart, $secondStart, $tomorrow) | Where-Object { $_ -gt $NowUtc } | Sort-Object)[0]
    if ($null -ne $wait -and $wait -lt $next) { $next = $wait }
    $o.NextUtc = $next
    $o.Why = 'no pass is due before ' + (ConvertFrom-PassUtc $next)
    return $o
}

function Test-PassQuiet {
    <#
      .SYNOPSIS
      Did the launcher find "no pass is due before X", and is it still before X? Then a guard tick leaves without a word.

      The file is written only after T0. It never holds longer than a day, and never when the settings are newer.
    #>
    param([string] $Path, [string] $SettingsPath, [DateTime] $NowUtc)
    if (-not (Test-Path $Path)) { return $false }
    try {
        $until = ConvertTo-PassUtc (Get-Content $Path -First 1 -ErrorAction Stop)
        if ($null -eq $until -or $NowUtc -ge $until -or ($until - $NowUtc).TotalHours -gt 25) { return $false }
        return ((Get-Item $SettingsPath).LastWriteTimeUtc -lt (Get-Item $Path).LastWriteTimeUtc)
    } catch { return $false }
}

function Save-PassQuiet {
    # it never throws: without this file the next guard tick asks the whole question again, and that is all
    param([string] $Path, [DateTime] $UntilUtc)
    $fault = Invoke-PassWrite { Set-Content -Path $Path -Value (ConvertFrom-PassUtc $UntilUtc) -Encoding ascii -ErrorAction Stop }
    if ($fault -and (Get-Command Say -CommandType Function -ErrorAction SilentlyContinue)) { Say ('WARNING: could not write ' + $Path + ' (' + $fault + ')') }
}

function Get-PassFreeGb {
    # free memory of this computer, or $null when it cannot be read
    try {
        $m = Get-CimInstance Win32_OperatingSystem -OperationTimeoutSec 10 -ErrorAction Stop
        return [math]::Round([double]$m.FreePhysicalMemory / 1MB, 1)
    } catch { return $null }
}

function Get-PassMemoryWait {
    <#
      .SYNOPSIS
      Must the pass wait for memory? It waits below min_free_to_start, so another load (the hf update) keeps its memory;
      nothing here stops another program. $null (cannot read) does not hold: it would hold for ever.
    #>
    param([AllowNull()][object] $FreeGb, [object] $Settings, [string] $Pass)
    $min = [double]$Settings.memory.min_free_to_start.$Pass
    if ($null -eq $FreeGb) { return [pscustomobject]@{ Wait = $false; Why = 'the free memory could not be read; the pass starts' } }
    return [pscustomobject]@{ Wait = ([double]$FreeGb -lt $min); Why = ("" + $FreeGb + " GB free, " + $min + " GB wanted") }
}

function Get-PassSwapWait {
    <#
      .SYNOPSIS
      Must the first big pass of the day wait for the catalogue swap of the night before (T0 plan (i)3, MISSED NIGHT)?

      It waits while that night has no line with done = true in logs/catalogue_swap.last.json, 60 minutes at the most from
      the first time it wanted to start (kept in $WaitPath). It does not wait when the swap job is on HOLD, and not for a
      big pass that goes on. A wait that cannot be written down does not hold.
    #>
    param([DateTime] $NowUtc, [string] $Day, [object] $Big, [string] $SwapPath, [string] $HoldPath, [string] $WaitPath,
          [int] $MaxMinutes = 60)
    $o = [pscustomobject]@{ Wait = $false; Why = '' }
    if ($Big.day -eq $Day) { return $o }
    if (Test-Path $HoldPath) { return $o }
    try {
        $j = [System.IO.File]::ReadAllText($SwapPath) | ConvertFrom-Json
        if ($j.done -eq $true -and [string]::CompareOrdinal("$($j.night)", (Add-PassDays $Day (-1))) -ge 0) { return $o }
    } catch { }
    $since = $null
    try {
        $w = (Get-Content $WaitPath -First 1 -ErrorAction Stop) -split ','
        if ($w[0] -eq $Day) { $since = ConvertTo-PassUtc $w[1] }
    } catch { }
    if ($null -eq $since) {
        $since = $NowUtc
        try { Set-Content -Path $WaitPath -Value ($Day + ',' + (ConvertFrom-PassUtc $NowUtc)) -Encoding ascii -ErrorAction Stop } catch { return $o }
    }
    $o.Wait = (($NowUtc - $since).TotalMinutes -lt $MaxMinutes)
    $o.Why = 'the catalogue swap of the night before is not done; at most ' + $MaxMinutes + ' min from ' + (ConvertFrom-PassUtc $since)
    return $o
}

function Get-PassTreeGb {
    <#
      .SYNOPSIS
      Private memory of process $RootPid and everything it started, in GB, or $null when it cannot be read.
    #>
    param([int] $RootPid)
    try { $all = @(Get-CimInstance Win32_Process -Property ProcessId, ParentProcessId, PrivatePageCount, CreationDate -OperationTimeoutSec 10 -ErrorAction Stop) }
    catch { return $null }
    $byParent = @{}; $root = $null
    foreach ($p in $all) {
        if ([int]$p.ProcessId -eq $RootPid) { $root = $p }
        $k = [int]$p.ParentProcessId
        if (-not $byParent.ContainsKey($k)) { $byParent[$k] = New-Object System.Collections.ArrayList }
        [void]$byParent[$k].Add($p)
    }
    if ($null -eq $root) { return $null }
    $sum = [double]0; $todo = New-Object System.Collections.Queue; $todo.Enqueue($root); $seen = @{}
    while ($todo.Count) {
        $p = $todo.Dequeue()
        if ($seen.ContainsKey([int]$p.ProcessId)) { continue }
        $seen[[int]$p.ProcessId] = $true
        $sum += [double]$p.PrivatePageCount
        if ($byParent.ContainsKey([int]$p.ProcessId)) {
            foreach ($c in $byParent[[int]$p.ProcessId]) {
                # Windows gives process numbers out again: a "child" that is older than its parent is not one
                if ($null -eq $c.CreationDate -or $null -eq $p.CreationDate -or $c.CreationDate -ge $p.CreationDate) { $todo.Enqueue($c) }
            }
        }
    }
    return [math]::Round($sum / 1GB, 2)
}

function New-PassWatch {
    param([DateTime] $NowUtc, [double] $NoStepMinutes)
    return [pscustomobject]@{ Offset = [long]0; Rest = ''; Open = ''; Limit = $NoStepMinutes; Default = $NoStepMinutes
        NextLimit = @{}; LastStepUtc = $NowUtc; Opened = 0; Readable = $true; PeakGb = $null; TreeAt = [DateTime]::MinValue; TreeGb = $null; UnitPeaks = @{} }
}

function Stop-PassProcess {
    <#
      .SYNOPSIS
      Has this process ended? '' = yes; 'ended' = it had not, and it is ended now; 'runs' = it could not be ended within 10 s.
    #>
    param([System.Diagnostics.Process] $Process)
    if ($Process.HasExited) { return '' }
    try { $Process.Kill() } catch { }
    if ($Process.WaitForExit(10000)) { return 'ended' }
    return 'runs'
}

function Get-PassEarlyEnd {
    <#
      .SYNOPSIS
      How did a program that was just started end? 'runs' = it still runs after $Seconds; its code as text; 'unknown' = it
      ended and Windows gave no code. The caller reads the handle directly after the start.
    #>
    param([System.Diagnostics.Process] $Process, [int] $Seconds)
    if (-not $Process.WaitForExit($Seconds * 1000)) { return 'runs' }
    if ($null -eq $Process.ExitCode) { return 'unknown' }
    return ('' + $Process.ExitCode)
}

function Update-PassWatch {
    <#
      .SYNOPSIS
      Read what the updater wrote since the last look, and keep: the open unit's source, the time of the last step, and the
      minutes that this unit may take without a step.

      The updater prints "[orchestrator] STEP LIMIT <unit> <minutes>" before it opens a unit (updater/orchestrate.py). A
      step is a line that opens (>>>) or closes (<<<) a unit, or "[orchestrator] STEP <unit> <text>", which a source with
      long parts prints itself (usda): it moves the time of the last step of the OPEN source, and nothing else. Read from where the last look stopped, so a unit that
      writes thousands of lines cannot hide its own first line.
    #>
    param([object] $Watch, [string] $Path, [DateTime] $NowUtc)
    $n = 0
    try {
        $fs = [System.IO.File]::Open($Path, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read,
                                     ([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete))
        try {
            $null = $fs.Seek($Watch.Offset, [System.IO.SeekOrigin]::Begin)
            $buf = New-Object byte[] 4194304
            $n = $fs.Read($buf, 0, $buf.Length)
            $Watch.Offset += $n
        } finally { $fs.Dispose() }
        $Watch.Readable = $true
    } catch { $Watch.Readable = $false; return }
    if ($n -eq 0) { return }
    $parts = ($Watch.Rest + [System.Text.Encoding]::UTF8.GetString($buf, 0, $n)) -split "`n"
    $Watch.Rest = $parts[$parts.Count - 1]
    for ($i = 0; $i -lt $parts.Count - 1; $i++) {
        $l = $parts[$i]
        if (-not $l.StartsWith('[orchestrator] ')) { continue }
        if ($l -match '^\[orchestrator\] STEP LIMIT (\S+) (\d+(?:\.\d+)?)') {
            $Watch.NextLimit[$Matches[1]] = [double]::Parse($Matches[2], [Globalization.CultureInfo]::InvariantCulture)
        } elseif ($l -match '^\[orchestrator\] STEP ([^\s/]+)/') {
            if ($Watch.Open -ne '' -and $Matches[1] -ceq $Watch.Open) { $Watch.LastStepUtc = $NowUtc }
        } elseif ($l -match '^\[orchestrator\] >>> ([^\s/]+)(/\S*)?') {
            $key = $Matches[1] + $Matches[2]
            $Watch.Open = $Matches[1]
            $Watch.Limit = $Watch.Default
            $Watch.LastStepUtc = $NowUtc
            if ($l -notmatch '\(csv retry drain\)') {
                $Watch.Opened++
                if ($Watch.NextLimit.ContainsKey($key) -and $Watch.NextLimit[$key] -gt $Watch.Default) { $Watch.Limit = $Watch.NextLimit[$key] }
            }
        } elseif ($l -match '^\[orchestrator\] (<<< |LOCKED |CLOSED )') {
            $Watch.Open = ''; $Watch.Limit = $Watch.Default; $Watch.LastStepUtc = $NowUtc
        }
    }
}

function Update-PassMemory {
    # the updater's memory, looked up once a minute (it walks the process table); the last value in between
    param([object] $Watch, [int] $RootPid, [DateTime] $NowUtc)
    if (($NowUtc - $Watch.TreeAt).TotalSeconds -lt 60) { return }
    $Watch.TreeAt = $NowUtc
    $Watch.TreeGb = Get-PassTreeGb -RootPid $RootPid
    if ($null -ne $Watch.TreeGb -and ($null -eq $Watch.PeakGb -or $Watch.TreeGb -gt $Watch.PeakGb)) { $Watch.PeakGb = $Watch.TreeGb }
    Add-PassUnitPeak -Watch $Watch
}

function Add-PassUnitPeak {
    # the highest reading while each source was open; a source that was open between two looks only has none
    param([object] $Watch)
    if ($Watch.Open -eq '' -or $null -eq $Watch.TreeGb) { return }
    if (-not $Watch.UnitPeaks.ContainsKey($Watch.Open) -or $Watch.TreeGb -gt $Watch.UnitPeaks[$Watch.Open]) { $Watch.UnitPeaks[$Watch.Open] = $Watch.TreeGb }
}

function Get-PassPeakText {
    # "source GB, source GB", the highest first
    param([object] $Watch)
    $c = [Globalization.CultureInfo]::InvariantCulture
    return (@($Watch.UnitPeaks.GetEnumerator() | Sort-Object -Property @{ Expression = 'Value'; Descending = $true }, Name |
              ForEach-Object { $_.Name + ' ' + ([double]$_.Value).ToString('0.##', $c) }) -join ', ')
}

function Get-PassWatchVerdict {
    <#
      .SYNOPSIS
      Must the updater be stopped before its hard end? Kind = '' (no), 'hang' (no step for too long) or 'memory'.

      A log that cannot be read is not a hang: nothing is known then, and the hard end still holds.
    #>
    param([object] $Watch, [DateTime] $NowUtc, [double] $MaxGb)
    $o = [pscustomobject]@{ Kind = ''; Why = '' }
    if ($null -ne $Watch.TreeGb -and [double]$Watch.TreeGb -gt $MaxGb) {
        $o.Kind = 'memory'; $o.Why = ("the updater holds " + $Watch.TreeGb + " GB, the limit is " + $MaxGb + " GB"); return $o
    }
    $quiet = ($NowUtc - $Watch.LastStepUtc).TotalMinutes
    if ($Watch.Readable -and $quiet -gt $Watch.Limit) {
        $o.Kind = 'hang'; $o.Why = ("no unit was opened or closed for " + [int]$quiet + " min, the limit is " + $Watch.Limit + " min")
    }
    return $o
}

function Get-PassUnits {
    <#
      .SYNOPSIS
      What the updater wrote about this pass (updater/pass_plan.py, logs/desktop_pass_units.json): Known; Complete (it
      went through its whole list); Held (it opened no more units because of turn 2); Due; NotReached; Later (small pass
      only: the daily sources that it did not reach. Turn 2 takes them, so they are not in NotReached).

      ONLY OF THIS PROCESS. The file is written by each updater process of the pass at its start and at each step. When its
      time is before $SinceUtc, the start of this updater, the present one ended before it wrote its lists: Complete and
      Held are then those of the process before it, and say nothing about this one.
    #>
    param([string] $Path, [string] $Day, [string] $Pass, [AllowNull()][object] $SinceUtc)
    $o = [pscustomobject]@{ Known = $false; Complete = $false; Held = $false; Due = 0; NotReached = @(); Later = @() }
    try { $j = [System.IO.File]::ReadAllText($Path) | ConvertFrom-Json } catch { return $o }
    if ($null -eq $j.days -or $null -eq $j.days.$Day) { return $o }
    $p = $j.days.$Day.$Pass
    if ($null -eq $p) { return $o }
    $o.Known = $true
    $wrote = ConvertTo-PassUtc $p.written
    $since = ConvertTo-PassUtc $SinceUtc
    $mine = ($null -ne $wrote -and $null -ne $since -and $wrote -ge $since)
    $o.Complete = ($mine -and $p.complete -eq $true)
    $o.Held = ($mine -and $p.held -eq $true)
    $due = @($p.due | Where-Object { $_ })
    $tried = @($p.attempted | Where-Object { $_ })
    $o.Due = $due.Count
    $left = @($due | Where-Object { $tried -notcontains $_ })
    if ($Pass -eq 'small') { $o.Later = @($left | Where-Object { @($j.daily) -contains $_ }) }
    $o.NotReached = @($left | Where-Object { $o.Later -notcontains $_ })
    return $o
}

function Start-PassRecord {
    <#
      .SYNOPSIS
      The record at the start of the updater. A second start on the same day keeps the day, the first start, the stopped
      sources and the counts. A record without an end is a pass that was cut (power, a restart of the computer).
    #>
    param([object] $Before, [string] $Day, [DateTime] $NowUtc, [DateTime] $EndUtc)
    $r = $Before | Select-Object *
    if ($Before.day -ne $Day) {
        $r.day = $Day; $r.first_started = ConvertFrom-PassUtc $NowUtc; $r.stopped = @(); $r.not_reached = @(); $r.later = @()
        $r.starts = 0; $r.restarts = 0; $r.cuts = 0; $r.empty = 0
    } elseif ($null -ne $Before.started -and $null -eq $Before.ended) { $r.cuts = [int]$Before.cuts + 1 }
    $r.starts = [int]$r.starts + 1
    $r.started = ConvertFrom-PassUtc $NowUtc
    $r.ended = $null; $r.rc = $null; $r.advanced = $null; $r.done = $false; $r.not_before = $null; $r.peak_gb = $null
    $r.end = $null; $r.good = $false; $r.unrecorded = @()
    $r.planned_end = ConvertFrom-PassUtc $EndUtc
    $r.why = 'running'
    return $r
}

function Complete-PassRecord {
    <#
      .SYNOPSIS
      The record at the end of the updater: is this pass finished for the day, or does the next guard tick start it again?

      $Kind '' = the updater ended by itself; 'end' = its hard end; 'hang' and 'memory' as in Get-PassWatchVerdict;
      'runs' = it had to be stopped and could not be: its source is not named as stopped, and the pass is not good.
      - It went through its list, or its time is over: done. A big pass that opened no more units because of turn 2 is not
        done: it goes on after turn 2.
      - Stopped as hung or too large, or it broke off with a unit open: the open source is left out for the rest of the
        day and a new process does the others - restarts_per_day times, then the pass is done, with the reason.
      - It ended before it opened a unit, with an error (the writer lock, a bad registry): again after a wait of 0.5 h,
        1 h, 2 h, 4 h, until the end of the pass.
      end = done, nothing_due, clock (the hard end, or no new unit because of turn 2) or failed. good = it advanced
      something, also when the clock stopped it (D3), or nothing was due and it ended with code 0 (D1). A pass whose progress
      is unknown ($Advanced is $null) is never good, whatever else it did; the same for an updater whose exit code is
      unknown (125 from the launcher, 'unknown' in the record). The red limit of the heartbeat reads
      last_ok_ended, the end of the last good pass.
    #>
    param(
        [object] $Record, [object] $Units, [object] $Settings, [string] $Kind, [int] $Rc, [string] $OpenSource, [int] $Opened,
        [AllowNull()][object] $Advanced, [AllowNull()][object] $PeakGb, [DateTime] $NowUtc
    )
    $r = $Record | Select-Object *
    $r.ended = ConvertFrom-PassUtc $NowUtc
    $r.rc = $Rc
    $r.advanced = $Advanced
    $r.peak_gb = $PeakGb
    $r.not_reached = @($Units.NotReached)
    $r.later = @($Units.Later)
    $r.good = ($null -ne $Advanced -and [int]$Advanced -gt 0)
    if ($r.good) { $r.empty = 0 }
    if ($Kind -eq 'end') {
        $r.done = $true
        $r.end = 'clock'
        $r.why = 'the hard end of the pass'
    } elseif ($Kind -eq '' -and $Units.Complete) {
        $r.done = -not $Units.Held
        $r.end = 'done'
        $r.why = 'it went through its list'
        if ($Units.Held) { $r.end = 'clock'; $r.why = 'it opens no new unit until turn 2 of the daily sources is over' }
        # also the part of a big pass after turn 2, or a new process after a stop, that finds the rest done
        if ($Units.Due -eq 0 -or ($Opened -eq 0 -and @($r.not_reached).Count -eq 0 -and @($r.later).Count -eq 0)) { $r.end = 'nothing_due'; $r.good = ($Rc -eq 0 -and $null -ne $Advanced); $r.why = 'nothing was due' }
    } elseif ($Kind -eq '' -and $Opened -eq 0 -and $Rc -ne 0) {
        $r.end = 'failed'; $r.good = $false
        $r.empty = [int]$r.empty + 1
        $wait = 0.5 * [math]::Pow(2, [math]::Min([int]$r.empty, 4) - 1)
        $r.not_before = ConvertFrom-PassUtc $NowUtc.AddHours($wait)
        $r.why = 'the updater stopped with code ' + $Rc + ' before it opened a unit; again after ' + $wait + ' h'
    } else {
        $r.end = 'failed'
        $r.restarts = [int]$r.restarts + 1
        $what = 'the updater broke off'
        if ($Kind -eq 'hang') { $what = 'stopped: a unit made no step' }
        if ($Kind -eq 'memory') { $what = 'stopped: too much memory' }
        if ($Kind -eq 'runs') { $what = 'the updater could not be ended and still runs' }
        if ($OpenSource -and $Kind -ne 'runs') {
            if (@($r.stopped) -notcontains $OpenSource) { $r.stopped = @(@($r.stopped) + $OpenSource) }
            $what += ' (' + $OpenSource + ', left out for the rest of the day)'
        }
        if ($r.restarts -gt [int]$Settings.stop_unit.restarts_per_day) {
            $r.done = $true
            $r.why = $what + '; ' + $r.restarts + ' stops today, so no further start'
        } else { $r.why = $what + '; a new process does the others' }
    }
    if ($Rc -eq 125) { $r.rc = 'unknown'; $r.good = $false; $r.why += '; its end code is unknown' }
    if ($r.good) { $r.last_ok_ended = $r.ended }
    return $r
}
