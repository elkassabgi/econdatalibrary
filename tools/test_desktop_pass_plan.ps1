# test_desktop_pass_plan.ps1 - the pass plan (tools/desktop_pass_plan.ps1) in the real PowerShell. ASCII only.
# powershell -NoProfile -ExecutionPolicy Bypass -File tools\test_desktop_pass_plan.ps1 [-Functions <another copy>]
# Exit 0 = every case as wanted. tools/test_desktop_pass_plan.mutants.js runs it over broken copies, which must fail.
param([string] $Functions = (Join-Path $PSScriptRoot 'desktop_pass_plan.ps1'))
$ErrorActionPreference = 'Stop'
. $Functions
$script:bad = 0; $script:n = 0
function Check([string] $Name, $Got, $Want) {
    $script:n++
    if ("$Got" -cne "$Want") { $script:bad++; Write-Output ("WRONG | " + $Name + " | got '" + $Got + "' want '" + $Want + "'") }
}
$file = Join-Path (Split-Path -Parent $PSScriptRoot) 'configs\desktop_passes.json'
$set = Get-PassSettings -Path $file
$zone = Get-PassTimeZone -Name $set.timezone
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ('dpp_' + $PID)
$null = New-Item -ItemType Directory -Path $tmp -Force
function Utc([string] $Local) { $p = $Local -split ' '; return Get-PassClock -Day $p[0] -Clock $p[1] -Zone $zone }
function Rec([hashtable] $h) { $r = Get-PassRecord -Path (Join-Path $tmp 'none.json'); foreach ($k in $h.Keys) { $r.$k = $h[$k] }; return $r }
$none = Rec @{}
function Plan([string] $Local, $s = $none, $t = $none, $b = $none, $use = $set) {
    Get-PassPlan -NowUtc (Utc $Local) -Settings $use -Small $s -Second $t -Big $b -Manual $false
}
function Short($p) { $e = ''; if ($p.EndUtc) { $e = [TimeZoneInfo]::ConvertTimeFromUtc($p.EndUtc, $zone).ToString('MM-dd HH:mm') }; return ($p.Pass + ' ' + $p.Day + ' ' + $e) }

try {
# --- the day (2026-12-23 is a Wednesday, winter time)
$d = '2026-12-23'
$sd = Rec @{ day = $d; done = $true }
Check 'before six nothing' (Plan "$d 05:59").Pass 'none'
Check 'and it says until when' (ConvertFrom-PassUtc (Plan "$d 05:59").NextUtc) '2026-12-23T12:00:00Z'
Check 'at six the small pass' (Short (Plan "$d 06:00")) "small $d 12-23 14:00"
Check 'the small pass of yesterday ended late: due again at six (C2)' (Short (Plan "$d 06:00" (Rec @{ day = '2026-12-22'; done = $true; ended = '2026-12-22T20:00:00Z' }))) "small $d 12-23 14:00"
Check 'computer came back at eleven: small, still to 14:00 (C2)' (Short (Plan "$d 11:00" (Rec @{ day = $d; started = '2026-12-23T12:01:00Z' }))) "small $d 12-23 14:00"
Check 'cut by a restart at 07:10: small again the same day (C8)' (Short (Plan "$d 07:15" (Rec @{ day = $d; started = '2026-12-23T12:01:00Z' }))) "small $d 12-23 14:00"
Check 'the small pass is done early: the big pass may start' (Short (Plan "$d 09:30" $sd)) "big $d 12-23 23:30"
Check 'the small pass is not done: no big pass before 14:00' (Short (Plan "$d 13:50" (Rec @{ day = $d; not_before = '2026-12-23T19:59:00Z' }))) "none $d "
Check 'at 14:00 the big pass, whatever the small one did (C5)' (Short (Plan "$d 14:00" (Rec @{ day = $d; started = '2026-12-23T12:01:00Z'; empty = 5; not_before = '2026-12-24T02:00:00Z' }))) "big $d 12-23 23:30"
Check 'no small pass was made at all: big at 14:00' (Short (Plan "$d 14:00")) "big $d 12-23 23:30"
Check 'at 18:00 turn 2 first (C3)' (Short (Plan "$d 18:00" $sd)) "second $d 12-23 23:30"
Check 'turn 2 after a long big unit, 22:40 (D6)' (Short (Plan "$d 22:40" $sd)) "second $d 12-23 23:30"
Check 'turn 2 is done: the big pass goes on' (Short (Plan "$d 19:10" $sd (Rec @{ day = $d; done = $true }) (Rec @{ day = $d }))) "big $d 12-23 23:30"
Check 'all done at 20:00: none, until six' (ConvertFrom-PassUtc (Plan "$d 20:00" $sd (Rec @{ day = $d; done = $true }) (Rec @{ day = $d; done = $true })).NextUtc) '2026-12-24T12:00:00Z'
Check 'all done at 16:00: ask again at 18:00' (ConvertFrom-PassUtc (Plan "$d 16:00" $sd $none (Rec @{ day = $d; done = $true })).NextUtc) '2026-12-24T00:00:00Z'
Check 'no start in the last 15 minutes' (Plan "$d 23:16" $sd).Pass 'none'
Check 'nothing at night' (Plan "2026-12-24 01:00" $sd).Pass 'none'
Check 'a wait after an empty start holds' (Plan "$d 06:20" (Rec @{ day = $d; not_before = '2026-12-23T12:35:00Z' })).Pass 'none'
Check 'and names its own end' (ConvertFrom-PassUtc (Plan "$d 06:20" (Rec @{ day = $d; not_before = '2026-12-23T12:35:00Z' })).NextUtc) '2026-12-23T12:35:00Z'
Check 'a wait of yesterday says nothing today' (Plan "$d 06:20" (Rec @{ day = '2026-12-22'; not_before = '2026-12-24T12:35:00Z' })).Pass 'small'
Check 'a manual run is a manual run' (Get-PassPlan -NowUtc (Utc "$d 03:00") -Settings $set -Small $none -Second $none -Big $none -Manual $true).Pass 'manual'

# --- both clock changes (C2): 2026-11-01 02:00 back, 2027-03-14 02:00 forward
Check 'autumn: six o clock is 12:00Z after the change' (ConvertFrom-PassUtc (Utc '2026-11-01 06:00')) '2026-11-01T12:00:00Z'
Check 'autumn: the day before it is 11:00Z' (ConvertFrom-PassUtc (Utc '2026-10-31 06:00')) '2026-10-31T11:00:00Z'
Check 'autumn: small on the day of the change' (Short (Plan '2026-11-01 06:00' (Rec @{ day = '2026-10-31'; done = $true }))) 'small 2026-11-01 11-01 14:00'
Check 'autumn: 05:59 is still nothing' (Plan '2026-11-01 05:59' (Rec @{ day = '2026-10-31'; done = $true })).Pass 'none'
Check 'spring: six o clock is 11:00Z after the change' (ConvertFrom-PassUtc (Utc '2027-03-14 06:00')) '2027-03-14T11:00:00Z'
Check 'spring: small on the day of the change' (Short (Plan '2027-03-14 06:00' (Rec @{ day = '2027-03-13'; done = $true }))) 'small 2027-03-14 03-14 14:00'
Check 'spring: the night has 23 hours, the wait too' (((Utc '2027-03-14 06:00') - (Utc '2027-03-13 06:00')).TotalHours) 23
Check 'spring: 02:30 does not exist, one hour on' (ConvertFrom-PassUtc (Utc '2027-03-14 02:30')) '2027-03-14T08:30:00Z'
Check 'autumn: 01:30 is the first of the two' (ConvertFrom-PassUtc (Utc '2026-11-01 01:30')) '2026-11-01T06:30:00Z'

# --- the end of the big pass (C8)
$m40 = Get-PassSettings -Path $file; $m40.backup.minutes = 40
# a measured time must leave room for the start (last_start 01:20) and for the end (end_by 01:50) of the backup
foreach ($c in @(@('null', 'accepted'), @('5', 'no start'), @('10', 'no start'), @('24', 'no start'), @('25', 'accepted'), @('30', 'accepted'), @('31', 'no end'), @('40', 'no end'), @('26.5', 'no whole number'), @('0', 'no whole number'), @('481', 'no whole number'), @('"26"', 'no whole number'), @('true', 'no whole number'))) {
    $tf = Join-Path ([IO.Path]::GetTempPath()) ('passes_' + [guid]::NewGuid().ToString('N') + '.json')
    [IO.File]::WriteAllText($tf, [IO.File]::ReadAllText($file).Replace('"minutes": null', '"minutes": ' + $c[0]))
    try { $null = Get-PassSettings -Path $tf; $got = 'accepted' }
    catch { $got = if ("$_" -match 'no backup would start') { 'no start' } elseif ("$_" -match 'after backup.end_by') { 'no end' } elseif ("$_" -match 'whole number from 1 to 480') { 'no whole number' } else { "$_" } }
    finally { Remove-Item $tf -Force }
    Check ('a backup of ' + $c[0] + ' min') $got $c[1]
}
Check 'backup not measured: 23:30' (ConvertFrom-PassUtc (Get-BigPassEnd -Settings $set -Day $d -Zone $zone)) '2026-12-24T05:30:00Z'
Check 'backup of 40 min: 00:50' (Short (Plan "$d 20:00" $sd (Rec @{ day = $d; done = $true }) $none $m40)) "big $d 12-24 00:50"
Check 'after midnight it is still the big pass of its day' (Short (Plan '2026-12-24 00:10' $sd (Rec @{ day = $d; done = $true }) (Rec @{ day = $d }) $m40)) "big $d 12-24 00:50"
Check 'and it is over when it was done' (Plan '2026-12-24 00:10' $sd (Rec @{ day = $d; done = $true }) (Rec @{ day = $d; done = $true }) $m40).Pass 'none'

# --- the record: start
$r = Start-PassRecord -Before $none -Day $d -NowUtc (Utc "$d 06:01") -EndUtc (Utc "$d 14:00")
Check 'start: day, start, end' ("" + $r.day + ' ' + $r.started + ' ' + $r.planned_end + ' ' + $r.done + ' [' + $r.ended + ']') "$d 2026-12-23T12:01:00Z 2026-12-23T20:00:00Z False []"
$r.stopped = @('boc'); $r.restarts = 1; $r.last_ok_ended = 'x'
$r2 = Start-PassRecord -Before $r -Day $d -NowUtc (Utc "$d 07:20") -EndUtc (Utc "$d 14:00")
Check 'second start of the day: cut counted, stopped kept' ("" + $r2.cuts + ' ' + $r2.starts + ' ' + ($r2.stopped -join ',') + ' ' + $r2.first_started + ' ' + $r2.last_ok_ended) '1 2 boc 2026-12-23T12:01:00Z x'
$r3 = Start-PassRecord -Before $r2 -Day '2026-12-24' -NowUtc (Utc '2026-12-24 06:01') -EndUtc (Utc '2026-12-24 14:00')
Check 'the next day: stopped sources come back (C6)' ("" + @($r3.stopped).Count + ' ' + $r3.restarts + ' ' + $r3.cuts + ' ' + $r3.starts + ' ' + $r3.last_ok_ended) '0 0 0 1 x'

# --- the record: end
function Units($complete, $due, $left = @(), $held = $false) { [pscustomobject]@{ Known = $true; Complete = $complete; Held = $held; Due = $due; NotReached = $left; Later = @() } }
function End-Of($u, $kind = '', $rc = 0, $open = '', $opened = 5, $adv = 3, $rec = $r) {
    Complete-PassRecord -Record $rec -Units $u -Settings $set -Kind $kind -Rc $rc -OpenSource $open -Opened $opened -Advanced $adv -PeakGb 1.5 -NowUtc (Utc "$d 09:00")
}
function Say-End($x) { return ("" + $x.done + ' ' + $x.end + ' ' + $x.good + ' ' + $x.restarts + ' [' + (@($x.stopped) -join ',') + '] ' + $x.not_before) }
$r = Start-PassRecord -Before $none -Day $d -NowUtc (Utc "$d 06:01") -EndUtc (Utc "$d 14:00")
Check 'went through its list' (Say-End (End-Of (Units $true 9))) 'True done True 0 [] '
$q = End-Of (Units $true 9) '' 125
Check 'the exit code is unknown: said, not good, no stamp' ((Say-End $q) + '|' + $q.rc + '|' + $q.why + '|' + $q.last_ok_ended) 'True done False 0 [] |unknown|it went through its list; its end code is unknown|'
$q = End-Of (Units $false 9) 'runs' 125 'boc'
Check 'an updater that cannot be ended is not named as stopped' ((Say-End $q) + '|' + ($q.why -match 'could not be ended and still runs')) 'False failed False 1 [] |True'
Check 'some units failed, code 1: still done' (Say-End (End-Of (Units $true 9) '' 1)) 'True done True 0 [] '
Check 'went through its list and nothing advanced: not good' (Say-End (End-Of (Units $true 9) '' 0 '' 5 0)) 'True done False 0 [] '
Check 'the progress cannot be read: not good' (Say-End (End-Of (Units $true 9) '' 0 '' 5 $null)) 'True done False 0 [] '
Check 'nothing due, code 0: good (D1)' (Say-End (End-Of (Units $true 0) '' 0 '' 0 0)) 'True nothing_due True 0 [] '
Check 'nothing due, but the progress is unknown: not good' (Say-End (End-Of (Units $true 0) '' 0 '' 0 $null)) 'True nothing_due False 0 [] '
Check 'nothing due and an error: not good' (Say-End (End-Of (Units $true 0) '' 1 '' 0 0)) 'True nothing_due False 0 [] '
Check 'the part after turn 2 finds nothing left: good' (Say-End (End-Of (Units $true 9) '' 0 '' 0 0)) 'True nothing_due True 0 [] '
Check 'nothing opened, but a source was refused: not good' (Say-End (End-Of (Units $true 9 @('oecd')) '' 0 '' 0 0)) 'True done False 0 [] '
Check 'hard end with progress: good, stamped (D3)' (Say-End (End-Of (Units $false 90 @('a')) 'end' 124 'a' 40 30)) 'True clock True 0 [] '
Check 'and the stamp is its end' (End-Of (Units $false 90) 'end' 124 'a' 40 30).last_ok_ended '2026-12-23T15:00:00Z'
Check 'hard end without progress: not good' (Say-End (End-Of (Units $false 90) 'end' 124 'a' 1 0)) 'True clock False 0 [] '
Check 'and no stamp' (End-Of (Units $false 90) 'end' 124 'a' 1 0).last_ok_ended ''
Check 'big pass holds for turn 2: goes on later' (Say-End (End-Of (Units $true 9 @('x') $true))) 'False clock True 0 [] '
$h = End-Of (Units $false 90) 'hang' 124 'boc' 4 3
Check 'hung unit: left out, not done (C6)' (Say-End $h) 'False failed True 1 [boc] '
$h = End-Of (Units $false 90) 'hang' 124 'dst' 4 3 $h
$h = End-Of (Units $false 90) 'memory' 124 'eia' 4 3 $h
Check 'the third stop: a new start is allowed' (Say-End $h) 'False failed True 3 [boc,dst,eia] '
$h = End-Of (Units $false 90) 'hang' 124 'ecb' 4 3 $h
Check 'the fourth stop: no further start (C6)' (Say-End $h) 'True failed True 4 [boc,dst,eia,ecb] '
Check 'it broke off with a unit open' (Say-End (End-Of (Units $false 90) '' -1073741819 'ons' 4 3)) 'False failed True 1 [ons] '
$e = End-Of (Units $false 0) '' 1 '' 0 0
Check 'no unit opened, an error: again after 30 min' (Say-End $e) 'False failed False 0 [] 2026-12-23T15:30:00Z'
$e = End-Of (Units $false 0) '' 1 '' 0 0 $e
Check 'and then after an hour' (Say-End $e) 'False failed False 0 [] 2026-12-23T16:00:00Z'

# --- a record on the disk
$f = Join-Path $tmp 'r.json'
Save-PassRecord -Path $f -Record $h; Save-PassRecord -Path $f -Record $h
$back = Get-PassRecord -Path $f
Check 'a record comes back as it was' ("" + $back.day + ' ' + ($back.stopped -join ',') + ' ' + $back.done + ' ' + $back.restarts + ' ' + $back.good) "$d boc,dst,eia,ecb True 4 True"
$one = End-Of (Units $false 90) 'hang' 124 'boc' 4 3
Save-PassRecord -Path $f -Record $one
Check 'one stopped source is written as a list' ([regex]::IsMatch([System.IO.File]::ReadAllText($f), '"stopped":\s*\[\s*"boc"\s*\]')) 'True'
Check 'and is one source when it is read' (@((Get-PassRecord -Path $f).stopped).Count) 1
[System.IO.File]::WriteAllText($f, '{"day": "2026-12-')
Check 'half a record is no record: the pass is due' (Plan "$d 06:00" (Get-PassRecord -Path $f)).Pass 'small'

# --- the units file
$u = Join-Path $tmp 'u.json'
[System.IO.File]::WriteAllText($u, '{"daily":["boc","ecb"],"days":{"2026-12-23":{"small":{"due":["boc","ecb","abs"],"attempted":["ecb"],"complete":true,"held":false,"written":"2026-12-23T18:00:00Z"}}}}')
$x = Get-PassUnits -Path $u -Day $d -Pass 'small' -SinceUtc '2026-12-23T18:00:00Z'
Check 'due, later, not reached' ("" + $x.Complete + ' ' + $x.Due + ' ' + ($x.Later -join ',') + ' ' + ($x.NotReached -join ',')) 'True 3 boc abs'
Check 'another day: not known, not complete' ("" + (Get-PassUnits -Path $u -Day '2026-12-22' -Pass 'small').Complete + (Get-PassUnits -Path $u -Day '2026-12-22' -Pass 'small').Known) 'FalseFalse'

# Q1: after turn 2 a new big process dies before it writes its lists; the file still says "complete, held" of the one before
[System.IO.File]::WriteAllText($u, '{"daily":[],"days":{"2026-12-23":{"big":{"due":["x","y"],"attempted":["x"],"complete":true,"held":true,"written":"2026-12-23T23:55:00Z"}}}}')
$x = Get-PassUnits -Path $u -Day $d -Pass 'big' -SinceUtc '2026-12-23T23:00:00Z'
Check 'units of this process count' ("" + $x.Complete + $x.Held) 'TrueTrue'
$x = Get-PassUnits -Path $u -Day $d -Pass 'big' -SinceUtc '2026-12-24T00:30:00Z'
Check 'units of the process before do not; its lists stay' ("" + $x.Complete + $x.Held + ' ' + ($x.NotReached -join ',')) 'FalseFalse y'
Check 'a big pass that dies at its start after turn 2 waits, with the reason (Q1)' (Say-End (End-Of $x '' 1 '' 0 0)) 'False failed False 0 [] 2026-12-23T15:30:00Z'
Check 'no start time: nothing is believed' ("" + (Get-PassUnits -Path $u -Day $d -Pass 'big').Complete) 'False'

# --- the watch over the updater's log
$log = Join-Path $tmp 'up.log'
$t0 = Utc "$d 06:00"
$w = New-PassWatch -NowUtc $t0 -NoStepMinutes 90
$enc = New-Object System.Text.UTF8Encoding($false)
function Add-Log([string] $Text) { [System.IO.File]::AppendAllText($log, $Text, $enc) }
Update-PassWatch -Watch $w -Path $log -NowUtc $t0.AddMinutes(100)
Check 'a log that is not there is no hang' (Get-PassWatchVerdict -Watch $w -NowUtc $t0.AddMinutes(100) -MaxGb 50).Kind ''
Add-Log "[orchestrator] STEP LIMIT eia/_all 207`n[orchestrator] >>> eia/_all (strategy=x, cadence=daily)`n"
Update-PassWatch -Watch $w -Path $log -NowUtc $t0
Check 'the open unit and its own limit' ("" + $w.Open + ' ' + $w.Limit + ' ' + $w.Opened) 'eia 207 1'
$sb = New-Object System.Text.StringBuilder; for ($i = 0; $i -lt 6000; $i++) { $null = $sb.Append("  a line of the fetcher $i`n") }
Add-Log $sb.ToString()
Update-PassWatch -Watch $w -Path $log -NowUtc $t0.AddMinutes(206)
Check '206 min is under its limit' (Get-PassWatchVerdict -Watch $w -NowUtc $t0.AddMinutes(206) -MaxGb 50).Kind ''
Check '208 min is a hang, also after 6000 lines' (Get-PassWatchVerdict -Watch $w -NowUtc $t0.AddMinutes(208) -MaxGb 50).Kind 'hang'
Add-Log "[orchestrator] <<< eia/_all took 9s`n[orchestrator] >>> eia/_all (csv retry dr"
Update-PassWatch -Watch $w -Path $log -NowUtc $t0.AddMinutes(210)
Check 'a closed unit is no longer open' ("[" + $w.Open + '] ' + $w.Limit) '[] 90'
Add-Log "ain)`n"
Update-PassWatch -Watch $w -Path $log -NowUtc $t0.AddMinutes(211)
Check 'a csv retry drain is a step, not an opened unit (L2)' ("" + $w.Open + ' ' + $w.Opened + ' ' + $w.Limit) 'eia 1 90'
# a source that prints its own steps (usda): only the open one, and only the time moves
$s = New-PassWatch -NowUtc $t0 -NoStepMinutes 90
$steps = Join-Path $tmp 'steps.log'
function Step-Of([string] $Text, [int] $Min) { [System.IO.File]::AppendAllText($steps, $Text, $enc); Update-PassWatch -Watch $s -Path $steps -NowUtc $t0.AddMinutes($Min) }
Step-Of "[orchestrator] >>> usda/_all (strategy=full, cadence=weekly)`n" 0
Step-Of "[orchestrator] STEP usda/_all cube 3 of 9`n" 80
Check 'a step line of the open source counts, and changes nothing else' ("" + (Get-PassWatchVerdict -Watch $s -NowUtc $t0.AddMinutes(169) -MaxGb 50).Kind + '|' + $s.Open + ' ' + $s.Opened + ' ' + $s.Limit) '|usda 1 90'
Check 'and 91 min after it is a hang' (Get-PassWatchVerdict -Watch $s -NowUtc $t0.AddMinutes(171) -MaxGb 50).Kind 'hang'
Step-Of "[orchestrator] STEP other/_all x`n[orchestrator] STEP LIMIT usda/_all 200`n  STEP usda/_all inside a text`n[orchestrator] STEP usda without a unit`n" 160
Check 'the step of another source, a limit and other texts do not count' ("" + (Get-PassWatchVerdict -Watch $s -NowUtc $t0.AddMinutes(171) -MaxGb 50).Kind + ' ' + $s.Limit) 'hang 90'
$w.TreeGb = 60
Check 'too much memory' ((Get-PassWatchVerdict -Watch $w -NowUtc $t0.AddMinutes(212) -MaxGb 50).Kind) 'memory'
Check 'memory of this very process is a number' ((Get-PassTreeGb -RootPid $PID) -gt 0) 'True'
Check 'memory of no process is not known' ($null -eq (Get-PassTreeGb -RootPid 999999)) 'True'

# --- memory before the start (C9)
Check 'below the limit it waits' (Get-PassMemoryWait -FreeGb 59.9 -Settings $set -Pass 'small').Wait 'True'
Check 'at the limit it starts' (Get-PassMemoryWait -FreeGb 60 -Settings $set -Pass 'small').Wait 'False'
Check 'not known: it starts' (Get-PassMemoryWait -FreeGb $null -Settings $set -Pass 'small').Wait 'False'

# --- the quiet file
$q = Join-Path $tmp 'q'
Check 'no file: ask' (Test-PassQuiet -Path $q -SettingsPath $file -NowUtc $t0) 'False'
Save-PassQuiet -Path $q -UntilUtc $t0.AddHours(3)
Check 'before its time: quiet' (Test-PassQuiet -Path $q -SettingsPath $file -NowUtc $t0) 'True'
Check 'at its time: ask' (Test-PassQuiet -Path $q -SettingsPath $file -NowUtc $t0.AddHours(3)) 'False'
Save-PassQuiet -Path $q -UntilUtc $t0.AddDays(9)
Check 'nine days ahead is a damaged file: ask' (Test-PassQuiet -Path $q -SettingsPath $file -NowUtc $t0) 'False'
$late = Join-Path $tmp 's.json'; Copy-Item $file $late; Save-PassQuiet -Path $q -UntilUtc $t0.AddHours(3); (Get-Item $late).LastWriteTimeUtc = [DateTime]::UtcNow.AddMinutes(1)
Check 'the settings are newer: ask' (Test-PassQuiet -Path $q -SettingsPath $late -NowUtc $t0) 'False'

# --- settings that must stop the launcher
$text = [System.IO.File]::ReadAllText($file)
foreach ($c in @(@('an hour that is none', '"end": "14:00"', '"end": "25:00"'), @('minutes that are none', '"end": "23:30"', '"end": "23:99"'), @('the small end after the big start', '"end": "14:00"', '"end": "15:00"'),
                 @('no limit', '"no_step_minutes": 90,', ''), @('a limit as text', '"no_step_minutes": 90', '"no_step_minutes": "90"'),
                 @('an unknown zone', 'America/Chicago', 'America/Chicagoo'), @('no python', 'python.exe"', 'python"'),
                 @('a backup time of zero', '"minutes": null', '"minutes": 0'), @('no backup time at all', '"minutes": null,', ''),
                 @('no memory limit', '"max_pass": {"small": 50, ', '"max_pass": {'))) {
    $p = Join-Path $tmp 'bad.json'
    if (($text -split [regex]::Escape($c[1])).Count -ne 2) { Check ('the test text of: ' + $c[0]) 'not found once' '' }
    [System.IO.File]::WriteAllText($p, $text.Replace($c[1], $c[2]))
    $got = 'accepted'; try { $null = Get-PassSettings -Path $p } catch { $got = 'refused' }
    Check ('settings refused: ' + $c[0]) $got 'refused'
}
# the highest memory of each source (the proof of C14 reads it)
$pk = New-PassWatch -NowUtc ([DateTime]::UtcNow) -NoStepMinutes 90
foreach ($x in @(@('aa', 1.5), @('aa', 3.25), @('aa', 2), @('', 9), @('bb', 4), @('cc', $null))) { $pk.Open = $x[0]; $pk.TreeGb = $x[1]; Add-PassUnitPeak -Watch $pk }
Check 'peak memory of each source'                   (Get-PassPeakText -Watch $pk) 'bb 4, aa 3.25'
# THE CATALOGUE SWAP (T0 plan (i)3): the first big pass of the day waits for the night before, one hour at the most
$sw = Join-Path $tmp 'swap.json'; $ho = Join-Path $tmp 'swap.HOLD'; $wa = Join-Path $tmp 'big.wait'
$t0 = [DateTime]::SpecifyKind([DateTime]'2026-12-28T20:00:00', [DateTimeKind]::Utc)
function Swap($min, $bigDay) { (Get-PassSwapWait -NowUtc $t0.AddMinutes($min) -Day '2026-12-28' -Big ([pscustomobject]@{ day = $bigDay }) -SwapPath $sw -HoldPath $ho -WaitPath $wa).Wait }
Check 'swap: no line of it: wait'                    (Swap 0 '2026-12-27') 'True'
Check 'swap: still waiting after 59 min'             (Swap 59 '2026-12-27') 'True'
Check 'swap: 60 min at the most'                     (Swap 60 '2026-12-27') 'False'
Check 'swap: a big pass that goes on does not wait'  (Swap 5 '2026-12-28') 'False'
[System.IO.File]::WriteAllText($sw, '{"night": "2026-12-27", "done": true}')
Check 'swap: the night before is done'               (Swap 5 '2026-12-27') 'False'
[System.IO.File]::WriteAllText($sw, '{"night": "2026-12-27", "done": false}')
Check 'swap: it runs or tries again'                 (Swap 5 '2026-12-27') 'True'
[System.IO.File]::WriteAllText($sw, '{"night": "2026-12-26", "done": true}')
Check 'swap: an older night does not count'          (Swap 5 '2026-12-27') 'True'
[System.IO.File]::WriteAllText($ho, 'a reason')
Check 'swap: on HOLD, no wait'                       (Swap 5 '2026-12-27') 'False'
} finally { Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue }
Write-Output ("" + ($script:n - $script:bad) + " of " + $script:n + " as wanted")
if ($script:bad) { exit 1 }
exit 0
