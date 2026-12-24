// Planted faults for tools/desktop_pass_plan.ps1: each broken copy must make tools/test_desktop_pass_plan.ps1 fail.
// node tools/test_desktop_pass_plan.mutants.js <a folder for the copies> [first] [after the last]
const fs = require('fs'), path = require('path'), cp = require('child_process');
const out = process.argv[2], from = +(process.argv[3] || 0), to = +(process.argv[4] || 999);
if (!out) { console.error('give a folder for the copies'); process.exit(2); }
const src = fs.readFileSync(path.join(__dirname, 'desktop_pass_plan.ps1'), 'utf8').replace(/\r\n/g, '\n');
const M = [
  ['C2 the day is the UTC day', '[TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::SpecifyKind($NowUtc, [DateTimeKind]::Utc), $Zone).ToString(', '$NowUtc.AddHours(12).ToString('],
  ['C2 the done of another day counts', '$Record.day -eq $Day -and $Record.done', '$Record.done'],
  ['C2 a fixed offset instead of the zone', 'return [TimeZoneInfo]::ConvertTimeToUtc($t, $Zone)', 'return [DateTime]::SpecifyKind($t.AddHours(6), [DateTimeKind]::Utc)'],
  ['C2 the skipped hour throws', 'if ($Zone.IsInvalidTime($t)) { $t = $t.AddHours(1) }', '', true],
  ['C2 the second of the two hours', 'Sort-Object -Descending)[0]\n        return', 'Sort-Object)[0]\n        return'],
  ['C2 a wait of yesterday holds today', 'if ($m[3].day -eq $m[1]) { $nb =', 'if ($true) { $nb ='],
  ['C3 the big pass goes first', "if ($NowUtc -ge $secondStart -and $NowUtc -lt $bigEnd) { $may +=", "if ($NowUtc -ge $bigEnd) { $may +="],
  ['C3 turn 2 is done with the small pass', "@('second', $day, $bigEnd, $Second)", "@('second', $day, $bigEnd, $Small)"],
  ['C5 the big pass needs the small one', '$NowUtc -ge $bigStart -or', '$false -or'],
  ['C5 the small pass has no end', "@('small', $day, $smallEnd, $Small)", "@('small', $day, $bigEnd, $Small)"],
  ['C5 the big pass starts beside an open small one', '(Test-PassDone -Record $Small -Day $day)', '$true'],
  ['C6 the stopped source is not kept', '$r.stopped = @(@($r.stopped) + $OpenSource)', '$null = 0'],
  ['C6 no limit of the restarts', '$r.restarts -gt [int]$Settings.stop_unit.restarts_per_day', '$false'],
  ['C6 one restart too few', '$r.restarts -gt [int]$Settings', '$r.restarts -ge [int]$Settings'],
  ['C6 the stopped source stays out for ever', '$r.stopped = @(); $r.not_reached = @(); $r.later = @()\n', '$r.not_reached = @(); $r.later = @()\n'],
  ['C6 a hang ends the pass', "$r.end = 'failed'\n        $r.restarts", "$r.end = 'failed'; $r.done = $true\n        $r.restarts"],
  ['C6 the limit of the unit is not used', '{ $Watch.Limit = $Watch.NextLimit[$key] }', '{ }'],
  ['C6 a log that cannot be read is a hang', '$Watch.Readable -and $quiet', '$quiet'],
  ['C6 a step line of the source is not read', "-ceq $Watch.Open) { $Watch.LastStepUtc = $NowUtc }", '-ceq $Watch.Open) { }'],
  ['C6 the step of another source counts', "$Watch.Open -ne '' -and $Matches[1] -ceq $Watch.Open", '$true'],
  ['C6 a closed unit stays open', "$Watch.Open = ''; $Watch.Limit = $Watch.Default; $Watch.LastStepUtc = $NowUtc", '$Watch.LastStepUtc = $NowUtc'],
  ['C6 half a line is a line', '$i -lt $parts.Count - 1; $i++', '$i -lt $parts.Count; $i++'],
  ['L2 the drain counts as a unit', "if ($l -notmatch '\\(csv retry drain\\)') {", 'if ($true) {'],
  ['C8 the measured backup is not used', 'if ($null -eq $Settings.backup.minutes) { return', 'if ($true) { return'],
  ['C8 no margin before the backup', '+ [double]$Settings.backup.margin_minutes)', ')'],
  ['C8 a big pass that ends after midnight is lost', "if ($NowUtc -lt $lateEnd) { $may", 'if ($false) { $may'],
  ['C9 the pass never waits for memory', 'Wait = ([double]$FreeGb -lt $min)', 'Wait = $false'],
  ['C9 no memory limit', '[double]$Watch.TreeGb -gt $MaxGb', '$false'],
  ['D1 a pass with nothing due is not good', "$r.good = ($Rc -eq 0 -and $null -ne $Advanced); $r.why", '$r.why'],
  ['an updater that still runs is named as stopped', "if ($OpenSource -and $Kind -ne 'runs') {", 'if ($OpenSource) {'],
  ['an unknown exit code is good', "$r.rc = 'unknown'; $r.good = $false;", "$r.rc = 'unknown';"],
  ['D1 nothing due is good with an error too', '$r.good = ($Rc -eq 0 -and', '$r.good = ($true -and'],
  ['nothing due and an unknown progress is good', '$r.good = ($Rc -eq 0 -and $null -ne $Advanced)', '$r.good = ($Rc -eq 0)'],
  ['a refused source does not count', "@($r.not_reached).Count -eq 0 -and", '$true -and'],
  ['D3 a pass that the clock stopped is not good', "$r.end = 'clock'\n", "$r.end = 'clock'; $r.good = $false\n"],
  ['D3 good without progress', '$r.good = ($null -ne $Advanced -and [int]$Advanced -gt 0)', '$r.good = $true'],
  ['a good pass leaves no stamp', 'if ($r.good) { $r.last_ok_ended = $r.ended }', ''],
  ['turn 2 ends the big pass for the day', '$r.done = -not $Units.Held', '$r.done = $true'],
  ['a crash with a unit open waits like a held lock', "$Opened -eq 0 -and $Rc -ne 0", '$Rc -ne 0'],
  ['an empty start does not wait', '$r.not_before = ConvertFrom-PassUtc $NowUtc.AddHours($wait)', ''],
  ['the wait does not grow', '0.5 * [math]::Pow(2, [math]::Min([int]$r.empty, 4) - 1)', '0.5'],
  ['a cut is not seen', '{ $r.cuts = [int]$Before.cuts + 1 }', '{ }'],
  ['the daily sources left over are lost', "@($j.daily) -contains $_", '$false'],
  ['Q1 the lists of an earlier process count', '$null -ne $since -and $wrote -ge $since)', '$null -ne $since)'],
  ['Q1 the lists of this process do not count', '$wrote -ge $since)', '$wrote -gt $since)'],
  ['a short backup is accepted', '$s.backup.margin_minutes + 15 -gt $m.last_start', '$s.backup.margin_minutes -gt $m.last_start'],
  ['a long backup is accepted', '$m.last_start + $s.backup.minutes -gt $m.end_by', '$m.last_start -gt $m.end_by'],
  ['the quiet file holds for ever', '$NowUtc -ge $until -or', '$false -or'],
  ['swap: HOLD is not read', 'if (Test-Path $HoldPath) { return $o }', ''],
  ['swap: an older night counts', '$j.done -eq $true -and [string]', '$j.done -eq $true -or [string]'],
  ['swap: it waits for ever', '.TotalMinutes -lt $MaxMinutes)', '.TotalMinutes -lt 99999)'],
  ['a bad hour is accepted', "\"$v\" -notmatch", "$false -and \"$v\" -notmatch"],
  ['a missing limit is accepted', '-not ($p[0] -is [int] -or', '$false -and -not ($p[0] -is [int] -or'],
];
let bad = 0, ran = 0;
// the fourth value: this fault may show as an exception of the test itself
M.forEach(([name, a, b, throws], i) => {
  if (i < from || i >= to) return;
  ran++;
  if (src.split(a).length !== 2) { console.log(`WRONG | ${name} | the text is there ${src.split(a).length - 1} times`); bad++; return; }
  const f = path.join(out, `plan_m${i}.ps1`);
  fs.writeFileSync(f, src.split(a).join(b));
  const r = cp.spawnSync('powershell', ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File',
    path.join(__dirname, 'test_desktop_pass_plan.ps1'), '-Functions', f], { encoding: 'utf8', timeout: 120000 });
  const threw = throws && r.status === 1 && /invalid time/.test(r.stderr), whole = /^\d+ of \d+ as wanted/m.test(r.stdout) || (r.status === 1 && r.stderr.trim() !== '');   // or its own error
  const caught = threw || (r.status === 1 && whole && /WRONG \| /.test(r.stdout));       // by a case, not by a copy that does not load
  if (!caught) bad++;
  if (!caught && !whole) { console.log(`NOT MEASURED | ${name} | the test did not end by itself (code ${r.status}, signal ${r.signal}): run it again, with more time`); fs.unlinkSync(f); return; }
  console.log(`${caught ? 'caught' : 'WRONG '} | ${name} | ${(r.stdout.match(/WRONG \| [^|]*/) || [(r.stderr || '').trim().split('\n')[0]])[0]}`);
  fs.unlinkSync(f);
});
console.log(`${new Date().toISOString()} ${ran - bad} of ${ran} planted faults caught`);
process.exit(bad ? 1 : 0);
