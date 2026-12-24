// Each planted fault in run_nightly_backup.ps1 must make test_nightly_backup.ps1 fail.
//   node tools/selfhost/test_nightly_backup.mutants.js <folder for the copies> [first] [after the last]
const fs = require('fs'), path = require('path'), { spawn } = require('child_process');
const [dir, first, last] = process.argv.slice(2);
const src = fs.readFileSync(path.join(__dirname, 'run_nightly_backup.ps1'), 'utf8').replace(/\r\n/g, '\n');
const M = [
  ['before T0 it runs', 'if (-not $cut) { exit 0 }', ''],
  ['no first hour', "if ($now -lt (Get-PassClock -Day $night -Clock $cfg.backup.first_start -Zone $zone)) { $night = Add-PassDays $night -1 }", ''],
  ['no last hour', 'if ($now -ge $lastStart) { exit 0 }', ''],
  ['again after a run of this night', "-and $open -notcontains [string]$rec.reason) { exit 0 }", "-and $false) { exit 0 }"],
  ['busy ends the night', "$open = @('busy', ", '$open = @('],
  ['beside a pass', "(Test-OwnerAlive (Join-Path $logs 'local_heavy.lock')) -or ", ''],
  ['beside a swap', ' -or (Test-ByteLocked $cfg.backup.swap_lock)', ''],
  ['beside a backup by hand', "(Test-ByteLocked (Join-Path $Folder 'backup.lock'))", '$false'],
  ['beside the value check', 'if (Test-ValueCheckRuns) {', 'if ($false) {'],
  ['a later part of the gate delays the backup', 'if (Test-ValueCheckRuns) {', 'if (Test-MarkAlive $gateLock) {'],
  ['the status of another run counts', '[string]$g.pid -ne $id -or ', ''],
  ['the status of a run that ended counts', ' -or $null -ne $g.ended', ''],
  ['any part that ended is enough', "$_.name -eq 'value check' -and ", ''],
  ['a value check that lives on is over', ' -and $_.rc -ne 95', ''],
  ['no limit for the gate', 'if ($now -lt (Get-PassClock -Day $morning -Clock $GATE_WAIT_UNTIL -Zone $zone)) {', 'if ($true) {'],
  ['the limit is silent in the record', '$beside = $true', ''],
  ['a gate that is gone blocks', 'return [bool]($proc -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $x[1])', 'return [bool]$proc'],
  ['an empty gate lock blocks for ever', 'TotalSeconds -lt 60)', 'TotalSeconds -lt 1e9)'],
  ['the gate cannot see the backup', '[IO.File]::WriteAllText($runFile, ', '$null = @('],
  ['the wait ends the night', "'gate_runs', 'folder_not_set'", "'folder_not_set'"],
  ['a lock file alone is enough', '$fs.Lock(0, 1); $fs.Unlock(0, 1)', "throw 'x'"],
  ['two at one time', '[IO.FileShare]::None)', '[IO.FileShare]::ReadWrite)'],
  ['a line of another kind counts', "$j.kind -eq 'nightly' -and ", ''],
  ['the line of last night counts', '-and $at -ge $SinceUtc', ''],
  ['a set made by hand is made again', 'if ($null -ne $line) {', 'if ($false) {'],
  ['the tool is not ended at 02:00', '($hardEnd - (Get-Now)).TotalMilliseconds', '($hardEnd - (Get-Now)).TotalMilliseconds + 60000'],
  ['a refusal is a failure', "{ $result = 'REFUSED'; $reason = 'tool_refused' }", '{ }'],
  ['a failure moves the last good set', "if ($result -eq 'OK' -or", "if ($true -or"],
  ['the folder is not handed over', '$env:ECON_BACKUP_ROOT = $Folder', ''],
  ['another kind', "'--kind', 'nightly'", "'--kind', 'pinned'"],
  ['STOP is not read', "if (Test-Path (Join-Path $logs 'nightly_backup.STOP')) { exit 0 }", ''],
];
const run = ([name, a, b], i) => new Promise(done => {
  if (src.split(a).length !== 2) { console.log('ANCHOR', name); return done('ANCHOR'); }
  const f = path.join(dir, `nightly_mutant_${i}.ps1`);
  fs.writeFileSync(f, src.replace(a, () => b));
  let out = '';
  const p = spawn('powershell', ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', path.join(__dirname, 'test_nightly_backup.ps1'), '-Runner', f, '-FirstOnly']);
  p.stdout.on('data', d => { out += d; });
  p.on('close', c => { fs.unlinkSync(f); const w = out.split(/\r?\n/).find(l => l.startsWith('WRONG')); const r = `${c && w ? 'caught' : 'MISSED'} | ${name} | ${(w || '').slice(0, 110)}`; console.log(r); done(r); });
});
(async () => {
  const todo = M.map((m, i) => [m, i]).slice(+first || 0, last ? +last : undefined);
  const res = await Promise.all(todo.map(([m, i]) => run(m, i)));
  const bad = res.filter(r => !r.startsWith('caught')).length;
  console.log(new Date().toISOString(), `${res.length - bad} of ${res.length} planted faults caught`);
  process.exitCode = bad ? 1 : 0;
})();
