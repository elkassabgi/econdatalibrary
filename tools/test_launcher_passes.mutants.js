// Planted faults for the limits and the writes of tools/run_local_heavy.ps1 and tools/desktop_pass_plan.ps1: each broken copy
// must make tools/test_launcher_passes.ps1 fail in the case named here.
// node tools/test_launcher_passes.mutants.js <a folder for the copies> [first] [after the last]
const fs = require('fs'), path = require('path'), cp = require('child_process');
const out = process.argv[2], from = +(process.argv[3] || 0), to = +(process.argv[4] || 999);
if (!out) { console.error('give a folder for the copies'); process.exit(2); }
const read = f => fs.readFileSync(path.join(__dirname, f), 'utf8').replace(/\r\n/g, '\n');
const L = 'run_local_heavy.ps1', P = 'desktop_pass_plan.ps1';
const M = [
  ['the log: a held file ends the launcher', 'log', L, '} catch { if ([DateTime]::UtcNow -ge $until) { break } }', '} catch { throw }'],
  ['the log: a lost line is not counted', 'log', L, '    $script:logLost++\n', ''],
  ['the log: the gap is not said', 'log', L, 'if ($script:logLost -gt 0) {', 'if ($script:logLost -gt 9999) {'],
  ['the log: a reader is shut out', 'log', L, '([System.IO.FileShare]::ReadWrite -bor [System.IO.FileShare]::Delete)', '[System.IO.FileShare]::None'],
  ['the lock: one try only', 'log', L, '-or [DateTime]::UtcNow -ge $until) { break }\n        if (Test-Path $script:lockFile)', '-or $true) { break }\n        if (Test-Path $script:lockFile)'],
  ['a write: one try only', 'log', P, 'if ([DateTime]::UtcNow -ge $passWriteUntil) {', 'if ($true) {'],
  ['the stamp: a held file ends the launcher', 'log', L, '$stampFault = Invoke-PassWrite { Set-Content', '$stampFault = & { Set-Content'],
  ['the progress check has no limit', 'stuck', L, "-LimitSec 300 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --diff", "-LimitSec 9999 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --diff"],
  ['the snapshot has no limit', 'stuck', L, "-LimitSec 300 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --snapshot", "-LimitSec 9999 -File $pythonExe (Join-Path $PSScriptRoot 'unit_progress_probe.py') --snapshot"],
  ['the recorder has no limit', 'stuck', L, "-LimitSec 60 -File $pythonExe (Join-Path $PSScriptRoot 'record_killed_unit.py')", "-LimitSec 9999 -File $pythonExe (Join-Path $PSScriptRoot 'record_killed_unit.py')"],
  ['the limit does not end what the program started', 'stuck', P, "if ($File -ne 'taskkill') {", 'if ($false) {'],
  ['an unknown progress counts as good', 'stuck', P, '$r.good = ($null -ne $Advanced -and [int]$Advanced -gt 0)', '$r.good = ($null -eq $Advanced -or [int]$Advanced -gt 0)'],
  ['nobody looks if the updater has ended', 'kill', L, '$stillThere = Stop-PassProcess -Process $proc', "$stillThere = ''"],
  ['an updater that still runs is recorded as stopped', 'kill', L, "$passKind = 'runs'\n", ''],
  ['the publish round: an end at once is not read', 'publish', L, '$pubEnd = Get-PassEarlyEnd -Process $pub -Seconds 10', "$pubEnd = 'runs'"],
  ['the publish round: a missing code is success', 'publish', P, "if ($null -eq $Process.ExitCode) { return 'unknown' }", "if ($null -eq $Process.ExitCode) { return '0' }"],
  ['the handle is read too late', 'code', L, '    $null = $proc.Handle\n', '    Start-Sleep -Milliseconds 1500\n    $null = $proc.Handle\n'],
  ['a missing exit code is a timeout', 'code', L, 'if ($null -eq $rc) { $rc = 125 }', 'if ($null -eq $rc) { $rc = 124 }'],
  ['a missing exit code is success', 'code', L, 'if ($null -eq $rc) { $rc = 125 }', 'if ($null -eq $rc) { $rc = 0 }'],
  ['an unknown exit code stamps the cadence', 'code', L, '($rc -lt 0) -or ($rc -eq 125)', '($rc -lt 0)'],
  ['a stop that was not recorded is lost', 'stuck', L, 'if ($recRc -ne 0) { $passRec.unrecorded', 'if ($false) { $passRec.unrecorded'],
];
let bad = 0, ran = 0;
M.forEach(([name, kase, file, a, b], i) => {
  if (i < from || i >= to) return;
  ran++;
  const src = read(file);
  if (src.split(a).length !== 2) { console.log(`WRONG | ${name} | the text is there ${src.split(a).length - 1} times`); bad++; return; }
  const f = path.join(out, `launcher_m${i}.ps1`);
  fs.writeFileSync(f, src.split(a).join(b));
  const r = cp.spawnSync('powershell', ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File',
    path.join(__dirname, 'test_launcher_passes.ps1'), '-Case', kase, file === L ? '-Launcher' : '-Functions', f], { encoding: 'utf8', timeout: 900000 });
  fs.unlinkSync(f);
  const whole = /^\d+ of \d+ as wanted/m.test(r.stdout), caught = whole && r.status === 1 && /WRONG \| /.test(r.stdout);
  if (!caught) bad++;
  if (!whole) { console.log(`NOT MEASURED | ${name} | the test did not end by itself (code ${r.status}): ${(r.stderr || '').trim().split('\n')[0]}`); return; }
  console.log(`${caught ? 'caught' : 'WRONG '} | ${name} | ${(r.stdout.match(/WRONG \| [^|]*/g) || []).join('; ').replace(/WRONG \| /g, '')}`);
});
console.log(`${new Date().toISOString()} ${ran - bad} of ${ran} planted faults caught`);
process.exit(bad ? 1 : 0);
