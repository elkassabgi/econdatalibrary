<#
    run_catalogue_swap.ps1 - after T0: starts tools/selfhost/nightly_swap.py, which makes the nightly catalogue swap.

    ASCII ONLY (see tools/run_local_heavy.ps1: Windows PowerShell 5.1 reads a BOM-less .ps1 as ANSI).

    WHO STARTS IT. The guard loop, every 5-minute tick, with -IfDue (tools/machine/RELAUNCH_GUARD.ps1.post-t0-copy).
    Any other starter works too: this script only starts the program and limits its time. nightly_swap.py decides if a
    swap is due, refuses a second copy of itself, and writes the record, the receipt and the log (its header).

    TIME LIMIT. A swap can wait 30 min for the writer lock and 60 min for old downloads. After -LimitMin minutes the
    program and its children are ended. The next start then repairs what is left, from the router's word.

    An error text of Python (a crash) is added to logs\catalogue_swap.stderr.log.

    NOT WITH THE ISOLATED MODE OF PYTHON. The build of the copies reads updater\discontinued.yaml
    (core/sync_state_d1.py) and needs PyYAML. On the workstation PyYAML is in the user's own package folder, which the
    isolated mode hides: each swap would stop with FATAL.
#>
param(
    [switch] $IfDue,
    # Overrides FOR TESTS ONLY (tests/test_nightly_swap.py). The guard passes none of them.
    [string] $Python   = 'C:\Users\aelkassabgi\AppData\Local\Programs\Python\Python314\python.exe',
    [string] $FlagPath = 'C:\ProgramData\econ\CUTOVER',
    [string] $Script   = '',
    [double] $LimitMin = 200
)
$ErrorActionPreference = 'Continue'
$root    = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$logsDir = Join-Path $root 'logs'
if (-not $Script) { $Script = Join-Path $PSScriptRoot 'nightly_swap.py' }

if (-not $IfDue) {
    Write-Output 'refused: use -IfDue. By hand: python tools\selfhost\nightly_swap.py --now'
    exit 2
}
# Absent = before T0. A flag that cannot be read counts as set, as in core/cutover.py; the program asks again.
$cut = $true
try { $null = [IO.File]::GetAttributes($FlagPath) }
catch [IO.FileNotFoundException] { $cut = $false }
catch [IO.DirectoryNotFoundException] { $cut = $false }
catch { $cut = $true }
if (-not $cut) { exit 0 }

New-Item -ItemType Directory -Force -Path $logsDir | Out-Null
$err = Join-Path $logsDir ("catalogue_swap.{0}.stderr" -f $PID)
$out = Join-Path $logsDir ("catalogue_swap.{0}.stdout" -f $PID)
$rc = 98
$note = $null
try {
    $p = Start-Process -FilePath $Python -NoNewWindow -PassThru -WorkingDirectory $root `
        -ArgumentList @('-B', ('"{0}"' -f $Script), '--if-due') -RedirectStandardError $err -RedirectStandardOutput $out
    $null = $p.Handle            # PS 5.1: without a handle read now, ExitCode is $null after WaitForExit
    try { $p.PriorityClass = 'BelowNormal' } catch { }                    # a run that ended at once has no handle
    if ($p.WaitForExit([int]($LimitMin * 60 * 1000))) {
        $p.WaitForExit()
        $rc = $p.ExitCode
    } else {
        & taskkill.exe /T /F /PID $p.Id | Out-Null
        $null = $p.WaitForExit(20000)
        $note = "ended after $LimitMin min (the program and its children)"
        $rc = 96
    }
} catch {
    $note = 'runner error: ' + $_.Exception.Message
}
$text = @(if (Test-Path -LiteralPath $err) { Get-Content -LiteralPath $err })
if ($note) { $text += $note }
if ($text.Count -gt 0) {
    $head = '{0} rc={1}' -f (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'), $rc
    Add-Content -LiteralPath (Join-Path $logsDir 'catalogue_swap.stderr.log') -Encoding ascii -Value (@($head) + $text)
}
Remove-Item -LiteralPath $err, $out -Force -ErrorAction SilentlyContinue     # the program keeps its own log
exit $rc
