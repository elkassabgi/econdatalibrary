# The step of run_local_heavy.ps1 after a pass (after T0 only): tools/bls_publish.py sync, from this folder.
#
# After T0 it makes every bls CSV that the updater left on the owed mark, many from one read of a survey, and it makes new
# bls series public (updater/bls_waiting.py). The lock of the pass is held during this step.
# It stops itself after -Minutes; the hard limit is for one that hangs. A kill is safe: an id leaves the mark only after its CSV is
# in the store, and the rows are one transaction.
#
# Returns the code of the tool: 0 all made; 5 not finished, a later pass goes on; 3 a person must act; 1 failed; 124 killed at the
# hard limit; -1 could not run. It never throws, and it never changes the result of the pass: the caller only says the code.
# What stays owed is counted by the health check and the daily mail, from the mark itself.
function Invoke-BlsSync {
    param(
        [Parameter(Mandatory = $true)] [string] $Exe,
        [Parameter(Mandatory = $true)] [string] $Script,
        [Parameter(Mandatory = $true)] [string] $LogFile,
        [Parameter(Mandatory = $true)] [scriptblock] $Say,
        [string] $Priority = 'BelowNormal',
        [int] $Minutes = 45,
        [int] $HardSeconds = 3600
    )
    $rc = -1
    try {
        $prio = Enter-PassPriority $Priority
        try {
            $proc = Start-Process -FilePath $Exe -ArgumentList @('-u', ('"' + $Script + '"'), 'sync', '--apply', '--minutes', "$Minutes") `
                        -PassThru -NoNewWindow -RedirectStandardOutput $LogFile -RedirectStandardError ($LogFile + '.err')
        } finally { Exit-PassPriority $prio }
        $null = $proc.Handle                       # cached before the wait, or PS 5.1 leaves ExitCode $null
        if ($proc.WaitForExit($HardSeconds * 1000)) {
            if ($null -ne $proc.ExitCode) { $rc = $proc.ExitCode }
        } else {
            $rc = 124
            $prevEap = $ErrorActionPreference
            $ErrorActionPreference = 'Continue'    # 2>&1 under Stop ends PS 5.1 on a stderr line
            try { & taskkill /PID $proc.Id /T /F 2>&1 | Out-Null } finally { $ErrorActionPreference = $prevEap }
        }
        foreach ($ln in @(Get-Content $LogFile, ($LogFile + '.err') -ErrorAction SilentlyContinue)) { $null = & $Say ('  bls_publish: ' + $ln) }
    } catch { $null = & $Say ('  bls_publish: could not run: ' + $_.Exception.Message) }
    $null = & $Say (Get-BlsSyncText $rc)
    return $rc
}

function Get-BlsSyncText {
    param([int] $Rc)
    switch ($Rc) {
        0       { return 'bls sync: every owed CSV is made (code 0)' }
        5       { return 'bls sync: NOT FINISHED in its time (code 5) - the rest stays owed, is counted in health and mail, and a later pass goes on' }
        3       { return 'BLS SYNC NEEDS A PERSON (code 3): read the bls_publish lines above' }
        124     { return 'BLS SYNC WAS KILLED at its hard limit (code 124) - what it did not make stays owed' }
        default { return ('BLS SYNC FAILED (code ' + $Rc + ') - what it did not make stays owed; read the bls_publish lines above') }
    }
}
