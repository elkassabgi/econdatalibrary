# Gives the boot task's own identity the access it needs to the data folders, and nothing more. ASCII only.
#   -Do Check (default, changes nothing), Grant, Revoke.
# Run it as the owner of the folders, in a normal window. It refuses an administrator window: the folders belong to a
# user, so an administrator who changes access lists there could be led through a link (ledger R1580).
#
# Who gets access: the task SID of the boot task (schtasks /showsid computes it from the name, also before the task
# exists). LOCAL SERVICE itself gets nothing.
#   <root> and the files directly in it    read; and "create files" in the folder itself (for the HOLD file)
#   <root>\work, <root>\tmp                change
#   the secret file                        read
# The program, its Python and its logs are not here: boot_task.ps1 puts them in folders that only administrators change.
# THE BLOB STORE IS NEVER TOUCHED: an inherited entry there would be written to every object file (hours). Check says
# whether the service can use it.
#
# Grant refuses while -OldLauncher exists: the old log-on script stops the origin when it finds an access entry that it
# does not know, so it must be out of the Startup folder first. Revoke comes before that launcher goes back.
#
# Exit code: 0 = done or the check passed; 1 = refused, failed, or something is missing.
param(
    [ValidateSet('Check', 'Grant', 'Revoke')][string]$Do = 'Check',
    [Parameter(Mandatory = $true)][string]$Config,
    [Parameter(Mandatory = $true)][string]$SecretFile,
    [string]$OldLauncher = (Join-Path ([Environment]::GetFolderPath('Startup')) 'EconOrigin.cmd'),
    [string]$TaskName = 'EkdEconOrigin'
)
$ErrorActionPreference = 'Stop'
$env:PSModulePath = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\Modules'
$script:bad = 0
function Row([bool]$ok, [string]$t) {
    if ($ok) { Write-Output ('PASS  ' + $t) } else { Write-Output ('FAIL  ' + $t); $script:bad++ }
}
function Set-TaskAccess([string]$path, [object[]]$rules) {
    # Takes away every entry of the task SID, then adds $rules (rights, inheritance, propagation). Windows passes the
    # change on to the files below. .NET and not icacls: icacls refuses a SID that has no name yet (exit 1332,
    # measured), and the task gets its name only when it is installed.
    $id = New-Object Security.Principal.SecurityIdentifier $sid
    $io = if ([IO.File]::Exists($path)) { [IO.File] } else { [IO.Directory] }
    try {
        $acl = $io::GetAccessControl($path, [Security.AccessControl.AccessControlSections]::Access)
        $acl.PurgeAccessRules($id)
        foreach ($r in $rules) {
            $acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($id, $r[0], $r[1], $r[2], 'Allow')))
        }
        $io::SetAccessControl($path, $acl); return ''
    } catch { return $_.Exception.Message }
}
$who = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if ($who.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Output 'REFUSED: this is an administrator window. Use a normal window.'; exit 1
}
if ($TaskName -notmatch '^[A-Za-z0-9]{3,40}$') { Write-Output 'REFUSED: the task name may hold letters and digits only'; exit 1 }
$sidText = (& (Join-Path $env:SystemRoot 'System32\schtasks.exe') /showsid /TN ('\' + $TaskName)) -join ' '
if ($sidText -notmatch '"(S-1-5-87(-\d+){5})"') { Write-Output ('FAILED: no task SID in: ' + $sidText); exit 1 }
$sid = $Matches[1]
$cfg = Get-Content -LiteralPath $Config -Raw | ConvertFrom-Json
$root = $cfg.root.Replace('/', '\').TrimEnd('\')
$blobs = $cfg.blobs.Replace('/', '\')
$ids = @{ 'S-1-1-0' = 1; 'S-1-5-11' = 1; 'S-1-5-32-545' = 1; 'S-1-5-19' = 1 }   # the groups that LOCAL SERVICE is in, and itself

function Get-Rights([string]$path, [bool]$common) {
    # what the access list gives to the task SID (and, with $common, to the groups that LOCAL SERVICE is in)
    $r = 0
    foreach ($e in (Get-Acl -LiteralPath $path).GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier])) {
        if ($e.PropagationFlags -band [Security.AccessControl.PropagationFlags]::InheritOnly) { continue }
        $mine = ($e.IdentityReference.Value -eq $sid) -or ($common -and $ids.ContainsKey($e.IdentityReference.Value))
        if (-not $mine) { continue }
        if ($e.AccessControlType -eq 'Deny') { return -1 }
        $r = $r -bor [int]$e.FileSystemRights
    }
    return $r
}
function Test-Rights([string]$path, [Security.AccessControl.FileSystemRights]$need, [bool]$common, [string]$t) {
    if (-not (Test-Path -LiteralPath $path)) { Row $false ("{0}: {1} is not there" -f $t, $path); return }
    $have = Get-Rights $path $common
    Row (($have -ge 0) -and (($have -band [int]$need) -eq [int]$need)) ("{0}: {1}" -f $t, $path)
}
$read = [Security.AccessControl.FileSystemRights]::ReadAndExecute
$change = [Security.AccessControl.FileSystemRights]::Modify
$add = [Security.AccessControl.FileSystemRights]::CreateFiles
$folders = @($root, "$root\work", "$root\tmp")

foreach ($p in $folders + $blobs + $SecretFile) {
    if ($p -notmatch '^[A-Za-z]:\\[^\\]') { Write-Output ('REFUSED: not a path below a drive: ' + $p); exit 1 }
    if ((Get-Item -LiteralPath $p -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
        Write-Output ('REFUSED: this is a link: ' + $p); exit 1
    }
}
Write-Output ('grant_access {0} | task {1} | {2} | {3}' -f $Do, $TaskName, $sid, (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))

if ($Do -eq 'Grant') {
    if (Test-Path -LiteralPath $OldLauncher) {
        Write-Output ('REFUSED: the old launcher is still there: {0}. Move it out first. Nothing was changed.' -f $OldLauncher); exit 1
    }
    $deep = 'ContainerInherit,ObjectInherit'
    $why = Set-TaskAccess $root @(@($read, 'ObjectInherit', 'NoPropagateInherit'), @($add, 'None', 'None'))
    Row (-not $why) ("read the files in, and create files in: $root $why")
    foreach ($n in 'work', 'tmp') {
        $why = Set-TaskAccess "$root\$n" @(, @($change, $deep, 'None'))
        Row (-not $why) ("change: $root\$n $why")
    }
    $why = Set-TaskAccess $SecretFile @(, @([Security.AccessControl.FileSystemRights]::Read, 'None', 'None'))
    Row (-not $why) ("read: the secret file $why")
}
if ($Do -eq 'Revoke') {
    foreach ($p in $folders + $SecretFile) {
        $why = Set-TaskAccess $p @()
        Row (-not $why) ("taken away: $p $why")
        Row ((Get-Rights $p $false) -eq 0) ('no entry of the task is left: ' + $p)
    }
    Write-Output $(if ($script:bad) { 'RESULT: NOT CLEAN' } else { 'RESULT: REVOKED' })
    exit ([int][bool]$script:bad)
}

Test-Rights $root $read $false 'read'
Test-Rights $root $add $false 'create the HOLD file'
foreach ($n in 'work', 'tmp') { Test-Rights "$root\$n" $change $false 'change' }
Test-Rights "$root\router_state.json" $read $false 'read'
Test-Rights "$root\work\instances.json" $change $false 'change'
Test-Rights $SecretFile ([Security.AccessControl.FileSystemRights]::Read) $false 'read (its access list only; it is not opened)'
# deep files: an entry on a folder reaches existing files only when Windows has passed it on
$active = (Get-Content -LiteralPath "$root\router_state.json" -Raw | ConvertFrom-Json).active
$gen = ((Get-Content -LiteralPath "$root\work\instances.json" -Raw | ConvertFrom-Json).$active).gen.Replace('/', '\')
foreach ($f in Get-ChildItem -LiteralPath "$gen\persist\v3\d1\miniflare-D1DatabaseObject" -Filter '*.sqlite') {
    Test-Rights $f.FullName $change $false 'change'
}
Test-Rights $blobs $change $true 'change (index side files)'
Test-Rights "$blobs\index.db" $change $true 'change'
Test-Rights "$blobs\objects" $read $true 'read'
Write-Output $(if ($script:bad) { 'RESULT: NOT READY' } else { 'RESULT: READY' })
exit ([int][bool]$script:bad)
