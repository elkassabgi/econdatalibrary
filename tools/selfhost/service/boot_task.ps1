# Installs the origin service (README.md in this folder). ASCII only. The ONE part that needs an administrator.
#   -Do Check (default)  looks, changes nothing
#   -Do Install          installs the package, or puts a newer package in place of the one that runs
#   -Do Remove           ends and deletes the task, deletes the program; logs stay
# What Install makes:
#   <Base>\<first 12 of the sha256>\  the package: program, Python, worker. Only administrators can change it.
#   <StateDir>\                       logs, home and temporary files of the service. Only the task can write there.
#   <system drive>\node_modules\      empty, only administrators can change it: node looks there for modules too.
#   one scheduled task                at the start of Windows, as NT AUTHORITY\LOCAL SERVICE with its own task SID and
#                                     one privilege. No password is asked for or stored.
#
# THE PACKAGE is one zip file (make_package.py). It is opened one time, closed to all other writers, its sha256 is
# compared with -PackageSha, and it is unpacked from that same open file.
# NO MODULE IS USED (ledger R1581: a module in the user's Documents folder can win the autoload in an elevated window).
# Everything here is .NET, the Task Scheduler's COM object, two Windows programs by full path, or PowerShell itself.
#
# Exit code: 0 = done, or the check passed; 1 = refused or failed (the text says why).
param(
    [ValidateSet('Check', 'Install', 'Remove')][string]$Do = 'Check',
    [string]$Package = '',
    [string]$PackageSha = '',
    [string]$SecretFile = '',
    [string]$TaskName = 'EkdEconOrigin',
    [string]$Base = 'C:\Program Files\EkdEconOrigin',
    [string]$StateDir = 'C:\ProgramData\EkdEconOrigin',
    [string]$Node = 'C:\Program Files\nodejs\node.exe',
    [ValidateRange(2, 6)][int]$Priority = 4
)
$env:PSModulePath = [Environment]::SystemDirectory + '\WindowsPowerShell\v1.0\Modules'
$ErrorActionPreference = 'Stop'
$sys = [Environment]::SystemDirectory
$script:bad = 0
$SY = 'S-1-5-18'; $BA = 'S-1-5-32-544'; $USERS = 'S-1-5-32-545'; $OWNER = 'S-1-3-4'
$TI = 'S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464'     # TrustedInstaller

function Say([string]$t) { [Console]::Out.WriteLine($t) }
function Row([bool]$ok, [string]$t) {
    if ($ok) { Say ('PASS  ' + $t) } else { Say ('FAIL  ' + $t); $script:bad++ }
}
function Find-ForeignModule {
    # built-in modules live under $PSHOME; anything else that is loaded came from somewhere else
    $home5 = $PSHOME.TrimEnd('\') + '\'
    foreach ($m in Microsoft.PowerShell.Core\Get-Module) {
        if (-not ([string]$m.Path).StartsWith($home5, [StringComparison]::OrdinalIgnoreCase)) { '{0} ({1})' -f $m.Name, $m.Path }
    }
}
function Test-Admin {
    $p = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
    return $p.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}
function Get-TaskSid {
    # Windows computes it from the name, also before the task exists
    $t = (& ($sys + '\schtasks.exe') /showsid /TN ('\' + $TaskName)) -join ' '
    if ($t -match '"(S-1-5-87(-\d+){5})"') { return $Matches[1] }
    throw ('no task SID in: ' + $t)
}
function Get-AclOf([string]$path) {
    $s = [Security.AccessControl.AccessControlSections]'Access,Owner'
    if ([IO.Directory]::Exists($path)) { return [IO.Directory]::GetAccessControl($path, $s) }
    return [IO.File]::GetAccessControl($path, $s)
}
function Test-AdminOnly([string]$path, [string]$also = '') {
    # true when only administrators (and the SID $also) can change it
    $sid = [Security.Principal.SecurityIdentifier]
    $acl = Get-AclOf $path
    $good = @($SY, $BA, $TI, $also)
    if ($good -notcontains $acl.GetOwner($sid).Value) { return $false }
    # write or append data, extended attributes, delete child, attributes, delete, change rights, take ownership; generic
    $write = 0x2 -bor 0x4 -bor 0x10 -bor 0x40 -bor 0x100 -bor 0x10000 -bor 0x40000 -bor 0x80000 -bor 0x10000000 -bor 0x40000000
    foreach ($e in $acl.GetAccessRules($true, $true, $sid)) {
        if ($e.AccessControlType -ne 'Allow' -or $good -contains $e.IdentityReference.Value) { continue }
        if ($e.PropagationFlags -band [Security.AccessControl.PropagationFlags]::InheritOnly) { continue }
        if ([int]$e.FileSystemRights -band $write) { return $false }
    }
    return $true
}
function New-Folder([string]$path, [object[]]$more) {
    # made with its access list in one step. Owner: Administrators. $more: @(sid, rights) pairs.
    $acl = New-SecurityOf $more
    [void][IO.Directory]::CreateDirectory($path, $acl)
}
function New-SecurityOf([object[]]$more) {
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetAccessRuleProtection($true, $false)
    $acl.SetOwner([Security.Principal.SecurityIdentifier]::new($BA))
    # OWNER RIGHTS: whoever owns a file in here cannot change its access list by that alone
    foreach ($r in @(@($SY, 'FullControl'), @($BA, 'FullControl'), @($OWNER, 'ReadAndExecute')) + $more) {
        $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
                [Security.Principal.SecurityIdentifier]::new($r[0]), $r[1], 'ContainerInherit,ObjectInherit', 'None', 'Allow'))
    }
    return $acl
}
function Test-Plain([string]$path) {
    return -not ([IO.File]::GetAttributes($path) -band [IO.FileAttributes]::ReparsePoint)
}
function Get-Xml([string]$dir) {
    $py = [Security.SecurityElement]::Escape($dir + '\python\python.exe')
    $sv = [Security.SecurityElement]::Escape($dir + '\code\tools\selfhost\service\origin_service.py')
    $cf = [Security.SecurityElement]::Escape($dir + '\service.json')
    $wd = [Security.SecurityElement]::Escape($dir)
    return @"
<?xml version="1.0"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Keeps the self-hosted econ origin up from the start of Windows (econdatalibrary repo, tools/selfhost/service).</Description>
  </RegistrationInfo>
  <Triggers>
    <BootTrigger>
      <Repetition><Interval>PT2M</Interval><StopAtDurationEnd>false</StopAtDurationEnd></Repetition>
      <Enabled>true</Enabled>
    </BootTrigger>
  </Triggers>
  <Principals>
    <Principal id="Service">
      <UserId>S-1-5-19</UserId>
      <RunLevel>LeastPrivilege</RunLevel>
      <ProcessTokenSidType>Unrestricted</ProcessTokenSidType>
      <RequiredPrivileges><Privilege>SeChangeNotifyPrivilege</Privilege></RequiredPrivileges>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings><StopOnIdleEnd>false</StopOnIdleEnd><RestartOnIdle>false</RestartOnIdle></IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>$Priority</Priority>
  </Settings>
  <Actions Context="Service">
    <Exec>
      <Command>$py</Command>
      <Arguments>-I -B "$sv" run --config "$cf"</Arguments>
      <WorkingDirectory>$wd</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"@
}
function Find-Task($folder) {
    # the whole list is read: GetTask alone cannot tell "absent" from "not readable"
    foreach ($t in $folder.GetTasks(1)) { if ($t.Name -eq $TaskName) { return $t } }
    return $null
}
function Stop-Task($folder) {
    # Stop ends the supervisor; its job object ends every program under it
    (Find-Task $folder).Stop(0)
    for ($i = 0; $i -lt 30 -and (Find-Task $folder).State -eq 4; $i++) { [Threading.Thread]::Sleep(1000) }
    return ((Find-Task $folder).State -ne 4)
}

$zip = $null; $stream = $null
try {
    $foreign = @(Find-ForeignModule)
    if ($foreign.Count) { Say ('REFUSED: a module from outside Windows is loaded: ' + ($foreign -join ', ')); exit 1 }
    if ($TaskName -notmatch '^[A-Za-z0-9]{3,40}$') { Say 'REFUSED: the task name may hold letters and digits only'; exit 1 }
    foreach ($p in @($Base, $StateDir, $Node, $Package, $SecretFile)) {
        if ($p -and $p -notmatch '^[A-Za-z]:\\[^"<>|?*%&^/]+$') { Say ('REFUSED: not a full local path: ' + $p); exit 1 }
    }
    $admin = Test-Admin
    $svc = [Activator]::CreateInstance([Type]::GetTypeFromProgID('Schedule.Service', $true))
    $svc.Connect()
    $root = $svc.GetFolder('\')
    $have = Find-Task $root
    $runs = [bool]($have -and $have.State -eq 4)
    Say ('boot_task {0} on {1}, {2}, administrator={3}' -f $Do, [Environment]::MachineName, [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ'), $admin)

    if ($Do -eq 'Remove') {
        if (-not $have) { Say ('there is no task ' + $TaskName) }
        if (-not $have -and -not [IO.Directory]::Exists($Base)) { Say 'nothing to remove'; exit 0 }
        if (-not $admin) { Say 'REFUSED: Remove needs an administrator window'; exit 1 }
        if ($runs -and -not (Stop-Task $root)) { Say 'REFUSED: the task did not end in 30 s. Nothing was removed.'; exit 1 }
        if ($have) { $root.DeleteTask($TaskName, 0) }
        Row (-not (Find-Task $root)) ('the task ' + $TaskName + ' is gone')
        if ([IO.Directory]::Exists($Base) -and (Test-Plain $Base)) { [IO.Directory]::Delete($Base, $true) }
        Row (-not [IO.Directory]::Exists($Base)) ('the program folder is gone: ' + $Base)
        Say ('The logs stay in ' + $StateDir)
        exit ([int][bool]$script:bad)
    }

    # ---- the checks: the same for Check and Install ----
    $sidText = Get-TaskSid
    $dir = $Base + '\package'
    if ($Package) {
        [void][Reflection.Assembly]::Load('System.IO.Compression, Version=4.0.0.0, Culture=neutral, PublicKeyToken=b77a5c561934e089')
        # FileShare Read: nobody can write to it, or replace it, while it is open here
        $stream = [IO.File]::Open($Package, 'Open', 'Read', 'Read')
        $sha = [BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash($stream)).Replace('-', '').ToLowerInvariant()
        $same = $sha -eq $PackageSha.ToLowerInvariant()
        Row $same 'the package is the reviewed one (sha256)'
        $dir = $Base + '\' + $sha.Substring(0, 12)
        if ($same) {
            $stream.Position = 0
            $zip = [IO.Compression.ZipArchive]::new($stream, [IO.Compression.ZipArchiveMode]::Read, $true)
            $wrong = 0; $long = 0
            foreach ($e in $zip.Entries) {
                if ($e.FullName -match '(^|/)\.\.(/|$)|[:\\]|^/|/$|[<>"|?*]') { $wrong++ }
                if (($dir + '\' + $e.FullName).Length -gt 255) { $long++ }
            }
            Row (-not $wrong -and -not $long -and $zip.Entries.Count -gt 100) ('the package can be unpacked ({0} files)' -f $zip.Entries.Count)
        }
    } else { Row $false 'no -Package was given' }
    Row ([bool]($SecretFile -and [IO.File]::Exists($SecretFile))) 'the secret file of the origin is there (not opened)'
    Row ([IO.File]::Exists($Node) -and (Test-AdminOnly $Node) -and (Test-AdminOnly ([IO.Path]::GetDirectoryName($Node)))) ('only administrators can change ' + $Node)
    $modules = [IO.Path]::GetPathRoot($Base) + 'node_modules'
    foreach ($p in @($Base, $modules)) {
        if ([IO.Directory]::Exists($p)) { Row ((Test-Plain $p) -and (Test-AdminOnly $p)) ('only administrators can change ' + $p) }
    }
    if ([IO.Directory]::Exists($StateDir)) {
        Row ((Test-Plain $StateDir) -and (Test-AdminOnly $StateDir $sidText)) ('only the service can write in ' + $StateDir)
    }
    # 1 = TASK_VALIDATE_ONLY, 5 = TASK_LOGON_SERVICE_ACCOUNT: the definition is read, nothing is registered
    $xml = Get-Xml $dir
    $valid = $true
    try { [void]$root.RegisterTask($TaskName, $xml, 1, 'S-1-5-19', $null, 5, $null) } catch { $valid = $false; Say $_.Exception.Message }
    Row $valid 'the Task Scheduler accepts the definition (test only)'
    $cfs = [Microsoft.Win32.Registry]::GetValue('HKEY_LOCAL_MACHINE\SYSTEM\CurrentControlSet\Services\Cloudflared', 'Start', $null)
    Row ($cfs -eq 2) 'the tunnel (Windows service Cloudflared) starts with Windows'
    $fast = [Microsoft.Win32.Registry]::GetValue('HKEY_LOCAL_MACHINE\SYSTEM\CurrentControlSet\Control\Session Manager\Power', 'HiberbootEnabled', $null)
    if ($fast -eq 1) { Say 'NOTE  Fast Startup is ON: a shut-down is not a full stop of Windows (a restart is)' }
    if ($have) {
        $now = [string]$have.Definition.Actions.Item(1).WorkingDirectory
        Say ('NOTE  installed now: {0}{1}' -f $now, $(if ($now -eq $dir) { ' = this package' } else { '; Install puts this package in its place' }))
    }
    if (-not $admin) { Say 'NOTE  this is not an administrator window: enough for Check, not for Install' }

    if ($Do -eq 'Check') {
        if ($script:bad) { Say 'RESULT: NOT READY, nothing was changed'; exit 1 }
        Say 'RESULT: READY, nothing was changed'
        exit 0
    }
    if (-not $admin) { Say 'REFUSED: Install needs an administrator window. Nothing was changed.'; exit 1 }
    if ($script:bad) { Say 'REFUSED: a check failed. Nothing was changed.'; exit 1 }

    # ---- install ----
    if (-not [IO.Directory]::Exists($Base)) { New-Folder $Base @(, @($USERS, 'ReadAndExecute')) }
    if (-not [IO.Directory]::Exists($modules)) { New-Folder $modules @(, @($USERS, 'ReadAndExecute')) }
    if (-not [IO.Directory]::Exists($StateDir)) { New-Folder $StateDir @(, @($sidText, 'Modify')) }
    foreach ($n in 'home', 'tmp') { [void][IO.Directory]::CreateDirectory("$StateDir\$n") }
    if (-not [IO.Directory]::Exists("$StateDir\logs")) { New-Folder "$StateDir\logs" @(@($sidText, 'Modify'), @($USERS, 'ReadAndExecute')) }
    Row ((Test-AdminOnly $Base) -and (Test-AdminOnly $modules) -and (Test-AdminOnly $StateDir $sidText)) 'the folders are closed to other users'
    if ($script:bad) { Say 'STOPPED: the task was not touched.'; exit 1 }

    $old = if ($have) { [string]$have.Definition.Actions.Item(1).WorkingDirectory } else { '' }
    if (-not [IO.File]::Exists("$dir\INSTALLED")) {
        if ([IO.Directory]::Exists($dir)) { [IO.Directory]::Delete($dir, $true) }      # an unpacking that was broken off
        Say 'Unpacking.'
        foreach ($e in $zip.Entries) {
            $to = $dir + '\' + $e.FullName.Replace('/', '\')
            [void][IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($to))
            $in = $e.Open(); $outf = [IO.File]::Open($to, 'CreateNew', 'Write', 'None')
            try { $in.CopyTo($outf) } finally { $outf.Dispose(); $in.Dispose() }
        }
        $worker = "$dir\code\api\worker"
        New-Folder "$worker\.wrangler" @(@($sidText, 'Modify'), @($USERS, 'ReadAndExecute'))        # wrangler works in here
        # the secret stays where it is; the worker gets a link to it
        [void](& ($sys + '\cmd.exe') /d /c mklink "$worker\.dev.vars" $SecretFile)
        Row ([IO.File]::Exists("$worker\.dev.vars")) 'the worker has a link to the secret file'
        if ($script:bad) { Say 'STOPPED: the task was not touched.'; exit 1 }
        [IO.File]::WriteAllText("$dir\INSTALLED", [DateTime]::UtcNow.ToString('o'))
    }
    Row ((Test-AdminOnly "$dir\python\python.exe") -and (Test-AdminOnly "$dir\code\tools\selfhost\service\origin_service.py") -and (Test-AdminOnly "$dir\service.json")) 'only administrators can change the program'
    if ($script:bad) { Say 'STOPPED: the task was not touched.'; exit 1 }

    if ($runs) {
        Say 'The service runs now. It is ended, and started again with this package.'
        if (-not (Stop-Task $root)) { Say 'STOPPED: the task did not end in 30 s. It is unchanged.'; exit 1 }
    }
    # 6 = TASK_CREATE_OR_UPDATE. Access list: SYSTEM and Administrators all, signed-in users read (so that a later
    # check without an administrator can see that the task is still there - ledger R1903).
    [void]$root.RegisterTask($TaskName, $xml, 6, 'S-1-5-19', $null, 5, 'D:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FR;;;AU)')
    $t = Find-Task $root
    Row ([bool]$t) ('the task ' + $TaskName + ' is registered')
    if ($t) {
        $p = $t.Definition.Principal
        Row ($p.LogonType -eq 5) 'it runs as a built-in service account, with no password'
        Row ($p.ProcessTokenSidType -eq 1) 'it has its own identity (task SID)'
        Row ($p.RequiredPrivilegeCount -eq 1) 'it holds one Windows privilege (pass through folders)'
        Row ($t.Enabled) 'it is enabled'
        if ($runs) { [void]$t.Run($null); Say 'It was started again.' }
        else { Say 'It was NOT started now, and that is right. It starts at the next restart of Windows.' }
    }
    if (-not $script:bad) {
        foreach ($d in [IO.Directory]::GetDirectories($Base)) {                    # this one and the last one are kept
            if ($d -ne $dir -and $d -ne $old) { try { [IO.Directory]::Delete($d, $true) } catch { Say ('NOTE  not deleted: ' + $d) } }
        }
    }
    if ($script:bad) { Say 'RESULT: NOT RIGHT. Tell Claude. Do not run it again.'; exit 1 }
    Say 'RESULT: INSTALLED'
    exit 0
} catch {
    Say ('FAILED: ' + $_.Exception.Message)
    exit 1
} finally {
    if ($zip) { $zip.Dispose() }
    if ($stream) { $stream.Dispose() }
}
