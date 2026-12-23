# At log-on: puts a note on the desktop when the origin service does not report UP. ASCII only. Changes nothing else.
# Start it from a shortcut or .cmd in the Startup folder:
#   powershell -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File logon_note.ps1 -Root <root>
# It waits up to -WaitSeconds for UP (after a restart the service needs some minutes), then writes the note.
# When all is well, an old note is taken away. Exit code: 0 = UP and nothing to look at; 1 = a note was written.
param(
    [Parameter(Mandatory = $true)][string]$Root,
    [string]$NoteDir = [Environment]::GetFolderPath('Desktop'),
    [int]$WaitSeconds = 900,
    [int]$MaxAgeSeconds = 300
)
$ErrorActionPreference = 'Stop'
$note = Join-Path $NoteDir 'DATA SERVER - READ ME.txt'

function Get-Trouble {
    $path = Join-Path $Root 'work\service_status.json'
    if (-not (Test-Path -LiteralPath $Root)) { return "the folder $Root is not there: is the disk connected?" }
    if (-not (Test-Path -LiteralPath $path)) { return 'there is no status file: the service has not started' }
    try { $s = [IO.File]::ReadAllText($path) | ConvertFrom-Json } catch { return ('the status file cannot be read: ' + $_.Exception.Message) }
    $at = [DateTime]::MinValue
    $style = [Globalization.DateTimeStyles]'AssumeUniversal,AdjustToUniversal'
    $utc = $s.utc
    if ($utc -is [DateTime]) { $at = $utc.ToUniversalTime() }
    elseif (-not [DateTime]::TryParse([string]$utc, [Globalization.CultureInfo]::InvariantCulture, $style, [ref]$at)) { return 'the status file has no time' }
    $age = ([DateTime]::UtcNow - $at).TotalSeconds
    if ($age -gt $MaxAgeSeconds) { return ('the service has not reported for {0:N0} minutes: it ended, or it hangs' -f ($age / 60)) }
    $more = @($s.attention | Where-Object { $_ })
    if ($s.state -ne 'UP') { return ('{0}: {1}. {2}' -f $s.state, $s.why, ($more -join '; ')) }
    if ($more.Count) { return ('it runs, but: ' + ($more -join '; ')) }
    return ''
}

$end = (Get-Date).AddSeconds($WaitSeconds)
while (($why = Get-Trouble) -and (Get-Date) -lt $end) { Start-Sleep -Seconds 15 }
if (-not $why) {
    if (Test-Path -LiteralPath $note) { Remove-Item -LiteralPath $note }
    exit 0
}
$text = @(
    'The data server on this computer needs attention.'
    ''
    ('Time (UTC): ' + [DateTime]::UtcNow.ToString('yyyy-MM-dd HH:mm'))
    ('What it says: ' + $why)
    ''
    'What to do: tell Claude, and copy this text. Do not delete a file named HOLD yourself.'
    'This note holds no password or key. It goes away at the next log-on when all is well.'
)
[IO.File]::WriteAllLines($note, $text)
exit 1
