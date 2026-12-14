. "$PSScriptRoot\common.ps1"
$recordPath = Join-Path $script:ProjectRoot '.local\mongodb\process.json'
if (-not (Test-Path -LiteralPath $recordPath)) { Write-Output 'No managed MongoDB process recorded.'; return }
$record = Get-Content -LiteralPath $recordPath -Raw | ConvertFrom-Json
$info = Get-CimInstance Win32_Process -Filter "ProcessId = $($record.process_id)" -ErrorAction SilentlyContinue
if (-not $info) { Write-Output 'The managed MongoDB process is already stopped.'; return }
$process = Get-Process -Id $record.process_id
$started = if ($record.started_utc -is [DateTime]) { $record.started_utc.ToUniversalTime() } else { [DateTime]::Parse($record.started_utc, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime() }
if ([Math]::Abs(($process.StartTime.ToUniversalTime()-$started).TotalSeconds) -gt 2 -or -not $info.CommandLine.Contains($record.data_path) -or -not $info.Name.StartsWith('mongod')) { throw 'Process identity changed; refusing to stop another process.' }
Stop-Process -Id $record.process_id
Write-Output 'Managed MongoDB stopped; persisted data retained.'
