. "$PSScriptRoot\common.ps1"
$processPath = Join-Path $script:ProjectRoot '.local\kafka\process.json'
if (-not (Test-Path -LiteralPath $processPath)) { Write-Output 'No managed local Kafka process was recorded.'; return }
$record = Get-Content -LiteralPath $processPath -Raw | ConvertFrom-Json
$broker = Get-CimInstance Win32_Process -Filter "ProcessId = $($record.process_id)" -ErrorAction SilentlyContinue
if (-not $broker) { Write-Output 'The managed Kafka process is already stopped.'; return }
$runningProcess = Get-Process -Id $record.process_id
$recordedStart = if ($record.started_utc -is [DateTime]) { $record.started_utc.ToUniversalTime() } else {
    [DateTime]::Parse($record.started_utc, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime()
}
$sameStart = [Math]::Abs(($runningProcess.StartTime.ToUniversalTime() - $recordedStart).TotalSeconds) -lt 2
if (-not $sameStart -or -not $broker.CommandLine.Contains($record.config_path) -or -not $broker.CommandLine.Contains('kafka.Kafka')) { throw 'Process identity changed; refusing to stop a different process.' }
Stop-Process -Id $record.process_id
Write-Output 'Local Kafka stopped. Its persisted records remain in .local/kafka/data for the next start.'
