param([ValidateRange(1024,65535)][int]$Port = 27018)
. "$PSScriptRoot\common.ps1"
if (Test-WeatherSensePort -Port $Port) { Write-Output "Port $Port is already listening; verify MongoDB with WeatherHealthCheck."; return }
& "$PSScriptRoot\setup-mongodb.ps1"
$runtimeDirectory = Join-Path $script:ProjectRoot '.local\mongodb'
$dataDirectory = Join-Path $runtimeDirectory 'data'
New-Item -ItemType Directory -Path $dataDirectory -Force | Out-Null
$executable = Join-Path $script:MongoHome 'bin\mongod.exe'
$arguments = @('--dbpath', ('"'+$dataDirectory+'"'), '--bind_ip', '127.0.0.1', '--port', $Port, '--wiredTigerCacheSizeGB', '0.25', '--logpath', ('"'+(Join-Path $runtimeDirectory 'mongod.log')+'"'), '--logappend')
$mongoProcess = Start-Process -FilePath $executable -ArgumentList $arguments -WindowStyle Hidden -PassThru
@{process_id=$mongoProcess.Id; started_utc=$mongoProcess.StartTime.ToUniversalTime().ToString('o'); data_path=$dataDirectory} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $runtimeDirectory 'process.json') -Encoding UTF8
$deadline = [DateTime]::UtcNow.AddSeconds(60)
while (-not (Test-WeatherSensePort -Port $Port)) {
    $mongoProcess.Refresh()
    if ($mongoProcess.HasExited) { throw "MongoDB exited; inspect $runtimeDirectory\mongod.log" }
    if ([DateTime]::UtcNow -gt $deadline) { throw 'MongoDB startup timed out.' }
    Start-Sleep -Milliseconds 300
}
Write-Output "MongoDB listening on 127.0.0.1:$Port; persisted data: $dataDirectory"
