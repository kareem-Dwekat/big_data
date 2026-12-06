. "$PSScriptRoot\common.ps1"
& "$PSScriptRoot\setup-kafka.ps1"
if (Test-AirSensePort) {
    Write-Output 'A broker is already listening on 127.0.0.1:9092; verifying the topic.'
    & "$PSScriptRoot\init-topic.ps1"
    return
}
$runtimePath = Join-Path $script:ProjectRoot '.local\kafka'
New-Item -ItemType Directory -Path $runtimePath -Force | Out-Null
$dataPath = (Join-Path $runtimePath 'data').Replace('\', '/')
$configPath = Join-Path $runtimePath 'server.properties'
$template = [IO.File]::ReadAllText((Join-Path $script:ProjectRoot 'kafka\server.properties'))
[IO.File]::WriteAllText($configPath, $template.Replace('log.dirs=.local/kafka/data', "log.dirs=$dataPath"))
if (-not (Test-Path -LiteralPath (Join-Path $dataPath 'meta.properties'))) {
    $clusterId = [Convert]::ToBase64String([Guid]::NewGuid().ToByteArray()).TrimEnd('=').Replace('+', '-').Replace('/', '_')
    Invoke-KafkaTool 'kafka.tools.StorageTool' @('format', '-t', $clusterId, '-c', $configPath)
}
$javaPath = Get-AirSenseJava
$classPath = Join-Path $script:KafkaHome 'libs\*'
$loggingPath = Join-Path $script:ProjectRoot 'kafka\log4j2.properties'
$javaArguments = @('-Xms256m', '-Xmx1g', "-Dlog4j2.configurationFile=`"$loggingPath`"", '-cp', "`"$classPath`"", 'kafka.Kafka', "`"$configPath`"")
$broker = Start-Process -FilePath $javaPath -ArgumentList $javaArguments -WorkingDirectory $script:ProjectRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $runtimePath 'stdout.log') -RedirectStandardError (Join-Path $runtimePath 'stderr.log') -PassThru
@{ process_id = $broker.Id; started_utc = $broker.StartTime.ToUniversalTime().ToString('o'); config_path = $configPath } | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $runtimePath 'process.json') -Encoding UTF8
$deadline = [DateTime]::UtcNow.AddSeconds(60)
while (-not (Test-AirSensePort)) {
    $broker.Refresh()
    if ($broker.HasExited) { throw "Kafka exited. Read $runtimePath\stderr.log and stdout.log." }
    if ([DateTime]::UtcNow -gt $deadline) { throw "Kafka did not become ready. Read $runtimePath\stdout.log." }
    Start-Sleep -Milliseconds 500
}
& "$PSScriptRoot\init-topic.ps1"
Write-Output "Kafka is running on 127.0.0.1:9092 (PID $($broker.Id)). Logs: $runtimePath"
