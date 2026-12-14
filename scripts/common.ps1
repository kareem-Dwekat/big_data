$ErrorActionPreference = 'Stop'
$script:ProjectRoot = Split-Path -Parent $PSScriptRoot
$script:KafkaVersion = '4.2.2'
$script:KafkaHome = Join-Path $script:ProjectRoot ".tools\kafka_2.13-$script:KafkaVersion"
$script:MongoVersion = '8.0.17'
$script:MongoHome = Join-Path $script:ProjectRoot ".tools\mongodb-$script:MongoVersion"
$settingsPath = Join-Path $script:ProjectRoot '.env'
if (Test-Path -LiteralPath $settingsPath) {
    foreach ($line in Get-Content -LiteralPath $settingsPath) {
        if ($line -match '^\s*(KAFKA_BOOTSTRAP_SERVERS|KAFKA_TOPIC|INGESTION_RATE_PER_MINUTE|MONGODB_URI|MONGODB_DATABASE|WEATHER_DATASET|WEATHER_MODEL_PATH|WEATHER_CHECKPOINT_ROOT|WEATHER_REFRESH_SECONDS|WEATHER_FORECAST_REFRESH_SECONDS)\s*=\s*([^#]*?)\s*$') {
            if (-not [Environment]::GetEnvironmentVariable($Matches[1], 'Process')) {
                [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2].Trim('"', "'"), 'Process')
            }
        }
    }
}
function Get-WeatherSenseJava {
    if ($env:JAVA_HOME) {
        $candidate = Join-Path $env:JAVA_HOME 'bin\java.exe'
        if (Test-Path -LiteralPath $candidate) { return $candidate }
    }
    $command = Get-Command java.exe -ErrorAction SilentlyContinue
    if (-not $command) { throw 'Install JDK 21 or set JAVA_HOME to an existing JDK 21.' }
    return $command.Source
}
function Get-AirSenseJava { return Get-WeatherSenseJava }
function Invoke-KafkaTool {
    param([string]$MainClass, [string[]]$ToolArguments)
    $javaPath = Get-WeatherSenseJava
    if (-not (Test-Path -LiteralPath (Join-Path $script:KafkaHome 'libs'))) { throw 'Run scripts\setup-kafka.ps1 first.' }
    $loggingPath = Join-Path $script:ProjectRoot 'kafka\log4j2.properties'
    & $javaPath '-Xmx512m' "-Dlog4j2.configurationFile=$loggingPath" '-cp' (Join-Path $script:KafkaHome 'libs\*') $MainClass @ToolArguments
    if ($LASTEXITCODE -ne 0) { throw "Kafka tool failed: $MainClass (exit $LASTEXITCODE)." }
}
function Test-WeatherSensePort {
    param([int]$Port = 9092)
    $client = [Net.Sockets.TcpClient]::new()
    try { return $client.ConnectAsync('127.0.0.1', $Port).Wait(500) -and $client.Connected }
    catch { return $false }
    finally { $client.Dispose() }
}
function Test-AirSensePort { param([int]$Port=9092) return Test-WeatherSensePort -Port $Port }
