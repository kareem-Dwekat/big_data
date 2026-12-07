$ErrorActionPreference = 'Stop'
$script:ProjectRoot = Split-Path -Parent $PSScriptRoot
$script:KafkaVersion = '4.2.2'
$script:KafkaHome = Join-Path $script:ProjectRoot ".tools\kafka_2.13-$script:KafkaVersion"

# Only read the project's Kafka settings; never load python/.env or its API key.
$settingsPath = Join-Path $script:ProjectRoot '.env'
if (Test-Path -LiteralPath $settingsPath) {
    foreach ($line in Get-Content -LiteralPath $settingsPath) {
        if ($line -match '^\s*(KAFKA_BOOTSTRAP_SERVERS|KAFKA_TOPIC|INGESTION_RATE_PER_MINUTE)\s*=\s*([^#]*?)\s*$') {
            if (-not [Environment]::GetEnvironmentVariable($Matches[1], 'Process')) {
                [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2].Trim('"', "'"), 'Process')
            }
        }
    }
}

function Get-AirSenseJava {
    if ($env:JAVA_HOME) {
        $candidate = Join-Path $env:JAVA_HOME 'bin\java.exe'
        if (Test-Path -LiteralPath $candidate) { return $candidate }
    }
    $command = Get-Command java.exe -ErrorAction SilentlyContinue
    if (-not $command) { throw 'Install JDK 21 or set JAVA_HOME to an existing JDK 21 installation.' }
    return $command.Source
}

function Invoke-KafkaTool {
    param([string]$MainClass, [string[]]$ToolArguments)
    $javaPath = Get-AirSenseJava
    if (-not (Test-Path -LiteralPath (Join-Path $script:KafkaHome 'libs'))) {
        throw 'Kafka is not installed locally. Run scripts\setup-kafka.ps1 first.'
    }
    $loggingPath = Join-Path $script:ProjectRoot 'kafka\log4j2.properties'
    & $javaPath '-Xmx512m' "-Dlog4j2.configurationFile=$loggingPath" '-cp' (Join-Path $script:KafkaHome 'libs\*') $MainClass @ToolArguments
    if ($LASTEXITCODE -ne 0) { throw "Kafka tool $MainClass failed (exit $LASTEXITCODE)." }
}

function Test-AirSensePort {
    param([int]$Port = 9092)
    $client = [System.Net.Sockets.TcpClient]::new()
    try { return $client.ConnectAsync('127.0.0.1', $Port).Wait(500) -and $client.Connected }
    catch { return $false }
    finally { $client.Dispose() }
}
