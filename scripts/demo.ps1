param([ValidateRange(1,10000)][int]$Count=20, [ValidateRange(1,60000)][int]$RatePerMinute=300, [switch]$Full)
. "$PSScriptRoot\common.ps1"
Push-Location $script:ProjectRoot
try {
    & "$PSScriptRoot\get-dataset.ps1"
    & "$PSScriptRoot\start-mongodb.ps1"
    & "$PSScriptRoot\start-kafka.ps1"
    if ($Full) {
        & "$PSScriptRoot\sbt.ps1" 'Test/runMain WeatherIntegrationCheck'
    } else {
        $timeout = [Math]::Max(180,[Math]::Ceiling($Count*1.05*60.0/$RatePerMinute)+60)
        & "$PSScriptRoot\sbt.ps1" ("runMain WeatherVerify --limit "+$Count+" --rate-per-minute "+$RatePerMinute+" --timeout-seconds "+$timeout)
        $run = Get-Content -LiteralPath '.local\weather\verification\latest.json' -Raw | ConvertFrom-Json
        if (-not $run.ok -or $run.run_id -notmatch '^[a-f0-9]{32}$') { throw 'Weather verification failed.' }
        & "$PSScriptRoot\sbt.ps1" ("runMain weathersense.WeatherKafkaSmokeTest --once --run-id "+$run.run_id+" --expected-count "+$run.received+" --timeout-seconds 180")
        Write-Output ("WEATHERSENSE DEMO PASSED: "+$run.received+" messages, including "+$run.duplicates+" intentional duplicates.")
    }
} finally { Pop-Location }
