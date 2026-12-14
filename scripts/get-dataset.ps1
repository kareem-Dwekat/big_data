. "$PSScriptRoot\common.ps1"
$dataset = if ($env:WEATHER_DATASET) { $env:WEATHER_DATASET } else { 'data\weather_history.jsonl' }
$datasetPath = if ([IO.Path]::IsPathRooted($dataset)) { $dataset } else { Join-Path $script:ProjectRoot $dataset }
if (Test-Path -LiteralPath $datasetPath) { Write-Output 'Existing WeatherSense dataset preserved.'; return }
if ($dataset.Replace('\','/') -ne 'data/weather_history.jsonl') { throw 'Provide the configured custom dataset; the team simulator generates data/weather_history.jsonl.' }
& "$PSScriptRoot\sbt.ps1" 'runMain WeatherSimulator'
if (-not (Test-Path -LiteralPath $datasetPath)) { throw 'Weather dataset generation failed.' }
