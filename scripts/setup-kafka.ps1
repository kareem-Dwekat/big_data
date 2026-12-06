. "$PSScriptRoot\common.ps1"
if (Test-Path -LiteralPath (Join-Path $script:KafkaHome 'libs')) {
    Write-Output "Kafka $script:KafkaVersion is already installed in $script:KafkaHome"
    return
}
$toolsPath = Join-Path $script:ProjectRoot '.tools'
New-Item -ItemType Directory -Path $toolsPath -Force | Out-Null
$archiveName = "kafka_2.13-$script:KafkaVersion.tgz"
$archivePath = Join-Path $toolsPath $archiveName
$downloadUrl = "https://archive.apache.org/dist/kafka/$script:KafkaVersion/$archiveName"
Write-Output "Downloading official Apache Kafka $script:KafkaVersion..."
$ProgressPreference = 'SilentlyContinue'
if (-not (Test-Path -LiteralPath $archivePath)) {
    Invoke-WebRequest -Uri $downloadUrl -OutFile $archivePath -UseBasicParsing
}
$digestResponse = Invoke-WebRequest -Uri "$downloadUrl.sha512" -UseBasicParsing
$expectedDigest = (($digestResponse.Content -split ':', 2)[-1] -replace '\s', '')
if ($expectedDigest -notmatch '^[A-Fa-f0-9]{128}$') { throw 'Could not read the official Kafka SHA-512 checksum.' }
$actualDigest = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA512).Hash
if ($actualDigest -ne $expectedDigest) { throw 'Kafka archive checksum mismatch; installation stopped.' }
tar.exe -xzf $archivePath -C $toolsPath
if ($LASTEXITCODE -ne 0) { throw 'Kafka extraction failed.' }
if (-not (Test-Path -LiteralPath (Join-Path $script:KafkaHome 'libs'))) { throw 'Kafka installation is incomplete.' }
Write-Output "Installed Apache Kafka $script:KafkaVersion in $script:KafkaHome"
