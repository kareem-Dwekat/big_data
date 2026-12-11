param([Parameter(ValueFromRemainingArguments = $true)][string[]]$Commands)
. "$PSScriptRoot\common.ps1"
$javaPath = Get-AirSenseJava
$launcherPath = Join-Path $script:ProjectRoot '.tools\sbt-launch-2.0.12.jar'
if (-not (Test-Path -LiteralPath $launcherPath)) {
    New-Item -ItemType Directory -Path (Split-Path -Parent $launcherPath) -Force | Out-Null
    $ProgressPreference = 'SilentlyContinue'
    Invoke-WebRequest -Uri 'https://repo.maven.apache.org/maven2/org/scala-sbt/sbt-launch/2.0.12/sbt-launch-2.0.12.jar' -OutFile $launcherPath -UseBasicParsing
}
Push-Location $script:ProjectRoot
try {
    & $javaPath '-Xmx2g' '-Dstdout.encoding=UTF-8' '-Dstderr.encoding=UTF-8' '-Dsbt.supershell=false' '-Dsbt.log.noformat=true' '-jar' $launcherPath @Commands
    if ($LASTEXITCODE -ne 0) { throw "SBT failed (exit $LASTEXITCODE)." }
} finally { Pop-Location }
