. "$PSScriptRoot\common.ps1"
$mongoExecutable = Join-Path $script:MongoHome 'bin\mongod.exe'
if (Test-Path -LiteralPath $mongoExecutable) { Write-Output "MongoDB $script:MongoVersion is already installed."; return }
$toolsDirectory = Join-Path $script:ProjectRoot '.tools'
New-Item -ItemType Directory -Path $toolsDirectory -Force | Out-Null
$archive = Join-Path $toolsDirectory "mongodb-$script:MongoVersion.zip"
$url = "https://fastdl.mongodb.org/windows/mongodb-windows-x86_64-$script:MongoVersion.zip"
$ProgressPreference = 'SilentlyContinue'
if (-not (Test-Path -LiteralPath $archive)) {
    Write-Output "Downloading official MongoDB $script:MongoVersion Windows archive..."
    Invoke-WebRequest -Uri $url -OutFile $archive -UseBasicParsing
}
$digest = (Invoke-WebRequest -Uri "$url.sha256" -UseBasicParsing).Content
if ($digest -is [byte[]]) { $digest = [Text.Encoding]::UTF8.GetString($digest) }
if ($digest -notmatch '[A-Fa-f0-9]{64}') { throw 'Official MongoDB SHA-256 checksum was not readable.' }
$expected = $Matches[0]
if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -ne $expected) { throw 'MongoDB archive checksum mismatch.' }
Add-Type -AssemblyName System.IO.Compression.FileSystem
$zip = [IO.Compression.ZipFile]::OpenRead($archive)
$binDirectory = Join-Path $script:MongoHome 'bin'
New-Item -ItemType Directory -Path $binDirectory -Force | Out-Null
try {
    foreach ($entry in $zip.Entries) {
        if ($entry.Name -match '^(mongod\.exe|[A-Za-z0-9_.-]+\.dll)$') {
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, (Join-Path $binDirectory $entry.Name), $true)
        }
    }
} finally { $zip.Dispose() }
if (-not (Test-Path -LiteralPath $mongoExecutable)) { throw 'MongoDB executable was not found in the verified archive.' }
$versionOutput = & $mongoExecutable --version
if ($LASTEXITCODE -ne 0) { throw 'MongoDB executable could not run.' }
$versionOutput | Select-Object -First 2
Write-Output "MongoDB ready in $script:MongoHome; SHA-256 verified."
