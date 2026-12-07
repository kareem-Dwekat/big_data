param([string]$PythonExe)
. "$PSScriptRoot\common.ps1"
$venvPython = Join-Path $script:ProjectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $venvPython)) {
    if (-not $PythonExe) {
        $installedPython = Get-Command python.exe -ErrorAction SilentlyContinue
        if ($installedPython -and $installedPython.Source -notlike '*\Microsoft\WindowsApps\*') { $PythonExe = $installedPython.Source }
    }
    # The Codex runtime is a usable installed Python when this PC only has Store aliases.
    if (-not $PythonExe) {
        $runtime = Get-AppxPackage -Name 'OpenAI.CodexPrimaryRuntime*' -ErrorAction SilentlyContinue | Sort-Object Version -Descending | Select-Object -First 1
        if ($runtime) { $PythonExe = Join-Path $runtime.InstallLocation 'dependencies\python\python.exe' }
    }
    if (-not $PythonExe -or -not (Test-Path -LiteralPath $PythonExe)) { throw 'Provide an existing Python 3.10+ executable: .\scripts\setup-python.ps1 -PythonExe C:\path\to\python.exe' }
    & $PythonExe -m venv (Join-Path $script:ProjectRoot '.venv')
    if ($LASTEXITCODE -ne 0) { throw 'Could not create the local Python environment.' }
}
& $venvPython -m pip install --disable-pip-version-check -r (Join-Path $script:ProjectRoot 'python\requirements-kafka.txt')
if ($LASTEXITCODE -ne 0) { throw 'Installing Kafka Python dependencies failed.' }
Write-Output "Python environment ready: $venvPython"
