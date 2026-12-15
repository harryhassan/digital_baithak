$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Push-Location $repoRoot
try {
    & python -m PyInstaller --noconfirm --clean --windowed --onefile `
        --name DigitalBaithakPython --paths . --collect-submodules src `
        src\gui\app.py
    if ($LASTEXITCODE -ne 0) {
        throw "PyInstaller failed with exit code $LASTEXITCODE. Activate the cn environment and install requirements-build.txt."
    }
    Write-Host "Built $repoRoot\dist\DigitalBaithakPython.exe"
}
finally {
    Pop-Location
}
