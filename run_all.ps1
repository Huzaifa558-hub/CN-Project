param([string]$Python)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($Python) {
        & $Python -m unittest discover -s tests -v
    } else {
        py -3.12 -m unittest discover -s tests -v
    }
    if ($LASTEXITCODE -ne 0) { throw "Verification failed ($LASTEXITCODE)" }
} finally {
    Pop-Location
}
