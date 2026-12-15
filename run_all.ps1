param(
    [string]$Python,
    [switch]$Experiments,
    [ValidateSet('e1', 'e2', 'e3', 'all')][string]$Suite = 'e1',
    [int]$MaxUsers = 100,
    [int]$Repetitions = 5
)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($Python) {
        & $Python -m unittest discover -s tests -v
    } else {
        py -3.12 -m unittest discover -s tests -v
    }
    if ($LASTEXITCODE -ne 0) { throw "Verification failed ($LASTEXITCODE)" }
    if ($Experiments) {
        if ($Python) {
            & $Python -m experiments.run_part2 --suite $Suite --max-users $MaxUsers --repetitions $Repetitions
        } else {
            py -3.12 -m experiments.run_part2 --suite $Suite --max-users $MaxUsers --repetitions $Repetitions
        }
        if ($LASTEXITCODE -ne 0) { throw "Experiment run failed ($LASTEXITCODE)" }
    }
} finally {
    Pop-Location
}
