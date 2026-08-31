param(
    [string]$Python = "py -3.12"
)

$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot

if ($Python -eq "py -3.12") {
    & py -3.12 -m venv (Join-Path $project ".venv")
} else {
    & $Python -m venv (Join-Path $project ".venv")
}

$pythonExe = Join-Path $project ".venv\Scripts\python.exe"
& $pythonExe -m pip install --upgrade pip
& $pythonExe -m pip install -r (Join-Path $project "requirements.txt")
& $pythonExe -c 'import sys, ray, numpy; print(sys.version); print("Ray", ray.__version__); print("NumPy", numpy.__version__)'
