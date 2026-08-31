$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot
$ray = Join-Path $project ".venv\Scripts\ray.exe"

if (Test-Path -LiteralPath $ray) {
    & $ray stop --force
}
