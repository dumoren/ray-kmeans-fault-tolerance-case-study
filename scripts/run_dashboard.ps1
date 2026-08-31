$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot
$python = Join-Path $project ".venv\Scripts\python.exe"

if (-not (Test-Path -LiteralPath $python)) {
    throw "Project virtual environment not found. Run scripts\setup_windows.ps1 first."
}

Push-Location $project
try {
    if (-not (Test-Path -LiteralPath "dashboard\dist")) {
        Push-Location "dashboard"
        try {
            npm install
            npm run build
        } finally {
            Pop-Location
        }
    }
    $env:RAY_HEAD_IP = if ($env:RAY_HEAD_IP) { $env:RAY_HEAD_IP } else { "10.20.123.149" }
    $env:RAY_WORKER_IP = if ($env:RAY_WORKER_IP) { $env:RAY_WORKER_IP } else { "10.20.143.169" }
    & $python dashboard_server.py --host 127.0.0.1 --port 8088
} finally {
    Pop-Location
}

