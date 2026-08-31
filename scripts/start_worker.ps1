param(
    [string]$HeadIp = "172.20.10.5",
    [string]$NodeIp = "172.20.10.2"
)

$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot
$env:RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER = "1"
$env:RAY_DEFAULT_PYTHON_VERSION_MATCH_LEVEL = "minor"

$ray = Join-Path $project ".venv\Scripts\ray.exe"
if (-not (Test-Path -LiteralPath $ray)) {
    throw "Ray is not installed. Run .\\scripts\\setup_windows.ps1 first."
}

Push-Location $project
try {
$previousPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
& $ray stop --force 2>$null
$ErrorActionPreference = $previousPreference
& $ray start `
    --address="${HeadIp}:6379" `
    --node-ip-address="$NodeIp" `
    --node-manager-port=8076 `
    --object-manager-port=8077 `
    --runtime-env-agent-port=8078 `
    --dashboard-agent-grpc-port=8079 `
    --metrics-export-port=8080 `
    --min-worker-port=10002 `
    --max-worker-port=10101 `
    --disable-usage-stats

if ($LASTEXITCODE -ne 0) {
    throw "Ray worker failed to join ${HeadIp}:6379."
}
} finally {
    Pop-Location
}

Write-Output "WORKER READY at $NodeIp"
