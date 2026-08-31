$ErrorActionPreference = "Stop"
$raylets = @(Get-Process -Name "raylet" -ErrorAction SilentlyContinue)

if ($raylets.Count -eq 0) {
    throw "No raylet process is running."
}

$raylets | Select-Object Id, ProcessName, StartTime | Format-Table -AutoSize
$raylets | Stop-Process -Force
Write-Output "Raylet killed. Leave the Mac failure demo running."
