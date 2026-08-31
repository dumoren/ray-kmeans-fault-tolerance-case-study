#Requires -RunAsAdministrator

param(
    [string]$MacIp = "172.20.10.5"
)

$ErrorActionPreference = "Stop"
$ruleName = "Ray KMeans Hotspot TCP from Mac"

Get-NetFirewallRule -DisplayName $ruleName -ErrorAction SilentlyContinue |
    Remove-NetFirewallRule

New-NetFirewallRule `
    -DisplayName $ruleName `
    -Direction Inbound `
    -Action Allow `
    -Protocol TCP `
    -LocalPort "6379", "8076-8080", "8265", "10001-10101", "52365" `
    -RemoteAddress $MacIp `
    -Profile Private | Out-Null

Write-Output "Allowed Ray TCP traffic from $MacIp on Private networks."
