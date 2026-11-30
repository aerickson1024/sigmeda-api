#Requires -RunAsAdministrator
# Stops and removes the API Windows service. Run from an elevated PowerShell.
param(
    [string]$ServiceName = "sigmeda-api"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command nssm -ErrorAction SilentlyContinue)) {
    throw "nssm was not found on PATH."
}
if (-not (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue)) {
    Write-Host "Service $ServiceName is not installed."
    exit 0
}

nssm stop $ServiceName | Out-Null
nssm remove $ServiceName confirm | Out-Null
Write-Host "Removed service $ServiceName."
