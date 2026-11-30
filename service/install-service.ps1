#Requires -RunAsAdministrator
# Installs or reinstalls the API as a Windows service through NSSM. Run from an elevated PowerShell.
param(
    [int]$Port = 8000,
    [string]$ServiceName = "sigmeda-api"
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$Python = Join-Path $ProjectRoot ".venv312\Scripts\python.exe"
$LogDir = Join-Path $ProjectRoot "logs"

if (-not (Get-Command nssm -ErrorAction SilentlyContinue)) {
    throw "nssm was not found on PATH. Install it with: winget install NSSM.NSSM"
}
if (-not (Test-Path $Python)) {
    throw "Missing $Python. Create the .venv312 environment first (see README)."
}
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

if (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue) {
    nssm stop $ServiceName | Out-Null
    nssm remove $ServiceName confirm | Out-Null
}

nssm install $ServiceName $Python | Out-Null
nssm set $ServiceName AppParameters "-m uvicorn app.main:app --host 127.0.0.1 --port $Port --timeout-graceful-shutdown 10"
nssm set $ServiceName AppDirectory $ProjectRoot
nssm set $ServiceName Start SERVICE_AUTO_START
nssm set $ServiceName AppExit Default Restart
nssm set $ServiceName AppRestartDelay 5000
nssm set $ServiceName AppStopMethodConsole 15000
nssm set $ServiceName AppStdout (Join-Path $LogDir "service.log")
nssm set $ServiceName AppStderr (Join-Path $LogDir "service.log")
nssm set $ServiceName AppRotateFiles 1
nssm set $ServiceName AppRotateOnline 1
nssm set $ServiceName AppRotateBytes 10485760

$account = ".\$env:USERNAME"
$credential = Get-Credential -UserName $account -Message "Password for the account that runs the $ServiceName service"
nssm set $ServiceName ObjectName $account $credential.GetNetworkCredential().Password

nssm start $ServiceName
Write-Host "Service $ServiceName is running on http://127.0.0.1:$Port. Logs: $LogDir\service.log"
