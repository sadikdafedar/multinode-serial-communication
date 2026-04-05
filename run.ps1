# Serial communication simulator — from repo root: .\run.ps1
# Optional: .\run.ps1 -Port 8002
[CmdletBinding()]
param(
    [string]$BindHost = "0.0.0.0",
    [int]$Port = 8001
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
if (-not (Test-Path ".\.venv\Scripts\uvicorn.exe")) {
    Write-Error "Create .venv and install backend/requirements.txt first."
}
& ".\.venv\Scripts\uvicorn.exe" backend.main:app --host $BindHost --port $Port --reload
