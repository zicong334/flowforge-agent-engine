# PowerShell wrapper: keep polling the quota and continue as soon as it is back.
#
#   powershell -ExecutionPolicy Bypass -File scripts\continue_after_quota.ps1 -IntervalSeconds 300
#
# The python helper decides what is still missing and re-runs the verification
# steps (pytest, benchmark, acceptance). Set FLOWFORGE_QUOTA_COMMAND to a
# command that exits with 0 when the session quota is available again.
param(
    [int]$IntervalSeconds = 300,
    [int]$MaxAttempts = 0,
    [string]$Python = ""
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
if (-not $Python) {
    $candidate = Join-Path $root ".venv\Scripts\python.exe"
    if (Test-Path $candidate) { $Python = $candidate } else { $Python = "python" }
}
$script = Join-Path $root "scripts\continue_after_quota.py"

$attempt = 0
while ($true) {
    $attempt += 1
    Write-Host "[continue] attempt $attempt"
    & $Python $script continue
    if ($LASTEXITCODE -eq 0) {
        Write-Host "[continue] finished successfully"
        exit 0
    }
    if ($MaxAttempts -gt 0 -and $attempt -ge $MaxAttempts) {
        Write-Host "[continue] giving up after $attempt attempts"
        exit 1
    }
    Start-Sleep -Seconds $IntervalSeconds
}
