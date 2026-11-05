<# Starts an isolated Windows API process using registry/environment configuration. #>
[CmdletBinding()]
param(
    [ValidateRange(1, 65535)]
    [int]$Port = 8000,
    [switch]$Check
)

$backendRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot 'local_runtime.ps1')
$pythonPath = Resolve-XunTradePython -BackendRoot $backendRoot
if ($Check) { return }
$runtimeRoot = Join-Path $backendRoot 'var\runtime'
New-Item -ItemType Directory -Force -Path $runtimeRoot | Out-Null

$occupied = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
if ($null -ne $occupied) {
    throw "Port $Port is already in use; stop the prior API process before starting a replacement."
}

Start-Process -FilePath $pythonPath -ArgumentList @(
    '-m', 'uvicorn', 'apps.api.src.main:app', '--app-dir', '.', '--host', '127.0.0.1', '--port', "$Port", '--reload'
) -WorkingDirectory $backendRoot -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $runtimeRoot "api-$Port.out.log") `
    -RedirectStandardError (Join-Path $runtimeRoot "api-$Port.err.log") | Out-Null
Write-Output "API started on http://127.0.0.1:$Port"
