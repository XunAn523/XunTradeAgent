<#
Starts the Windows development workers that are intentionally outside the API
process.  Kafka remains the transport boundary; this script does not embed
credentials and inherits the user-level environment configured for the repo.
#>
[CmdletBinding()]
param([switch]$Check)

$backendRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot 'local_runtime.ps1')
$pythonPath = Resolve-XunTradePython -BackendRoot $backendRoot
Push-Location -LiteralPath $backendRoot
try {
    $runtimeArgs = @('-m', 'scripts.worker_runtime')
    if ($Check) { $runtimeArgs += '--check' }
    & $pythonPath @runtimeArgs
    if ($LASTEXITCODE -ne 0) { throw 'Worker runtime check/start failed; inspect the structured result.' }
} finally {
    Pop-Location
}
