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
if ($Check) { return }
$runtimeRoot = Join-Path $backendRoot 'var\runtime'
New-Item -ItemType Directory -Force -Path $runtimeRoot | Out-Null

function Start-XunTradeWorker {
    param(
        [Parameter(Mandatory = $true)][string]$Module,
        [Parameter(Mandatory = $true)][string]$Name
    )

    $existing = Get-CimInstance Win32_Process | Where-Object {
        $_.Name -match '^python(\.exe)?$' -and $_.CommandLine -match [regex]::Escape($Module)
    } | Select-Object -First 1
    if ($null -ne $existing) {
        Write-Output "$Name already running (pid $($existing.ProcessId))."
        return
    }
    $stdout = Join-Path $runtimeRoot "$Name.out.log"
    $stderr = Join-Path $runtimeRoot "$Name.err.log"
    Start-Process -FilePath $pythonPath -ArgumentList @('-m', $Module) -WorkingDirectory $backendRoot `
        -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr | Out-Null
    Write-Output "$Name started."
}

if (-not $env:KAFKA_BOOTSTRAP_SERVERS) { $env:KAFKA_BOOTSTRAP_SERVERS = 'host.docker.internal:9094' }
if (-not $env:CLICKHOUSE_URL) { $env:CLICKHOUSE_URL = 'http://host.docker.internal:8123' }

Start-XunTradeWorker -Module 'apps.outbox_publisher.main' -Name 'outbox-publisher'
Start-XunTradeWorker -Module 'apps.trading_service.paper_matching_worker' -Name 'paper-matching-worker'
if ($env:FACTOR_MINING_ENABLED -match '^(1|true)$') {
    Start-XunTradeWorker -Module 'apps.factor_mining_service.worker' -Name 'factor-mining-worker'
}
