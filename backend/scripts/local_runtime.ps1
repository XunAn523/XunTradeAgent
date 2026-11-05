[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)

function Resolve-XunTradePython {
    param([Parameter(Mandatory = $true)][string]$BackendRoot)
    $pythonPath = Join-Path $BackendRoot '.venv\Scripts\python.exe'
    if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
        throw 'Project Python is missing. Run: cd backend; uv sync --locked --extra dev'
    }
    & $pythonPath -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)'
    if ($LASTEXITCODE -ne 0) { throw 'Project Python must be >=3.11.' }
    Write-Host "Project Python: $pythonPath"
    return $pythonPath
}
