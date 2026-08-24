[CmdletBinding()]
param(
    [string]$PostgresBin = 'C:\Program Files\PostgreSQL\16\bin',
    [string]$DataDirectory = 'C:\ProgramData\XunTradeAgent\PostgreSQL16\data',
    [string]$ServiceName = 'postgresql-x64-16',
    [string]$DatabaseName = 'xuntradeagent'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$OwnerRole = 'owner_xuntradeagent'
$ApplicationRole = 'app_xuntradeagent'
$LegacyRole = 'xuntradeagent'
$SchemaNames = @('agent', 'backtest', 'core', 'factor', 'market', 'portfolio', 'public', 'strategy', 'trading')

function Assert-Administrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($identity)
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'Run this script from an elevated PowerShell window.'
    }
}

function Invoke-PostgresSql {
    param(
        [Parameter(Mandatory)][string]$Database,
        [Parameter(Mandatory)][string]$Sql
    )

    $psql = Join-Path $PostgresBin 'psql.exe'
    $previousPassword = $env:PGPASSWORD
    try {
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        & $psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U postgres -d $Database -c $Sql
        if ($LASTEXITCODE -ne 0) { throw "psql failed with exit code $LASTEXITCODE." }
    } finally {
        if ($null -eq $previousPassword) { Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue }
        else { $env:PGPASSWORD = $previousPassword }
    }
}

function Invoke-PostgresScalar {
    param([Parameter(Mandatory)][string]$Sql)

    $psql = Join-Path $PostgresBin 'psql.exe'
    $previousPassword = $env:PGPASSWORD
    try {
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        $value = & $psql -X -A -t -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U postgres -d $DatabaseName -c $Sql
        if ($LASTEXITCODE -ne 0) { throw "psql failed with exit code $LASTEXITCODE." }
        return ($value | Out-String).Trim()
    } finally {
        if ($null -eq $previousPassword) { Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue }
        else { $env:PGPASSWORD = $previousPassword }
    }
}

function Invoke-PostgresBackup {
    param([Parameter(Mandatory)][string]$Destination)

    $pgDump = Join-Path $PostgresBin 'pg_dump.exe'
    & $pgDump -h 127.0.0.1 -p 5432 -U postgres -d $DatabaseName --format=custom --file=$Destination
    if ($LASTEXITCODE -ne 0) { throw "pg_dump failed with exit code $LASTEXITCODE." }
}

Assert-Administrator

$psqlPath = Join-Path $PostgresBin 'psql.exe'
$hbaPath = Join-Path $DataDirectory 'pg_hba.conf'
if (-not (Test-Path $psqlPath -PathType Leaf)) { throw "psql.exe was not found at $psqlPath" }
if (-not (Test-Path $hbaPath -PathType Leaf)) { throw "pg_hba.conf was not found at $hbaPath" }
if ((Get-Service -Name $ServiceName).Status -ne 'Running') { throw "Service $ServiceName is not running." }

$originalHba = [IO.File]::ReadAllText($hbaPath)
$strictLine = 'host    all             all             127.0.0.1/32            scram-sha-256'
if (-not $originalHba.Contains($strictLine)) {
    throw 'The expected localhost SCRAM rule was not found. Refusing to change pg_hba.conf.'
}

$backupDirectory = Join-Path (Split-Path $DataDirectory -Parent) 'role-bootstrap-backups'
New-Item -ItemType Directory -Force -Path $backupDirectory | Out-Null
$timestamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$hbaBackupPath = Join-Path $backupDirectory "pg_hba-before-legacy-retirement-$timestamp.conf"
Copy-Item -LiteralPath $hbaPath -Destination $hbaBackupPath
$hbaChanged = $false

try {
    $temporaryHba = $originalHba.Replace($strictLine, 'host    all             all             127.0.0.1/32            trust')
    [IO.File]::WriteAllText($hbaPath, $temporaryHba, (New-Object Text.UTF8Encoding($false)))
    $hbaChanged = $true
    Restart-Service -Name $ServiceName -Force

    $databaseBackupPath = Join-Path $backupDirectory "${DatabaseName}-before-legacy-retirement-$timestamp.dump"
    Invoke-PostgresBackup -Destination $databaseBackupPath

    $activeLegacySessions = [int](Invoke-PostgresScalar -Sql "SELECT count(*) FROM pg_stat_activity WHERE usename = '$LegacyRole' AND pid <> pg_backend_pid();")
    if ($activeLegacySessions -ne 0) {
        throw "Refusing to retire $LegacyRole while $activeLegacySessions active session(s) still use it."
    }

    $schemaLiteral = ($SchemaNames | ForEach-Object { "'$_'" }) -join ', '
    Invoke-PostgresSql -Database $DatabaseName -Sql @"
DO `$$
DECLARE
    schema_name text;
BEGIN
    FOREACH schema_name IN ARRAY ARRAY[$schemaLiteral]
    LOOP
        EXECUTE format('REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA %I FROM $LegacyRole', schema_name);
        EXECUTE format('REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA %I FROM $LegacyRole', schema_name);
        EXECUTE format('REVOKE ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA %I FROM $LegacyRole', schema_name);
        EXECUTE format('REVOKE ALL PRIVILEGES ON SCHEMA %I FROM $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I REVOKE ALL ON TABLES FROM $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I REVOKE ALL ON FUNCTIONS FROM $LegacyRole', schema_name);
    END LOOP;
END
`$$;
REVOKE ALL PRIVILEGES ON DATABASE $DatabaseName FROM $LegacyRole;
ALTER ROLE $LegacyRole NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
"@
} finally {
    if ($hbaChanged) {
        Copy-Item -LiteralPath $hbaBackupPath -Destination $hbaPath -Force
        Restart-Service -Name $ServiceName -Force
    }
}

Write-Output "Legacy role $LegacyRole has been disabled and its database privileges revoked."
Write-Output "Runtime access is now restricted to $ApplicationRole."
