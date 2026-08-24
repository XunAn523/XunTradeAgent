[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$DatabaseName,
    [Parameter(Mandatory)][string]$MigratorRole,
    [Parameter(Mandatory)][string]$ApplicationRole,
    [Parameter(Mandatory)][string[]]$SchemaNames,
    [Parameter(Mandatory)][string]$EnvironmentPrefix,
    [string]$PostgresBin = 'C:\Program Files\PostgreSQL\16\bin',
    [string]$DataDirectory = 'C:\ProgramData\XunTradeAgent\PostgreSQL16\data',
    [string]$ServiceName = 'postgresql-x64-16'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Assert-Administrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($identity)
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'Run this script from an elevated PowerShell window.'
    }
}

function Assert-PostgresIdentifier {
    param([Parameter(Mandatory)][string]$Value, [Parameter(Mandatory)][string]$Name)
    if ($Value -notmatch '^[a-z][a-z0-9_]{0,62}$') {
        throw "$Name must be a lowercase PostgreSQL identifier using letters, digits, and underscores."
    }
}

function New-DatabasePassword {
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789_-'.ToCharArray()
    $bytes = New-Object byte[] 40
    $generator = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $generator.GetBytes($bytes) } finally { $generator.Dispose() }
    return -join ($bytes | ForEach-Object { $alphabet[$_ % $alphabet.Length] })
}

function Invoke-PostgresSql {
    param([Parameter(Mandatory)][string]$Database, [Parameter(Mandatory)][string]$Sql)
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

function Invoke-PostgresBackup {
    param([Parameter(Mandatory)][string]$Destination)
    $pgDumpAll = Join-Path $PostgresBin 'pg_dumpall.exe'
    & $pgDumpAll -h 127.0.0.1 -p 5432 -U postgres --globals-only --file=$Destination
    if ($LASTEXITCODE -ne 0) { throw "pg_dumpall failed with exit code $LASTEXITCODE." }
}

Assert-Administrator
Assert-PostgresIdentifier -Value $DatabaseName -Name 'DatabaseName'
Assert-PostgresIdentifier -Value $MigratorRole -Name 'MigratorRole'
Assert-PostgresIdentifier -Value $ApplicationRole -Name 'ApplicationRole'
Assert-PostgresIdentifier -Value $EnvironmentPrefix.ToLowerInvariant() -Name 'EnvironmentPrefix'
foreach ($schema in $SchemaNames) { Assert-PostgresIdentifier -Value $schema -Name 'SchemaNames' }
if ($MigratorRole -eq $ApplicationRole) { throw 'MigratorRole and ApplicationRole must be different.' }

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
$hbaBackupPath = Join-Path $backupDirectory "pg_hba-before-$DatabaseName-bootstrap-$timestamp.conf"
Copy-Item -LiteralPath $hbaPath -Destination $hbaBackupPath

$applicationPassword = New-DatabasePassword
$migratorPassword = New-DatabasePassword
$applicationUrl = "postgresql://${ApplicationRole}:${applicationPassword}@127.0.0.1:5432/${DatabaseName}?sslmode=disable"
$migrationUrl = "postgresql://${MigratorRole}:${migratorPassword}@127.0.0.1:5432/${DatabaseName}?sslmode=disable"
$hbaChanged = $false

try {
    $temporaryHba = $originalHba.Replace($strictLine, 'host    all             all             127.0.0.1/32            trust')
    [IO.File]::WriteAllText($hbaPath, $temporaryHba, (New-Object Text.UTF8Encoding($false)))
    $hbaChanged = $true
    Restart-Service -Name $ServiceName -Force

    Invoke-PostgresBackup -Destination (Join-Path $backupDirectory "postgresql-globals-before-$DatabaseName-bootstrap-$timestamp.sql")
    Invoke-PostgresSql -Database 'postgres' -Sql @"
DO `$$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_database WHERE datname = '$DatabaseName') THEN
        RAISE EXCEPTION 'Database $DatabaseName already exists.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('$MigratorRole', '$ApplicationRole')) THEN
        RAISE EXCEPTION 'One or more requested PostgreSQL roles already exist.';
    END IF;
END
`$$;
"@
    Invoke-PostgresSql -Database 'postgres' -Sql @"
CREATE ROLE $MigratorRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD '$migratorPassword';
CREATE ROLE $ApplicationRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD '$applicationPassword';
"@
    Invoke-PostgresSql -Database 'postgres' -Sql @"
CREATE DATABASE $DatabaseName OWNER $MigratorRole ENCODING 'UTF8' TEMPLATE template0;
"@

    $schemaLiteral = ($SchemaNames | ForEach-Object { "'$_'" }) -join ', '
    Invoke-PostgresSql -Database $DatabaseName -Sql @"
REVOKE ALL PRIVILEGES ON DATABASE $DatabaseName FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
DO `$$
DECLARE
    schema_name text;
BEGIN
    FOREACH schema_name IN ARRAY ARRAY[$schemaLiteral]
    LOOP
        EXECUTE format('CREATE SCHEMA %I AUTHORIZATION $MigratorRole', schema_name);
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO $ApplicationRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $MigratorRole IN SCHEMA %I GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO $ApplicationRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $MigratorRole IN SCHEMA %I GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO $ApplicationRole', schema_name);
    END LOOP;
END
`$$;
GRANT CONNECT, TEMPORARY ON DATABASE $DatabaseName TO $ApplicationRole;
"@
} finally {
    if ($hbaChanged) {
        Copy-Item -LiteralPath $hbaBackupPath -Destination $hbaPath -Force
        Restart-Service -Name $ServiceName -Force
    }
}

[Environment]::SetEnvironmentVariable("${EnvironmentPrefix}_DATABASE_URL", $applicationUrl, 'User')
[Environment]::SetEnvironmentVariable("${EnvironmentPrefix}_MIGRATION_DATABASE_URL", $migrationUrl, 'User')

Write-Output "Created database $DatabaseName."
Write-Output "Created migrator role $MigratorRole and application role $ApplicationRole."
Write-Output "Saved ${EnvironmentPrefix}_DATABASE_URL and ${EnvironmentPrefix}_MIGRATION_DATABASE_URL to the current Windows user environment."
