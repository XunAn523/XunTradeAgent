[CmdletBinding()]
param(
    [string]$PostgresBin = 'C:\Program Files\PostgreSQL\16\bin',
    [string]$DataDirectory = 'C:\ProgramData\XunTradeAgent\PostgreSQL16\data',
    [string]$ServiceName = 'postgresql-x64-16',
    [string]$DatabaseName = 'xuntradeagent',
    [switch]$RotateExistingPasswords
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$OwnerRole = 'owner_xuntradeagent'
$MigratorRole = 'migrate_xuntradeagent'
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

function New-DatabasePassword {
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789_-'.ToCharArray()
    $bytes = New-Object byte[] 40
    $generator = [Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    } finally {
        $generator.Dispose()
    }
    return -join ($bytes | ForEach-Object { $alphabet[$_ % $alphabet.Length] })
}

function Invoke-PostgresSql {
    param(
        [Parameter(Mandatory)][string]$Database,
        [Parameter(Mandatory)][string]$Sql,
        [hashtable]$Variables = @{},
        [string]$Password = ''
    )

    $psql = Join-Path $PostgresBin 'psql.exe'
    $arguments = @('-X', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-p', '5432', '-U', 'postgres', '-d', $Database)
    foreach ($entry in $Variables.GetEnumerator()) {
        $arguments += @('-v', "$($entry.Key)=$($entry.Value)")
    }
    $arguments += @('-c', $Sql)

    $previousPassword = $env:PGPASSWORD
    try {
        if ($Password) {
            $env:PGPASSWORD = $Password
        } else {
            Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        }
        & $psql @arguments
        if ($LASTEXITCODE -ne 0) {
            throw "psql failed with exit code $LASTEXITCODE."
        }
    } finally {
        if ($null -eq $previousPassword) {
            Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        } else {
            $env:PGPASSWORD = $previousPassword
        }
    }
}

function Invoke-RoleConnectionCheck {
    param(
        [Parameter(Mandatory)][string]$User,
        [Parameter(Mandatory)][string]$Password,
        [Parameter(Mandatory)][string]$Sql
    )

    $psql = Join-Path $PostgresBin 'psql.exe'
    $previousPassword = $env:PGPASSWORD
    try {
        $env:PGPASSWORD = $Password
        & $psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U $User -d $DatabaseName -c $Sql
        if ($LASTEXITCODE -ne 0) {
            throw "Role connection check failed for $User."
        }
    } finally {
        if ($null -eq $previousPassword) {
            Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
        } else {
            $env:PGPASSWORD = $previousPassword
        }
    }
}

function Invoke-PostgresBackup {
    param([Parameter(Mandatory)][string]$Destination)

    $pgDump = Join-Path $PostgresBin 'pg_dump.exe'
    & $pgDump -h 127.0.0.1 -p 5432 -U postgres -d $DatabaseName --format=custom --file=$Destination
    if ($LASTEXITCODE -ne 0) {
        throw "pg_dump failed with exit code $LASTEXITCODE."
    }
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
$hbaBackupPath = Join-Path $backupDirectory ("pg_hba-before-role-bootstrap-{0}.conf" -f (Get-Date -Format 'yyyyMMdd-HHmmss'))
if (Test-Path $hbaBackupPath) { throw "Refusing to overwrite existing backup $hbaBackupPath" }
Copy-Item -LiteralPath $hbaPath -Destination $hbaBackupPath

$applicationPassword = New-DatabasePassword
$migratorPassword = New-DatabasePassword
$allowPasswordRotationSql = if ($RotateExistingPasswords) { 'true' } else { 'false' }
$applicationUrl = "postgresql://${ApplicationRole}:${applicationPassword}@127.0.0.1:5432/${DatabaseName}?sslmode=disable"
$migrationUrl = "postgresql://${MigratorRole}:${migratorPassword}@127.0.0.1:5432/${DatabaseName}?sslmode=disable"
$hbaChanged = $false

try {
    $temporaryHba = $originalHba.Replace($strictLine, 'host    all             all             127.0.0.1/32            trust')
    [IO.File]::WriteAllText($hbaPath, $temporaryHba, (New-Object Text.UTF8Encoding($false)))
    $hbaChanged = $true
    Restart-Service -Name $ServiceName -Force

    $databaseBackupPath = Join-Path $backupDirectory ("{0}-before-role-bootstrap-{1}.dump" -f $DatabaseName, (Get-Date -Format 'yyyyMMdd-HHmmss'))
    Invoke-PostgresBackup -Destination $databaseBackupPath

    Invoke-PostgresSql -Database 'postgres' -Sql @"
DO `$$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname IN ('$OwnerRole', '$MigratorRole', '$ApplicationRole')
    ) AND NOT $allowPasswordRotationSql THEN
        RAISE EXCEPTION 'XunTradeAgent PostgreSQL roles already exist. Refusing to rotate credentials without -RotateExistingPasswords.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$OwnerRole') THEN
        CREATE ROLE $OwnerRole NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$MigratorRole') THEN
        CREATE ROLE $MigratorRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$ApplicationRole') THEN
        CREATE ROLE $ApplicationRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION;
    END IF;
END
`$$;
ALTER ROLE $OwnerRole NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION;
ALTER ROLE $MigratorRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD '$migratorPassword';
ALTER ROLE $ApplicationRole LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD '$applicationPassword';
GRANT $OwnerRole TO $MigratorRole;
ALTER DATABASE $DatabaseName OWNER TO $OwnerRole;
"@

    $schemaLiteral = ($SchemaNames | ForEach-Object { "'$_'" }) -join ', '
    Invoke-PostgresSql -Database $DatabaseName -Sql @"
REASSIGN OWNED BY $LegacyRole TO $OwnerRole;
GRANT CONNECT ON DATABASE $DatabaseName TO $OwnerRole, $MigratorRole, $ApplicationRole, $LegacyRole;
DO `$$
DECLARE
    schema_name text;
BEGIN
    FOREACH schema_name IN ARRAY ARRAY[$schemaLiteral]
    LOOP
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %I TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA %I TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %I TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO $ApplicationRole, $LegacyRole', schema_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE $OwnerRole IN SCHEMA %I GRANT EXECUTE ON FUNCTIONS TO $ApplicationRole, $LegacyRole', schema_name);
    END LOOP;
END
`$$;
"@
} finally {
    if ($hbaChanged) {
        Copy-Item -LiteralPath $hbaBackupPath -Destination $hbaPath -Force
        Restart-Service -Name $ServiceName -Force
    }
}

Invoke-RoleConnectionCheck -User $ApplicationRole -Password $applicationPassword -Sql 'SELECT current_user, current_database();'
Invoke-RoleConnectionCheck -User $MigratorRole -Password $migratorPassword -Sql "SET ROLE $OwnerRole; SELECT current_user, current_database();"

[Environment]::SetEnvironmentVariable('DATABASE_URL', $applicationUrl, 'User')
[Environment]::SetEnvironmentVariable('MIGRATION_DATABASE_URL', $migrationUrl, 'User')
[Environment]::SetEnvironmentVariable('MIGRATION_DATABASE_OWNER_ROLE', $OwnerRole, 'User')

Write-Output 'PostgreSQL role separation is complete.'
Write-Output "Runtime role: $ApplicationRole"
Write-Output "Migration role: $MigratorRole (uses SET ROLE $OwnerRole)"
Write-Output 'DATABASE_URL, MIGRATION_DATABASE_URL, and MIGRATION_DATABASE_OWNER_ROLE were saved to the current Windows user environment.'
Write-Output "The legacy role $LegacyRole remains enabled temporarily for already-running local services. Retire it only after restarting and validating the backend with the new DATABASE_URL."
