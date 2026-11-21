param(
    [Parameter(Mandatory=$true)][string]$Configuration,
    [Parameter(Mandatory=$true)][string]$Python,
    [ValidateSet('XunTradeAgent Host Guardian','XunTradeAgent Paper Guardian','XunTradeAgent Runtime Bootstrap')][string]$Name='XunTradeAgent Host Guardian',
    [ValidateSet('scripts.host_guardian','scripts.host_bootstrap')][string]$Module='scripts.host_guardian'
)
$ErrorActionPreference='Stop'
function Get-ShortcutSha256([string]$Path) {
    $stream=[IO.File]::OpenRead($Path)
    $algorithm=[Security.Cryptography.SHA256]::Create()
    try { return [BitConverter]::ToString($algorithm.ComputeHash($stream)).Replace('-','') }
    finally { $algorithm.Dispose(); $stream.Dispose() }
}
$backend=Split-Path -Parent $PSScriptRoot
$configurationPath=(Resolve-Path -LiteralPath $Configuration).Path
$pythonPath=(Resolve-Path -LiteralPath $Python).Path
$scriptsDirectory=Split-Path -Parent $pythonPath
$venvDirectory=Split-Path -Parent $scriptsDirectory
if ((Split-Path -Leaf $scriptsDirectory) -eq 'Scripts' -and (Split-Path -Leaf $venvDirectory) -eq '.venv') {
    $backend=Split-Path -Parent $venvDirectory
}
if (-not (Test-Path -LiteralPath (Join-Path $backend 'scripts/host_guardian.py'))) { throw 'The Python interpreter must belong to the recorded runtime' }
if (-not (Test-Path -LiteralPath (Join-Path $backend ($Module.Replace('.','/')+'.py')))) { throw 'The requested startup module is absent from the pinned release' }
$settings=Get-Content -LiteralPath $configurationPath -Raw | ConvertFrom-Json
$controlRoot=[IO.Path]::GetFullPath($settings.control_root).TrimEnd('\')+'\'
if (-not $configurationPath.StartsWith($controlRoot,[StringComparison]::OrdinalIgnoreCase)) { throw 'Configuration must be registered under the control root' }
$startup=[Environment]::GetFolderPath('Startup')
$linkPath=Join-Path $startup ($Name+'.lnk')
$receiptPath=Join-Path $settings.state_directory 'startup-receipt.json'
New-Item -ItemType Directory -Path $settings.state_directory -Force | Out-Null
if (Test-Path -LiteralPath $linkPath) {
    if (-not (Test-Path -LiteralPath $receiptPath)) { throw 'An unowned startup entry already exists' }
    $receipt=Get-Content -LiteralPath $receiptPath -Raw | ConvertFrom-Json
    if ((Get-ShortcutSha256 $linkPath) -ne $receipt.sha256) { throw 'Startup entry ownership changed' }
}
$shell=New-Object -ComObject WScript.Shell
$shortcut=$shell.CreateShortcut($linkPath)
$pythonWindowless=Join-Path (Split-Path -Parent $pythonPath) 'pythonw.exe'
if (Test-Path -LiteralPath $pythonWindowless) { $shortcut.TargetPath=$pythonWindowless } else { $shortcut.TargetPath=$pythonPath }
$shortcut.Arguments='-m '+$Module+' --config "'+$configurationPath+'"'
$shortcut.WorkingDirectory=$backend
$shortcut.WindowStyle=7
$shortcut.Description='Recorded XunTradeAgent research release: startup, local alerts and verified backup'
$shortcut.Save()
@{path=$linkPath;sha256=(Get-ShortcutSha256 $linkPath);trigger='CURRENT_USER_LOGON';host_reboot_tested=$false} |
    ConvertTo-Json | Set-Content -LiteralPath $receiptPath -Encoding UTF8
Write-Output 'Installed current-user logon guardian; actual host reboot acceptance remains pending'
