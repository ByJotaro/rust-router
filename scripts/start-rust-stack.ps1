# Start/stop the rust-router daemons for an interactive login session.
# Do not use this script from tests; tests and examples belong on the test
# port block documented in docs/PORTS.md.
[CmdletBinding()]
param(
    [switch]$NoPanel,
    [switch]$Stop,
    [string]$ConfigDir = '',
    [string]$ReleaseDir = ''
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
if (-not $ReleaseDir) {
    $ReleaseDir = if ($env:RR_RELEASE_DIR) {
        $env:RR_RELEASE_DIR
    } elseif (Test-Path (Join-Path $repo 'dist\wrouter.exe')) {
        Join-Path $repo 'dist'
    } elseif (Test-Path (Join-Path $repo 'target\release\wrouter.exe')) {
        Join-Path $repo 'target\release'
    } else {
        Join-Path $repo 'target\release'
    }
}
if (-not $ConfigDir) {
    $ConfigDir = if ($env:RR_CONFIG_DIR) {
        $env:RR_CONFIG_DIR
    } else {
        Join-Path $env:APPDATA 'rust-router'
    }
}
$homeDir = if ($env:RUST_ROUTER_HOME) {
    $env:RUST_ROUTER_HOME
} else {
    Join-Path $env:LOCALAPPDATA 'rust-router'
}
$wrouter = Join-Path $ReleaseDir 'wrouter.exe'
$arouter = Join-Path $ReleaseDir 'arouter.exe'
$wrouterConfig = Join-Path $ConfigDir 'wrouter.yaml'
$arouterConfig = Join-Path $ConfigDir 'arouter.yaml'
$wrouterData = Join-Path $homeDir 'wrouter'
$arouterData = Join-Path $homeDir 'arouter'
$logs = Join-Path $homeDir 'logs'
$pidFile = Join-Path $homeDir 'pids.json'

function Stop-Owned([string]$name, [string]$exe) {
    $path = Join-Path $homeDir "$name.pid"
    if (-not (Test-Path -LiteralPath $path)) { return }
    $record = Get-Content -LiteralPath $path -Raw | ConvertFrom-Json
    $process = Get-Process -Id ([int]$record.pid) -ErrorAction SilentlyContinue
    if ($null -ne $process) {
        $actual = try { $process.Path } catch { $null }
        if ($actual -and [string]::Equals($actual, [string]$record.exe, [StringComparison]::OrdinalIgnoreCase)) {
            Stop-Process -Id $process.Id -Force
            Write-Host "stopped $name (pid $($process.Id))"
        } else {
            Write-Warning "pid $($record.pid) is not the recorded $name binary; leaving it running"
        }
    }
    Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
}

if ($Stop) {
    Stop-Owned 'arouter' $arouter
    Stop-Owned 'wrouter' $wrouter
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    exit 0
}

foreach ($file in @($wrouter, $arouter, $wrouterConfig, $arouterConfig)) {
    if (-not (Test-Path -LiteralPath $file)) {
        throw "missing $file; build the workspace and place configs in $ConfigDir"
    }
}
New-Item -ItemType Directory -Force -Path $wrouterData, $arouterData, $logs | Out-Null

$wrouterArgs = @('--config', $wrouterConfig, '--data-root', $wrouterData, '--allow-live-ports')
$wrouterProc = Start-Process -FilePath $wrouter -ArgumentList $wrouterArgs `
    -WorkingDirectory $repo -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput (Join-Path $logs 'wrouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'wrouter.err.log')
@{ pid = $wrouterProc.Id; exe = $wrouter; started = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content -LiteralPath (Join-Path $homeDir 'wrouter.pid')

$arouterArgs = @('--config', $arouterConfig, '--data-root', $arouterData, '--no-mock', '--allow-live-ports')
if ($env:WROUTER_TOKEN) {
    $poolUrl = if ($env:RR_POOL_URL) { $env:RR_POOL_URL } else { 'http://127.0.0.1:8787' }
    $arouterArgs += @('--pool-url', $poolUrl, '--pool-token', $env:WROUTER_TOKEN)
}
$arouterProc = Start-Process -FilePath $arouter -ArgumentList $arouterArgs `
    -WorkingDirectory $repo -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput (Join-Path $logs 'arouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'arouter.err.log')
@{ pid = $arouterProc.Id; exe = $arouter; started = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content -LiteralPath (Join-Path $homeDir 'arouter.pid')

@{ wrouter = $wrouterProc.Id; arouter = $arouterProc.Id; started = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content -LiteralPath $pidFile
Write-Host "started wrouter pid=$($wrouterProc.Id), arouter pid=$($arouterProc.Id)"
Write-Host "configs: $ConfigDir; logs: $logs"
if (-not $NoPanel) {
    Write-Host 'panel is packaged separately; launch panel from the desktop entry or its service'
}
