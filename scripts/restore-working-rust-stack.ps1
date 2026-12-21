# Restore the last known-good Rust stack snapshot and start it.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/restore-working-rust-stack.ps1
#
# The snapshot is created before a promotion under dist\working_<stamp>.
# This script stops the production stack, restores the binaries plus the
# bypass override and pool state from that snapshot, then starts the stack
# through the normal launcher. Test stands under .run\test are untouched.
param(
    [string]$BackupDir = '',
    [switch]$NoStart
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$dist = Join-Path $repo 'dist'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }

if (-not $BackupDir) {
    $latest = Get-ChildItem -LiteralPath $dist -Directory -Filter 'working_*' -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTime -Descending | Select-Object -First 1
    if (-not $latest) { throw "no dist\working_* snapshot found; cannot restore" }
    $BackupDir = $latest.FullName
}
if (-not (Test-Path -LiteralPath $BackupDir)) { throw "backup not found: $BackupDir" }

foreach ($name in @('arouter.exe', 'wrouter.exe', 'panel.exe', 'wpanel.exe')) {
    if (-not (Test-Path -LiteralPath (Join-Path $BackupDir $name))) {
        throw "backup is incomplete: missing $name in $BackupDir"
    }
}

function Get-AdminToken {
    $cfg = Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'
    $m = Select-String -Path $cfg -Pattern '^admin_token:\s*(\S+)' | Select-Object -First 1
    if (-not $m) { throw 'admin_token not found in live ai-router config' }
    return $m.Matches[0].Groups[1].Value.Trim()
}

function Get-PoolToken {
    $cfg = Join-Path $runtimeHome 'warp-router\config.yaml'
    if (-not (Test-Path -LiteralPath $cfg)) { $cfg = Join-Path $env:LOCALAPPDATA 'warp-router\config.yaml' }
    $m = Select-String -Path $cfg -Pattern '^auth_token:\s*(\S+)' | Select-Object -First 1
    if (-not $m) { return '' }
    return $m.Matches[0].Groups[1].Value.Trim()
}

$admin = Get-AdminToken
$pool = Get-PoolToken
$restoreStart = Get-Date

# Preserve whatever was live before the restore: a second restore should not
# be able to copy over the only copy of the current override/state.
$preStamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$preDir = Join-Path $runtimeHome "restore-pre\$preStamp"
New-Item -ItemType Directory -Force -Path $preDir | Out-Null
$bypassLive = Join-Path $runtimeHome 'ai-router\state\bypass_override.json'
$stateLive = Join-Path $runtimeHome 'warp-router\state\state.json'
if (Test-Path -LiteralPath $bypassLive) {
    Copy-Item -LiteralPath $bypassLive -Destination (Join-Path $preDir 'bypass_override.json') -Force
}
if (Test-Path -LiteralPath $stateLive) {
    Copy-Item -LiteralPath $stateLive -Destination (Join-Path $preDir 'warp-state.json') -Force
}

Write-Host "restoring Rust stack from $BackupDir (pre-restore state in $preDir)"
& (Join-Path $PSScriptRoot 'stop-rust-stack.ps1')

foreach ($name in @('arouter.exe', 'wrouter.exe', 'panel.exe', 'wpanel.exe')) {
    Copy-Item -LiteralPath (Join-Path $BackupDir $name) -Destination (Join-Path $dist $name) -Force
}

$bypassBackup = Join-Path $BackupDir 'bypass_override.json'
if (Test-Path -LiteralPath $bypassBackup) {
    Copy-Item -LiteralPath $bypassBackup -Destination $bypassLive -Force
}

$stateBackup = Join-Path $BackupDir 'warp-state.json'
if (Test-Path -LiteralPath $stateBackup) {
    Copy-Item -LiteralPath $stateBackup -Destination $stateLive -Force
}

Get-ChildItem -LiteralPath $dist -Filter '*.exe' |
    Where-Object { $_.Name -in @('arouter.exe', 'wrouter.exe', 'panel.exe', 'wpanel.exe') } |
    ForEach-Object { Write-Host ("  {0}  {1}" -f (Get-FileHash -Algorithm MD5 -LiteralPath $_.FullName).Hash.ToLowerInvariant(), $_.Name) }

if ($NoStart) {
    Write-Host 'restored; -NoStart set, stack was not started'
    exit 0
}

& (Join-Path $PSScriptRoot 'start-rust-stack.ps1') -Restart -TakeOver -StopLegacy

$ok = $false
for ($i = 0; $i -lt 40; $i++) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 -Headers @{ Authorization = "Bearer $admin" } -Uri 'http://127.0.0.1:9001/v1/models'
        if ($r.StatusCode -eq 200) { $ok = $true; break }
    } catch { }
    Start-Sleep -Milliseconds 500
}
if (-not $ok) { throw 'restored stack did not answer 200 on http://127.0.0.1:9001/v1/models' }

$poolOk = $false
try {
    $h = Invoke-RestMethod -TimeoutSec 5 -Headers @{ Authorization = "Bearer $pool" } -Uri 'http://127.0.0.1:8787/api/v1/pool/health'
    $poolOk = [int]$h.up -ge 1
} catch { }
if (-not $poolOk) { throw 'restored stack pool health reports no up lanes' }

$uiOk = $false
try {
    $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 -Headers @{ Authorization = "Bearer $admin" } -Uri 'http://127.0.0.1:9002/api/v1/ui/snapshot'
    $uiOk = $r.StatusCode -eq 200
} catch { }
if (-not $uiOk) { throw 'restored gateway UI did not answer 200' }

$owner = (Get-NetTCPConnection -State Listen -LocalPort 9001 -ErrorAction SilentlyContinue | Select-Object -First 1).OwningProcess
if ($owner) {
    $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$owner" -ErrorAction SilentlyContinue
    if ($proc -and $proc.ExecutablePath -and ([datetime]$proc.CreationDate -lt $restoreStart)) {
        throw "port 9001 owner pid=$owner started before restore; stale process is still serving"
    }
}
Write-Host "RESTORED: Rust stack answers models 200, pool up, UI 200"
