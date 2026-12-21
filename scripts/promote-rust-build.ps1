# Promote one built arouter binary onto the live Rust stack with automatic
# rollback to a fresh pre-promotion snapshot of the working binaries.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/promote-rust-build.ps1 `
#     -ArouterPath D:\OMP_TMP\rr-target-main\release\arouter.exe
#
# The snapshot is created from the binaries that are live at promotion time,
# under dist\working_<stamp>, together with the bypass override and pool state
# when present. Never reuse an older working_* folder for rollback: an old
# binary pair can be incompatible with the current pool state and config.
param(
    [Parameter(Mandatory = $true)][string]$ArouterPath,
    [string]$WrouterPath = '',
    [int]$SmokeTimeoutSec = 60,
    [switch]$NoStart
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$dist = Join-Path $repo 'dist'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$restore = Join-Path $PSScriptRoot 'restore-working-rust-stack.ps1'
$stopTest = Join-Path $PSScriptRoot 'stop-rust-test-stack.ps1'
$statusFile = Join-Path $runtimeHome 'logs\promote-rust-build-status.txt'
$liveNames = @('arouter.exe', 'wrouter.exe', 'panel.exe', 'wpanel.exe')

if (-not (Test-Path -LiteralPath $ArouterPath)) { throw "new arouter not found: $ArouterPath" }
if ($WrouterPath -and -not (Test-Path -LiteralPath $WrouterPath)) { throw "new wrouter not found: $WrouterPath" }
foreach ($name in $liveNames) {
    if (-not (Test-Path -LiteralPath (Join-Path $dist $name))) {
        throw "live dist is incomplete: missing $name; refusing to promote"
    }
}

function Set-Status([string]$text) {
    New-Item -ItemType Directory -Force -Path (Split-Path $statusFile -Parent) | Out-Null
    [System.IO.File]::WriteAllText($statusFile, $text + "`n" + (Get-Date -Format o) + "`n", (New-Object System.Text.UTF8Encoding($false)))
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

function Test-Models([string]$token) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 -Headers @{ Authorization = "Bearer $token" } -Uri 'http://127.0.0.1:9001/v1/models'
        return $r.StatusCode -eq 200
    } catch { return $false }
}

function Test-Chat([string]$token) {
    $body = '{"model":"opencode/deepseek-v4.1-flash-free","messages":[{"role":"user","content":"say ok"}],"stream":false,"max_tokens":4}'
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec $SmokeTimeoutSec -Method Post `
            -Headers @{ Authorization = "Bearer $token" } -ContentType 'application/json' -Body $body `
            -Uri 'http://127.0.0.1:9001/v1/chat/completions'
        return ($r.StatusCode -eq 200 -and $r.Content -match '"choices"')
    } catch { return $false }
}

function Test-PoolHealth([string]$token) {
    try {
        $r = Invoke-RestMethod -TimeoutSec 5 -Headers @{ Authorization = "Bearer $token" } -Uri 'http://127.0.0.1:8787/api/v1/pool/health'
        return ([int]$r.up -ge 1)
    } catch { return $false }
}

function Test-Ui([string]$token) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 -Headers @{ Authorization = "Bearer $token" } -Uri 'http://127.0.0.1:9002/api/v1/ui/snapshot'
        return $r.StatusCode -eq 200
    } catch { return $false }
}

function Get-ListenerPid([int]$port) {
    try {
        $c = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction Stop | Select-Object -First 1
        if ($c) { return [int]$c.OwningProcess }
    } catch { }
    $line = netstat -ano -p tcp | Select-String -Pattern "LISTENING\s+(\d+)\s*$" |
        Where-Object { $_.Line -match ":$port\s" } | Select-Object -First 1
    if ($line -and $line.Line -match 'LISTENING\s+(\d+)\s*$') { return [int]$Matches[1] }
    return 0
}

function Assert-ListenerIdentity([int]$port, [string]$expectedPath, [datetime]$notBefore) {
    $owner = Get-ListenerPid $port
    if (-not $owner) { throw "port $port has no listener after promotion" }
    $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$owner" -ErrorAction Stop
    if (-not $proc -or -not $proc.ExecutablePath) { throw "port $port owner pid=$owner has no executable path" }
    $actual = [System.IO.Path]::GetFullPath([string]$proc.ExecutablePath)
    $expected = [System.IO.Path]::GetFullPath($expectedPath)
    if ($actual -ne $expected) { throw "port $port is served by $actual, expected $expected" }
    if ([datetime]$proc.CreationDate -lt $notBefore) {
        throw "port $port owner pid=$owner started before promotion; stale process is still serving"
    }
    return $actual
}

$admin = Get-AdminToken
$pool = Get-PoolToken
$promoteStart = Get-Date
$stamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$backupDir = Join-Path $dist "working_$stamp"

# Snapshot before stopping anything. If this fails, the live stack is untouched.
try {
    New-Item -ItemType Directory -Force -Path $backupDir | Out-Null
    foreach ($name in $liveNames) {
        Copy-Item -LiteralPath (Join-Path $dist $name) -Destination (Join-Path $backupDir $name) -Force
    }
    $bypassLive = Join-Path $runtimeHome 'ai-router\state\bypass_override.json'
    if (Test-Path -LiteralPath $bypassLive) {
        Copy-Item -LiteralPath $bypassLive -Destination (Join-Path $backupDir 'bypass_override.json') -Force
    }
    $stateLive = Join-Path $runtimeHome 'warp-router\state\state.json'
    if (Test-Path -LiteralPath $stateLive) {
        Copy-Item -LiteralPath $stateLive -Destination (Join-Path $backupDir 'warp-state.json') -Force
    }
    $manifest = foreach ($name in $liveNames) {
        [pscustomobject]@{
            name = $name
            sha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $backupDir $name)).Hash.ToLowerInvariant()
        }
    }
    $manifest | ConvertTo-Json -Depth 3 | Set-Content -LiteralPath (Join-Path $backupDir 'manifest.json') -Encoding UTF8
} catch {
    throw "pre-promotion snapshot failed: $($_.Exception.Message)"
}

Set-Status 'PROMOTE_STARTING'
Write-Host "snapshot=$backupDir"
Write-Host "new arouter=$ArouterPath"

try {
    if (Test-Path -LiteralPath $stopTest) {
        try { & $stopTest } catch { Write-Warning "test stack stop: $($_.Exception.Message)" }
    }
    & (Join-Path $PSScriptRoot 'stop-rust-stack.ps1')
    Start-Sleep -Seconds 1

    Copy-Item -LiteralPath $ArouterPath -Destination (Join-Path $dist 'arouter.exe') -Force
    if ($WrouterPath) {
        Copy-Item -LiteralPath $WrouterPath -Destination (Join-Path $dist 'wrouter.exe') -Force
    }

    if ($NoStart) {
        Set-Status 'PROMOTE_STAGED_NO_START'
        Write-Host "staged in $dist; -NoStart set, stack was not started; rollback snapshot $backupDir"
        exit 0
    }

    & (Join-Path $PSScriptRoot 'start-rust-stack.ps1') -Restart -TakeOver -StopLegacy

    $ok = $false
    $deadline = (Get-Date).AddSeconds(90)
    while ((Get-Date) -lt $deadline) {
        if (Test-Models $admin) { $ok = $true; break }
        Start-Sleep -Milliseconds 500
    }
    if (-not $ok) { throw 'new arouter did not answer /v1/models 200' }

    $chatOk = $false
    for ($i = 0; $i -lt 3; $i++) {
        if (Test-Chat $admin) { $chatOk = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $chatOk) { throw 'new arouter chat smoke did not answer 200 with choices' }
    if (-not (Test-PoolHealth $pool)) { throw 'pool health reports no up lanes' }
    if (-not (Test-Ui $admin)) { throw 'gateway UI snapshot did not answer 200' }

    $arouterExe = Assert-ListenerIdentity 9001 (Join-Path $dist 'arouter.exe') $promoteStart
    $wrouterExe = Assert-ListenerIdentity 8787 (Join-Path $dist 'wrouter.exe') $promoteStart
    $newHash = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $dist 'arouter.exe')).Hash.ToLowerInvariant()
    $builtHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $ArouterPath).Hash.ToLowerInvariant()
    if ($newHash -ne $builtHash) { throw 'live arouter.exe hash does not match the promoted build' }

    Set-Status "PROMOTE_OK sha256=$newHash"
    Write-Host "PROMOTE_OK: arouter=$arouterExe wrouter=$wrouterExe models=200 chat=200 pool=up ui=200"
} catch {
    $err = $_.Exception.Message
    Set-Status "PROMOTE_FAILED: $err; restoring $backupDir"
    Write-Warning "PROMOTE_FAILED: $err; restoring $backupDir"
    try {
        & $restore -BackupDir $backupDir
        Set-Status "RESTORED_AFTER_FAILED_PROMOTE: $err"
        Write-Host 'RESTORED_AFTER_FAILED_PROMOTE'
    } catch {
        $rerr = $_.Exception.Message
        Set-Status "RESTORE_FAILED: $rerr; promote error: $err"
        Write-Error "RESTORE_FAILED: $rerr (promote error: $err)"
    }
    exit 1
}
