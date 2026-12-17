# One-command cutover from the live Go stack to the Rust stack.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/promote-rust-stack.ps1
#
# Stops the Go daemons, starts the Rust wrouter/arouter/panels with the live
# configs, verifies the gateway, and rolls back to the Go stack automatically
# when any step fails. The final state is written to
# D:\rust-router\logs\promote-status.txt (override with -StatusFile).
param(
    [switch]$NoPanel,
    [string]$StatusFile = ''
)

$ErrorActionPreference = 'Stop'
$env:PATH = "$env:SystemRoot\System32;$env:SystemRoot;$env:PATH"

$repo = Split-Path $PSScriptRoot -Parent
$start = Join-Path $PSScriptRoot 'start-rust-stack.ps1'
$rollback = Join-Path $PSScriptRoot 'rollback-go-stack.ps1'
$stopTest = Join-Path $PSScriptRoot 'stop-rust-test-stack.ps1'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$logs = Join-Path $runtimeHome 'logs'

# The Rust pool persists operator size changes in state.json and restores
# them over the config on boot. A stale 578-lane state made wrouter build
# overlapping 30000/30500 port ranges and start only a few lanes during the
# previous cutover. Pin the cutover pool size to pool.size in the main config.
$warpConfigForPool = Join-Path $runtimeHome 'warp-router\config.yaml'
if (-not (Test-Path -LiteralPath $warpConfigForPool)) {
    $warpConfigForPool = Join-Path $env:LOCALAPPDATA 'warp-router\config.yaml'
}
$poolState = Join-Path $runtimeHome 'warp-router\state\state.json'
if ((Test-Path -LiteralPath $warpConfigForPool) -and (Test-Path -LiteralPath $poolState)) {
    $sizeMatch = Select-String -Path $warpConfigForPool -Pattern '^\s+size:\s*(\d+)\s*$' | Select-Object -First 1
    if ($sizeMatch) {
        $configuredSize = [int]$sizeMatch.Matches[0].Groups[1].Value
        $state = Get-Content -LiteralPath $poolState -Raw | ConvertFrom-Json
        if ([int]$state.pool_size -ne $configuredSize) {
            $backup = Join-Path (Split-Path $poolState -Parent) ('state.json.bak_promote_' + (Get-Date -Format 'yyyyMMdd_HHmmss'))
            Copy-Item -LiteralPath $poolState -Destination $backup -Force
            Write-Host ("pool state size {0} -> {1} from {2}; backup {3}" -f $state.pool_size, $configuredSize, $warpConfigForPool, $backup)
            $state.pool_size = $configuredSize
            $state.pool_enabled = $true
            if ($state.pool) {
                $state.pool.size = $configuredSize
                $state.pool.enabled = $true
            }
            [System.IO.File]::WriteAllText(
                $poolState,
                ($state | ConvertTo-Json -Depth 12),
                (New-Object System.Text.UTF8Encoding($false))
            )
        }
    }
}
New-Item -ItemType Directory -Force -Path $logs | Out-Null
if (-not $StatusFile) { $StatusFile = Join-Path $logs 'promote-status.txt' }
New-Item -ItemType Directory -Force -Path (Split-Path $StatusFile -Parent) | Out-Null

function Set-Status([string]$text) {
    [System.IO.File]::WriteAllText(
        $StatusFile,
        $text + "`n" + (Get-Date -Format o) + "`n",
        (New-Object System.Text.UTF8Encoding($false))
    )
}

function Get-Token([string]$path, [string]$pattern) {
    $m = Select-String -Path $path -Pattern $pattern | Select-Object -First 1
    if (-not $m) { return '' }
    return $m.Matches[0].Groups[1].Value.Trim()
}

$aiConfig = Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'
$adminToken = Get-Token $aiConfig '^admin_token:\s*(\S+)'
$transcript = Join-Path $logs ('promote-' + (Get-Date -Format 'yyyyMMdd_HHmmss') + '.log')
try { Start-Transcript -Path $transcript -Force | Out-Null } catch { }

Set-Status 'STARTING'
$startArgs = @{ StopLegacy = $true; TakeOver = $true; Restart = $true }
if ($NoPanel) { $startArgs['NoPanel'] = $true }

try {
    # Never leave the isolated test fleet burning the same WARP identities and
    # SS paths while the production wrouter takes over the live ports.
    if (Test-Path -LiteralPath $stopTest) {
        Write-Host 'stopping isolated Rust test stack before cutover'
        & $stopTest
    }
    & $start @startArgs

    # Verify the serving gateway is up and answers as a gateway (not just a
    # bound port). A 401 on /v1/models means the process is alive but the
    # admin token is not a model key; the start script already verified the
    # UI snapshot. Only a dead listener is a promotion failure.
    $up = $false
    for ($i = 0; $i -lt 40; $i++) {
        try {
            $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 3 -Headers @{ Authorization = "Bearer $adminToken" } -Uri 'http://127.0.0.1:9002/api/v1/ui/snapshot'
            if ($r.StatusCode -eq 200) { $up = $true; break }
        } catch { }
        Start-Sleep -Milliseconds 500
    }
    if (-not $up) { throw 'Rust gateway UI snapshot did not answer 200 after start' }

    $models = 'no-response'
    try {
        $m = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 -Headers @{ Authorization = "Bearer $adminToken" } -Uri 'http://127.0.0.1:9001/v1/models'
        $models = [string]$m.StatusCode
    } catch {
        $status = $null
        if ($_.Exception.Response) { $status = [int]$_.Exception.Response.StatusCode }
        if ($status -eq 401 -or $status -eq 403) { $models = "$status (process up)" } else { $models = "error: $($_.Exception.Message)" }
    }

    # A bound port and /v1/models are not proof that the new pool can serve a
    # real chat turn. Fail the promotion (and roll back) when the gateway still
    # only answers 429/502/504 after the pool had time to settle.
    $chatOk = $false
    $chatStatus = 'no-response'
    $chatBody = '{"model":"opencode/deepseek-v4.1-flash-free","messages":[{"role":"user","content":"say ok"}],"stream":false,"max_tokens":4}'
    for ($i = 0; $i -lt 5; $i++) {
        try {
            $c = Invoke-WebRequest -UseBasicParsing -TimeoutSec 45 -Method Post `
                -Headers @{ Authorization = "Bearer $adminToken" } `
                -ContentType 'application/json' -Body $chatBody `
                -Uri 'http://127.0.0.1:9001/v1/chat/completions'
            $chatStatus = [string]$c.StatusCode
            if ($c.StatusCode -eq 200 -and $c.Content -match '"choices"') {
                $chatOk = $true
                break
            }
        } catch {
            $status = $null
            if ($_.Exception.Response) { $status = [int]$_.Exception.Response.StatusCode }
            $chatStatus = if ($status) { "$status" } else { "error: $($_.Exception.Message)" }
        }
        Start-Sleep -Seconds 2
    }
    if (-not $chatOk) {
        throw "Rust gateway chat smoke failed: $chatStatus"
    }

    Set-Status "PROMOTE_OK models=$models chat=$chatStatus"
    Write-Host "PROMOTE_OK: Rust stack live (:8787 pool, :9001 gateway, :9002 UI, models=$models, chat=$chatStatus)"
} catch {
    $err = $_.Exception.Message
    Set-Status "PROMOTE_FAILED: $err; rolling back to Go"
    Write-Warning "PROMOTE_FAILED: $err; rolling back to Go"
    try {
        & $rollback
        Set-Status "ROLLED_BACK: Go stack live (:8787, :9001); cause: $err"
        Write-Host "ROLLED_BACK: Go stack live (:8787, :9001)"
        try { Stop-Transcript | Out-Null } catch { }
        exit 1
    } catch {
        $rerr = $_.Exception.Message
        Set-Status "ROLLBACK_FAILED: $rerr; promote error: $err"
        Write-Error "ROLLBACK_FAILED: $rerr (promote error: $err)"
        try { Stop-Transcript | Out-Null } catch { }
        exit 2
    }
}
try { Stop-Transcript | Out-Null } catch { }
