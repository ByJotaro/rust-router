# Start the one-process Rust router stack on Windows.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start-rust-stack.ps1
#
# Defaults: wrouter on 127.0.0.1:8787 (socks 1080, http 8118) and the
# gateway on 127.0.0.1:9001 with its UI on 127.0.0.1:9002. The native panel
# opens against those two APIs. Logs and runtime state default to
# D:\rust-router (override with RR_HOME); C: is treated as read-only.
param(
    [switch]$NoPanel,
    [switch]$StopLegacy,
    [switch]$TakeOver,
    [switch]$Restart,
    [switch]$WhatIf
)

$ErrorActionPreference = 'Stop'
if ($Restart) {
    & (Join-Path $PSScriptRoot 'stop-rust-stack.ps1')
    Start-Sleep -Seconds 1
}
$repo = Split-Path $PSScriptRoot -Parent
$release = if ($env:RR_RELEASE_DIR) { $env:RR_RELEASE_DIR } else { Join-Path $repo 'target\release' }
if (-not (Test-Path (Join-Path $release 'wrouter.exe'))) {
    $candidate = 'D:\OMP_TMP\rr-target-main\release'
    if (Test-Path (Join-Path $candidate 'wrouter.exe')) { $release = $candidate }
}
$wrouter = Join-Path $release 'wrouter.exe'
$arouter = Join-Path $release 'arouter.exe'
$panel = Join-Path $release 'panel.exe'
foreach ($exe in @($wrouter, $arouter)) {
    if (-not (Test-Path $exe)) { throw "missing $exe (build: cargo build --release -p wrouter -p arouter -p panel)" }
}

$warpConfig = Join-Path $env:LOCALAPPDATA 'warp-router\config.yaml'
$aiConfig = Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'
if (-not (Test-Path $warpConfig)) { throw "missing $warpConfig" }
if (-not (Test-Path $aiConfig)) { throw "missing $aiConfig" }

# Runtime state/logs go to D: by default: C: is kept nearly full on this
# workstation and a failed copy must never take the daemons down.
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$warpRoot = Join-Path $runtimeHome 'warp-router'
$aiRoot = Join-Path $runtimeHome 'ai-router'
$warpState = Join-Path $warpRoot 'state'
$aiState = Join-Path $aiRoot 'state'
$logs = Join-Path $runtimeHome 'logs'
New-Item -ItemType Directory -Force -Path $warpState, $aiState, $logs | Out-Null

# The live WARP identities stay in the Go data dir. Only read them; the Rust
# daemon never writes account files.
$accounts = Join-Path $env:LOCALAPPDATA 'warp-router\data\accounts'
$runtimeWarp = Join-Path $warpRoot 'config.yaml'
Copy-Item -Force $warpConfig $runtimeWarp
Add-Content -Path $runtimeWarp -Value @(
    "driver: warp"
    "accounts_dir: '$($accounts -replace '\\', '/')'"
)

function Get-Token([string]$path, [string]$pattern) {
    $m = Select-String -Path $path -Pattern $pattern | Select-Object -First 1
    if (-not $m) { throw "token not found in $path" }
    return $m.Matches[0].Groups[1].Value.Trim()
}
$poolToken = Get-Token $warpConfig '^\s*auth_token:\s*(\S+)'
$adminToken = Get-Token $aiConfig '^admin_token:\s*(\S+)'

# The Go ai-router stores provider keys as `enc:v1:...`. Those blobs are only
# readable with the same STORAGE_ENCRYPTION_KEY that wrote them; a daemon that
# starts without it silently drops every encrypted key (config warnings only).
if (Select-String -Path $aiConfig -Pattern 'enc:v1:' -Quiet -ErrorAction SilentlyContinue) {
    $storageKey = [Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User')
    if (-not $storageKey) {
        throw "config contains enc:v1 provider keys but STORAGE_ENCRYPTION_KEY is not set for this user; set it before starting"
    }
}

if ($StopLegacy) {
    # These per-user guards keep the Go daemons alive or recycle the Go pool on
    # a timer. They are useful for the old stack and hostile to a cutover: the
    # 5-minute pool guard rotates whatever answers on :8787, and the 30-minute
    # router guard starts the Go binary when :9001 is down. Refuse to fight
    # them silently; -TakeOver records and neutralizes them for rollback.
    $guardTasks = @(
        'ai-router-9001-watchdog',
        'pool-live-guard',
        'AiRouterAccountRefresh',
        'warp-router-e2e',
        'WarpPoolWatcher'
    )
    $activeGuards = @()
    foreach ($name in $guardTasks) {
        $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
        if ($task -and $task.State -ne 'Disabled') { $activeGuards += $name }
    }
    $takeoverFile = Join-Path $runtimeHome 'takeover.json'
    if ($activeGuards.Count -gt 0 -and -not $TakeOver) {
        throw "interfering guard tasks are enabled: $($activeGuards -join ', '); rerun with -StopLegacy -TakeOver (they are disabled and recorded for rollback)"
    }
    if ($TakeOver) {
        $record = [ordered]@{ tasks = @(); run = @{}; kill_switches = @() }
        foreach ($name in $guardTasks) {
            $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
            if (-not $task) { continue }
            $record.tasks += [ordered]@{ name = $name; state = [string]$task.State }
            if ($task.State -eq 'Disabled') { continue }
            Write-Host "disabling guard task $name (state $($task.State))"
            if (-not $WhatIf) {
                if ($task.State -eq 'Running') {
                    Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
                }
                try {
                    Disable-ScheduledTask -TaskName $name -ErrorAction Stop | Out-Null
                } catch {
                    Write-Warning "could not disable $name (kill switch will be used): $($_.Exception.Message)"
                }
            }
        }
        $killSwitches = @(
            'C:\tmp\pool_live_guard.off',
            'D:\Temp\watchdog\STOP'
        )
        foreach ($path in $killSwitches) {
            $record.kill_switches += $path
            Write-Host "arming kill switch $path"
            if (-not $WhatIf) {
                $parent = Split-Path -Parent $path
                if ($parent -and -not (Test-Path $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
                New-Item -ItemType File -Force -Path $path | Out-Null
            }
        }
        $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
        $oldRun = (Get-ItemProperty -Path $runKey -Name 'ai-router' -ErrorAction SilentlyContinue).'ai-router'
        if ($oldRun) {
            $record.run['ai-router'] = [string]$oldRun
            Write-Host 'removing Go ai-router user autostart (recorded for rollback)'
            if (-not $WhatIf) { Remove-ItemProperty -Path $runKey -Name 'ai-router' -ErrorAction SilentlyContinue }
        }
        $scriptPath = Join-Path $PSScriptRoot 'start-rust-stack.ps1'
        $hidden = Join-Path $PSScriptRoot 'run_hidden.vbs'
        if (-not (Test-Path -LiteralPath $hidden)) { throw "missing $hidden" }
        $rustRun = "wscript.exe //B //Nologo `"$hidden`" `"powershell.exe -NoProfile -ExecutionPolicy Bypass -File $scriptPath -NoPanel`""
        $record.run['rust-router-stack'] = $rustRun
        Write-Host 'registering Rust stack user autostart'
        if (-not $WhatIf) { Set-ItemProperty -Path $runKey -Name 'rust-router-stack' -Value $rustRun -Type String }
        if (-not $WhatIf) {
            $record | ConvertTo-Json -Depth 5 | Set-Content -Path $takeoverFile -Encoding UTF8
        }
    }
}

if ($StopLegacy) {
    # Cutover only: stop the live Go daemons (including warp-router's child
    # pool-backend processes) so :8787/:9001 are free. Restrict the stop to the
    # live install paths; test binaries from this repository are untouched.
    $liveWarp = Join-Path $env:LOCALAPPDATA 'warp-router\warp-router.exe'
    $liveAi = Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'
    $legacy = Get-CimInstance Win32_Process |
        Where-Object { $_.ExecutablePath -in @($liveWarp, $liveAi) }
    foreach ($p in $legacy) {
        Write-Host "stopping legacy $($p.Name) pid=$($p.ProcessId)"
        if (-not $WhatIf) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
    }
    Start-Sleep -Seconds 1
}

if ($WhatIf) {
    Write-Host "would start $wrouter --config $runtimeWarp --data-root $warpState --allow-live-ports"
    Write-Host "would start $arouter --config $aiConfig --listen 127.0.0.1:9001 --ui-listen 127.0.0.1:9002 --data-root $aiState --pool-url http://127.0.0.1:8787"
    return
}

$listeners = @(8787, 9001, 9002, 1080, 8118) | ForEach-Object {
    Get-NetTCPConnection -State Listen -LocalPort $_ -ErrorAction SilentlyContinue
} | Where-Object { $_ }
if ($listeners) {
    throw "port already in use: $($listeners.LocalPort -join ', '); rerun with -StopLegacy for cutover"
}

$env:STORAGE_ENCRYPTION_KEY = [Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User')
$env:WROUTER_ALLOW_LIVE_PORTS = '1'

Start-Process -FilePath $wrouter -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $logs 'wrouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'wrouter.err.log') `
    -ArgumentList @('--config', $runtimeWarp, '--data-root', $warpState, '--allow-live-ports')

$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Headers @{ Authorization = "Bearer $poolToken" } http://127.0.0.1:8787/api/v1/health
        if ($r.StatusCode -eq 200) { $ready = $true; break }
    } catch { }
}
if (-not $ready) { throw "wrouter did not become ready; see $logs\wrouter.err.log" }

# The API binds before the lane fleet finishes probing (a full external fleet
# takes tens of seconds). Starting the gateway against a pool of `starting`
# lanes turns the first user turns into 503/429, so wait for the initial sweep
# to finish, bounded: a slow or partially dead fleet must not block the stack.
$poolSettled = $false
for ($i = 0; $i -lt 180; $i++) {
    try {
        $pool = Invoke-RestMethod -TimeoutSec 3 -Headers @{ Authorization = "Bearer $poolToken" } http://127.0.0.1:8787/api/v1/pool
        $starting = @($pool.backends | Where-Object { $_.state -eq 'starting' }).Count
        if ($starting -eq 0) { $poolSettled = $true; break }
    } catch { }
    Start-Sleep -Milliseconds 1000
}
if (-not $poolSettled) { Write-Warning "pool still has starting lanes after 180s; starting the gateway anyway" }

$env:AROUTER_ALLOW_LIVE_PORTS = '1'
$env:AROUTER_UI_TOKEN = $adminToken
$env:AROUTER_ADMIN_TOKEN = $adminToken
Start-Process -FilePath $arouter -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $logs 'arouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'arouter.err.log') `
    -ArgumentList @(
        '--config', $aiConfig,
        '--listen', '127.0.0.1:9001',
        '--ui-listen', '127.0.0.1:9002',
        '--data-root', $aiState,
        '--pool-url', 'http://127.0.0.1:8787',
        '--pool-token', $poolToken,
        '--no-mock'
    )

$gatewayReady = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Headers @{ Authorization = "Bearer $adminToken" } http://127.0.0.1:9002/api/v1/ui/snapshot
        if ($r.StatusCode -eq 200) { $gatewayReady = $true; break }
    } catch { }
}
if (-not $gatewayReady) { throw "gateway UI did not become ready; see $logs\arouter.err.log" }

if (-not $NoPanel -and (Test-Path $panel)) {
    Start-Process -FilePath $panel -ArgumentList @(
        '--api', 'http://127.0.0.1:9002',
        '--token', $adminToken,
        '--pool-api', 'http://127.0.0.1:8787',
        '--pool-token', $poolToken,
        '--stack-script', (Join-Path $repo 'scripts\start-rust-stack.ps1')
    )
}

Write-Host "rust stack up: wrouter :8787  gateway :9001  ui :9002  logs $logs"
