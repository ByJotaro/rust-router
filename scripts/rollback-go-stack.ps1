# Roll back from the Rust stack to the Go warp-router + ai-router daemons.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-go-stack.ps1
#
# The script stops only Rust production processes (the data roots under
# D:\rust-router used by start-rust-stack.ps1), then starts the Go daemons with
# the live configs. It never edits either config. The ai-router encryption key
# is read from the User environment so enc:v1 provider keys keep working.
param(
    [switch]$KeepRust,
    [switch]$WhatIf
)

$ErrorActionPreference = 'Stop'

function Listening([int]$port) {
    $c = New-Object Net.Sockets.TcpClient
    try {
        $t = $c.ConnectAsync('127.0.0.1', $port)
        return ($t.Wait(400) -and $c.Connected)
    } catch { return $false } finally { $c.Dispose() }
}

if (-not $KeepRust) {
    $runtimeRoot = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
    $repoRoot = Split-Path $PSScriptRoot -Parent
    $roots = @($runtimeRoot, 'D:\rust-router', $repoRoot) | Select-Object -Unique
    $targets = Get-CimInstance Win32_Process |
        Where-Object {
            $cmd = [string]$_.CommandLine
            $_.Name -in @('wrouter.exe', 'arouter.exe', 'panel.exe', 'wpanel.exe') -and
            $cmd -and
            ($roots | Where-Object { $cmd -like "*$_*" })
        }
    foreach ($p in $targets) {
        Write-Host "stopping rust $($p.Name) pid=$($p.ProcessId)"
        if (-not $WhatIf) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
    }
    if ($targets) { Start-Sleep -Seconds 1 }
}

$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$takeoverFile = Join-Path $runtimeHome 'takeover.json'
if (Test-Path -LiteralPath $takeoverFile) {
    try {
        $record = Get-Content -LiteralPath $takeoverFile -Raw | ConvertFrom-Json
        foreach ($task in @($record.tasks)) {
            if (-not $task -or $task.state -eq 'Disabled') { continue }
            Write-Host "re-enabling guard task $($task.name)"
            if (-not $WhatIf) {
                try { Enable-ScheduledTask -TaskName $task.name -ErrorAction Stop | Out-Null }
                catch { Write-Warning "could not re-enable $($task.name): $($_.Exception.Message)" }
            }
        }
        foreach ($path in @($record.kill_switches)) {
            if (-not $path) { continue }
            Write-Host "removing kill switch $path"
            if (-not $WhatIf) { Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue }
        }
        $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
        $goRun = $record.run.'ai-router'
        if ($goRun) {
            Write-Host 'restoring Go ai-router user autostart'
            if (-not $WhatIf) { Set-ItemProperty -Path $runKey -Name 'ai-router' -Value ([string]$goRun) -Type String }
        }
        Write-Host 'removing Rust stack user autostart'
        if (-not $WhatIf) { Remove-ItemProperty -Path $runKey -Name 'rust-router-stack' -ErrorAction SilentlyContinue }
        if (-not $WhatIf) { Remove-Item -LiteralPath $takeoverFile -Force -ErrorAction SilentlyContinue }
    } catch {
        Write-Warning "takeover state could not be restored: $($_.Exception.Message)"
    }
}

$warpExe = Join-Path $env:LOCALAPPDATA 'warp-router\warp-router.exe'
$arExe = Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'
$arCfg = Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'
$logs = Join-Path $runtimeHome 'logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null

# The Go ai-router is a CGO build that imports libstdc++-6.dll and
# libwinpthread-1.dll from the MSYS2 UCRT64 runtime. A hidden Start-Process
# from a service/bash context inherits a narrow PATH and dies with
# 0xC0000135 (STATUS_DLL_NOT_FOUND); prepend the runtime explicitly.
$env:PATH = 'C:\msys64\ucrt64\bin;' + $env:PATH
$env:STORAGE_ENCRYPTION_KEY = [Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User')
# Match the canonical start-ar.cmd environment: harvested session ids are
# spent, hedge stays evidence-armed at 2, and the dead fleet variables stay
# empty.
$env:AI_ROUTER_SESSION_DB = 'off'
$env:AI_ROUTER_CLI_HEDGE = '2'
$env:AI_ROUTER_FLEET_BASE = ''
$env:AI_ROUTER_FLEET_GROUPS = ''
$env:AI_ROUTER_FLEET_PER = ''
$env:AI_ROUTER_CLI_HEDGE_FORCE = '0'

if (Listening 8787) {
    Write-Host 'warp-router already listening on 8787; leaving it alone'
} else {
    Write-Host "starting $warpExe -cli"
    if (-not $WhatIf) {
        Start-Process -FilePath $warpExe -ArgumentList @('-cli') -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $logs 'go-warp.out.log') `
            -RedirectStandardError (Join-Path $logs 'go-warp.err.log')
    }
}

if (Listening 9001) {
    Write-Host 'ai-router already listening on 9001; leaving it alone'
} else {
    Write-Host "starting $arExe serve --config $arCfg"
    if (-not $WhatIf) {
        Start-Process -FilePath $arExe -ArgumentList @('serve', '--config', $arCfg) `
            -WorkingDirectory (Split-Path $arExe -Parent) `
            -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $logs 'go-ai.out.log') `
            -RedirectStandardError (Join-Path $logs 'go-ai.err.log')
    }
}

if ($WhatIf) { return }

$ok = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    if (Listening 8787 -and Listening 9001) { $ok = $true; break }
}
if (-not $ok) { throw "Go stack did not become ready; see $logs\go-*.err.log" }
Write-Host 'go stack up: warp-router :8787  ai-router :9001'
