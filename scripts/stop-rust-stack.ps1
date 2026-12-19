# Stop only the production Rust stack started by start-rust-stack.ps1.
# Test stands use other data roots/ports and are deliberately left running.
$ErrorActionPreference = 'Stop'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$warpState = Join-Path $runtimeHome 'warp-router\state'
$aiState = Join-Path $runtimeHome 'ai-router\state'

# A running route429 watcher respawns the stack while a cutover is in flight.
# Pause it here; start-rust-stack restarts it only after the new stack is up.
$watchers = Get-CimInstance Win32_Process -Filter "Name='pythonw.exe' OR Name='python.exe'" -ErrorAction SilentlyContinue |
    Where-Object { [string]$_.CommandLine -like '*route429_watcher.py*' }
foreach ($p in @($watchers)) {
    Write-Host "stopping route429 watcher pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}

$targets = Get-CimInstance Win32_Process | Where-Object {
    $cmd = [string]$_.CommandLine
    ($_.Name -eq 'wrouter.exe' -and $cmd -like "*--data-root*$warpState*") -or
    ($_.Name -eq 'arouter.exe' -and $cmd -like "*--data-root*$aiState*") -or
    ($_.Name -eq 'panel.exe' -and $cmd -like '*--pool-api*127.0.0.1:8787*') -or
    ($_.Name -eq 'wpanel.exe' -and $cmd -like '*--api*127.0.0.1:8787*')
}
$ids = @($targets | ForEach-Object { $_.ProcessId })
foreach ($p in $targets) {
    Write-Host "stopping $($p.Name) pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}
if (-not $targets) { Write-Host 'no production rust stack processes found' }
if ($ids.Count -gt 0) {
    $deadline = (Get-Date).AddSeconds(5)
    while ((Get-Date) -lt $deadline) {
        $alive = @(Get-Process -Id $ids -ErrorAction SilentlyContinue)
        if ($alive.Count -eq 0) { break }
        Start-Sleep -Milliseconds 100
    }
    $alive = @(Get-Process -Id $ids -ErrorAction SilentlyContinue)
    if ($alive.Count -gt 0) {
        Write-Warning ("stack processes still alive after 5s: {0}" -f (($alive | ForEach-Object { "$($_.ProcessName)($($_.Id))" }) -join ', '))
    }
}
