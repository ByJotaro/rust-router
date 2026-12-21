# Stop only the production Rust stack started by start-rust-stack.ps1.
# Test stands use other data roots/ports (D:\OMP_TMP) and are deliberately left running.
$ErrorActionPreference = 'Stop'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$warpState = Join-Path $runtimeHome 'warp-router\state'
$aiState = Join-Path $runtimeHome 'ai-router\state'

# A running route429 watcher respawns the stack while a cutover is in flight.
# Pause it here; start-rust-stack restarts it only after the new stack is up.
# Match the exact script path so a test stand's watcher is never touched.
$watcherScript = Join-Path $PSScriptRoot 'route429_watcher.py'
$watchers = Get-CimInstance Win32_Process -Filter "Name='pythonw.exe' OR Name='python.exe'" -ErrorAction SilentlyContinue |
    Where-Object { [string]$_.CommandLine -like "*$watcherScript*" }
foreach ($p in @($watchers)) {
    Write-Host "stopping route429 watcher pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}

$targets = Get-CimInstance Win32_Process | Where-Object {
    $cmd = [string]$_.CommandLine
    if ($_.Name -notin @('wrouter.exe', 'arouter.exe', 'panel.exe', 'wpanel.exe')) { return $false }
    if ($cmd -like '*OMP_TMP*') { return $false }
    # Production match by data root, by live ports, or by the dist binaries
    # (the watcher and the embedded GUI start them without --data-root).
    ($cmd -like "*${warpState}*") -or
    ($cmd -like "*${aiState}*") -or
    ($cmd -like '*127.0.0.1:8787*') -or
    ($cmd -like '*127.0.0.1:9001*') -or
    ($cmd -like '*127.0.0.1:9002*') -or
    ($cmd -like '*rust-router\dist\*')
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
Start-Sleep -Milliseconds 500
