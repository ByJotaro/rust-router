# Stop only the production Rust stack started by start-rust-stack.ps1.
# Test stands use other data roots/ports and are deliberately left running.
$ErrorActionPreference = 'Stop'
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$warpState = Join-Path $runtimeHome 'warp-router\state'
$aiState = Join-Path $runtimeHome 'ai-router\state'

$targets = Get-CimInstance Win32_Process | Where-Object {
    $cmd = [string]$_.CommandLine
    ($_.Name -eq 'wrouter.exe' -and $cmd -like "*--data-root*$warpState*") -or
    ($_.Name -eq 'arouter.exe' -and $cmd -like "*--data-root*$aiState*") -or
    ($_.Name -eq 'panel.exe' -and $cmd -like '*--pool-api*127.0.0.1:8787*') -or
    ($_.Name -eq 'wpanel.exe' -and $cmd -like '*--api*127.0.0.1:8787*')
}
foreach ($p in $targets) {
    Write-Host "stopping $($p.Name) pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}
if (-not $targets) { Write-Host 'no production rust stack processes found' }
