# Stop only the isolated Rust test stack started by start-rust-test-stack.ps1.
# Live ports/processes are never touched: each PID is re-checked against the
# .run\test command line before it is stopped.
param()
$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$run = Join-Path $repo '.run\test'
$pidFile = Join-Path $run 'pids.json'
if (-not (Test-Path -LiteralPath $pidFile)) {
    Write-Host 'No test stack PID file; nothing to stop.'
    exit 0
}
$saved = Get-Content -LiteralPath $pidFile -Raw | ConvertFrom-Json
foreach ($entry in @($saved)) {
    if (-not $entry.pid) { continue }
    $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$($entry.pid)" -ErrorAction SilentlyContinue
    if (-not $proc) { continue }
    if ($entry.name -in @('panel','wpanel') -or ($proc.CommandLine -and $proc.CommandLine.Contains($run))) {
        Stop-Process -Id $entry.pid -Force -ErrorAction SilentlyContinue
        Write-Host ("stopped {0} pid {1}" -f $entry.name, $entry.pid)
    } else {
        Write-Host ("skip {0} pid {1}: command line is not the test stack" -f $entry.name, $entry.pid)
    }
}
Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
