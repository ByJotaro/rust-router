# Start or stop the isolated mock stand: wrouter :18787, arouter :19001/:19002,
# and the embedded mock upstream on :19100. This script never touches the live
# ports (9001, 8787, ...). Defaults to an external build target so an existing
# developer target directory is not locked or modified.
[CmdletBinding()]
param(
    [switch]$Stop,
    [switch]$NoBuild
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$run = if ($env:RR_STAND_ROOT) { $env:RR_STAND_ROOT } else { 'D:\OMP_TMP\rust-router-stand' }

function Read-PidFile([string]$name) {
    $path = Join-Path $run "$name.pid"
    if (-not (Test-Path -LiteralPath $path)) { return $null }
    return Get-Content -LiteralPath $path -Raw | ConvertFrom-Json
}

function Stop-One([string]$name) {
    $record = Read-PidFile $name
    if ($null -eq $record) { return }
    $process = Get-Process -Id ([int]$record.pid) -ErrorAction SilentlyContinue
    if ($null -eq $process) {
        Remove-Item -LiteralPath (Join-Path $run "$name.pid") -Force -ErrorAction SilentlyContinue
        return
    }
    $path = $null
    try { $path = $process.Path } catch { }
    if ($path -and -not [string]::Equals($path, [string]$record.exe, [StringComparison]::OrdinalIgnoreCase)) {
        Write-Warning "pid $($record.pid) now belongs to $path; not stopping it"
        return
    }
    Stop-Process -Id $process.Id -Force
    Remove-Item -LiteralPath (Join-Path $run "$name.pid") -Force -ErrorAction SilentlyContinue
    Write-Host "stopped $name (pid $($record.pid))"
}

if ($Stop) {
    Stop-One 'arouter'
    Stop-One 'wrouter'
    exit 0
}

function Test-Listening([int]$port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $task = $client.ConnectAsync('127.0.0.1', $port)
        if (-not $task.Wait(300)) { return $false }
        return $client.Connected
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

foreach ($port in @(18787, 19001, 19002, 19100)) {
    if (Test-Listening $port) {
        throw "port $port is already listening; refusing to start the stand. Use -Stop or choose another test port."
    }
}

$target = $env:CARGO_TARGET_DIR
if ([string]::IsNullOrWhiteSpace($target)) {
    $target = 'D:/OMP_TMP/rust-router-stand-target'
}
$binDir = Join-Path $target 'debug'
$binaries = @{
    wrouter = Join-Path $binDir 'wrouter.exe'
    arouter = Join-Path $binDir 'arouter.exe'
    panel = Join-Path $binDir 'panel.exe'
}

if (-not $NoBuild) {
    New-Item -ItemType Directory -Force -Path $target | Out-Null
    $env:CARGO_TARGET_DIR = $target
    $env:TEMP = 'D:/OMP_TMP/rr-build'
    $env:TMP = 'D:/OMP_TMP/rr-build'
    New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
    $cargo = 'D:/Rust/cargo/bin/cargo.exe'
    if (-not (Test-Path -LiteralPath $cargo)) { $cargo = 'cargo' }
    & $cargo build -p arouter -p wrouter -p panel
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

foreach ($name in @('wrouter', 'arouter', 'panel')) {
    if (-not (Test-Path -LiteralPath $binaries[$name])) {
        throw "missing binary $($binaries[$name]); rerun without -NoBuild"
    }
}

New-Item -ItemType Directory -Force -Path $run | Out-Null
$wrouterLog = Join-Path $run 'wrouter.log'
$wrouterErr = Join-Path $run 'wrouter.err'
$arouterLog = Join-Path $run 'arouter.log'
$arouterErr = Join-Path $run 'arouter.err'

$wrouter = Start-Process -FilePath $binaries.wrouter `
    -ArgumentList @('--config', 'examples/wrouter.yaml', '--data-root', '.run/stand/wrouter') `
    -WorkingDirectory $repo -RedirectStandardOutput $wrouterLog -RedirectStandardError $wrouterErr `
    -WindowStyle Hidden -PassThru
@{ pid = $wrouter.Id; exe = $binaries.wrouter; started = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content -LiteralPath (Join-Path $run 'wrouter.pid')

$arouter = Start-Process -FilePath $binaries.arouter `
    -ArgumentList @('--config', 'examples/arouter.yaml', '--data-root', '.run/stand/arouter') `
    -WorkingDirectory $repo -RedirectStandardOutput $arouterLog -RedirectStandardError $arouterErr `
    -WindowStyle Hidden -PassThru
@{ pid = $arouter.Id; exe = $binaries.arouter; started = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content -LiteralPath (Join-Path $run 'arouter.pid')

function Wait-Health([string]$url, [int]$seconds = 45) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -UseBasicParsing -Uri $url -TimeoutSec 2
            if ($response.StatusCode -eq 200) { return $true }
        } catch { }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

try {
    if (-not (Wait-Health 'http://127.0.0.1:18787/healthz')) {
        throw "wrouter did not become healthy; see .run/stand/wrouter.log"
    }
    if (-not (Wait-Health 'http://127.0.0.1:19001/healthz')) {
        throw "arouter did not become healthy; see .run/stand/arouter.log"
    }
} catch {
    Write-Host "startup failed: $_"
    Get-Content -LiteralPath $wrouterLog -ErrorAction SilentlyContinue
    Get-Content -LiteralPath $arouterLog -ErrorAction SilentlyContinue
    Write-Host "stop with: .\scripts\stand.ps1 -Stop"
    exit 1
}

Write-Host 'stand ready'
Write-Host '  wrouter  http://127.0.0.1:18787  bearer test-only-wrouter-token'
Write-Host '  arouter  http://127.0.0.1:19001  bearer test-only-admin-token'
Write-Host '  UI API   http://127.0.0.1:19002  bearer test-only-ui-token'
Write-Host '  mock     http://127.0.0.1:19100'
Write-Host '  panel    cargo run -p panel -- --api http://127.0.0.1:19002 --token test-only-ui-token'
Write-Host '  stop     .\scripts\stand.ps1 -Stop'
