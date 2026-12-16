# Start the isolated Rust router stack on the test port block.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start-rust-test-stack.ps1
#
# wrouter: WARP driver, API 127.0.0.1:18887, lanes 127.0.0.1:28000+
# arouter: gateway 127.0.0.1:18901, UI API 127.0.0.1:18902, pool 18887
# panels:  native egui panel + warp panel, started minimized with tray icons
#
# Nothing here touches the live ports (8787 / 9001 / 1080 / 8118). The WARP
# account directory is read-only; runtime state and logs stay in .run\test.
param(
    [int]$Lanes = 12,
    [string]$AccountsDir = (Join-Path $env:LOCALAPPDATA 'warp-router\data\accounts'),
    [string]$AiConfig = (Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'),
    [switch]$NoPanel,
    [switch]$Restart,
    [switch]$WarpOnly
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$run = Join-Path $repo '.run\test'
$bin = Join-Path $repo 'dist'
$wrouter = Join-Path $bin 'wrouter.exe'
$arouter = Join-Path $bin 'arouter.exe'
$panel = Join-Path $bin 'panel.exe'
$wpanel = Join-Path $bin 'wpanel.exe'
$pidFile = Join-Path $run 'pids.json'

function Stop-TestPids {
    # The pid file is overwritten on every start, so panels from earlier runs
    # are not in it and used to survive as ghost tray icons (measured
    # 2026-12-16: six stale panel/wpanel processes). Kill by command line under
    # THIS run root, never by name: other stacks keep their own processes.
    $names = @('wrouter.exe', 'arouter.exe', 'panel.exe', 'wpanel.exe')
    foreach ($name in $names) {
        Get-CimInstance Win32_Process -Filter "Name='$name'" -ErrorAction SilentlyContinue |
            Where-Object { $_.CommandLine -and $_.CommandLine.Contains($run) } |
            ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    }
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
}

function Test-Http([string]$Url, [string]$Token) {
    try {
        $probe = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Headers @{ Authorization = "Bearer $Token" } -Uri $Url
        return $probe.StatusCode -eq 200
    } catch { return $false }
}

function Test-OwnPanel([string]$ExeName) {
    return [bool](Get-CimInstance Win32_Process -Filter "Name='$ExeName'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -and $_.CommandLine.Contains($run) } |
        Select-Object -First 1)
}

function Start-Hidden([string]$File, [string[]]$Arguments, [string]$Out, [string]$Err) {
    $p = Start-Process -FilePath $File -ArgumentList $Arguments -WorkingDirectory $repo -WindowStyle Hidden -RedirectStandardOutput $Out -RedirectStandardError $Err -PassThru
    return $p
}

if ($Restart) {
    Stop-TestPids
    Get-ChildItem -LiteralPath (Join-Path $run 'warp-data') -Filter 'wrouter.db*' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath (Join-Path $run 'warp-data\state.json') -Force -ErrorAction SilentlyContinue
}
New-Item -ItemType Directory -Force -Path $run | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $run 'warp-data') | Out-Null
if (-not (Test-Path -LiteralPath $wrouter)) { throw "missing $wrouter (build with scripts/build.ps1)" }
if (-not (Test-Path -LiteralPath $arouter)) { throw "missing $arouter" }
if (-not (Test-Path -LiteralPath $AccountsDir)) { throw "WARP accounts dir not found: $AccountsDir" }
if (-not (Test-Path -LiteralPath $AiConfig)) { throw "AI config not found: $AiConfig" }

$warpConfig = Join-Path $run 'wrouter.yaml'
$warpConfigText = @"
api:
  host: 127.0.0.1
  port: 18887
  auth_token: test-only-warp-token
  allow_lan: false
driver: warp
accounts_dir: "$($AccountsDir -replace '\\','/')"
pool:
  enabled: true
  size: $Lanes
  base_socks: 28000
  base_http: 28050
  rotation: sticky_destination
  rotation_ttl_s: 600
  health_interval_ms: 2000
proxy:
  enabled: false
  http_listen: 127.0.0.1:28060
  socks_listen: 127.0.0.1:28061
  upstream: direct
"@
[System.IO.File]::WriteAllText($warpConfig, $warpConfigText, (New-Object System.Text.UTF8Encoding($false)))

$started = @()
if (Test-Http 'http://127.0.0.1:18887/api/v1/pool' 'test-only-warp-token') {
    Write-Host 'wrouter already healthy on 18887 - reusing it'
} else {
    $wparent = Start-Hidden $wrouter @('--config', $warpConfig, '--data-root', (Join-Path $run 'warp-data'), '--listen', '127.0.0.1:18887') (Join-Path $run 'wrouter.out.log') (Join-Path $run 'wrouter.err.log')
    $started += [pscustomobject]@{ name = 'wrouter'; pid = $wparent.Id }

    $wport = $false
    for ($i = 0; $i -lt 60; $i++) {
        Start-Sleep -Milliseconds 500
        if (Test-Http 'http://127.0.0.1:18887/api/v1/pool' 'test-only-warp-token') { $wport = $true; break }
    }
    if (-not $wport) { throw 'wrouter did not answer on 18887; see .run\test\wrouter.err.log' }
}

if (-not $WarpOnly) {
    if (Test-Http 'http://127.0.0.1:18901/v1/models' 'test-only-ui-token') {
        Write-Host 'arouter already healthy on 18901 - reusing it'
    } else {
        $aparent = Start-Hidden $arouter @('--config', $AiConfig, '--listen', '127.0.0.1:18901', '--ui-listen', '127.0.0.1:18902', '--data-root', (Join-Path $run 'ar-data'), '--pool-url', 'http://127.0.0.1:18887', '--pool-token', 'test-only-warp-token', '--admin-token', 'test-only-ui-token', '--no-mock') (Join-Path $run 'arouter.out.log') (Join-Path $run 'arouter.err.log')
        $started += [pscustomobject]@{ name = 'arouter'; pid = $aparent.Id }

        $aport = $false
        for ($i = 0; $i -lt 60; $i++) {
            Start-Sleep -Milliseconds 500
            if (Test-Http 'http://127.0.0.1:18901/v1/models' 'test-only-ui-token') { $aport = $true; break }
        }
        if (-not $aport) { throw 'arouter did not answer on 18901; see .run\test\arouter.err.log' }
    }

    if (-not $NoPanel) {
        if ((Test-Path -LiteralPath $panel) -and -not (Test-OwnPanel 'panel.exe')) {
            $p = Start-Process -FilePath $panel -ArgumentList @('--api','http://127.0.0.1:18902','--token','test-only-ui-token','--pool-api','http://127.0.0.1:18887','--pool-token','test-only-warp-token') -WindowStyle Minimized -RedirectStandardOutput (Join-Path $run 'panel.out.log') -RedirectStandardError (Join-Path $run 'panel.err.log') -PassThru
            $started += [pscustomobject]@{ name = 'panel'; pid = $p.Id }
        }
        if ((Test-Path -LiteralPath $wpanel) -and -not (Test-OwnPanel 'wpanel.exe')) {
            $p = Start-Process -FilePath $wpanel -ArgumentList @('--api','http://127.0.0.1:18887','--token','test-only-warp-token') -WindowStyle Minimized -RedirectStandardOutput (Join-Path $run 'wpanel.out.log') -RedirectStandardError (Join-Path $run 'wpanel.err.log') -PassThru
            $started += [pscustomobject]@{ name = 'wpanel'; pid = $p.Id }
        }
    }
}

$started | ConvertTo-Json | Set-Content -LiteralPath $pidFile -Encoding UTF8
Write-Host ('Rust test stack: wrouter 18887, arouter 18901/18902, lanes 28000-{0}' -f (28000 + $Lanes - 1))
Write-Host 'Panels: AI panel + warp panel (tray icons; minimized)'
Write-Host ('Logs: {0}' -f $run)
