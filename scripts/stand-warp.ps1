# One-command WARP stand: Rust warp-router + Rust ai-router (OpenAI API + UI).
# Everything the stand needs at runtime is written under .run\warp-stand.
# Build products are the standard cargo target directory; no source lives outside
# the repository.
param(
    [string]$AccountsDir = "$env:LOCALAPPDATA\warp-router\data\accounts",
    [int]$Size = 8,
    [int]$BaseSocks = 28010,
    [int]$BaseHttp = 28070,
    [int]$WrouterPort = 18887,
    [int]$ArouterPort = 18901,
    [int]$UiPort = 18902,
    [string]$DataRoot = "",
    [string]$WrouterExe = "",
    [string]$ArouterExe = "",
    [string]$PoolToken = "test-token",
    [string]$AdminToken = "test-admin-token",
    [string]$UiToken = "test-ui-token",
    [switch]$NoBuild,
    [switch]$Stop
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
if (-not $DataRoot) { $DataRoot = 'D:\OMP_TMP\rust-router-warp-stand' }
$DataRoot = [IO.Path]::GetFullPath($DataRoot)
$pidFile = Join-Path $DataRoot "pids.json"

function Stop-Stand {
    if (-not (Test-Path $pidFile)) {
        Write-Host "no PID file at $pidFile"
        return
    }
    $pids = Get-Content $pidFile -Raw | ConvertFrom-Json
    foreach ($name in @("arouter", "wrouter")) {
        $processId = [int]$pids.$name
        if ($processId -le 0) { continue }
        $recordedPath = [string]$pids."$name`_path"
        $process = Get-Process -Id $processId -ErrorAction SilentlyContinue
        if (-not $process) { continue }
        if ($recordedPath) {
            try {
                $actual = [IO.Path]::GetFullPath($process.Path)
                $expected = [IO.Path]::GetFullPath($recordedPath)
                if (-not $actual.Equals($expected, [StringComparison]::OrdinalIgnoreCase)) {
                    Write-Warning "skip $name pid=${processId}: expected $expected, found $actual"
                    continue
                }
            } catch {
                Write-Warning "skip $name pid=${processId}: image path unavailable"
                continue
            }
        }
        Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
        Write-Host "stopped $name pid=$processId"
    }
    Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
}

if ($Stop) {
    Stop-Stand
    return
}

if ($Size -lt 1 -or $Size -gt 100) { throw "Size must be 1..100" }
$livePorts = @(9001, 9002, 8787, 17890, 1080, 8118) + (8750..8769) + (8250..8269)
foreach ($port in @($WrouterPort, $ArouterPort, $UiPort)) {
    if ($livePorts -contains $port -or ($port -ge 8060 -and $port -le 9000)) {
        throw "refusing live port $port; the stand must use the test block (docs/PORTS.md)"
    }
}
if (-not (Test-Path $AccountsDir)) { throw "WARP accounts directory not found: $AccountsDir" }
if (-not (Test-Path $pidFile) -and (Get-NetTCPConnection -State Listen -LocalPort $WrouterPort -ErrorAction SilentlyContinue)) {
    throw "port $WrouterPort is already in use; pass -WrouterPort"
}
if (-not (Test-Path $pidFile) -and (Get-NetTCPConnection -State Listen -LocalPort $ArouterPort -ErrorAction SilentlyContinue)) {
    throw "port $ArouterPort is already in use; pass -ArouterPort"
}

$targetDir = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { Join-Path $root "target" }
if (-not $WrouterExe) { $WrouterExe = Join-Path $targetDir "debug\wrouter.exe" }
if (-not $ArouterExe) { $ArouterExe = Join-Path $targetDir "debug\arouter.exe" }

$cargo = "cargo"
if (Test-Path "D:\Rust\cargo\bin\cargo.exe") { $cargo = "D:\Rust\cargo\bin\cargo.exe" }
if (Test-Path "D:\Rust\rustup") { $env:RUSTUP_HOME = "D:\Rust\rustup" }
if (Test-Path "D:\Rust\cargo") { $env:CARGO_HOME = "D:\Rust\cargo" }

if (-not $NoBuild) {
    $needBuild = (-not (Test-Path $WrouterExe)) -or (-not (Test-Path $ArouterExe))
    if ($needBuild) {
        Push-Location $root
        try {
            & $cargo build -p wrouter -p arouter
            if ($LASTEXITCODE -ne 0) { throw "cargo build failed with exit $LASTEXITCODE" }
        } finally {
            Pop-Location
        }
    }
}
if (-not (Test-Path $WrouterExe)) { throw "wrouter.exe not found: $WrouterExe (run without -NoBuild)" }
if (-not (Test-Path $ArouterExe)) { throw "arouter.exe not found: $ArouterExe (run without -NoBuild)" }

New-Item -ItemType Directory -Force -Path $DataRoot | Out-Null
$cfgW = Join-Path $DataRoot "wrouter.yaml"
$cfgA = Join-Path $DataRoot "arouter.yaml"
$yamlQuote = { param($value) "'" + ($value -replace "'", "''") + "'" }
function Write-Utf8NoBom([string]$Path, [string]$Text) {
    [IO.File]::WriteAllText($Path, $Text, (New-Object System.Text.UTF8Encoding($false)))
}

$wtext = @"
api:
  host: 127.0.0.1
  port: $WrouterPort
  auth_token: $PoolToken
  allow_lan: false

driver: warp
accounts_dir: $(& $yamlQuote $AccountsDir)

pool:
  enabled: true
  size: $Size
  base_socks: $BaseSocks
  base_http: $BaseHttp
  health_interval_ms: 30000
  rotate_stagger_ms: 500
  redraw_after_failures: 1
  redraw_cooldown_ms: 1000
  probe_timeout_ms: 3000
  probe_path: https://www.cloudflare.com/cdn-cgi/trace
  stable_probes: 2

proxy:
  enabled: false
"@
Write-Utf8NoBom $cfgW $wtext

$atext = @"
listen: 127.0.0.1:$ArouterPort
ui_listen: 127.0.0.1:$UiPort
admin_token: $AdminToken
ui_token: $UiToken
data_root: $(& $yamlQuote (Join-Path $DataRoot "data"))
ledger: sqlite
mock: false
 pool_url: http://127.0.0.1:$WrouterPort
 pool_token: $PoolToken
 pool_api: v2

providers:
  - name: opencode
    base_url: https://opencode.ai/inference/v1
    models:
      - deepseek-v4.1-flash-free
    api_keys:
      - public
    transport: gate
"@
Write-Utf8NoBom $cfgA $atext

function Wait-Http([string]$url, [int]$seconds) {
    # Invoke-WebRequest treats 401 as a terminating error in Windows
    # PowerShell 5.1, so a protected endpoint would never count as ready.
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        $code = & curl.exe -s -o NUL -m 2 -w "%{http_code}" $url 2>$null
        if ($LASTEXITCODE -eq 0 -and $code -match '^\d{3}$') {
            $value = [int]$code
            if ($value -ge 200 -and $value -lt 500) { return $true }
        }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

$wlog = Join-Path $DataRoot "wrouter.log"
$werr = Join-Path $DataRoot "wrouter.err.log"
$alog = Join-Path $DataRoot "arouter.log"
$aerr = Join-Path $DataRoot "arouter.err.log"
Remove-Item $wlog, $werr, $alog, $aerr -Force -ErrorAction SilentlyContinue

$wargs = @("--config", "`"$cfgW`"", "--listen", "127.0.0.1:$WrouterPort")
$wproc = Start-Process -FilePath $WrouterExe -ArgumentList $wargs -WindowStyle Hidden -PassThru -RedirectStandardOutput $wlog -RedirectStandardError $werr
if (-not (Wait-Http "http://127.0.0.1:$WrouterPort/healthz" 45)) {
    Stop-Process -Id $wproc.Id -Force -ErrorAction SilentlyContinue
    throw "wrouter did not become ready; see $werr"
}

$aargs = @("--config", "`"$cfgA`"")
$aproc = Start-Process -FilePath $ArouterExe -ArgumentList $aargs -WindowStyle Hidden -PassThru -RedirectStandardOutput $alog -RedirectStandardError $aerr
if (-not (Wait-Http "http://127.0.0.1:$ArouterPort/v1/models" 45)) {
    Stop-Process -Id $aproc.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $wproc.Id -Force -ErrorAction SilentlyContinue
    throw "arouter did not become ready; see $aerr"
}

@{
    wrouter = $wproc.Id
    arouter = $aproc.Id
    wrouter_path = $WrouterExe
    arouter_path = $ArouterExe
} | ConvertTo-Json | Set-Content -Encoding UTF8 $pidFile
Write-Host "wrouter  http://127.0.0.1:$WrouterPort  pid=$($wproc.Id)"
Write-Host "api      http://127.0.0.1:$ArouterPort/v1  admin=$AdminToken"
Write-Host "ui       http://127.0.0.1:$UiPort  token=$UiToken"
Write-Host "stop     powershell -File $PSCommandPath -Stop -DataRoot '$DataRoot'"
