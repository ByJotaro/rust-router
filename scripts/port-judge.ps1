param(
    [string]$TargetDir = "",
    [string]$GoRouter = "",
    [switch]$Keep
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot

if (-not $TargetDir) {
    $TargetDir = if ($env:RR_TARGET_DIR) { $env:RR_TARGET_DIR } else { "D:/OMP_TMP/port-judge-target" }
}
if (-not $GoRouter) {
    $GoRouter = Join-Path $env:LOCALAPPDATA "ai-router/ai-router.exe"
}

$cargoPath = (Get-Command cargo -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1).Source
if (-not $cargoPath) {
    $fallback = "D:/Rust/cargo/bin/cargo.exe"
    if (Test-Path $fallback) { $cargoPath = $fallback } else { throw "cargo not found" }
}

$env:CARGO_TARGET_DIR = $TargetDir
Push-Location $repo
try {
    & $cargoPath build -q -p arouter -p mockup
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed with $LASTEXITCODE" }
} finally {
    Pop-Location
}

$arouter = Join-Path $TargetDir "debug/arouter.exe"
$mockup = Join-Path $TargetDir "debug/mockup.exe"
$args = @(
    (Join-Path $PSScriptRoot "port-judge.py"),
    "--arouter", $arouter,
    "--mockup", $mockup,
    "--go-router", $GoRouter
)
if ($Keep) { $args += "--keep" }

& python @args
exit $LASTEXITCODE
