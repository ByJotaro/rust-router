param(
    [string]$TargetDir = "",
    [switch]$SkipMutations
)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
if (-not $TargetDir) {
    $TargetDir = if ($env:RR_TARGET_DIR) { $env:RR_TARGET_DIR } else { "D:/OMP_TMP/rr-target-main" }
}
$cargo = (Get-Command cargo -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1).Source
if (-not $cargo) {
    $fallback = "D:/Rust/cargo/bin/cargo.exe"
    if (Test-Path $fallback) { $cargo = $fallback } else { throw "cargo not found" }
}
$env:CARGO_TARGET_DIR = $TargetDir
if (-not $env:RUSTUP_TOOLCHAIN) { $env:RUSTUP_TOOLCHAIN = "stable-x86_64-pc-windows-gnu" }
$failed = @()
$script:goRouter = ""

function Invoke-Gate([string]$name, [string[]]$argv) {
    Write-Host "== $name =="
    & $argv[0] @($argv[1..($argv.Length - 1)])
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        Write-Host "FAIL $name (exit $code)"
        $script:failed += $name
    } else {
        Write-Host "PASS $name"
    }
}

Push-Location $repo
try {
    # G0: the contract map cannot lie by omission.
    & $cargo run -q -p port-audit
    if ($LASTEXITCODE -ne 0) { throw "G0 port-audit failed with $LASTEXITCODE" }

    # Resolve and pin the live Go oracle to port/UPSTREAM.lock (Repin owns it).
    $lock = Get-Content "port/UPSTREAM.lock"
    $binaryLine = $lock | Where-Object { $_ -match '^binary_ai_router=' } | Select-Object -First 1
    $md5Line = $lock | Where-Object { $_ -match '^md5_ai_router=' } | Select-Object -First 1
    if (-not $binaryLine -or -not $md5Line) { throw "port/UPSTREAM.lock missing ai-router binary/md5" }
    $script:goRouter = ($binaryLine -split '=', 2)[1].Trim()
    $wantMd5 = ($md5Line -split '=', 2)[1].Trim().ToLower()
    if (-not (Test-Path $script:goRouter)) { throw "live Go oracle not found: $script:goRouter" }
    $gotMd5 = (Get-FileHash -Algorithm MD5 $script:goRouter).Hash.ToLower()
    if ($gotMd5 -ne $wantMd5) {
        throw "live Go oracle md5 $gotMd5 does not match port/UPSTREAM.lock ($wantMd5); Repin must repin before judging"
    }
    Write-Host "oracle: $script:goRouter md5 $gotMd5"

    # G1 + G2: Go oracle vs Rust, then the red-proof source mutation.
    $judgeArgs = @("scripts/port-judge-p0.py", "--target-dir", $TargetDir)
    if (-not $SkipMutations) { $judgeArgs += "--mutations" }
    Invoke-Gate "p0 gate/pool contracts" (@("python") + $judgeArgs)

    $buildOk = $false
    for ($attempt = 1; $attempt -le 4; $attempt++) {
        & $cargo build -q -p arouter -p wrouter -p mockup
        if ($LASTEXITCODE -eq 0) { $buildOk = $true; break }
        Write-Host "port build attempt $attempt failed (exit $LASTEXITCODE); retrying"
        Start-Sleep -Seconds 5
    }
    if (-not $buildOk) { throw "port build failed after 4 attempts" }
    $debug = Join-Path $TargetDir "debug"
    $arouter = Join-Path $debug "arouter.exe"
    $wrouter = Join-Path $debug "wrouter.exe"
    $mockup = Join-Path $debug "mockup.exe"

    # G1: the live Go YAML must produce the same effective config in Rust.
    Invoke-Gate "CONFIG-COMPAT" @(
        "python", "scripts/port-judge-config.py",
        "--arouter", $arouter,
        "--wrouter", $wrouter
    )

    # GW-CHAT: current Go binary vs Rust arouter against local mocks.
    Invoke-Gate "GW-CHAT-RELAY" @(
        "python", "scripts/port-judge.py",
        "--arouter", $arouter,
        "--mockup", $mockup,
        "--go-router", $script:goRouter,
        "--keep"
    )

    # POOL-V2: real Rust wrouter on 19021 + mock pool on 19023; Go v2 tests.
    Invoke-Gate "POOL-V2" @(
        "python", "scripts/port-judge-pool-v2.py",
        "--wrouter", $wrouter,
        "--mockup", $mockup,
        "--cargo", $cargo,
        "--target-dir", $TargetDir,
        "--keep"
    )

    if (-not $SkipMutations) {
        Invoke-Gate "MUTATIONS (GW-CHAT, CONFIG, POOL-V2)" @(
            "python", "scripts/port-judge-mutations.py",
            "--case", "gateway/chat-relay",
            "--case", "config/config-compat",
            "--case", "pool/pool-v2",
            "--cargo", $cargo,
            "--target-dir", $TargetDir
        )
    }

    if ($script:failed.Count -gt 0) {
        throw "port-gate failures: $($script:failed -join ', ')"
    }
} finally {
    Pop-Location
}
