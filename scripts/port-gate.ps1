param(
    [string]$TargetDir = "",
    [switch]$SkipMutations
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
if (-not $TargetDir) {
    $TargetDir = if ($env:RR_TARGET_DIR) { $env:RR_TARGET_DIR } else { "D:/OMP_TMP/port-gate-target" }
}

$cargo = (Get-Command cargo -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1).Source
if (-not $cargo) {
    $fallback = "D:/Rust/cargo/bin/cargo.exe"
    if (Test-Path $fallback) { $cargo = $fallback } else { throw "cargo not found" }
}

$env:CARGO_TARGET_DIR = $TargetDir
Push-Location $repo
try {
    # G0: the contract map cannot lie by omission.
    & $cargo run -q -p port-audit
    if ($LASTEXITCODE -ne 0) { throw "G0 port-audit failed with $LASTEXITCODE" }

    # G1 + G2: Go oracle vs Rust, then the red-proof source mutation.
    $args = @("scripts/port-judge-p0.py", "--target-dir", $TargetDir)
    if (-not $SkipMutations) { $args += "--mutations" }
    & python @args
    if ($LASTEXITCODE -ne 0) { throw "G1/G2 port-judge failed with $LASTEXITCODE" }
} finally {
    Pop-Location
}
