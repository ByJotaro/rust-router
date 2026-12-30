$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { Join-Path $repo 'target' }
$cargo = if ($env:CARGO) { $env:CARGO } else { 'cargo' }

Push-Location $repo
try {
    & $cargo build --workspace --release
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $dist = Join-Path $repo 'dist'
    New-Item -ItemType Directory -Force -Path $dist | Out-Null
    foreach ($n in @('arouter', 'wrouter', 'panel', 'mockup')) {
        $src = Join-Path $target "release\$n.exe"
        if (Test-Path -LiteralPath $src) {
            Copy-Item -LiteralPath $src -Destination (Join-Path $dist "$n.exe") -Force
        }
    }
    Write-Host "built; binaries in dist\"
} finally {
    Pop-Location
}
