$ErrorActionPreference = 'Stop'
$env:CARGO_HOME = 'D:\Rust\cargo'
$env:RUSTUP_HOME = 'D:\Rust\rustup'
$env:COMPILER_PATH = 'C:/msys64/ucrt64/lib/gcc/x86_64-w64-mingw32/15.2.0'
$env:PATH = "D:\Rust\cargo\bin;C:\msys64\ucrt64\lib\gcc\x86_64-w64-mingw32\15.2.0;C:\msys64\ucrt64\bin;$env:PATH"
$env:TEMP = 'D:\OMP_TMP\rr-build'
$env:TMP = 'D:\OMP_TMP\rr-build'
$env:CARGO_TARGET_DIR = 'D:\OMP_TMP\rr-target-main'
& 'D:\Rust\cargo\bin\cargo.exe' build --workspace --release
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
New-Item -ItemType Directory -Force -Path (Join-Path $PSScriptRoot '..\dist') | Out-Null
foreach ($n in @('arouter','wrouter','panel','mockup')) {
  $src = Join-Path $env:CARGO_TARGET_DIR "release\$n.exe"
  if (Test-Path $src) { Copy-Item $src (Join-Path $PSScriptRoot "..\dist\$n.exe") -Force }
}
Write-Host "built; binaries in dist\"
