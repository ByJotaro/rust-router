$ErrorActionPreference = 'Stop'
$env:CARGO_HOME = 'D:\Rust\cargo'
$env:RUSTUP_HOME = 'D:\Rust\rustup'
$env:COMPILER_PATH = 'C:/msys64/ucrt64/lib/gcc/x86_64-w64-mingw32/15.2.0'
$env:PATH = "D:\Rust\cargo\bin;C:\msys64\ucrt64\lib\gcc\x86_64-w64-mingw32\15.2.0;C:\msys64\ucrt64\bin;$env:PATH"
$env:TEMP = 'D:\OMP_TMP\rr-build'
$env:TMP = 'D:\OMP_TMP\rr-build'
$env:CARGO_TARGET_DIR = 'D:\OMP_TMP\rr-target-main'
$cargo = 'D:\Rust\cargo\bin\cargo.exe'
& $cargo fmt --all -- --check
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& $cargo clippy --workspace --all-targets -- -D warnings
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& $cargo test --workspace -- --test-threads=1
exit $LASTEXITCODE
