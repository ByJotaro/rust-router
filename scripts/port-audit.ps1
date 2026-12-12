# Contract-map audit (G0 prerequisite for the P0 slices).
# See docs/PORTING-RULES.ru.md. This never binds a live port.
$ErrorActionPreference = 'Stop'
$cargo = if (Test-Path 'D:\Rust\cargo\bin\cargo.exe') { 'D:\Rust\cargo\bin\cargo.exe' } else { 'cargo' }
& $cargo run -q -p port-audit
exit $LASTEXITCODE
