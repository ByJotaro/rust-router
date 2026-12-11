# Build the BoringSSL oracle/fallback. Source lives in third_party/boringssl.
# NASM cannot open the Cyrillic project path, so the build uses an ASCII junction.
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$src = Join-Path $repo 'third_party\boringssl'
if (-not (Test-Path $src)) { throw "missing $src" }

$link = 'D:\rr-boringssl-src'
$build = 'D:\rr-boringssl-build'
if (Test-Path $link) {
  $item = Get-Item $link -Force
  if (-not ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw "$link exists and is not a junction" }
  (Get-Item $link).Delete()
}
New-Item -ItemType Junction -Path $link -Target $src | Out-Null

$cmake = (Get-Command cmake -ErrorAction SilentlyContinue).Source
if (-not $cmake) { $cmake = 'C:\Program Files\CMake\bin\cmake.exe' }
$ninja = (Get-Command ninja -ErrorAction SilentlyContinue).Source
if (-not $ninja) { $ninja = 'C:\Users\jotaro\AppData\Local\Programs\Python\Python312\Scripts\ninja.exe' }
if (-not (Test-Path $ninja)) { throw 'ninja.exe not found' }

$env:COMPILER_PATH = 'C:/msys64/ucrt64/lib/gcc/x86_64-w64-mingw32/15.2.0'
$env:PATH = "C:\msys64\ucrt64\lib\gcc\x86_64-w64-mingw32\15.2.0;C:\msys64\ucrt64\bin;$env:PATH"
$env:TEMP = 'D:\OMP_TMP\rr-build'
$env:TMP = 'D:\OMP_TMP\rr-build'
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null

& $cmake -S $link -B $build -G Ninja -DCMAKE_MAKE_PROGRAM="$ninja" `
  -DCMAKE_BUILD_TYPE=Release `
  -DCMAKE_C_COMPILER=C:/msys64/ucrt64/bin/x86_64-w64-mingw32-gcc.exe `
  -DCMAKE_CXX_COMPILER=C:/msys64/ucrt64/bin/x86_64-w64-mingw32-g++.exe `
  -DCMAKE_COMPILE_WARNING_AS_ERROR=OFF
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& $cmake --build $build --target ssl --parallel 4
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "BoringSSL built at $build"
