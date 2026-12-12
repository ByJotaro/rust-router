# Linux build of the current working tree (WSL, 2026-12-12)

Verdict: **the current working tree builds on real Linux.** After the
unix-only fix added `fn arm_parent_death_signal` to the previously untracked
`crates/pool/src/child.rs`, a fresh import of the working tree produced a
clean `cargo build --workspace --release --locked` (rc=0, all six workspace
bins) and the `panel --headless --mock` smoke passed (rc=0,
`steady_avg=0.35ms`, RSS 15.2 MiB).

No live port, config, data root or service was touched. The repository was
copied out of `D:/С_PROJECTS/rust-router` with `target/`, `.git/`, `dist/`
and `.run/` excluded; nothing was edited or committed in the repo.

## Environment

| Item | Value |
|---|---|
| Host | Windows 10.0.28000, WSL 2.6.3.0, WSL kernel 6.6.87.2-1 |
| Distro | Ubuntu 24.04.3 LTS (noble) base rootfs, imported as `rr-linux-build` (WSL 2) |
| Rootfs | `ubuntu-base-24.04.3-base-amd64.tar.gz` from cdimage.ubuntu.com, sha256 `6bc2cde3930ad088b3bb46fa45279e96d25bc3810f209850ecbe4722711874f9` |
| glibc | 2.39-0ubuntu8.13 |
| gcc | 13.3.0-6ubuntu2~24.04.2 |
| cmake | 3.28.3 |
| rustc | 1.100.1 (20ddd0171 2026-11-25) |
| cargo | 1.100.1 (3acc79c0c 2026-11-05) |
| CPUs / RAM | 12 / 15 GiB |
| Host disk during run | `D:` 33G free before import, 24G free before cleanup (abort floor was 8G; never approached) |

## Exact commands

Import (the distro and rootfs dir from the previous run had been removed):

```powershell
wsl.exe --import rr-linux-build "D:\OMP_TMP\rr-platform\linux-build\wsl" `
  "D:\OMP_TMP\rr-platform\linux-build\ubuntu-base.tar.gz" --version 2
```

Inside the distro, as root (dependency list unchanged from
`LINUX-BUILD.md` / `.github/workflows/ci.yml`):

```bash
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
  build-essential pkg-config perl cmake curl ca-certificates git \
  libx11-dev libx11-xcb-dev libxcb1-dev libxcb-render0-dev \
  libxcb-shape0-dev libxcb-xfixes0-dev libxcursor-dev libxrandr-dev libxi-dev \
  libwayland-dev libxkbcommon-dev libxkbcommon-x11-dev \
  libgl1-mesa-dev libegl1-mesa-dev libgles2-mesa-dev libglu1-mesa-dev \
  libfontconfig1-dev libfreetype6-dev xvfb
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --profile minimal --default-toolchain stable
. "$HOME/.cargo/env"
rustup component add rustfmt clippy
```

Working-tree copy (from the Windows checkout, `.git` excluded so the copy is
just the working tree):

```bash
mkdir -p /root/rr-final
tar -C "/mnt/d/С_PROJECTS/rust-router" \
  --exclude=./target --exclude=./.git --exclude=./dist --exclude=./.run \
  -cf - . | tar -C /root/rr-final -xf -
# 40M in /root/rr-final
```

Fix presence checks:

```text
$ grep -n "fn arm_parent_death_signal" /root/rr-final/crates/pool/src/child.rs
597:fn arm_parent_death_signal() {
$ grep -n "arm_parent_death_signal" /root/rr-final/crates/pool/src/child.rs
208:                    arm_parent_death_signal();
597:fn arm_parent_death_signal() {
$ sha256sum /root/rr-final/crates/pool/src/child.rs <windows copy>
63435aff09d505efc68bed3287051c45b6bc0060657e030326c6c89f401c316f  (identical on both sides)
```

Build:

```bash
cd /root/rr-final
CARGO_TARGET_DIR=/root/rr-final-target CARGO_BUILD_JOBS=6 \
  cargo build --workspace --release --locked
```

## Build result: PASS (rc=0)

```text
    Finished `release` profile [optimized] target(s) in 8m 04s
```

rc was re-captured with an immediate no-op rebuild (cargo caching intact) to
a file, because the first wrapper's `echo rc=$?` came back empty:

```text
$ cargo build --workspace --release --locked   # incremental
    Finished `release` profile [optimized] target(s) in 1.18s
$ cat /root/build-final.rc
0
$ grep -ciE "error(\[|:)" /root/build-final.log
0
```

Warnings were only two dead-code warnings in the same file (not edited, per
scope):

```text
warning: function `kill_group` is never used
   --> crates/pool/src/child.rs:624:12
warning: function `kill` is never used
   --> crates/pool/src/child.rs:626:16
warning: `rr-pool` (lib) generated 2 warnings
```

Produced `/root/rr-final-target/release/` binaries:

| Binary | Size | sha256 |
|---|---|---|
| `arouter` | 14,727,672 | `beb9ef23cc49785855f32613305b250bce1ca182d952a7a1b68b03004be54db5` |
| `wrouter` | 12,045,272 | `069aae906a5436cd8ee9e52b076f38e9d756af8bf410c7c3e1823d89057c84f2` |
| `panel` | 15,461,312 | `d7bdcba2238a6b01e188d9d0617090d790f7fff0f18ce62768d2566166925373` |
| `mockup` | 2,100,960 | `d8b89757e6f9998df48722f3a42da3657b25b56433d621155c6c2ba2f5c4c254` |
| `gate-probe` | 4,606,568 | `5506140e5962e5ebaed171e5215fae21a0f0ef31cb5489f008a0068ad87bf971` |
| `port-audit` | 493,280 | `ef8b0a780a9c49135b088378c73d87779a70f48ef9e9c325bf7aaa318e2088df` |

Binary run checks (argument parsing only; nothing bound, no live port):

```text
$ arouter --help ; echo rc=$?
usage: arouter [--listen 127.0.0.1:19001] [--data-root PATH] ...
rc=0
$ wrouter --help ; echo rc=$?
WARP egress pool control daemon
Usage: wrouter [OPTIONS]
rc=0
```

## Panel headless smoke: PASS (rc=0)

```bash
xvfb-run -a /root/rr-final-target/release/panel --headless --mock --frames 3
```

Observed:

```text
panel headless ok
  mode=mock lang=ru frames=3 screen=1280x800
  eframe=0.38 egui=0.38 rr-ui=0.1.0
  connection=n/a token=n/a error=none
  pool: mode=mock endpoint=demo://wrouter connection=connected token=n/a accounts=2 servers=3 lanes=4 error=none
  snapshot: providers=5 lanes=12 keys=7 logs=10000
  render: first=56.67ms steady_avg=0.35ms total=71.9ms shapes_last=184
  screen_texts=117
  state_estimate=1302647 bytes (snapshot JSON; NOT process memory)
  process_rss=15.2 MiB (headless working set after render; a native window adds driver/GPU memory)
panel_rc=0
```

## Honest limits

- This verifies **build + panel headless mock smoke** of the working tree. A
  live stack run (`arouter`/`wrouter` against a real pool) was out of scope
  and is forbidden by the assignment (live ports 9001/8787/8750-8769 and
  18000+ untouched), so no live wiring is claimed.
- The build reflects the working tree **as tarred at 11:39 local time**;
  `child.rs` on both sides had sha256 `63435aff…c316f`. Uncommitted changes
  elsewhere in the tree are included by definition; nothing was committed.
- The two `rr-pool` dead-code warnings (`kill_group`, `kill` at
  `crates/pool/src/child.rs:624,626`) are pre-existing code in the same new
  file and were deliberately not edited.
- The full build's own rc echo was lost to wrapper quoting; rc=0 is evidenced
  by `Finished` in the full log, zero error lines, and the file-captured rc of
  the identical incremental invocation.
- Raw logs and binaries lived in the disposable distro and were removed with
  it (see cleanup); the excerpts above are the retained evidence.

## Cleanup

```powershell
wsl.exe --unregister rr-linux-build
rm -rf D:/OMP_TMP/rr-platform/linux-build
```

Host free space: `D:` 33G free before import, 24G free before cleanup;
final free space is reported in the session result for this run. The distro,
its VHDX, the rootfs tarball and the Linux-side build artifacts were removed.
