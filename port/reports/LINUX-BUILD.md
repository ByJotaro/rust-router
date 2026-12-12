# Linux build and test run (WSL, 2026-12-12)

Verdict: **committed HEAD builds and the panel runs on real Linux.** The
**current working tree does not build** because an untracked work-in-progress
file calls an undefined function. The scoped test rerun was then stopped by
host disk exhaustion, not by a test failure.

No live port, config, data root or service was touched.

## Environment

| Item | Value |
|---|---|
| Host | Windows 10.0.28000, WSL 2.6.3.0, WSL kernel 6.6.87.2-1, WSLg 1.0.71 |
| Distro | Ubuntu 24.04.3 LTS (noble), imported from `ubuntu-base-24.04.3-base-amd64.tar.gz` |
| glibc | 2.39-0ubuntu8.13 |
| gcc | 13.3.0 |
| cmake | 3.28.3 |
| rustc | 1.100.1 (20ddd0171 2026-11-25) |
| cargo | 1.100.1 (3acc79c0c 2026-11-05) |
| CPUs | 12 |
| Filesystem | ext4 root on the WSL VHDX, 1007G reported |

The disposable WSL distro was imported under
`D:/OMP_TMP/rr-platform/linux-build/wsl`; the repository was copied into the
Linux filesystem and built with `CARGO_TARGET_DIR` there.

## Exact setup

```powershell
wsl.exe --import rr-linux-build "D:\OMP_TMP\rr-platform\linux-build\wsl" `
  "D:\OMP_TMP\rr-platform\linux-build\ubuntu-base.tar.gz" --version 2
```

Inside the distro, as root:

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

This is the dependency list from `.github/workflows/ci.yml`; nothing was
missing for the release build and the panel headless smoke. `git` was added
because the image is a base rootfs. Network access was used for apt, rustup
and crates only.

## Repository copies

Committed HEAD (the DoD target for a clean build):

```bash
git -C D:/С_PROJECTS/rust-router archive --format=tar HEAD \
  -o D:/OMP_TMP/rr-platform/linux-build/head.tar
# HEAD = 2fec63d chore(port): repin oracle lock and commit remaining fixes
mkdir -p /root/rr-head
tar -C /root/rr-head -xf /mnt/d/OMP_TMP/rr-platform/linux-build/head.tar
```

Working tree, for comparison and the panel/tests already compiled on the
Windows side:

```bash
tar -C /mnt/d/С_PROJECTS/rust-router \
  --exclude=./target --exclude=./.git --exclude=./dist --exclude=./.run \
  -cf - . | tar -C /root/rr -xf -
```

`/root/rr` was 40M. `HEAD` does **not** contain
`crates/pool/src/child.rs`; the working tree contains it as an untracked file.

## Clean HEAD build: PASS

```bash
cd /root/rr-head
CARGO_TARGET_DIR=/root/rr-head-target CARGO_BUILD_JOBS=6 \
  cargo build --workspace --release --locked
```

Observed:

```text
Finished `release` profile [optimized] target(s) in 6m 42s
rc=0
-rwxr-xr-x 14M  release/arouter
-rwxr-xr-x 9.4M release/wrouter
-rwxr-xr-x 15M  release/panel
```

All workspace bins compiled, including `arouter`, `wrouter`, `panel`,
`mockup`, `gate-probe` and `port-audit`.

## Current working tree: build FAIL

```bash
cd /root/rr
CARGO_TARGET_DIR=/root/rr-target CARGO_BUILD_JOBS=6 \
  cargo build --workspace --release --locked
```

Observed `rc=101`:

```text
error[E0425]: cannot find function `arm_parent_death_signal` in this scope
   --> crates/pool/src/child.rs:208:21
error: could not compile `rr-pool` (lib) due to 1 previous error
```

`crates/pool/src/child.rs` is untracked (`??` in `git status`) and
`grep -rn arm_parent_death_signal crates/pool/src` finds only the call at
line 208; there is no definition. The same error is reproduced by both
`cargo build --release -p arouter` and `-p wrouter` (both depend on
`rr-pool`). It is outside this shell/platform slice and is not in HEAD.

`cargo build --release -p panel` from the same working tree **succeeded**
(`rc=0`, 3m58s); the panel does not depend on `rr-pool`.

## Panel headless: PASS

Working tree build:

```bash
xvfb-run -a /root/rr-target/release/panel --headless --mock --frames 3
```

Observed `rc=0`:

```text
panel headless ok
  mode=mock lang=ru frames=3 screen=1280x800
  eframe=0.38 egui=0.38 rr-ui=0.1.0
  render: first=57.06ms steady_avg=0.38ms total=75.9ms shapes_last=184
  process_rss=15.0 MiB
```

HEAD build:

```bash
xvfb-run -a /root/rr-head-target/release/panel --headless --mock --frames 3
```

Observed `rc=0`:

```text
panel headless ok
  mode=mock lang=ru frames=3 screen=1280x800
  render: first=40.72ms steady_avg=0.28ms total=52.1ms shapes_last=184
  process_rss=14.7 MiB
```

## Scoped tests

Executed from the working-tree copy (`/root/rr`) because HEAD tests were
interrupted by disk exhaustion (see below):

```bash
cargo test --release --locked -p rr-store -p rr-warp -p rr-ui -- --test-threads=1
```

Result `rc=0`:

| Crate | Suites | Result |
|---|---|---|
| `rr-store` | 15 + 3 + 7 + 3 + doctest 0 | 28 passed, 0 failed |
| `rr-ui` | 71 + 4 + 5 + doctest 0 | 80 passed, 0 failed |
| `rr-warp` | 34 + 1 + 1 + doctest 1 | 37 passed, 0 failed |

The `live_warp`/`live_driver` tests are opt-in (`WARP_ACCOUNT_DIR` /
`WARP_ACCOUNTS_DIR`); without those variables they skipped inside the test
body and returned `ok` in 0.00s. No live WARP device, live port or live state
was used.

`rr-gateway` and `rr-pool` tests could not be compiled in this working tree
because `rr-pool` is the failing crate above. On HEAD all five crates and
their test harnesses were compiled, but the run was killed by the host I/O
failure below before any test result was written; therefore no HEAD test pass
is claimed.

## Disk blocker (precise)

During the HEAD test compile/run the WSL VHDX reached 7.0G and the host disks
were already full:

```text
D:\  778G size, 778G used, 32K available, 100%
C:\  116G size, 116G used, 1.3M available, 100%
```

The test process died with `Bus error (core dumped)` and writes to the WSL
ext4 root returned `Input/output error` (`/root/head-tests2.rc: Input/output
error`). `wsl --terminate` then `wsl --shutdown` recovered the distro once;
the retry reached the same disk condition. This is a host capacity failure,
not a test assertion failure.

Cleanup performed (only this run's disposable environment):

```powershell
wsl.exe --unregister rr-linux-build
rm -rf D:/OMP_TMP/rr-platform/linux-build
```

After cleanup: `D:` free space was recovered (36G free at the final check);
`C:` still has ~176M free. The distro and its logs/binaries were removed to
reclaim space, so the raw logs are not retained; the observed excerpts are
recorded above.

## Honest conclusion

- **Committed HEAD:** clean Linux release build of `arouter`, `wrouter`,
  `panel` and the rest of the workspace passes; panel headless passes.
- **"Both binaries run":** the clean build is proven, `panel` was executed;
  `arouter --help`/`wrouter --help` and a Linux stack smoke were not captured
  before the disk blocker. Do not mark the full runtime claim closed from this
  report alone.
- **Current working tree:** blocked by an untracked WIP pool supervisor file
  missing `arm_parent_death_signal`. This must be fixed or the file excluded
  before workspace Linux CI can pass.
- **Tests:** store/ui/warp pass; gateway/pool blocked by the working-tree
  compile error; HEAD scoped tests blocked by host disk exhaustion.
- **Next run:** on a host with at least ~15G free (or in the GitHub
  `ubuntu-latest` job), rerun:
  `cargo test --release -p rr-gateway -p rr-pool -p rr-store -p rr-warp -p rr-ui -- --test-threads=1`
  and `scripts/ci-smoke.sh target/release`.
