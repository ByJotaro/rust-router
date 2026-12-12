# UPSTREAM re-pin — 2026-12-12 (oracle `ab75b80e`)

Scope: re-pin the Go oracle after the 5B-tokens/day rotation update, keep the
old lock as history, and re-run the existing P0 judges on isolated test ports.
Task owner: `Repin`. No edits to `crates/**`, `scripts/**`, `docs/**`,
`port/CUTOVER.md` or `port/contracts/**`.

## Headline

| Item | Value |
|---|---|
| New oracle md5 | `ab75b80e12ed5fb051f5084633d3906c` |
| Old oracle md5 | `88ad883376d8d1aa7ea942879228f20f` |
| New lock | `port/UPSTREAM.lock` (md5 `9a6f9a6c21d5305a132e0b3acedce0c1`) |
| Preserved old lock | `port/UPSTREAM.lock.historical-88ad` (md5 `2927d612a9e4b7b07ed9398165fb8434`, byte-identical to the pre-repin lock) |
| P0 contracts | GW-CHAT-RELAY PASS, GATE-OPENCODE-429-REDRAW pass, POOL-LEASE-REDRAW pass, CONFIG-COMPAT PASS, G0 port-audit OK |
| Live ports | `127.0.0.1:9001` = PID 30888 before and after; `8787` never listened; no judge bound either |

## Source state (and the brief's HEAD mismatch)

The brief named source HEAD `20e9055`. At capture time `git -C D:/src/ai-router
rev-parse HEAD` was **`ee51a1d63b05a540c532a48a6b0adc2d2cf50ce1`**; `20e9055`
is an older ancestor from 2026-10-24 (`revert: remove body variation`), not the
current tree. The stated uncommitted `719+/295-` diff is present **on top of
`ee51a1d`** and its diffstat matches exactly, so the lock pins the real HEAD
plus the diff hash. `20e9055` is recorded as `brief_head_ai_router` only for
traceability.

| Field | Value |
|---|---|
| `source_ai_router` | `D:/src/ai-router` |
| `commit_ai_router` | `ee51a1d63b05a540c532a48a6b0adc2d2cf50ce1` |
| `brief_head_ai_router` | `20e9055f6c72c25bcbb1f7df5d486cfd7d1cb216` (brief value; old ancestor) |
| `diff_sha256_ai_router` | `dda163e21f3f1e2681df5fa667d41b4b13bfbc0e355de39c15fe8d50fa4e00cd` (`git diff \| sha256sum`) |
| `diffstat_ai_router` | 8 files changed, 719 insertions(+), 295 deletions(-), all under `internal/route/` |
| `md5_ai_router` | `ab75b80e12ed5fb051f5084633d3906c` |
| Live binary | `C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe`, 24,012,288 bytes, mtime 2026-12-12 02:50:00 +0200 |
| Uncommitted ai-router files | `internal/route/live_pool_probe_test.go`, `route.go`, `transport_cli.go`, `transport_cli_account_wall_test.go`, `transport_cli_hedge.go`, `transport_cli_quota_wall_test.go`, `transport_cli_redraw_test.go`, `transport_cli_test.go` |
| `md5_warp_router` | `68baf32163a60ed3ac0ac2063b73f0a5` (`C:/Users/jotaro/AppData/Local/warp-router/warp-router.exe`, 21,069,312 bytes, mtime 2026-12-04 21:21:52 +0200) |
| Warp source | `D:/С_PROJECTS/warp-router/.worktrees/impl`, HEAD `9f50761d81ba1febf69d77affc3549d718fd08cc`; uncommitted `cmd/warp-router/inproc.go`, diff sha256 `16189ddde0345db2af2f5a557ac3704b14cfe90823bc170bb76efaca2b6457c6` |
| `captured` | `2026-12-12T01:56:33Z` |
| Historical pointer | `port/UPSTREAM.lock.historical-88ad`; key `note=` says reports stamped `88ad8833…` are historical |

The warp-router binary md5 is unchanged from the old lock; only the ai-router
oracle moved.

## Judge port plan (isolated, reserved only)

The existing gateway judge hard-codes `19021/19022/19031` and mocks
`19110–19115`. ContractMutations owns `19021–19023`, and a live stand was
holding `19022` + mock `19100` during this run. Per the parent instruction,
the judge was copied to scratch and **only the port constants and the repo
root** were changed; the `LIVE_PORTS` guard (`9001, 8787, 8750–8769,
8250–8269, 1080, 8118, 17890`) was left untouched.

| | Original | Used | Evidence |
|---|---|---|---|
| Rust gateway | 19021 | **19044** | scratch copy `port-judge-repin.py` |
| Rust UI | 19022 | **19045** | same |
| Go oracle | 19031 | **19046** | same |
| Mocks | 19110–19115 | **19130–19135** | same |
| Scratch copy | — | `D:/OMP_TMP/2026-12-12_035537-repin/port-judge-repin.py` | `diff` vs `scripts/port-judge.py`: REPO line + 9 port constants only |

First attempt used `19041/19042/19043` + `19120–19125`; the judge refused
before spawning anything because `19121` was taken (`refusing to use
busy/live ports: [19121]`). It was retried on the block above. No other agent's
process was touched. All other judges (`port-judge-p0.py`,
`port-judge-config.py`, `port-audit`) bind no TCP port; the config judge only
runs `config --json` / `--dump-config` subprocesses.

## P0 results against the current oracle

| Contract | Judge / oracle | Rust side | Result | Report | Log |
|---|---|---|---|---|---|
| **GW-CHAT-RELAY** (gateway/chat) | `scripts/port-judge.py` copied to scratch; live binary `ab75…` with isolated `LOCALAPPDATA` on 19046 | `arouter.exe` md5 `66f0a54b8922793e0db7007a342dada6` (debug, built 03:58) | **PASS 9/9**, 0 errors | `port/reports/gateway-chat-20261212-035930.json` | `D:/OMP_TMP/2026-12-12_035537-repin/logs/gateway-chat-run2.log`; per-process logs `…/judge-root/port-judge-lihublas/logs/` (`ai-router.log`, `arouter.log`, `mock*.log`) |
| **GATE-OPENCODE-429-REDRAW** (gate contracts) | `scripts/port-judge-p0.py --case gate --mutations`; oracle = Go **source tests** in `D:/src/ai-router` at HEAD `ee51a1d` + diff `dda163e…` (this case does not execute the pinned binary) | `cargo test -p rr-gateway --test pool_gate_loop` | **pass**: oracle exit 0, rust exit 0, mutation `restore-synthetic-503` caught (exit 101) | `port/reports/GATE-OPENCODE-429-REDRAW.json` | `D:/OMP_TMP/2026-12-12_035537-repin/logs/p0-gate-mutations-run.log` |
| **POOL-LEASE-REDRAW** (pool contracts) | `scripts/port-judge-p0.py --case pool --mutations`; oracle = Go source tests in `D:/С_PROJECTS/warp-router/.worktrees/impl` @ `9f50761` + `inproc.go` diff (binary md5 is recorded but not exercised by this case) | `cargo test -p rr-pool v1_ -- --test-threads=1` | **pass**: oracle exit 0, rust exit 0, mutation `static-guard-off` caught (exit 101) | `port/reports/POOL-LEASE-REDRAW.json` | `D:/OMP_TMP/2026-12-12_035537-repin/logs/p0-pool-mutations-run.log` |
| **CONFIG-COMPAT** (config parity) | `scripts/port-judge-config.py`; live oracle `ab75…` via `config --json`, plus synthetic/negative controls | `arouter.exe` `66f0a54b…`, `wrouter.exe` `c71f5b240a455707cc8a6a3b8b5d9a14` via `--dump-config` | **PASS 371/371** | `port/reports/CONFIG-COMPAT.json` | `D:/OMP_TMP/2026-12-12_035537-repin/logs/config-judge-run.log` |
| **G0 port-audit** (contract map) | `cargo run -p port-audit` | — | **OK, 4 contracts** | (no JSON report by design) | `D:/OMP_TMP/2026-12-12_035537-repin/logs/port-audit-run.log` |

GW-CHAT cases: `chat-auth-401`, `chat-nonstream`, `chat-stream`, `chat-429`,
`chat-400`, `chat-500`, `chat-403-shape`, `chat-unknown-model`,
`chat-tool-split`. The last one is the judge's declared **allowed** divergence:
Go refuses a split tool name (`read` + `_file`), Rust reassembles `read_file`
and keeps `{"path":"D:/x"}`. It is marked `PASS (better)` in the report, not a
hidden pass.

Mutation runs are the judges' own red-proof patches. They were applied to the
two case files and restored in `finally` with a sha256 check; `git status`
after the runs shows no leftover edit from this task.

## Live-port proof

| Snapshot (UTC) | `127.0.0.1:9001` | `127.0.0.1:8787` |
|---|---|---|
| Before — 2026-12-12T01:57:09Z (`…/logs/live-ports-before.txt`) | LISTENING **PID 30888** | not listening |
| Mid-run — 2026-12-12T02:03:27Z (`…/logs/live-ports-after.txt`) | **no listener** (process 30888 still alive and responding) | not listening |
| Final — 2026-12-12T02:04:56Z (`…/logs/live-ports-after-final.txt`) | LISTENING **PID 30888** (same PID) | not listening |

After the final judge run no process listens on any of the judge ports
`19044–19046` / `19130–19135`. The gateway judge's guard would have refused
`9001`/`8787` had they been requested; the judge ran on `19044–19046` only.
The mid-run disappearance happened without any listener from this task: the
same PID 30888 owned 9001 before and after and no test process ever bound it.
A post-run 65 s sample with no judge running
(`…/logs/live-9001-flap-sample.txt`, 02:07:43–02:08:45Z) shows the live
listener itself flapping: `none` at nine samples and **PID 30888** at three
samples (02:08:21, 02:08:27, 02:08:38) — never a foreign PID. This is live
process behavior, outside the test path.
A separate LoadGate test instance (PID 15264, `--config
D:/OMP_TMP/2026-12-12_033406-loadgate/go/config.yaml serve --cli
--no-autostart`) started at 04:03:08 local; it is not part of this task and
did not own 9001.

## Concurrency / side effects

- While the judges ran, other owners edited `crates/gateway/src/router.rs`
  (mtime 04:02:21 local, after the GW-CHAT and GATE reports were produced) and
  several other files (`crates/gate/…`, `crates/gateway/src/pool_client.rs`,
  `crates/ui/…`, `docs/RUNBOOK.md`, `scripts/start-rust-stack.ps1`, etc.).
  Results above are time-stamped to the code/binary each judge actually ran.
- No lasting edits were made by this task to `crates/**`, `scripts/**`,
  `docs/**`, `port/CUTOVER.md` or `port/contracts/**`. Builds went to
  `D:/OMP_TMP/rr-target-main`; judge scratch stayed under
  `D:/OMP_TMP/2026-12-12_035537-repin`.
- Old reports preserved under `port/reports/historical-88ad/`
  (`GATE-OPENCODE-429-REDRAW.json`, `POOL-LEASE-REDRAW.json`, the five
  `gateway-chat-*.json` runs with oracle `88ad8833…`). `CONFIG-COMPAT.json` is
  a fixed filename and was overwritten by the new PASS; the prior run was
  PASS 371/371 at 2026-12-12T01:18:44Z with oracle `88ad8833…`.

## Reproduction commands

```bash
export RUSTUP_HOME=D:/Rust/rustup CARGO_HOME=D:/Rust/cargo
export CARGO_TARGET_DIR=D:/OMP_TMP/rr-target-main
cd D:/С_PROJECTS/rust-router
# G0
D:/Rust/cargo/bin/cargo.exe run -q -p port-audit
# G1 gateway/chat (scratch copy with ports 19044/19045/19046/19130-19135)
RR_JUDGE_ROOT=D:/OMP_TMP/2026-12-12_035537-repin/judge-root \
  python D:/OMP_TMP/2026-12-12_035537-repin/port-judge-repin.py \
  --arouter D:/OMP_TMP/rr-target-main/debug/arouter.exe \
  --mockup D:/OMP_TMP/rr-target-main/debug/mockup.exe \
  --go-router C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe --keep
# G1 gate / pool / config
python scripts/port-judge-p0.py --case gate --target-dir D:/OMP_TMP/rr-target-main --mutations
python scripts/port-judge-p0.py --case pool --target-dir D:/OMP_TMP/rr-target-main --mutations
python scripts/port-judge-config.py \
  --go-router C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe \
  --arouter D:/OMP_TMP/rr-target-main/debug/arouter.exe \
  --wrouter D:/OMP_TMP/rr-target-main/debug/wrouter.exe --keep
```
