# Rollback rehearsal - Rust stack to Go oracle and back

Date: 2026-12-12 09:08 Europe/Chisinau.
Host: Windows 10.0.28000, loopback only.
Script: `scripts/rollback-rehearsal.ps1`.
Verdict: **PASS - 13/13 checks**, including the actual stop-Rust / start-Go
rollback on the same gateway port and the reverse roll-forward.

This is the executable artifact required by `docs/PLAN.md` section 4
("Shadow and rollback are documented and rehearsed") and by the "Live
migration" row of `docs/DROPPED.md`.

## Scope and isolation

- All listeners were loopback ports from the documented test block:
  gateway `28051`, UI `28052`, pool `28053`, mock upstream `28054`, Go probe
  `28055`, lane proxies `28070-28071` (`28000-28099` is the test lane block).
- The live block was never bound, configured or stopped: `9001`, `8787`,
  `9002`, `1080`, `8118`, `8750-8769`, `8250-8269`, `17890`.
- No live config or data root was read. The Rust configs are copies of
  `examples/wrouter.yaml` and `examples/arouter.yaml` with only the test ports
  changed. The Go configs are generated from the checked-in
  `D:/src/ai-router/config.example.yaml`; the provider block is replaced with
  the mock provider and the port/token fields are overridden.
- Evidence directory from the recorded run:
  `D:/OMP_TMP/rr-rollback-rehearsal-20261212-090836/` (configs, logs, request
  and response bodies, `results.json`, `summary.md`, live snapshots).

## Binaries (MD5)

| Binary | MD5 | Notes |
|---|---|---|
| `dist/wrouter.exe` | `481434b3da2c13fd4306d06ebcf7d7dd` | Rust pool daemon, mock driver |
| `dist/arouter.exe` | `58f93e688726fcd02b28ac420a658d5d` | Rust gateway |
| `dist/mockup.exe` | `06c0d5dfd2e9aeda24087cf8c63a4fe5` | standalone mock upstream |
| `D:/src/ai-router/ai-router.exe` | `590aae21becba40e5b1307688b4b370c` | Go oracle (`serve --cli --no-autostart`) |

The Go oracle is the source-tree build, not the installed live binary. It was
given an isolated `LOCALAPPDATA`, `STORAGE_ENCRYPTION_KEY=none` and its own
session DB under the scratch root.

## Exact command

```powershell
cd D:/С_PROJECTS/rust-router
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-rehearsal.ps1
```

Useful switches: `-KeepProcesses` leaves the started test processes for
inspection; `-RustDir DIR` selects another release directory; `-DataRoot DIR`
selects another scratch root.

## Observed sequence and output

The full stdout table is retained in `summary.md`. The decisive lines:

```text
rollback rehearsal: rust=D:\С_PROJECTS\rust-router\dist go=D:/src/ai-router/ai-router.exe ports=28051,28052,28053,28054,28055,28070,28071
[PASS] rust pool health :: 200 with up=2 :: status=200 body={"enabled":true,"total":2,"up":2,"healthy":true,"rotation":"sticky_destination","rotation_ttl_s":600}
[PASS] rust gateway chat :: 200 mock ok :: status=200 body={"id":"chatcmpl-mock",...,"content":"mock ok",...}
[PASS] Go oracle direct chat beside Rust :: 200 mock ok :: status=200 body={"id":"chatcmpl-mock",...,"content":"mock ok",...}
[PASS] Go oracle chat via Rust mock pool (v2) :: 200 mock ok :: status=200 body={"id":"chatcmpl-mock",...,"content":"mock ok",...}
[PASS] Go pool request used a Rust lane :: lane proxy logged POST /v1/chat/completions 200 :: lane_rows=True
rollback: stopping Rust arouter and wrouter
[PASS] stop Rust releases gateway and pool ports :: both ports free :: gateway_free=True pool_free=True
[PASS] rollback: Go serves the same gateway port :: 200 mock ok :: status=200 body={"id":"chatcmpl-mock",...,"content":"mock ok",...}
[PASS] rollback: Rust pool listener is gone :: pool port free while Go serves :: pool_free=True
roll forward: stopping Go and restarting Rust
[PASS] roll forward: Rust serves again :: 200 mock ok :: status=200 body={"id":"chatcmpl-mock",...,"content":"mock ok",...}
[PASS] rehearsal ports released :: all test ports free :: busy=
[PASS] live daemon processes unchanged :: same installed ai-router/warp-router PIDs :: before=... after=... (same set)
[PASS] live listener observation :: recorded; listeners may flap while the daemons persist :: before=8787:,9001: after=8787:,9001:30888,9001:30888
[PASS] no owner of a live listener :: test PIDs never appear as :8787/:9001 listener owners :: owned=28440,16408,28348 overlap=0

rehearsal result: 13 passed, 0 failed
evidence: D:\OMP_TMP\rr-rollback-rehearsal-20261212-090836\logs
```

The `live listener observation` line is the documented `:9001` flap: no
listening row at the start, one at the end, while every installed
`ai-router.exe`/`warp-router.exe` PID (including the pool workers) was
identical before and after. The guard compares process identity, not listener
presence, precisely because a listener gap must not be mistaken for a safe
port.

## Check table

| # | Case | Result |
|---|---|---|
| 1 | Rust pool health (v1, up=2) | PASS |
| 2 | Rust gateway chat through standalone mock | PASS |
| 3 | Go oracle direct chat beside Rust | PASS |
| 4 | Go oracle chat through Rust mock pool (v2) | PASS |
| 5 | Lane proxy log proves the Go pool path | PASS |
| 6 | Stop Rust releases gateway + pool ports | PASS |
| 7 | Go serves the same gateway port after rollback | PASS |
| 8 | Rust pool listener gone while Go serves | PASS |
| 9 | Rust serves again after roll-forward | PASS |
| 10 | All rehearsal ports released | PASS |
| 11 | Installed live daemon processes unchanged | PASS |
| 12 | Live listener observation recorded | PASS |
| 13 | No rehearsal PID owns a live listener | PASS |

## Honest limitations

- The rehearsal proves the gateway and pool API rollback on copied configs. It
  does **not** prove a live provider/key cutover: the mock provider returns a
  fixed response and bills nothing.
- The Go **warp-router** daemon was not started. It has no mock/no-network
  mode: `service.Start()` calls `startAutoScan()`
  (`D:/С_PROJECTS/warp-router/.worktrees/impl/internal/service/service.go`,
  `func (s *Service) Start`, `s.startAutoScan()`), so even a copied config
  would scan Cloudflare endpoints and create real WARP state. The pool
  compatibility half is covered by the Go arouter v2 client path in checks 4-5
  and by `port/reports/GO-INTEROP.md` (38/38).
- The Go daemon in this rehearsal is the source-tree binary
  (`590aae21...`), not the pinned live build (`ab75b80e...`). The interop gate
  covers the pinned live build against the same Rust pool.
- The Windows start/rollback scripts (`start-rust-stack.ps1`,
  `rollback-go-stack.ps1`) are separate from this rehearsal: they own the live
  block and were not executed here. The Linux equivalents are
  `scripts/start-rust-stack.sh` and `scripts/rollback-go-stack.sh`; see
  `docs/RUNBOOK.md` section 7.0.
