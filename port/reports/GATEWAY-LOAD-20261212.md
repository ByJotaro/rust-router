# Gateway load gate - 100 concurrent, Rust arouter vs current Go ai-router

Date: 2026-12-12 (session scratch `D:/OMP_TMP/2026-12-12_033406-loadgate`).

## Verdict

**FAIL** on the plan gate (`docs/PLAN.md` Phase 3: Rust p95 within 10% of Go).

| Configuration | Rust p95 | Go p95 | ratio | gate |
|---|---:|---:|---:|---|
| Fair upstream, default SQLite ledger (primary, run A) | 73.98 ms | 40.60 ms | **1.822** | FAIL |
| Same, reverse order (run B) | 76.11 ms | 40.19 ms | **1.894** | FAIL |
| Literal embedded mock (step 1 as specified) | 81.23 ms | 41.24 ms | **1.970** | FAIL |
| Control: Rust `--ledger none`, same external mock | 36.27 ms | 40.19-40.60 ms | **0.89-0.90** | PASS |

All measured requests returned 200: 200/200 per stack per run, 0 connection errors.
The Rust data plane is competitive; the default SQLite ledger is the blocker.

## Binary identities

- Rust: `D:/OMP_TMP/rr-target-main/release/arouter.exe`, md5 `564dbbf538685b2816fd8d3441bd3735`, build 2026-12-12 03:23.
- Go baseline: `C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe`, md5 `ab75b80e12ed5fb051f5084633d3906c` (current live binary; `port/UPSTREAM.lock` was repinned to this md5 during the run). The stale `88ad8833...` oracle is historical. The live rotation is reported by the user at ~5B tokens/day sustained.
- Mock: `D:/OMP_TMP/rr-target-main/release/mockup.exe`, md5 `06c0d5dfd2e9aeda24087cf8c63a4fe5`.
- Repo HEAD at task start: `66e6bf1`; a formatting-only commit `3c6fc44` appeared while the run was in progress. The measured Rust binary predates both.

## Protocol

- 100 persistent HTTP/1.1 connections per stack, one discarded warm-up wave of 100, then two measured waves of 100 = 200 measured requests per stack.
- Every thread is released by a barrier; latency is measured from release to full body read. RPS is 200 / (synchronized wave time).
- Body, identical for both stacks:
  `{"model":"mock-text","messages":[{"role":"user","content":"load"}],"stream":false,"max_tokens":8}`
- Auth: admin bearer on both (`test-only-admin-token` for Rust, the configured admin token for Go), which bypasses virtual-key quota stores equally.
- Unique `X-Request-Id` per request (prevents Rust idempotent replay and makes both serve real work).
- Both test processes and the Python client were set to High priority; the machine was otherwise heavily loaded by peer agents/user apps (CPU 75-93% observed), so the reverse-order run is included.
- Same mock upstream at `http://127.0.0.1:19100/v1` for both. For the fair run the mock was a separate `mockup.exe` process and the Rust config used `mock: false`; for the literal run the Rust embedded mock (`mock: true`) served both stacks.
- Rust config: copy of `examples/arouter.yaml` with `data_root` under scratch and `control.idempotency` removed to match the current live Go baseline (`idempotency.enabled: false`). Admin auth was used; the virtual-key path was not part of the gate.
- Go config: minimal provider table pointing at `http://127.0.0.1:19100/v1`, `models: [mock-text]`, `transport: direct`, idempotency off, hub `register: false`, hub `addr: 127.0.0.1:19012`, isolated `LOCALAPPDATA=<scratch>/go/appdata-live3`.
- Startup:
  - Rust: `arouter.exe --config <scratch>/rust/arouter.yaml --data-root <scratch>/rust/data6 --listen 127.0.0.1:19001 --ui-listen 127.0.0.1:19002 --ui-token test-only-ui-token`
  - Go: `ai-router.exe --config <scratch>/go/config.yaml serve --cli --no-autostart` with `LOCALAPPDATA=<scratch>/go/appdata-live3` and `AI_ROUTER_NO_AUTOSTART=1`
  - Mock: `MOCKUP_ADDR=127.0.0.1:19100 mockup.exe` (fair run)
- Load:
  `python load_ka.py --port 19001 --key test-only-admin-token --label rust-final --waves 2 --warmup 1 --out ...`
  `python load_ka.py --port 19011 --key <admin> --label go-final --waves 2 --warmup 1 --out ...`
- Raw scripts: `<scratch>/load_ka.py` (primary keep-alive protocol), `<scratch>/load.py` (fresh-connection variant). Raw JSON per run in the same folder.

## Percentile tables (pooled over 200 measured requests)

| Run | Stack | p50 | p95 | p99 | RPS | server p95* | 200s / errors |
|---|---|---:|---:|---:|---:|---:|---:|
| Fair, run A | Rust | 45.74 | 73.98 | 80.71 | 1139.9 | 45.05 | 200 / 0 |
| Fair, run A | Go | 27.18 | 40.60 | 44.14 | 1821.7 | 3.05 | 200 / 0 |
| Fair, run B (reverse) | Rust | 45.97 | 76.11 | 80.12 | 1132.2 | 48.05 | 200 / 0 |
| Fair, run B (reverse) | Go | 25.10 | 40.19 | 44.08 | 1886.9 | 1.00 | 200 / 0 |
| Literal embedded mock | Rust | 50.16 | 81.23 | 87.03 | 1051.8 | 58.15 | 200 / 0 |
| Literal embedded mock | Go | 27.00 | 41.24 | 43.79 | 1863.8 | 1.00 | 200 / 0 |
| Control `--ledger none` | Rust | 23.19 | 36.27 | 39.31 | 2121.7 | 0.00 | 200 / 0 |

\* `X-AiRouter-Latency-Ms` as reported by each stack. Go's timer starts just before `router.Call`; Rust's includes its full upstream body read, so the server p95 is directional evidence, not the gate metric. The gate is client p95.

Per-wave p95 (ms):

| Run | Rust wave 1 / wave 2 | Go wave 1 / wave 2 |
|---|---|---|
| Fair, run A | 69.59 / 78.08 | 39.36 / 41.70 |
| Fair, run B | 76.47 / 74.74 | 40.19 / 39.94 |
| Literal embedded | 76.06 / 85.60 | 40.74 / 41.25 |
| Control `--ledger none` | 34.19 / 37.52 | - |

## Root cause

The Rust gateway performs per-request SQLite writes synchronously on the hot path; the Go baseline queues the same accounting to a worker goroutine.

- `bins/arouter/src/main.rs:277-285` - default ledger kind is `sqlite`; `StoreLedger::open(<data-root>/arouter.db)`.
- `crates/gateway/src/server.rs:831` - before `router.call`, every non-stream turn calls `gw.log(LogLevel::Info, ...)`.
- `crates/gateway/src/ui_api.rs:2337-2359` - `Gateway::log` calls `store.event(NewEvent {...})` for every level when a store exists.
- `crates/gateway/src/store_ledger.rs:107-109` - `event()` calls `insert_event` synchronously.
- `crates/gateway/src/store_ledger.rs:364-367` - `usage()` calls `write()` -> `record_request` synchronously on a successful turn.
- Go contrast: `internal/gateway/gateway.go:72-90` `enqueueRecord` pushes to `recQ`; `recWorker` performs `InsertRequestLog`/`IncrDailyUsage` off the request path (`internal/gateway/gateway.go:1010-1020`).
- `--ledger none` (`bins/arouter/src/main.rs:306-310`) removes both sinks and restores parity: p95 36.27 vs Go 40.19-40.60, ratio 0.89-0.90, RPS 2122 vs 1822-1887.

Arithmetic consistent with the measurements: 100 concurrent turns serialized at ~0.3-0.4 ms per SQLite write add ~30-40 ms to the tail; the observed p95 delta is 33-37 ms and the server p95 difference is 42-58 ms vs 1-3 ms.

## Other observations

- Virtual-key path (initial burst, unique request ids, idempotency on): the first 100-request burst on Rust returned 15/100 `429 {"error":{"message":"account usage limit reached: control store: database is locked",...}}`; the second burst returned 100/100. The Go oracle returned 200/200. This is the same control-store contention family, on the quota-reserve path. Admin auth was used for the gate to isolate the data plane, and no unexpected errors remained in the measured runs.
- As-shipped `examples/arouter.yaml` has `control.idempotency_ttl_seconds: 60`, while the live Go config has `idempotency.enabled: false`. With idempotency on for Rust and off for Go, identical bodies replay on Rust but not Go; with unique ids and fresh connections Rust p95 was 284.73 ms vs Go 83.31 ms (ratio 3.42). That is a config-feature asymmetry, not the data-plane gate. For a feature-matched idempotency-on comparison, Go's own SQLite idempotency writes were slower than Rust's (Go p95 476.84 ms in one wave vs Rust 284.73 ms), so the default live Go baseline (off) is the right reference.
- The initial Go test process briefly used the default hub listener `127.0.0.1:9002`; it was detected, stopped, and all subsequent Go runs used `127.0.0.1:19012`. Live 9001 was never bound, configured, or stopped (PID 30888 still listening at the end). The ledger-none diagnostic used extra free test ports 19003/19004.
- A no-`--data-root` diagnostic briefly created `C:/Users/jotaro/tmp/.run/arouter`; that directory was removed when the process stopped.

## Cleanup

All test processes started here were stopped by PID: Rust `19001/19002`, Go `19011/19012`, mock `19100`, ledger-none diagnostic `19003/19004`. `netstat` confirms all seven test ports are free. The live `ai-router` on 9001 and its peers were not touched.

## Files

- New report: `port/reports/GATEWAY-LOAD-20261212.md` (this file).
- No repo code edits.
- Raw evidence and scripts: `D:/OMP_TMP/2026-12-12_033406-loadgate/` (JSON summaries, logs, configs, `load.py`, `load_ka.py`).
