# Async SQLite ledger - 100-connection load gate

Date: 2026-12-12. Scratch: `D:/OMP_TMP/2026-12-12_ledger-async`.
LoadGate protocol/configs/scripts reused from `D:/OMP_TMP/2026-12-12_033406-loadgate/`.

## Verdict

**PASS.** Moving the request journal and gateway events off the request
thread restores the fair gate: Rust p95 is below the current Go baseline on
both orderings, every request returns 200, and the first virtual-key burst is
fully admitted.

| Pair | Rust p50 | Rust p95 | Rust p99 | Go p50 | Go p95 | Go p99 | Rust/Go p95 | RPS Rust / Go |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A (fresh Rust, then fresh Go) | 21.11 | **33.31** | 35.53 | 22.14 | **34.30** | 36.79 | **0.971** | 2223.5 / 2228.7 |
| B (second fresh Rust, then fresh Go) | 21.26 | **37.70** | 42.56 | 28.63 | **38.39** | 41.87 | **0.982** | 1987.1 / 1993.9 |

Both pairs: 200/200 responses, status `200`, 0 connection errors per stack.
The gate is `Rust p95 <= 1.10 x Go p95`; both pairs pass (Rust is 1.9-2.9%
faster in p95). The absolute numbers move with machine load from peer agents,
which is why two fresh pairs are reported: an earlier pairing of the same
logic before the final boxing-only clippy fix measured Rust 26.21/27.93 ms
vs Go 28.04/30.33 ms (ratios 0.935/0.921).

Virtual-key first 100-request burst on a fresh Rust process:
**100/100 HTTP 200**, p50 63.24 ms, p95 145.70 ms, no `database is locked`
and no 429.

Before (committed report `GATEWAY-LOAD-20261212.md`): Rust p95 73.98/76.11 ms,
Go p95 40.60/40.19 ms, ratio 1.82/1.89 = FAIL; `--ledger none` control 36.27 ms.
After: the same default SQLite ledger is at 33.31/37.70 ms vs Go 34.30/38.39 ms.

Binary identities for this run:

- Rust `D:/OMP_TMP/rr-target-main/release/arouter.exe`, md5 `cabadd310b5b944abfa76adc4ffad870`.
- Mock `D:/OMP_TMP/rr-target-main/release/mockup.exe`, md5 `c6c10e4947873d22da7829e2869332ee`.
- Go baseline `C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe`, md5 `ab75b80e12ed5fb051f5084633d3906c`.

## Root cause

The Rust gateway performed two SQLite writes per turn on the request thread
plus one event insert per log line:

- `Gateway::log` -> `StoreLedger::event` -> `Store::insert_event`.
- `Ledger::usage` -> `StoreLedger::write` -> `Store::record_request`
  (one transaction touching `requests` and the `usage` rollup).

100 concurrent turns serialized on the single `Mutex<Store>`, which produced
the 73.98-76.11 ms tails. Go queues the same accounting to its `recWorker`.
The virtual-key `database is locked` 429s were the same SQLite family but a
different mechanism: `SqliteControlStore` opened write transactions as
`DEFERRED`, read first and only then upgraded to a write. Once the ledger
connection commits in between, SQLite refuses the upgrade with
`SQLITE_BUSY_SNAPSHOT`, which the 5 s busy timeout cannot rescue; the gateway
turned that into a 429. The first burst lost 15/100 requests that way.

## Change

`crates/gateway/src/store_ledger.rs`

- One bounded channel (`QUEUE_CAP = 16_384`) and one `arouter-ledger` writer
  thread that owns its own SQLite connection (panel reads keep the original
  connection, so a journal commit never blocks a panel read).
- `event()` and completed `NewRequest` records are enqueued; the request
  thread never touches SQLite and never holds the store mutex.
- The writer drains up to 256 operations per wake-up and applies them in queue
  order, preserving the journal's completion order and record shape.
- Overflow policy: a full queue blocks the producer (explicit backpressure),
  it never drops; if the writer channel is gone the operation is applied
  inline so accounting is not silently lost. Write failures are logged.
- `StoreLedger::flush()` queues a rendezvous ack and waits for every earlier
  operation; `Drop` closes the channel, drains the queue and joins the
  writer. `bins/arouter/src/main.rs` selects on `ctrl_c`, calls `flush()`,
  then exits.
- In-memory ledgers keep the synchronous path: a second `:memory:` connection
  would be a different database (documented in `open_in_memory`).

`crates/store/src/control_store.rs`

- All write transactions (`key_put`, `quota_reserve`, `quota_prune`,
  `idem_put`, `settle`) now use `BEGIN IMMEDIATE`. Contention waits on the
  existing 5 s busy timeout instead of failing with `SQLITE_BUSY_SNAPSHOT`.
  Read-only `quota_snapshot` stays deferred. Quota admission/settlement
  remains synchronous by design: the decision must happen before the upstream
  call and the spend counter must be charged before the turn is reported done.
  With IMMEDIATE + busy timeout those writes serialize instead of failing, and
  the first virtual-key burst is 100/100.

`crates/gateway/src/ui_api.rs` and `crates/gateway/tests/pool_gate_loop.rs`

- Test-only read-after-write barriers (`store.flush()`) where tests seed the
  async ledger and immediately assert on totals/rows.
- New tests: `virtual_key_first_100_burst_is_fully_admitted` and
  `flushed_totals_feed_gateway_stats_and_snapshot`.

New ledger tests (`store_ledger::tests`):

- `concurrent_turns_do_not_wait_for_the_sqlite_writer`: a second connection
  holds `BEGIN IMMEDIATE`; 100 concurrent turns enqueue in under 2 s; after
  releasing the lock and flushing, 100 rows and 700/300 tokens are present.
- `flush_persists_every_turn_and_event_in_order`: 25 events + 25 turns, all
  rows/events/totals after `flush()`, newest-first order preserved.
- `drop_drains_the_queue_on_shutdown`: 40 turns with no explicit flush; Drop
  drains and the reopened database has all 40 rows and the usage rollup.

No record loss in the gate itself: after the final pair the Rust databases
contain 400 requests (100 virtual-key burst + 100 warm-up + 200 measured) and
300 requests respectively, usage requests/tokens match the row sums
(2800/800 and 2100/600), 800/600 gateway events, 0 error rows.

## Exact commands

Build environment (toolchain used by the port gates):

```powershell
$env:CARGO_HOME="D:/Rust/cargo"; $env:RUSTUP_HOME="D:/Rust/rustup"
$env:COMPILER_PATH="C:/msys64/ucrt64/lib/gcc/x86_64-w64-mingw32/15.2.0"
$env:CARGO_TARGET_DIR="D:/OMP_TMP/rr-target-main"
D:/Rust/cargo/bin/cargo.exe build --release -p arouter -p mockup
```

Tests and gates:

```text
cargo test -p rr-gateway -p arouter -- --test-threads=1 --skip deepai::tests::exchange_reads_key_and_username
cargo clippy -p rr-gateway -p arouter --all-targets -- -D warnings
cargo fmt --all -- --check
```

- Clippy: exit 0, `Finished dev profile ...`, no warnings.
- Fmt: exit 0.
- Tests (rr-gateway lib, final source state): **143 passed, 0 failed, 1
  filtered** (`deepai::tests::exchange_reads_key_and_username`), 13.66 s.
  That run includes the ledger tests, the UI totals test, and
  `router::tests::provider_timeout_aborts_a_slow_non_stream_request`.
- `deepai::tests::exchange_reads_key_and_username` is a pre-existing baseline
  failure at HEAD `98c360b` (unchanged file); its loopback server does a single
  `read(4096)` and asserts the body arrived with the head, then panics with
  `assertion failed: request.contains("\"code\":\"one-time\"")` at
  `crates/gateway/src/deepai.rs:335`, followed by the client seeing
  `WSAECONNRESET`. It fails when run alone and does not touch the ledger or
  control plane. Per Main it is documented as a baseline flake and skipped
  only in the final command. The router timeout test is not skipped.
- Full two-crate suite (same command, after the peer changes landed):
  **green**. `rr-gateway` lib 143 passed / 0 failed / 1 filtered;
  `pool_gate_loop` 11/11 including `virtual_key_first_100_burst_is_fully_admitted`;
  `pool_v2`, `provider_admin`, `ui_events` and the remaining integration
  binaries green; doctests 0 failed. One earlier invocation collided with a
  concurrent `cargo` rebuild of `D:/OMP_TMP/rr-target-main` and failed at the
  doctest step with `E0463` while dependency rlibs were being replaced; the
  clean rerun above is authoritative.

Load run (all loopback reserved ports, no live ports/processes):

```text
MOCKUP_ADDR=127.0.0.1:19102 mockup.exe
arouter.exe --config D:/OMP_TMP/2026-12-12_ledger-async/rust.yaml \
  --data-root D:/OMP_TMP/2026-12-12_ledger-async/rust-data \
  --listen 127.0.0.1:19041 --ui-listen 127.0.0.1:19042 --ui-token test-only-ui-token
LOCALAPPDATA=D:/OMP_TMP/2026-12-12_ledger-async/go-appdata \
  AI_ROUTER_NO_AUTOSTART=1 ai-router.exe --config D:/OMP_TMP/2026-12-12_ledger-async/go.yaml \
  serve --cli --no-autostart
python load_ka.py --port 19041 --key test-only-admin-token --label rust-a \
  --waves 2 --warmup 1 --out rust-a.json
python load_ka.py --port 19051 --key <go-admin-token> --label go-a \
  --waves 2 --warmup 1 --out go-a.json
```

Protocol: 100 persistent HTTP/1.1 connections, one discarded 100-request
warm-up wave, two measured waves of 100; latency from synchronized release to
full body read; identical body
`{"model":"mock-text","messages":[{"role":"user","content":"load"}],"stream":false,"max_tokens":8}`,
unique `X-Request-Id` per request, same external mock upstream on
`127.0.0.1:19102` for both stacks. Rust config is the LoadGate config with
`mock: false` and the provider pointed at that mock; Go config is the LoadGate
config with only the port/base URL changed. Virtual-key burst uses
`--waves 1 --warmup 0 --key sk-test-demo` on a freshly started Rust process.

Raw evidence: `D:/OMP_TMP/2026-12-12_ledger-async/{vk-burst,rust-a,go-a,rust-b,go-b}.json`,
`summary.json`, process logs, and the `rust-data*/arouter.db` databases.
