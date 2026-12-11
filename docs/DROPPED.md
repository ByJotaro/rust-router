# DROPPED - intentional drops and deferred work

Status: 2026-12-11.

No completed component has intentionally dropped a user-visible behaviour yet.
This file is the evidence log required by `docs/PLAN.md`; when a component
does remove a Go behaviour, record the Go evidence and the replacement here.

## Intentional implementation replacements (not functional drops)

| Area | Go implementation | Rust replacement | Evidence |
|---|---|---|---|
| Panel shell | Wails/WebView GUI | Native egui process, no WebView; panel is an HTTP/SSE client | `bins/panel/src/main.rs:1-5`, `README.md` |
| Pool control surface | Go daemon plus Go handlers | Rust `wrouter` with the same v1/v2 wire contract and explicit structured errors | `crates/pool/src/api.rs`, `docs/CONTRACTS.md` |
| Gateway UI surface | Broad Go admin/UI endpoints | Snapshot + SSE + action envelope frozen for the new panel; missing features are named in the snapshot `unavailable` list | `crates/gateway/src/ui_api.rs:1-6`, `crates/gateway/src/ui_api.rs:771` |

These are architecture choices. They do not remove a capability without a
tracked replacement; the parity status is in `README.md`.

## Deferred (implemented as explicit stubs or honest empties)

These are real Go capabilities that the current Rust tree does not implement.
They are **not** listed as dropped because the stubs are deliberate and the
ports are still planned.

| Area | Current Rust state | Evidence |
|---|---|---|
| Live WARP/mihomo dataplane | `wrouter` has `mock` and `static` drivers only; no WARP child/account driver | `bins/wrouter/src/main.rs:1-5`, `crates/pool/src/driver.rs` |
| Account registry / registration / rotation | `/api/v1/accounts*` returns an honest empty registry, and registration/activation/rotation return explicit failures | `crates/pool/src/api.rs:350-451` |
| Endpoint scanner | `/api/v1/servers/scan*` creates an explicit failed/queued-unavailable job; no scanner exists | `crates/pool/src/api.rs:471-516` |
| Proxy front auth parity | Optional loopback HTTP/SOCKS fronts exist, but the current front accepts unauthenticated clients; Go's token/Basic proxy-auth mode is not parity yet | `crates/pool/src/front.rs` (`serve_socks` no-auth greeting), `bins/wrouter/src/config.rs` proxy section |
| Account-aware pool supervision | The manager and v2 lease/event layer exist; child account processes and respawn/redraw supervision are not ported | `crates/pool/src/manager.rs`, `crates/pool/src/driver.rs` |
| arouter SQLite persistence | `StoreLedger` and the SQLite schema/importer exist, but `bins/arouter` still opens `JsonlLedger` | `bins/arouter/src/main.rs:18`, `bins/arouter/src/main.rs:166-168`, `crates/gateway/src/store_ledger.rs` |
| arouter pool acquire integration | `PoolClient` exists, but the gateway snapshot reports the rr-pool backend as not wired and pool actions return an explicit failure | `crates/gateway/src/ui_api.rs:771-790`, `crates/gateway/src/pool_client.rs` |
| arouter book reload | No reloadable book store; action returns `book unavailable` | `crates/gateway/src/ui_api.rs:773`, `crates/gateway/src/ui_api.rs:790` |
| arouter per-key quota/accounting/cost | Snapshot reports these as unavailable; `set_key_quota` is not enforced | `crates/gateway/src/ui_api.rs:774-776`, `crates/gateway/src/ui_api.rs:795` |
| `/v1/responses` gateway route | The `rr-responses` library exists, but the arouter HTTP surface is still chat completions/models only | `bins/arouter/src/main.rs` route registration, `crates/responses/` |
| Go admin/UI breadth | The frozen panel surface is snapshot/events/actions; individual Go admin endpoints are not all represented | `crates/gateway/src/ui_api.rs`, `docs/CONTRACTS.md` |
| Panel tray/autostart and full edit surfaces | The egui shell, demo/headless/live snapshot client exists; tray/autostart and daemon-backed editing are pending | `bins/panel/src/main.rs`, `crates/ui/src/app.rs` |
| Live migration | No production cutover is executable; `wrouter` cannot replace the live WARP daemon yet | `docs/RUNBOOK.md` section 7 |

## Rules for updating this file

1. Add a row only when code or a test proves the behaviour is absent.
2. Cite the Go source or Go endpoint evidence, and the Rust stub/replacement.
3. Separate "dropped" (no replacement planned) from "deferred" (planned).
4. Remove a row when the capability lands; do not keep a stale drop claim.
5. Never use this file to excuse a silent stub. A deferred feature must fail
   visibly or return an honest empty result.
