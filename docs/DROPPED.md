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
| MASQUE / mihomo dataplane | `wrouter` carries WARP lanes in-process; MASQUE and mihomo-backed paths are not ported | `crates/warp/`, `bins/wrouter/src/warp_driver.rs`, `README.md` |
| arouter book reload | No reloadable book store; action returns `book unavailable` | `crates/gateway/src/ui_api.rs:1388` |
| arouter per-key cost budget | Token/request quotas are persisted and enforced; `budget_cents` is accepted but not enforced | `crates/control/src/quota.rs`, `crates/gateway/src/ui_api.rs` quota action |
| Go admin/UI breadth | The frozen panel surface is snapshot/events/actions; individual Go admin endpoints are not all represented | `crates/gateway/src/ui_api.rs`, `docs/CONTRACTS.md` |
| Panel tray/autostart and full edit surfaces | The egui shell, demo/headless/live snapshot client exists; provider edit/delete and key create/quota/revoke are wired, tray/autostart and reasoning/key-rotation editors are pending | `bins/panel/src/main.rs`, `crates/ui/src/app.rs` |
| Live migration | No production cutover is executable; `wrouter` cannot replace the live WARP daemon yet | `docs/RUNBOOK.md` section 7 |

## Rules for updating this file

1. Add a row only when code or a test proves the behaviour is absent.
2. Cite the Go source or Go endpoint evidence, and the Rust stub/replacement.
3. Separate "dropped" (no replacement planned) from "deferred" (planned).
4. Remove a row when the capability lands; do not keep a stale drop claim.
5. Never use this file to excuse a silent stub. A deferred feature must fail
   visibly or return an honest empty result.
