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
| arouter book reload | No file-backed live book; `/admin/reload-book` answers `{"reloaded":false,"lanes":null}` and points at wrouter redraw; panel action returns `book unavailable` | `crates/gateway/src/server.rs` (`admin_reload_book`), `crates/gateway/src/ui_api.rs:1553-1555` |
| Go admin/UI breadth | `/admin/pool`, `/admin/pool/rotate`, `/admin/reload-book` and `/admin/bypass*` (honest 501) exist; the frozen Go UI route table is not implemented — only snapshot/events/actions | `crates/gateway/src/server.rs`, `crates/gateway/src/ui_api.rs:813-817`, `docs/CONTRACTS.md` |
| Panel provider-key and config editing | Provider detail edits base URL/models/transport/proxy; key create/quota/revoke and tray/autostart exist. Add-provider, add/enable/default/proxy provider keys, model sync, combos/usage, and the core config editor are pending | `crates/ui/src/app.rs`, `crates/gateway/src/ui_api.rs` |
| Gateway routing policy | Aliases/fallbacks/breaker/lockout are being ported; until the routing agent's change lands, only explicit pins, wildcards and whole-id precedence resolve | `crates/gateway/src/router.rs` |
| Request-log telemetry detail | Rust records attempts, proxy and status; `waited_ms` is 0, `retry_ms` is total turn time, and account/lane/group64 fields are empty | `crates/gateway/src/store_ledger.rs` |
| Live migration | Windows cutover/rollback scripts exist (`-StopLegacy -TakeOver`), but there is no rehearsal artifact; the Linux launcher does not neutralize systemd/guards and is not a supported cutover path | `scripts/start-rust-stack.ps1`, `scripts/start-rust-stack.sh`, `scripts/rollback-go-stack.ps1` |

## Rules for updating this file

1. Add a row only when code or a test proves the behaviour is absent.
2. Cite the Go source or Go endpoint evidence, and the Rust stub/replacement.
3. Separate "dropped" (no replacement planned) from "deferred" (planned).
4. Remove a row when the capability lands; do not keep a stale drop claim.
5. Never use this file to excuse a silent stub. A deferred feature must fail
   visibly or return an honest empty result.
