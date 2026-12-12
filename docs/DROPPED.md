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
| Bypass live sweep | Go `POST /admin/bypass/run`, `/apply` and `/reset` execute the UA/kit-schema enumeration and adopt a winner | Rust wires the four `/admin/bypass*` routes to the bypass sweep subsystem (`bypass_sweep.rs`, peer-owned): redraw, ABA probe, verdict and adopt paths exist; this admin-surface work only audits the shared hook and does not pin the sweep's semantics | `crates/gateway/src/bypass.rs:1501-1582`, `crates/gateway/src/bypass_sweep.rs`, `crates/gateway/src/server.rs` (`admin_bypass_*`), `crates/gateway/tests/admin_surface.rs` |

These are architecture choices. They do not remove a capability without a
tracked replacement; the parity status is in `README.md`.

## Deferred (implemented as explicit stubs or honest empties)

These are real Go capabilities that the current Rust tree does not implement.
They are **not** listed as dropped because the stubs are deliberate and the
ports are still planned.

| Area | Current Rust state | Evidence |
|---|---|---|
| MASQUE / mihomo dataplane | `wrouter` carries WARP lanes in-process over direct UDP, SOCKS5 UDP ASSOCIATE or Shadowsocks UDP; MASQUE and mihomo-backed paths are not ported | `crates/warp/src/socks5udp.rs`, `crates/warp/src/ssudp.rs`, `bins/wrouter/src/warp_driver.rs`, `README.md` |
| Go admin/UI breadth | The Go admin diagnostics and the three pool routes are covered by authenticated `/admin/*` routes (inventory below). The remaining Go capabilities are the module SDK/action mux, DeepAI login, OpenCode config merge and proxy connect/disconnect, which answer structured 501s, and the individual Go Wails UI route table, which is not served: the panel contract remains snapshot/events/actions. | `crates/gateway/src/server.rs`, `crates/gateway/src/ui_api.rs:3258`, `crates/gateway/tests/admin_surface.rs`, inventory below |
| Provider `key_proxies` | The Go pool manager pins each key to its own egress proxy. Rust preserves the map on a config round-trip but does not consult it: the gated opencode lane leases one pooled egress per attempt, and direct providers carry one static `proxy`. The live config has no `key_proxies` entries. | `crates/gateway/src/router.rs` (`ProviderConfig::key_proxies`), `crates/gateway/src/pool_client.rs` (lease proxy) |
| Live migration | Windows cutover/rollback scripts exist (`-StopLegacy -TakeOver`), but there is no rehearsal artifact; the Linux launcher does not neutralize systemd/guards and is not a supported cutover path | `scripts/start-rust-stack.ps1`, `scripts/start-rust-stack.sh`, `scripts/rollback-go-stack.ps1` |

## Admin/UI surface inventory (2026-12-11)

Go exposes its admin capability through two different mechanisms: the HTTP
routes in `internal/gateway/gateway.go:134-141` and the Wails-bound methods in
`internal/gui`. The Rust replacement is deliberately HTTP-only: authenticated
`/admin/*` diagnostics on the gateway listener, `/api/v1/ui/snapshot|events|actions`
on the UI listener, and the wrouter pool API. This table is the truth behind
the "Go admin/UI breadth" row.

| Go surface | Go evidence | Rust state |
|---|---|---|
| `GET /v1/models` (admin token or a valid key may enumerate) | `internal/gateway/gateway.go:134,391` | Equivalent: `GET /v1/models` (`crates/gateway/src/server.rs`, `models`) |
| `GET /admin/pool` | `internal/gateway/gateway.go:135` | Equivalent: pool v1 status plus `recent_calls` (newest 40 completed journal rows, secret-redacted) |
| `POST /admin/pool/rotate` | `internal/gateway/gateway.go:136` | Equivalent for the single shared pool. `?provider=` is a structured 501: the Rust pool has no per-provider lanes and is not rotated |
| `POST /admin/reload-book` | `internal/gateway/gateway.go:137` | Equivalent live refresh of wrouter's pool state (v2 snapshot) without disturbing leases; `{"reloaded":true,"lanes":<up>}`. `reloaded:false,lanes:null` only when no live pool API exists. Go's file book does not exist |
| `GET/POST /admin/bypass`, `/run`, `/apply`, `/reset` | `internal/gateway/gateway.go:138-141` | Wired by the peer-owned bypass sweep subsystem (`crates/gateway/src/bypass_sweep.rs`); the admin handlers return that subsystem's action result. This admin-surface suite only checks the shared guard, not sweep semantics |
| Module SDK `GET /health`, `POST /actions/{name}` | `internal/sdk/server.go:86-102` | Structured 501 `module_api_unavailable` on `/admin/modules`, `/admin/modules/{name}/{action}` and `/admin/actions/{name}` |
| GUI `Status` | `internal/gui/status.go:36` | `GET /admin/status` |
| GUI `HealthCheck` / `Test` | `internal/gui/health.go:73,378` | `POST /admin/health/test?provider=` for a provider sweep; the live model test is the `model_test` UI action |
| GUI `Usage`, `UsageAnalytics`, `UsageAnalyticsLight` | `internal/gui/usage.go:13,113,156` | Analytics: `GET /admin/usage?days=90` or `days=365` (narrower than Go's arbitrary window); per-key totals remain in the UI snapshot's `keys` and `usage` blocks |
| GUI `DailyUsage` | `internal/gui/daily.go:28` | `GET /admin/daily?days=N` (action clamps 1..730) |
| GUI `Logs`, `LogsByQuery`, `LogByID` | `internal/gui/requests.go:92,109,126` | `GET /admin/requests` and `/admin/requests/{id}` |
| GUI `ProxiesLogs` | `internal/gui/requests.go:150` | `GET /admin/proxies` |
| GUI `ClearLogs`, `ExportLogs` | `internal/gui/requests.go` / `logs.go` | UI actions `clear_logs` / `export_logs` under `POST /api/v1/ui/actions` |
| GUI `GetConfig`, `SaveConfig` | `internal/gui/config.go` | `GET /admin/config` (redacted YAML); save via the `save_config` UI action |
| GUI `ReloadConfig` | `internal/gui/config.go:137` | Structured 501 `config_reload_unavailable`: provider/model edits apply live, global settings need a restart |
| GUI `ProxyStatus` | `internal/gui/proxy.go:164` | `GET /admin/status` (`pool`) and `GET /admin/pool` (raw v1 status) |
| GUI `ProxyRotate` | `internal/gui/proxy.go:227` | `POST /admin/rotate` / `/admin/proxy/rotate` (real shared-pool rotate; `?provider=` 501) |
| GUI `ProxyConnect`, `ProxyDisconnect` | `internal/gui/proxy.go:206,216` | Structured 501 `proxy_control_external`, replacement `wrouter POST /api/v1/connect` or `/api/v1/disconnect` |
| GUI `Modules`, `ModuleStart`, `ModuleStop`, `ModuleAuto` | `internal/gui/providers_mgmt.go:246-282` | Structured 501 `module_api_unavailable` |
| GUI `DeepAILogin` | `internal/gui/deepai.go:138` | Structured 501 `deepai_login_unavailable` |
| GUI `OpenCodeConfigMerge` | `internal/gui/config.go:70` | Structured 501 `opencode_config_merge_unavailable` |
| GUI provider/key/combo/model mutations | `providers*.go`, `keys.go`, `combos.go` | Equivalent UI actions (`upsert_provider`, `add_provider_keys`, `combo_*`, `model_sync`, `set_model_enabled`, `set_model_reasoning`, ...) plus snapshot reads |
| GUI theme, language, startup/shutdown | `theme.go`, `lang.go`, `app.go:97-102` | Panel-local / process lifecycle; not daemon admin HTTP routes |

## Rules for updating this file

1. Add a row only when code or a test proves the behaviour is absent.
2. Cite the Go source or Go endpoint evidence, and the Rust stub/replacement.
3. Separate "dropped" (no replacement planned) from "deferred" (planned).
4. Remove a row when the capability lands; do not keep a stale drop claim.
5. Never use this file to excuse a silent stub. A deferred feature must fail
   visibly or return an honest empty result.
