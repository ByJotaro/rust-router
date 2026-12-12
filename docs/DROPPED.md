# DROPPED - intentional drops and deferred work

Status: 2026-12-12.

Intentional drops and deferred capabilities are listed with Go evidence. Every
former deferred item either landed or moved to Dropped; rows are removed when
the capability lands. This file is the evidence log required by `docs/PLAN.md`.

## Intentional implementation replacements (not functional drops)

| Area | Go implementation | Rust replacement | Evidence |
|---|---|---|---|
| Panel shell | Wails/WebView GUI | Native egui process, no WebView; panel is an HTTP/SSE client | `bins/panel/src/main.rs:1-5`, `README.md` |
| Pool control surface | Go daemon plus Go handlers | Rust `wrouter` with the same v1/v2 wire contract and explicit structured errors | `crates/pool/src/api.rs`, `docs/CONTRACTS.md` |
| Gateway UI surface | Broad Go admin/UI endpoints | Snapshot + SSE + action envelope frozen for the new panel; missing features are named in the snapshot `unavailable` list | `crates/gateway/src/ui_api.rs:1-6`, `crates/gateway/src/ui_api.rs:771` |
| Bypass live sweep | Go `POST /admin/bypass/run`, `/apply`, `/reset` execute the UA/kit-schema enumeration and adopt a winner | Rust drives the same subsystem from the admin routes and UI actions; `bypass_ui_api.rs` covers run/poll/apply/reset on the store path (winner persisted, reset removes the override), and the panel acceptance renders the backend refusal beside wired controls; a full live sweep needs an https gate provider (the isolated mock is plain HTTP) | `crates/gateway/src/bypass.rs:1501-1582`, `crates/gateway/src/bypass_sweep.rs`, `crates/gateway/tests/bypass_ui_api.rs`, `bins/panel/src/acceptance.rs` |

These are architecture choices. They do not remove a capability without a
tracked replacement; the parity status is in `README.md`.

## Dropped (no replacement planned)

| Area | Go evidence | Why dropped | Rust state |
|---|---|---|---|
| Module SDK / action mux | `internal/sdk/server.go:86-102`; `internal/gui/providers_mgmt.go:246-282` | The Go GUI has no call sites (`core.js:63-66`; `w01-settings.js:143-166`); modmgmt only spawns external local binaries | 501 `module_api_unavailable` |
| OpenCode config merge | `internal/gui/config.go:68-80` | No panel consumer; rewrites an external agent's config outside our config/data root | 501 `opencode_config_merge_unavailable` |
| Per-provider pool rotate | `internal/gateway/admin.go:67-73`; `internal/route/pool_diag.go:281-293` | Rust has one shared `Config.pool_url`/`PoolClient`; provider-scoped rotation is not addressable | `?provider=` 501; shared rotate works |
| TUN/VPN mode in the pool workflow | `internal/service/service.go:1268-1272` (Connect refuses while poolOn); `:684-697` (PoolSet disconnects the engine); `internal/pool/pool.go:556-570` | The live ai-router path uses the pool front/API, never Connect; TUN is unreachable in the pool workflow | `wrouter mode "vpn"` returns 501 `NOT_IMPLEMENTED`; Linux privilege notes in `packaging/linux/README.md` |
| Native MASQUE stack | `cmd/warp-router/inproc.go:443` (external backends only); production `start-stack-masque.ps1:6-7,14-17` (mihomo external, fed as static pool entries) | Go warp-router does not implement MASQUE; production uses mihomo and feeds its lanes as static entries | static lanes ported; no native MASQUE |

No deferred capability remains as of 2026-12-12; the 72 h shadow and live
cutover are rollout gates in `docs/PLAN.md`/`docs/RUNBOOK.md`, not port gaps.
The Responses adapter's intentional stream-shape deviations are in
`docs/PORT-DEVIATION.md`.

### Resolved

| Area | Former state | Resolution | Evidence |
|---|---|---|---|
| Live migration | Windows cutover/rollback scripts existed but had no rehearsal artifact; the Linux launcher did not neutralize systemd/guards and was not a supported cutover path | Windows rehearsal stops Rust, starts the Go oracle on the same test gateway port, verifies a chat, and rolls forward (13/13). The Linux launcher discovers, records, disables and stops Go user units/timers before binding, refuses raw port owners, and pairs with a restore script plus systemd-user packaging. The live cutover still requires a maintenance window; the rehearsal is on test ports. | `scripts/rollback-rehearsal.ps1`, `port/reports/ROLLBACK-REHEARSAL.md`, `scripts/start-rust-stack.sh`, `scripts/rollback-go-stack.sh`, `packaging/linux/`, `docs/RUNBOOK.md` (Linux cutover/rollback, rehearsal, shadow) |
| Provider `key_proxies` | The map was preserved on a config round-trip but not consulted | Implemented Go's 1 key = 1 egress: the hash-selected key consults `key_proxies`, direct traffic tunnels via the pinned proxy, and the gated path skips the shared lease and releases a stale sticky one; the Go keys-file proxy column becomes a binding | `crates/gateway/src/router.rs:970,3432-3501,2341-2354`; `bins/arouter/src/goconfig.rs:184-220`; `crates/gateway/tests/key_proxies.rs`; Go `internal/route/route.go:1584-1590,2219-2240`, `internal/keyfeed/keyfeed.go:67-96` |
| wrouter SQLite control store | `bins/wrouter` kept JSON files only | `wrouter.db` (SQLite/WAL) persists `state.json` fields, accounts/activation/rotation, endpoint scan cache and selected endpoint; imports the Go JSON files on first start and recreates missing mirrors | `crates/store/src/wrouter.rs`, `bins/wrouter/src/control_store.rs`, `crates/store/tests/wrouter.rs`, `bins/wrouter/src/main.rs:157-166` |
| Wrouter admin parity | Missing Go fields/routes and child supervision | `GET /api/v1/mode`; accounts `limit/slots`; stats `unique_egresses`/`anycast_egresses`; status `tun_adapter`/`connect_step`; `{"servers":[...]}` envelope; full AS13335 focused+deep scan plan; supervised single-instance `pool.child` with stderr/backoff; static-lane redraw returns explicit 409 | `crates/pool/src/api.rs`, `bins/wrouter/src/scanner.rs`, `bins/wrouter/src/config.rs`, `crates/pool/src/child.rs`, `crates/pool/src/manager.rs` |
| Go admin routes: DeepAI login, proxy connect/disconnect | Structured 501s | `/admin/deepai/login` delegates to the real `deepai_login_action` (loopback-exchange test); `/admin/proxy/connect|disconnect` and UI actions `proxy_connect`/`proxy_disconnect` call wrouter `POST /api/v1/connect|disconnect` via `PoolClient` | `crates/gateway/src/server.rs:439,444-445`, `crates/gateway/src/pool_client.rs:201,229`, `crates/gateway/tests/admin_surface.rs` |

## Admin/UI surface inventory (2026-12-11)

Go exposes its admin capability through two mechanisms: the HTTP routes in
`internal/gateway/gateway.go:134-141` and the Wails-bound methods in
`internal/gui`. The Rust replacement is deliberately HTTP-only: authenticated
`/admin/*` diagnostics on the gateway listener, `/api/v1/ui/snapshot|events|actions`
on the UI listener, and the wrouter pool API. This table is the truth behind
the admin parity status.

| Go surface | Go evidence | Rust state |
|---|---|---|
| `GET /v1/models` (admin token or a valid key may enumerate) | `internal/gateway/gateway.go:134,391` | Equivalent: `GET /v1/models` (`crates/gateway/src/server.rs`, `models`) |
| `GET /admin/pool` | `internal/gateway/gateway.go:135` | Equivalent: pool v1 status plus `recent_calls` (newest 40 completed journal rows, secret-redacted) |
| `POST /admin/pool/rotate` | `internal/gateway/gateway.go:136` | Equivalent for the single shared pool; `?provider=` is a documented drop (one shared pool) |
| `POST /admin/reload-book` | `internal/gateway/gateway.go:137` | Equivalent live refresh of wrouter's pool state (v2 snapshot) without disturbing leases; `{"reloaded":true,"lanes":<up>}`. `reloaded:false,lanes:null` only when no live pool API exists |
| `GET/POST /admin/bypass`, `/run`, `/apply`, `/reset` | `internal/gateway/gateway.go:138-141` | Wired end-to-end: the admin handlers and UI actions drive the sweep subsystem; `crates/gateway/tests/bypass_ui_api.rs` proves run -> poll -> apply -> reset with persistence |
| Module SDK `GET /health`, `POST /actions/{name}` | `internal/sdk/server.go:86-102` | Dropped (no Go GUI call sites); 501 `module_api_unavailable` |
| GUI `Status` | `internal/gui/status.go:36` | `GET /admin/status` |
| GUI `HealthCheck` / `Test` | `internal/gui/health.go:73,378` | `POST /admin/health/test?provider=` for a provider sweep; the live model test is the `model_test` UI action |
| GUI `Usage`, `UsageAnalytics`, `UsageAnalyticsLight` | `internal/gui/usage.go:13,113,156` | Analytics: `GET /admin/usage?days=90` or `days=365` (narrower than Go's arbitrary window); per-key totals in the UI snapshot's `keys`/`usage` blocks |
| GUI `DailyUsage` | `internal/gui/daily.go:28` | `GET /admin/daily?days=N` (action clamps 1..730) |
| GUI `Logs`, `LogsByQuery`, `LogByID` | `internal/gui/requests.go:92,109,126` | `GET /admin/requests` and `/admin/requests/{id}` |
| GUI `ProxiesLogs` | `internal/gui/requests.go:150` | `GET /admin/proxies` |
| GUI `ClearLogs`, `ExportLogs` | `internal/gui/requests.go`, `internal/gui/logs.go` | UI actions `clear_logs` / `export_logs` under `POST /api/v1/ui/actions` |
| GUI `GetConfig`, `SaveConfig` | `internal/gui/config.go` | `GET /admin/config` (redacted YAML); save via the `save_config` UI action |
| GUI `ReloadConfig` | `internal/gui/config.go:136-139` | Truthful 501 `config_reload_unavailable`: the Go GUI binding itself refuses; provider/model edits apply live, global settings need a restart |
| GUI `ProxyStatus` | `internal/gui/proxy.go:164` | `GET /admin/status` (`pool`) and `GET /admin/pool` (raw v1 status) |
| GUI `ProxyRotate` | `internal/gui/proxy.go:227` | `POST /admin/rotate` / `/admin/proxy/rotate` (real shared-pool rotate; `?provider=` is a documented drop) |
| GUI `ProxyConnect`, `ProxyDisconnect` | `internal/gui/proxy.go:204-224` | Admin routes and UI actions `proxy_connect`/`proxy_disconnect` call wrouter `POST /api/v1/connect|disconnect` via `PoolClient::connect_proxy/disconnect_proxy`; no configured pool is a stated refusal, not a 501; test `admin_surface` |
| GUI `Modules`, `ModuleStart`, `ModuleStop`, `ModuleAuto` | `internal/gui/providers_mgmt.go:246-282` | Dropped (no Go GUI call sites); 501 `module_api_unavailable` |
| GUI `DeepAILogin` | `internal/gui/deepai.go:138` | Implemented: `/admin/deepai/login` delegates to the real `deepai_login_action`; loopback-exchange test in `admin_surface` |
| GUI `OpenCodeConfigMerge` | `internal/gui/config.go:68-80` | Dropped (no panel consumer; mutates an external agent's config); 501 `opencode_config_merge_unavailable` |
| GUI provider/key/combo/model mutations | `providers*.go`, `keys.go`, `combos.go` | Equivalent UI actions (`upsert_provider`, `add_provider_keys`, `combo_*`, `model_sync`, `set_model_enabled`, `set_model_reasoning`, ...) plus snapshot reads |
| GUI theme, language, startup/shutdown | `theme.go`, `lang.go`, `app.go:97-102` | Panel-local / process lifecycle; not daemon admin HTTP routes |

## Rules for updating this file

1. Add a row only when code or a test proves the behaviour is absent.
2. Cite the Go source or Go endpoint evidence, and the Rust stub/replacement.
3. Separate "dropped" (no replacement planned) from "deferred" (planned).
4. Remove a row when the capability lands; do not keep a stale drop claim.
5. Never use this file to excuse a silent stub. A deferred feature must fail
   visibly or return an honest empty result.
