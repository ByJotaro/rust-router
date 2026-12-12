# rust-router

Rust rewrite of the two local routing daemons from the `ai-router` and
`warp-router` stacks, plus a native control panel. The target is **one process
per daemon, no sidecar, no WebView, no live-stack coupling**, on Windows and
Linux.

The core data path is implemented and verified against a copy of the live
config on test ports. The remaining gaps are listed explicitly in the
[implemented surface](#implemented-surface) table; this is not a claim of
complete Go admin-API parity.

Acceptance is **not** the parity matrix and not a "port complete" claim. The
normative rule is [`docs/PORTING-RULES.ru.md`](docs/PORTING-RULES.ru.md): a
surface is accepted only after G0 migration audit, G1 contract judge (green on
Rust, red on mutation) and G2 executable counterexample search. See
[`port/`](port/) for the lock, contracts and judge layout.

Live cutover is a deliberate operator action
(see [Live cutover](#live-cutover)); tests and agents never bind live ports.

## Target architecture

```text
OpenAI SDK / OMP / client
          |
          v
  arouter :19001 (test)     OpenAI-compatible gateway; :9001 after cutover
  arouter :19002 (test)     authenticated panel/UI API; :9002 after cutover
          |
          +--> configured provider base_url (mock :19100 on the test stand)
          +--> live `transport: gate` (opencode free tier, HTTP/2 TLS)

panel (egui process) --HTTP/SSE--> arouter :19002
pool clients --------HTTP--------> wrouter :18787   control API v1/v2
                                      |
                                      +--> mock/static lanes
                                      +--> WARP lanes, one process
                                           (static mihomo lanes + one-process WARP;
                                            MASQUE/TUN not wired)
```

- **arouter** owns the OpenAI gateway, provider routing, response relay,
  request ledger, and the panel-facing snapshot/events/actions API.
- **wrouter** owns the egress pool: lanes, leases, rotation, events, and the
  Go-compatible `/api/v1/pool/*` plus the additive `/api/v2/pool/*` contract.
- **panel** is a separate native client. It reads the arouter UI API and
  renders with egui. It is not embedded in either daemon and is not a Wails
  application.
- There is no helper/sidecar process in the target design. Mock mode is a
  local test driver, not a production transport.

The measured one-process WARP stand, including the one-command launcher and
its exact verification numbers, is in
[`docs/WARP_STAND.md`](docs/WARP_STAND.md).

## Implemented surface

This table is intentionally narrower than the plan. If a subsystem is listed
as pending, do not assume it exists because a route or struct is present.

| Component | Implemented now | Pending / not wired |
|---|---|---|
| `bins/arouter` | `POST /v1/chat/completions`, `POST /v1/responses`, `GET /v1/models`, `/healthz`; streaming and non-streaming relay (gate SSE is reassembled for `stream:false`); legacy token auth plus scoped virtual keys with model allow-lists, daily request/token quotas and concurrency caps; optional request idempotency; SQLite (default), JSONL or tee ledger; per-provider price table computes integer `cost_cents`; embedded mock provider; live `transport: gate` provider path with pool acquire/release/redraw; UI snapshot/events/actions endpoint; per-key lifetime USD budget; durable SQLite control plane (keys, quotas, idempotency); request journal with detail/export/clear, usage analytics and egress events; provider CRUD, model sync/test, reasoning and retired-model controls, header/log overrides, healthchecks; routing strategies, provider combos and a resident-config editor over an embedded native config file; Responses upstream mode; Go admin routes `/admin/pool`, `/admin/pool/rotate`, `/admin/reload-book` (live wrouter refresh), `/admin/rotate`, `/admin/bypass*` (bypass sweep subsystem), plus the admin diagnostics `/admin/status`, `/stats`, `/health`, `/health/test`, `/usage`, `/daily`, `/requests`, `/requests/{id}`, `/proxies`, `/config`; removed module/DeepAI/OpenCode/proxy-connect subsystems answer structured 501s | Global config hot-reload, the individual Go Wails UI route table, full Responses input-item coverage |
| `bins/wrouter` | Control API v1/v2; loopback bearer auth; v1 pool status/acquire/release/rotate/redraw/retunnel/stats/health; v2 snapshot/acquire/heartbeat/release/leases/rotate/events/mark; `mock`, `static` and `warp` drivers; one-process WARP lanes with HTTP/SOCKS fronts and SOCKS5 UDP ASSOCIATE or Shadowsocks UDP carriers; redraw avoids the previous account; account registry with create/activate/delete/rotate/swap-IP and an auto-rotation ticker; measured endpoint scanner with cached selection; HTTP/SOCKS proxy authentication and connection caps; epoch and event ring; full live-config pool observed on the dev machine (230 lanes / 164 distinct `/64`; no retained artifact) | MASQUE/TUN modes, full AS13335 sweep, Go admin-API breadth, child-process supervision |
| `bins/panel` | Native egui shell; `--demo`, `--headless`, live `--api` mode; snapshot + SSE + action client; Overview, Providers (add, detail, inline config edit/delete/test, bulk key add/enable/default, model sync/reasoning, healthcheck), Keys (create/quota/revoke/test), Pool, Network (accounts/servers/pool, rotate/swap/delete), Journal, Usage, Combos, Config editor, Bypass catalog, Logs, Settings screens; RU/EN switch; headless memory report; Windows tray icon with close-to-tray; Settings autostart toggle for `scripts/start-rust-stack.ps1` (`--stack-script`; Windows HKCU Run, Linux XDG `.desktop`) | Bypass live run/apply controls in the panel (the catalog is read-only; the gateway's bypass subsystem is separate) |
| `crates/store` | YAML config schemas for both daemons, SQLite schema, retention, read-only Go `state.db` importer, `StoreLedger`, durable control store, tests | wrouter does not use the SQLite store yet |
| `crates/gate` | Gate transport, shape, session/error classes, probes; live `transport: gate` path through arouter | Direct transport remains available for non-gate providers |
| `crates/net` | Proxy CONNECT and raw HTTP framing primitives | Used by the gate transport; pool front uses its own framing |
| `crates/warp` | One-process WARP tunnels (boringtun + smoltcp), HTTP/SOCKS5 CONNECT fronts, SOCKS5 UDP ASSOCIATE and Shadowsocks UDP transports, registration, retunnel/redraw, spare-account rotation; live-verified | MASQUE, TUN/VPN, separate activation slots |
| `crates/control`, `crates/responses` | Virtual keys, quota admission, idempotency, Responses <-> Chat translation, durable SQLite control state wired into arouter | Full Responses input-item parity |

When the arouter UI snapshot's additive `unavailable` list names a subsystem,
that is a real state, not a rendering placeholder. The current panel ignores
unknown JSON fields, so it may render the same subsystem as zero/empty; treat
that as unavailable, not healthy.

## Build

Requirements: Rust with the Windows GNU toolchain on Windows, plus the
toolchain paths used by the scripts. The repository contains all build inputs;
build artifacts go to `dist/` and `D:/OMP_TMP/rr-target-main`, test/stand
state goes to `D:/OMP_TMP/rust-router-*`, and each process takes an explicit
`--data-root` for runtime data.

Windows (PowerShell, from the repository root):

```powershell
.\scripts\build.ps1
```

Linux:

```bash
./scripts/build.sh
```

Plain Cargo from the repository root:

```bash
cargo build --workspace
```

The build produces `arouter`, `wrouter`, `panel`, and `mockup` in the Cargo
target directory; `scripts/build.ps1` additionally copies them to `dist/`.

## Test

The checked-in gate is:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace -- --test-threads=1
```

On Windows run the same sequence with `.\scripts\check.ps1`. For a single
component, use the package name, for example:

```bash
cargo test -p rr-store
cargo test -p rr-pool
cargo test -p rr-gateway
```

The integration stands use loopback only and explicit data roots. See
[`docs/RUNBOOK.md`](docs/RUNBOOK.md) for the one-command mock stand and the
static-pool variant.

## Verification status (2026-12-12)

Executed on the Windows dev host. No test process bound or was pointed at a
live port, config or data root.

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | 0 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 (fixed `collapsible_if` in `bins/port-audit`) |
| `cargo test --workspace -- --test-threads=1` | 0, full workspace |
| `cargo build --workspace --release` | 0 |
| 2 h v1/v2 pool soak | v1 15 274/15 274, v2 15 073/15 073; 9 transport timeouts; 0 5xx; all leases drained (`port/reports/POOL-SOAK.json`) |
| Mock stand `scripts/stand.ps1` | pool v1/v2 2/2 up, two unique `/64`, acquire returns `lz_1`/`lz_2`; mock chat JSON and SSE `[DONE]`; UI snapshot 200 |
| Panel `--headless` | 10k log rows, RU, 1280x800; steady 6.48 ms/frame; 22.4 MiB RSS |
| Bypass UI actions on the stand | `bypass_catalog` ok (8 variants), `bypass_reset` ok; `bypass_run`/`bypass_apply` return the documented unsupported/400 result |
| Cutover preflight `-PreflightOnly` | PASS; read-only; live Go stack observed and left alone |
| Rollback preview `-WhatIf` | clean; both live listeners left alone |

Host limits recorded, not hidden:

- **Linux build is CI-only here.** The `x86_64-unknown-linux-gnu` target is
  installed, but the local `cargo check --target` stops in `aws-lc-sys` because
  the Windows mingw `as.exe` rejects the Linux `--noexecstack` assembler flag.
  The CI job on `ubuntu-latest` installs the Linux GUI/GL/wayland dependencies,
  runs fmt/clippy/tests under `xvfb-run`, the headless panel and the release
  build; the workflow YAML was parsed and is valid. Do not describe the Linux
  binary as locally built until CI has run it.
- **Shadow** was the mock stand plus the 2 h soak and the semantic test suite,
  not a live-traffic mirror. In the mock example the arouter UI snapshot's pool
  counters are zero because that example config has no pool client attached;
  the wrouter pool itself was up. Treat the empty counters as unavailable, per
  the UI contract, not as a healthy pool.
- **Rollback** was rehearsed read-only: `start-rust-stack.ps1 -PreflightOnly`
  and `rollback-go-stack.ps1 -WhatIf`. The actual stop-Rust/start-Go step needs
  the live ports and a maintenance window, so it was not executed; the live Go
  processes (`ai-router` 30888, `warp-router` 4740 on this host) remain the
  running stack.
- **Cutover encryption**: the preflight found 270 `enc:v1` keys on 40
  providers that it could not decrypt (the User `STORAGE_ENCRYPTION_KEY` is
  present but did not decode them). It names the affected providers instead of
  inventing keys. A cutover before those keys decrypt would lose those
  provider keys.
- **Bypass live run/apply** is not implemented in this build; the panel
  catalog is read-only and the UI API returns the truthful unsupported error.

## Test ports and the no-live rule

The live stack is **off-limits** to this repository's processes, tests,
scripts, and examples:

```text
9001, 8787, 8750-8769, 8250-8269, 17890, 1080, 8118
```

Use the test block only:

| Service | Port |
|---|---:|
| `wrouter` control API | `18787` |
| `wrouter` proxy/lane listeners (optional) | `28000-28099` |
| `arouter` gateway | `19001` |
| `arouter` admin/UI API | `19002` |
| mock upstream | `19100` |
| ephemeral unit-test servers | `29000-29999` |

All listeners bind `127.0.0.1`. Each process gets its own `--data-root` under
`.run/<name>/`; a test process must never be pointed at the live config, the
live `state.db`, or a live listener. `wrouter` refuses the forbidden ports and
non-loopback control binds unless `api.allow_lan: true` is explicitly set.
`arouter` does not yet enforce the port denylist itself; its launch scripts and
the operator must. The optional wrouter proxy front is loopback-only and has
`auth_mode: token` (live-compatible bearer) or `loopback`; keep it on loopback.

## Data roots

Runtime state is per-process and disposable for tests:

```text
.run/
  arouter/
    arouter.db                 # SQLite ledger (default --ledger sqlite)
    gateway-ledger.jsonl       # JSONL ledger (--ledger jsonl or both)
  wrouter/
    api.token                  # generated when no token is configured
  docs-.../                    # example stand roots created by the runbook
```

`arouter --ledger sqlite|jsonl|both|none` selects the request ledger; the
default is SQLite at `<data-root>/arouter.db`. Virtual-key quota, spend and
idempotency state live in the default SQLite control store and survive a
restart. The wrouter SQLite/state importer is available as a library, not as a
daemon migration path yet.

## Repository layout

```text
bins/arouter        OpenAI-compatible gateway binary
bins/wrouter        pool control daemon binary
bins/panel          native egui panel binary
bins/mockup         standalone fake OpenAI upstream for tests
crates/common       shared wire DTOs (Lane, LaneState, GateErrorKind, ...)
crates/store        config schemas, SQLite schema, retention, importer
crates/net          proxy CONNECT and HTTP/1.1 framing
crates/gate         gate transport, request shape, session/error classes
crates/pool         lanes, leases, rotation, pool API implementation
crates/gateway      OpenAI gateway, routing, SSE/tool relay, UI API
crates/ui           panel model and egui application
crates/control      virtual keys, quota admission, idempotency
crates/responses    Responses <-> Chat translation and event encoding
crates/warp         WARP dataplane library (in progress)
docs/               contracts, ports, runbook, security, maps, drop log
examples/           test-stand YAML configurations
```

## Documentation

- [`docs/PLAN.md`](docs/PLAN.md) - phases, ownership, acceptance gates.
- [`docs/PORTS.md`](docs/PORTS.md) - test and live port map.
- [`docs/CONTRACTS.md`](docs/CONTRACTS.md) - frozen pool and UI wire contracts.
- [`docs/RUNBOOK.md`](docs/RUNBOOK.md) - isolated stand, panel, static pool,
  and the two-daemon migration procedure.
- [`docs/SECURITY.md`](docs/SECURITY.md) - auth, loopback, caps, redaction,
  URL policy, and token rotation.
- [`docs/DROPPED.md`](docs/DROPPED.md) - intentional drops and deferred work
  with code evidence.
- [`docs/TLS_OPTIONS.md`](docs/TLS_OPTIONS.md) - gate TLS engine research.
- [`examples/README.md`](examples/README.md) - runnable test configurations.

## Live cutover

The cutover launcher is the only supported way to put the Rust daemons on the
live ports. It stops the Go daemons, neutralizes the five Go guard tasks
(recording their state), keeps the existing WARP accounts and encrypted
provider keys, waits for the initial pool sweep, then starts `wrouter`,
`arouter` and the panel.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-rust-stack.ps1 -StopLegacy -TakeOver
```

Rollback restores the guard tasks and the Go `ai-router` autostart, then
starts the Go daemons when their ports are free:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\rollback-go-stack.ps1
```

Do not run either script while another agent is editing the live config; the
launcher copies `warp-router/config.yaml` and uses `ai-router/config.yaml`
read-only. Logs and state go to `D:\rust-router` (`RR_HOME` overrides).

## Status discipline

- A route existing is not the same as the feature being implemented. Stub
  routes return an explicit error or an honest empty result.
- The panel's `unavailable` list and `ActionResult` errors are part of the
  contract; removing a limitation without implementing it is a regression.
- Changes to a wire field, status code, or error semantic require updating
  `docs/CONTRACTS.md` before code.
- No test, script, or example may touch the live ports.
