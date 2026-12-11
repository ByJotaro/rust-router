# rust-router

Rust rewrite of the two local routing daemons from the `ai-router` and
`warp-router` stacks, plus a native control panel. The target is **one process
per daemon, no sidecar, no WebView, no live-stack coupling**, on Windows and
Linux.

This is a rewrite under construction, not a drop-in production replacement.
The authoritative status is the [implemented surface](#implemented-surface)
table below; the frozen wire contracts are in
[`docs/CONTRACTS.md`](docs/CONTRACTS.md).

## Target architecture

```text
OpenAI SDK / OMP / client
          |
          v
  arouter :19001            OpenAI-compatible gateway
  arouter :19002            authenticated panel/UI API
          |
          +--> configured provider base_url (mock :19100 on the test stand)

panel (egui process) --HTTP/SSE--> arouter :19002
pool clients --------HTTP--------> wrouter :18787   control API v1/v2
                                      |
                                      +--> mock/static lanes
                                      +--> WARP lanes, one process
                                           (live-verified; MASQUE/mihomo not wired)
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
| `bins/arouter` | `POST /v1/chat/completions`, `POST /v1/responses`, `GET /v1/models`, `/healthz`; streaming and non-streaming relay (gate SSE is reassembled for `stream:false`); legacy token auth plus scoped virtual keys with model allow-lists, daily request/token quotas and concurrency caps; optional request idempotency; SQLite (default), JSONL or tee ledger; per-provider price table computes integer `cost_cents`; embedded mock provider; live `transport: gate` provider path with pool acquire/release/redraw; UI snapshot/events/actions endpoint | Per-key cost budget, durable (cross-restart) quota/idempotency state, Go admin-API breadth, full Responses input-item coverage |
| `bins/wrouter` | Control API v1/v2; loopback bearer auth; v1 pool status/acquire/release/rotate/redraw/retunnel/stats/health; v2 snapshot/acquire/heartbeat/release/leases/rotate/events/mark; `mock`, `static` and `warp` drivers; one-process WARP lanes with HTTP/SOCKS fronts; redraw avoids the previous account; account registry with create/activate/delete/rotate/swap-IP and an auto-rotation ticker; measured endpoint scanner with cached selection; HTTP/SOCKS proxy authentication and connection caps; epoch and event ring | MASQUE/mihomo paths, TUN/VPN mode, SOCKS5 UDP, full AS13335 sweep, child-process supervision |
| `bins/panel` | Native egui shell; `--demo`, `--headless`, live `--api` mode; snapshot + SSE + action client; Overview, Providers with detail plus inline config edit/delete/test, Keys with create/quota/revoke, Pool, Network (accounts/servers/pool, rotate/swap/delete), Logs, Settings screens; RU/EN switch; headless memory report | Tray/autostart, reasoning-policy and key-rotation editors |
| `crates/store` | YAML config schemas for both daemons, SQLite schema, retention, read-only Go `state.db` importer, `StoreLedger`, tests | arouter opens SQLite by default; wrouter does not use the SQLite store yet |
| `crates/gate` | Gate transport, shape, session/error classes, probes; live `transport: gate` path through arouter | Direct transport remains available for non-gate providers |
| `crates/net` | Proxy CONNECT and raw HTTP framing primitives | Used by the gate transport; pool front uses its own framing |
| `crates/warp` | One-process WARP tunnels (boringtun + smoltcp), HTTP/SOCKS5 CONNECT fronts, registration, retunnel/redraw, spare-account rotation; live-verified | MASQUE, SOCKS5 UDP, TUN/VPN, separate activation slots |
| `crates/control`, `crates/responses` | Virtual keys, quota admission, idempotency, Responses <-> Chat translation, wired into arouter | Durable control state, full Responses parity |

When the arouter UI snapshot's additive `unavailable` list names a subsystem,
that is a real state, not a rendering placeholder. The current panel ignores
unknown JSON fields, so it may render the same subsystem as zero/empty; treat
that as unavailable, not healthy.

## Build

Requirements: Rust with the Windows GNU toolchain on Windows, plus the
toolchain paths used by the scripts. The repository contains all build inputs;
runtime data goes under `.run/` (or another explicitly chosen data root).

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
no client authentication in this build; keep it on loopback.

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

`arouter --ledger sqlite|jsonl|both|none` selects persistence; the default is
SQLite at `<data-root>/arouter.db`. Virtual-key quota and idempotency state are
in-process and reset on restart. The wrouter SQLite/state importer is available
as a library, not as a daemon migration path yet.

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

## Status discipline

- A route existing is not the same as the feature being implemented. Stub
  routes return an explicit error or an honest empty result.
- The panel's `unavailable` list and `ActionResult` errors are part of the
  contract; removing a limitation without implementing it is a regression.
- Changes to a wire field, status code, or error semantic require updating
  `docs/CONTRACTS.md` before code.
- No test, script, or example may touch the live ports.
