# rust-router

Rust rewrite of the two local routing daemons from the `ai-router` and
`warp-router` stacks, plus a native control panel. The target is **one process
per daemon, no sidecar, no WebView, no live-stack coupling**, on Windows and
Linux.

The core data path is implemented and verified against a copy of the live
config on test ports. The Go admin surface is either ported or recorded as an
intentional drop in [`docs/DROPPED.md`](docs/DROPPED.md); the remaining
environment limits are listed in
[Verification status](#verification-status-2026-12-12). Acceptance follows
[`docs/PORTING-RULES.ru.md`](docs/PORTING-RULES.ru.md) (G0/G1/G2), not this
table.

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
| `bins/arouter` | `POST /v1/chat/completions`, `POST /v1/responses`, `GET /v1/models`, `/healthz`; streaming and non-streaming relay (gate SSE is reassembled for `stream:false`); legacy token auth plus scoped virtual keys with model allow-lists, daily request/token quotas and concurrency caps; optional request idempotency; SQLite (default), JSONL or tee ledger; per-provider price table computes integer `cost_cents`; embedded mock provider; live `transport: gate` provider path with pool acquire/release/redraw; UI snapshot/events/actions endpoint; per-key lifetime USD budget; durable SQLite control plane (keys, quotas, idempotency); request journal with detail/export/clear, usage analytics and egress events; provider CRUD, model sync/test, reasoning and retired-model controls, header/log overrides, healthchecks; routing strategies, provider combos and a resident-config editor over an embedded native config file; Responses upstream mode; Go admin routes `/admin/pool`, `/admin/pool/rotate`, `/admin/reload-book` (live wrouter refresh), `/admin/rotate`, `/admin/bypass*` (bypass sweep subsystem), plus the admin diagnostics `/admin/status`, `/stats`, `/health`, `/health/test`, `/usage`, `/daily`, `/requests`, `/requests/{id}`, `/proxies`, `/config`; module SDK/OpenCode config merge are dropped (501); DeepAI login and proxy connect/disconnect delegate to the real actions; per-provider rotate is a documented scope drop | Global config hot-reload is an honest 501 (the Go GUI binding itself refuses); the Wails route table is replaced by the snapshot/SSE/actions contract; Responses input-item parity is covered (`docs/PORT-DEVIATION.md`) |
| `bins/wrouter` | Control API v1/v2; loopback bearer auth; v1 pool status/acquire/release/rotate/redraw/retunnel/stats/health; v2 snapshot/acquire/heartbeat/release/leases/rotate/events/mark; `mock`, `static` and `warp` drivers; one-process WARP lanes with HTTP/SOCKS fronts and SOCKS5 UDP ASSOCIATE or Shadowsocks UDP carriers; redraw avoids the previous account; account registry with create/activate/delete/rotate/swap-IP and an auto-rotation ticker; measured endpoint scanner with cached selection; HTTP/SOCKS proxy authentication and connection caps; epoch and event ring; full live-config pool observed on the dev machine (230 lanes / 164 distinct `/64`; no retained artifact); SQLite/WAL control store `wrouter.db` with first-start Go JSON import; AS13335 focused/deep scan plan; supervised child with backoff; Go fields `mode`, `unique_egresses`/`anycast_egresses`, `tun_adapter`/`connect_step`, and the servers envelope | None; MASQUE/TUN are dropped for the pool workflow (`docs/DROPPED.md`) |
| `bins/panel` | Native egui shell; `--demo`, `--headless`, live `--api` mode; snapshot + SSE + action client; Overview, Providers (add, detail, inline config edit/delete/test, bulk key add/enable/default, model sync/reasoning, healthcheck), Keys (create/quota/revoke/test), Pool, Network (accounts/servers/pool, rotate/swap/delete), Journal, Usage, Combos, Config editor, Bypass catalog, Logs, Settings screens; RU/EN switch; headless memory report; Windows tray icon with close-to-tray; Settings autostart toggle for `scripts/start-rust-stack.ps1` (`--stack-script`; Windows HKCU Run, Linux XDG `.desktop`); bypass catalog plus live run/apply/reset controls; Network proxy connect/disconnect; renderer plan/fallback; `--acceptance` end-to-end harness | Full bypass sweep needs an https gate provider (the isolated mock is plain HTTP; the panel renders the backend refusal); snapshot omits `models_all`/`model_reasoning` (honest UI note) |
| `crates/store` | YAML config schemas for both daemons, SQLite schema, retention, read-only Go `state.db` importer, `StoreLedger`, durable control store, tests | None; wrouter persists `wrouter.db` (SQLite/WAL) with first-start Go JSON import and mirrored JSON files |
| `crates/gate` | Gate transport, shape, session/error classes, probes; live `transport: gate` path through arouter | Direct transport remains available for non-gate providers |
| `crates/net` | Proxy CONNECT and raw HTTP framing primitives | Used by the gate transport; pool front uses its own framing |
| `crates/warp` | One-process WARP tunnels (boringtun + smoltcp), HTTP/SOCKS5 CONNECT fronts, SOCKS5 UDP ASSOCIATE and Shadowsocks UDP transports, registration, retunnel/redraw, spare-account rotation; live-verified | MASQUE/TUN/VPN are dropped for the pool workflow (`docs/DROPPED.md`); one-process WARP only |
| `crates/control`, `crates/responses` | Virtual keys, quota admission, idempotency, Responses <-> Chat translation, durable SQLite control state wired into arouter | None; input-item parity complete; intentional stream-shape deviations in `docs/PORT-DEVIATION.md` |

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

Linux packaging is in `packaging/linux`: `install.sh` installs the three
binaries into `~/.local/bin`, systemd user units (`rust-router-wrouter`,
`rust-router-arouter`, `rust-router-panel`), a desktop entry and optional XDG
autostart, and generates `~/.config/rust-router/router.env` with mode `0600`
only when absent. It never overwrites an existing config or token file. The
supported Linux cutover/rollback path is
`scripts/start-rust-stack.sh` + `scripts/rollback-go-stack.sh`; the launcher
records and neutralizes the Go systemd user units/timers before binding the
live ports. See `packaging/linux/README.md` and `docs/RUNBOOK.md` section 7.0.1.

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

CI additionally runs a real stack smoke on Linux (`scripts/ci-smoke.sh`):
wrouter + arouter + the embedded mock upstream, authenticated pool v1/v2,
gateway chat, SSE, UI snapshot and the panel in headless mode. Locally the same
script can be run against `dist` (Windows exe suffix is detected):

```bash
CI_POOL_PORT=28081 CI_GATEWAY_PORT=28082 CI_UI_PORT=28083 CI_MOCK_PORT=28084 \
  CI_LANE_BASE=28090 scripts/ci-smoke.sh dist
```

The shadow A/B driver and the rollback rehearsal are:

```bash
python scripts/shadow-replay.py --a http://127.0.0.1:28091 --a-token TOKEN \
  --b http://127.0.0.1:28092 --b-token TOKEN --model mock --requests 20
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-rehearsal.ps1
```

## Verification status (2026-12-12)

Executed on the Windows dev host. No test process bound or was pointed at a
live port, config or data root.

| Gate | Result |
|---|---|
| `cargo fmt --all -- --check` | 0 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 (fixed `collapsible_if` in `bins/port-audit`) |
| `cargo test --workspace -- --test-threads=1` | 0; 642 tests in 48 test binaries (final gate, 2026-12-12) |
| `cargo build --workspace --release` | 0 |
| 2 h v1/v2 pool soak | v1 15 274/15 274, v2 15 073/15 073; 9 transport timeouts; 0 5xx; all leases drained (`port/reports/POOL-SOAK.json`) |
| Mock stand `scripts/stand.ps1` | pool v1/v2 2/2 up, two unique `/64`, acquire returns `lz_1`/`lz_2`; mock chat JSON and SSE `[DONE]`; UI snapshot 200 |
| Panel `--headless` | 10k log rows, RU, 1280x800; 7.57 ms/frame steady over 60 frames (first 479 ms); 22.4 MiB RSS; 13-screen evidence tour; tray selftest ok |
| Panel unit + acceptance | `cargo test -p rr-ui` 84/84; `panel --acceptance` 48/48 driving real `dispatch_action` calls and every screen |
| Bypass UI actions on the stand | `bins/panel/src/acceptance.rs`: catalog/state/run/apply/reset controls pass and the backend refusal renders; `crates/gateway/tests/bypass_ui_api.rs` covers the store path (winner persisted, reset removes it); a live sweep needs an https gate provider |
| Cutover preflight `-PreflightOnly` | PASS; read-only; live Go stack observed and left alone |
| Rollback rehearsal `scripts/rollback-rehearsal.ps1` | **13/13 PASS** on test ports `28051-28055`/`28070-28071`: Rust up, Go oracle direct + through the Rust v2 pool, stop Rust, Go serves the same gateway port, roll forward, live PIDs unchanged (`port/reports/ROLLBACK-REHEARSAL.md`) |
| Linux stack smoke `scripts/ci-smoke.sh` | PASS with the final `dist` on test ports `18787`/`19001`/`19002`/`19100`: pool v1/v2, models, chat, SSE `[DONE]`, UI snapshot, panel mock/live headless |
| Shadow A/B driver `scripts/shadow-replay.py` | 6/6 equal requests Go vs Rust on `28101`/`28102`, 0 errors, ABBA order; this validates the harness, not a 72 h shadow |
| Linux packaging | `bash -n` on all four shell entry points; install/uninstall flow exercised on Windows with stub release binaries (units, config, tokens, desktop, autostart, custom-prefix reuse); systemd/guard neutralization and rollback `--what-if` simulated with a stub `systemctl` (units recorded, stale records removed, no writes in `--preflight`); `systemd-analyze` is not available here |
| GitHub workflow YAML | `yaml.safe_load` parses; `check` matrix + `linux-smoke` job with `xvfb-run`; the ubuntu job itself was not run on this host |
| Linux release build (WSL) | Working tree (after `2fec63d`, pool child fix): `cargo build --workspace --release --locked` PASS (8m04s); panel `--headless --mock` PASS under `xvfb-run` (steady 0.35 ms/frame, 15.2 MiB RSS); committed HEAD `2fec63d` also PASS (6m42s); full logs in `port/reports/LINUX-BUILD-TREE.md` |

Host limits recorded, not hidden:

- **Linux build:** the current working tree (including the pool child
  supervisor) built cleanly on a disposable WSL Ubuntu 24.04.3:
  `cargo build --workspace --release --locked` PASS in 8m04s and the panel
  headless smoke PASS under `xvfb-run`. Committed HEAD `2fec63d` also passed
  earlier (6m42s). The Windows full gate passed 642 tests in 48 test binaries.
  CI remains the authoritative matrix. Details:
  `port/reports/LINUX-BUILD-TREE.md` and `port/reports/LINUX-BUILD.md`.
- **Linux packaging** (`packaging/linux`) was not verified with a real
  `systemd --user` manager: the units and installer were syntax-checked with
  `bash -n` and the install/uninstall flow was exercised with stub binaries on
  Windows. The first Linux run must check `systemd-analyze verify` and
  `systemctl --user status`.
- **Shadow** is documented as a 72 h plan through the UTC reset in
  `docs/RUNBOOK.md` section 7.6. Executed evidence is limited to the mock stand,
  the 2 h pool soak, the semantic suite and a 6-request paired
  `scripts/shadow-replay.py` harness smoke against the Go oracle; no 72 h
  traffic mirror has been run. In the mock example the arouter UI snapshot's
  pool counters are zero because that example config has no pool client
  attached; the wrouter pool itself was up. Treat the empty counters as
  unavailable, per the UI contract, not as a healthy pool.
- **Rollback** was executed on test ports: `scripts/rollback-rehearsal.ps1`
  passed 13/13, including stop-Rust / start-Go on the same gateway port and
  roll-forward, with live daemon PIDs unchanged (`port/reports/ROLLBACK-REHEARSAL.md`).
  The live cutover itself (stop the installed Go daemons, bind `9001`/`8787`)
  was **not** executed; that still needs a maintenance window and owner
  approval.
- **Cutover encryption**: the preflight found 270 `enc:v1` keys on 40
  providers that it could not decrypt (the User `STORAGE_ENCRYPTION_KEY` is
  present but did not decode them). It names the affected providers instead of
  inventing keys. A cutover before those keys decrypt would lose those
  provider keys.
- **Bypass live sweep** controls are wired end to end (catalog, run, apply,
  reset) and the panel renders the backend's refusal inline. A full live
  sweep needs an **https** gate provider; the isolated stand's mock upstream
  is plain HTTP, so `phase:done` was not exercised on it.
- **Proxy connect against the mock pool** answers "already serving"
  (409/501); disconnect returns `disconnected`. Both action paths are
  verified; the conflict is mock-daemon semantics.
- **Snapshot contract** still omits `models_all`/`model_reasoning`; the panel
  shows the honest "toggles need sync_provider_models" note and the backend
  refuses model enable until restart.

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
