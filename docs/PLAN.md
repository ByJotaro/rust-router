# rust-router - phases, ports, ownership

## 0. Scope and hard rules

- Port both applications: **ai-router** (`arouter`) and **warp-router** (`wrouter`), plus one **panel**.
- Windows and Linux; no WebView runtime; low memory, fast UI.
- Functional parity: OpenAI gateway, pool/leases, rotation, SSE and tool calls without loss, GUI.
- All build-relevant code lives in this repository. Temporary test data lives under `.run/` or `D:/OMP_TMP`.
- Dead functionality may be dropped, but every dropped behaviour is recorded in `docs/DROPPED.md` with the Go evidence.
- Never touch the live stack: ports `9001`, `8787`, `8750-8769`, `8250-8269`, `17890`, `1080`, `8118`.

## 1. Test ports

| Service | Test port | Notes |
|---|---:|---|
| `wrouter` control API | `18787` | v1 + v2 pool API; loopback bearer |
| `wrouter` lane listeners | `28000-28099` | HTTP/SOCKS proxies; no live lanes |
| `arouter` gateway | `19001` | OpenAI-compatible `/v1`; test state root |
| `arouter` admin/UI API | `19002` | snapshots and commands |
| mock upstream | `19100` | local fake provider |
| ephemeral test servers | `29000-29999` | unit/integration tests only |

Every process gets its own `--data-root` under `.run/<name>/`; configs and SQLite are copies, never the live ones.

## 2. Phases

### Phase 0 - foundation (owner: main)
- **Normative process:** `docs/PORTING-RULES.ru.md`. Behavior contracts +
  differential judge vs the Go binaries; no 1:1 file port and no critic wave
  without an executable counterexample.
- `port/UPSTREAM.lock` pins the Go commits and binary hashes; `port/contracts/`
  starts with `GATE-OPENCODE-429-REDRAW`, `POOL-LEASE-REDRAW`,
  `GW-CHAT-RELAY`, `CONFIG-COMPAT`.
- Workspace, shared DTOs, build scripts, port map, contracts.
- TLS: `shaped-rustls 0.23.4600` primary; BoringSSL source/Go `cliHelloSpec()` as oracle. See `docs/TLS_OPTIONS.md`.
- `cargo check` from a clean checkout on Windows GNU.
- Gate: workspace builds; `docs/CONTRACTS.md` freezes the pool API v1/v2 and the UI API surface; the P0 judge cases fail on a deliberately broken build and pass on the working one.

### Phase 1 - gate transport (owner: CoderGate; TLS spike: SpikeTLS)
- `crates/net`: proxy CONNECT, raw HTTP/1.1 writer/reader, header/body byte control.
- `crates/gate`: `shaped-rustls` streaming transport (BoringSSL kept as byte oracle/fallback), body canonicalization, `ses_` formula, upstream error classification.
- No whole-response buffering; one connection per lane with a request queue; 8-16 concurrent streams.
- Gate: paired A/B against official CLI on the same lane; 200 for the real OMP-shaped body; 8+ concurrent streams; no 429 caused by shape.

### Phase 2 - pool / wrouter (owner: CoderPool)
- `crates/pool`: lanes, non-exclusive leases, v1/v2 API, epoch/heartbeat, rotate/redraw, account supervision, mihomo child as optional.
- `bins/wrouter`: config, auth, state, health, observability.
- Gate: Go `mode: cli` and `mode: pool` both work against the Rust pool for 2 h; 0 5xx; `kill -9` leaves no orphan listeners; v1/v2 contract tests.

### Phase 3 - gateway / arouter (owner: CoderGateway)
- `crates/gateway`: OpenAI API, model routing, 4-level ledger, retries and redirects, SSE and tool-call relay.
- `bins/arouter`: config, auth, admin, UI API, state.
- Gate: semantic cases (split tool args, rename, empty args, finish+content, reasoning-only, undeclared tools, usage synthesis); 100 concurrent requests on the test stack; p95 within 10 % of Go.

### Phase 4 - panel (owner: CoderPanel)
- `crates/ui`: egui design system; tables, logs, chips, sparklines, i18n.
- `bins/panel`: one process, both daemons, tray/autostart, snapshots + deltas.
- Gate: 10k-line log at 60 fps interactions; idle memory target measured; Windows + Linux X11/Wayland; RU/EN; tray; RDP/GL fallback documented.
- UI API must be frozen in Phase 0; no Wails bindings in the new panel.

### Phase 5 - integration and shadow (owner: main + all)
- `crates/store`: schema, retention, importer from Go config/state.
- Auth on every control surface; secret handling; `--data-root` isolation.
- Shadow run on separate accounts/endpoints; 72 h through a UTC reset; chaos tests.
- Linux: pathladder, TUN privileges, systemd, packaging; no copy of Windows-only code.

Status 2026-12-12: the 72 h shadow plan is documented
(`docs/RUNBOOK.md` 7.6) and the paired replay harness is executable, but the
72 h run itself is **not executed**. Linux systemd user units, the installer,
desktop/autostart entries and the TUN privilege notes are in
`packaging/linux`; they are syntax-checked but not yet verified on a real
systemd host. MASQUE/TUN dataplane modes remain deferred.

### Phase 6 - cutover (owner: main)
- Runbook: stop/drain/start, autostart (HKCU/systemd), backup/restore, two rollback rehearsals.
- Acceptance: no live regression, rollback tested, observability complete.

Status 2026-12-12: one rollback rehearsal is executed on test ports (13/13,
`port/reports/ROLLBACK-REHEARSAL.md`), including the Linux launcher's
systemd/guard neutralization path in scripts. Two **live** rollback rehearsals
and the live cutover are still pending a maintenance window and owner
approval.

## 3. Ownership (one writer per path)

| Agent | Owns | May read | Must not edit |
|---|---|---|---|
| CoderGate | `crates/net`, `crates/gate`, `spikes/boring`, `scripts/build-boringssl.*` | `D:/src/ai-router/internal/route`, `third_party` | `crates/common`, other crates |
| CoderPool | `crates/pool`, `bins/wrouter` | `D:/С_PROJECTS/warp-router/.worktrees/impl` | live configs, accounts, pool |
| CoderGateway | `crates/gateway`, `bins/arouter` | `D:/src/ai-router/internal/{gateway,route,stream}` | live 9001, live state.db |
| CoderPanel | `crates/ui`, `bins/panel` | `D:/src/ai-router/cmd/ai-router/frontend`, warp `web` | daemons, configs |
| CoderStore | `crates/store`, `crates/common`, `docs/CONTRACTS.md` | both repos | other crates |
| MapAI | `docs/MAP_AI.md` | ai-router | code |
| MapWarp | `docs/MAP_WARP.md` | warp-router | code |

If a shared type must change, message the owner (`agent://CoderStore`) and continue behind a local trait; do not edit another owner's files.

## 4. Definition of done

- Every P0 contract is `contract` with green judge + mutation evidence under
  `port/contracts/`; `PARITY.md` is only an inventory.
- Both Rust binaries run on Windows and Linux from a clean build.
- The panel drives both; no WebView.
- Gate transport passes the paired A/B and 16-stream gate.
- Pool v1/v2 contract tests pass; Go arouter works unchanged against the Rust pool.
- Gateway semantic and load gates pass; 429 classes are attributed, not guessed.
- Shadow and rollback are documented and rehearsed.
- `docs/DROPPED.md` lists every dropped Go behaviour with evidence.
