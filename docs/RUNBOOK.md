# RUNBOOK - isolated stand and migration protocol

This runbook is for the test block only. The live daemons are on `9001`
(arouter) and `8787` (wrouter); their lane/proxy ports and the rest of the live
block are off-limits. Running a test, script, or example against a live port is
a defect, not a shortcut.

## 1. Prerequisites

- Rust toolchain and the repository build prerequisites from `README.md`.
- Windows: PowerShell 5.1 or newer. The examples and `scripts/stand.ps1` use
  `127.0.0.1` only.
- Linux: bash + curl. The daemons are built by `scripts/build.sh` or Cargo.
- Ports `18787`, `19001`, `19002`, `19100` (and lane ports `28000-28099` if a
  static/mock configuration is extended) must be free. Do not stop an unknown
  process to reclaim them.

The examples contain obvious **test-only** tokens. They are not secrets and
must not be reused on a real endpoint. Use environment variables or a local
untracked config for anything that is not an isolated test.

## 2. One-command mock stand (Windows)

From the repository root:

```powershell
.\scripts\stand.ps1
```

The script:

1. Refuses to start if `18787`, `19001`, `19002`, or `19100` is already
   listening.
2. Builds `arouter`, `wrouter`, and `panel` into
   `D:\OMP_TMP\rust-router-stand-target` by default (override with
   `CARGO_TARGET_DIR`; use `-NoBuild` to reuse existing binaries).
3. Starts `wrouter` with `examples/wrouter.yaml` and `arouter` with
   `examples/arouter.yaml`.
4. Waits for `/healthz` on both daemons and prints the panel command.

Expected endpoints:

```text
wrouter control  http://127.0.0.1:18787   bearer test-only-wrouter-token
arouter gateway  http://127.0.0.1:19001   bearer test-only-admin-token
arouter UI API   http://127.0.0.1:19002   bearer test-only-ui-token
mock upstream    http://127.0.0.1:19100
```

Stop only the processes this script started:

```powershell
.\scripts\stand.ps1 -Stop
```

The pid files and logs are in `.run/stand/`. The stop path checks the process
path against the recorded binary and refuses to kill a reused PID. It never
stops an unrelated process.

### WARP variant

The mock stand above never touches the network. For the measured one-process
WARP stand (real Cloudflare WARP lanes, gate provider, non-stream reassembly),
use:

```powershell
.\scripts\stand-warp.ps1 -AccountsDir "$env:LOCALAPPDATA\warp-router\data\accounts"
```

See [`WARP_STAND.md`](WARP_STAND.md) for its tokens, ports, measured numbers
and limitations. Stop it with `.\scripts\stand-warp.ps1 -Stop`.

## 3. Manual stand (two terminals or background shells)

This is the same stand without the PowerShell launcher. It is useful on Linux
or when you want to watch one daemon's output.

Windows PowerShell:

```powershell
# terminal 1 - pool control plane
cargo run -p wrouter -- --config examples/wrouter.yaml --data-root .run/stand/wrouter

# terminal 2 - gateway + panel API
cargo run -p arouter -- --config examples/arouter.yaml --data-root .run/stand/arouter
```

Linux/macOS:

```bash
cargo run -p wrouter -- --config examples/wrouter.yaml --data-root .run/stand/wrouter &
echo $! > .run/stand/wrouter.pid
cargo run -p arouter -- --config examples/arouter.yaml --data-root .run/stand/arouter &
echo $! > .run/stand/arouter.pid
```

Stop the daemons only by their recorded PIDs:

```bash
kill "$(cat .run/stand/arouter.pid)" "$(cat .run/stand/wrouter.pid)"
```

The examples set the test tokens; arouter also starts its embedded mock
provider on `19100` because `mock: true`. Do not add a second provider on that
port.

## 4. Verify the stand

### wrouter

`/health` and `/healthz` are unauthenticated. Everything under `/api/v1` and
`/api/v2` requires a bearer token.

```powershell
curl.exe -sS http://127.0.0.1:18787/healthz
# {"ok":true,"version":"0.1.0","proxy_active":false,...}

curl.exe -sS -o NUL -w "%{http_code}`n" http://127.0.0.1:18787/api/v1/pool
# 401

curl.exe -sS -H "Authorization: Bearer test-only-wrouter-token" `
  http://127.0.0.1:18787/api/v1/pool
# {"enabled":true,"state":"ready","size":2,...}

curl.exe -sS -H "Authorization: Bearer test-only-wrouter-token" `
  http://127.0.0.1:18787/api/v2/pool/snapshot
# {"epoch":1,"enabled":true,"state":"ready","size":2,"up":2,...}
```

Round-trip a lease:

```powershell
curl.exe -sS -X POST `
  -H "Authorization: Bearer test-only-wrouter-token" `
  -H "Content-Type: application/json" `
  -d '{"n":2,"ttl_s":300}' `
  http://127.0.0.1:18787/api/v2/pool/acquire
# {"epoch":1,"leases":[{"lease_id":"lz_1",...},{"lease_id":"lz_2",...}]}

curl.exe -sS -H "Authorization: Bearer test-only-wrouter-token" `
  http://127.0.0.1:18787/api/v2/pool/leases
```

In this example `proxy.enabled: false`, so no HTTP/SOCKS proxy front is
started. In `mock` mode the lane `proxy_url`s are metadata and point at
synthetic ports; the control API is real, the dataplane is not. To exercise a
front, enable it explicitly on test ports (next section).

### arouter

```powershell
curl.exe -sS http://127.0.0.1:19001/healthz
# ok

curl.exe -sS -o NUL -w "%{http_code}`n" http://127.0.0.1:19001/v1/models
# 401 (example config has an admin token)

curl.exe -sS -H "Authorization: Bearer test-only-admin-token" `
  http://127.0.0.1:19001/v1/models
# {"data":[{"id":"auto",...},{"id":"mock",...},...]}

curl.exe -sS -H "Authorization: Bearer test-only-admin-token" `
  -H "Content-Type: application/json" `
  -d '{"model":"mock","messages":[{"role":"user","content":"ping"}]}' `
  http://127.0.0.1:19001/v1/chat/completions
```

For a streaming check, add `"stream":true` and inspect the SSE frames without
buffering them.

UI API auth:

```powershell
curl.exe -sS -o NUL -w "%{http_code}`n" `
  http://127.0.0.1:19002/api/v1/ui/snapshot
# 401

curl.exe -sS -H "Authorization: Bearer test-only-ui-token" `
  http://127.0.0.1:19002/api/v1/ui/snapshot
# 200 + PanelSnapshot JSON

curl.exe -sS -m 2 -H "Authorization: Bearer test-only-ui-token" `
  http://127.0.0.1:19002/api/v1/ui/events
# event: snapshot / data: {...} and then keepalives
```

The UI API is disabled (`503`) when no `ui_token`/`admin_token` is configured.
The arouter OpenAI listener follows its own `admin_token`/`api_keys` policy:
if both are empty, it intentionally permits unauthenticated local mock traffic.

### panel

Demo (no daemon):

```powershell
cargo run -p panel -- --demo
cargo run -p panel -- --demo --headless
```

Live (test UI API):

```powershell
cargo run -p panel -- --api http://127.0.0.1:19002 --token test-only-ui-token
```

The panel opens a native egui window; there is no WebView and no browser
process. `--headless` renders a frame and prints a state estimate and process
working set; it is not a screenshot.

## 5. Point at a static pool

`examples/wrouter-static.yaml` is the static-lane form. It assumes the front
listeners already exist; `StaticDriver` trusts the configured `public_ip` and
does not probe the front in this build. A lane without `public_ip` stays down
with an explicit error.

```powershell
# Stop the mock wrouter first: same control port.
.\scripts\stand.ps1 -Stop         # if the stand script was used

cargo run -p wrouter -- `
  --config examples/wrouter-static.yaml `
  --data-root .run/stand/wrouter-static
```

Then verify with the same token and `/api/v1/pool`. The example uses
documentation addresses (`203.0.113.10/11`) and loopback front ports; replace
them with actual external fronts. `managed: false` is required for lanes the
pool must not rotate/redraw.

`pool.static` / `pool.static_file` parse the Go fleet syntax
(`id|socks[|http][|country]` and `http_front|socks_front`), but those entries
have no `public_ip`; in the current `StaticDriver` they are marked down. Use
explicit `pool.lanes` when you need a known egress address.

To use the pool from another local client, point it at `http://127.0.0.1:18787`
and acquire a lease with the bearer token. `proxy_url` is the lane metadata,
not necessarily the front you started. With a static pool it names the
operator-managed lane front; with mock mode it is synthetic unless you start a
front explicitly.

### Optional HTTP/SOCKS front

`wrouter` can start a loopback HTTP CONNECT + SOCKS front. It is enabled by
default in the parser, so the checked-in examples set `proxy.enabled: false`.
To exercise it safely, use the test block and a lane configuration that can
reach the target:

```yaml
proxy:
  enabled: true
  http_listen: 127.0.0.1:28000
  socks_listen: 127.0.0.1:28001
  upstream: http   # or socks5; direct is allowed for mock
```

The front supports `auth_mode: token` (same bearer token as the Go proxy) and the default `loopback` mode. Keep it on loopback; token mode is required if anything non-loopback is allowed.
never combine it with `api.allow_lan: true`, and do not expose it to a LAN.
The pool API still requires its bearer token; the proxy front does not.

## 6. Tokens and rotation

### wrouter

Resolution order:

1. `api.auth_token` in the YAML;
2. `WROUTER_TOKEN`;
3. `<data-root>/api.token` (created on first run if neither is set).

Do not print or commit the generated token. To rotate:

1. Stop the test/daemon process.
2. Change `api.auth_token` or `WROUTER_TOKEN`, or delete
   `<data-root>/api.token` to mint a new one.
3. Start it again.
4. Verify the old token gets `401` and the new token gets `200` on
   `/api/v1/pool`.

`wrouter` logs the token **source** (`config`, `env`, or the file path), never
the token value.

### arouter

The panel uses `ui_token`; the OpenAI listener uses `admin_token`/`api_keys`.
Resolution includes config fields, `AROUTER_ADMIN_TOKEN`/`AROUTER_UI_TOKEN`,
and the CLI flags (`--admin-token`, `--ui-token`). If a UI listener is enabled
without any token, a per-process random token is generated and printed once on
stdout. Capture it from the terminal, do not paste it into issue reports.

Rotate by restarting with a new token, then verify:

```powershell
# old token -> 401
curl.exe -sS -o NUL -w "%{http_code}`n" `
  -H "Authorization: Bearer old-token" `
  http://127.0.0.1:19002/api/v1/ui/snapshot

# new token -> 200
curl.exe -sS -o NUL -w "%{http_code}`n" `
  -H "Authorization: Bearer new-token" `
  http://127.0.0.1:19002/api/v1/ui/snapshot
```

The SQLite control store persists virtual keys, quota reservations, spend and
idempotency state, so key revocation and quota counters survive a restart.
`wrouter` runs `mock`, `static` and `warp` drivers in one process, reads the Go
`config.yaml` subset (`api`, `pool`, `proxy`, `warp.size/endpoints`, `static`)
and runs WARP lanes with HTTP/SOCKS fronts over direct UDP, SOCKS5 UDP
ASSOCIATE or Shadowsocks UDP. The Go-only keys (`driver`, `accounts_dir`) are
appended in the runtime copy; the account files are read-only. `arouter` reads
the Go provider/key tables and the OpenAI surface, but not `state.db`. MASQUE
and TUN modes are not implemented.

## 7. Live migration / two-daemon cutover protocol

**Status: the dataplane and config import are implemented; the cutover is a
two-daemon rehearsal, not a drop-in done.** `wrouter` runs `mock`, `static` and
`warp` drivers in one process, reads the Go `config.yaml` subset (`api`, `pool`,
`proxy`, `warp.size/endpoints`, `static`) and runs WARP lanes with HTTP/SOCKS
fronts over direct UDP, SOCKS5 UDP ASSOCIATE or Shadowsocks UDP
(`crates/warp/src/socks5udp.rs`, `crates/warp/src/ssudp.rs`). The Go-only keys
(`driver`, `accounts_dir`) are appended in the runtime copy; the account files
are read-only. `arouter` reads the Go provider/key tables and the OpenAI
surface, but not `state.db`; its admin revocations and usage counters restart
with the process. MASQUE and TUN/VPN modes are not implemented
(`docs/DROPPED.md`).

Measured stand (2026-12-11, 10 WARP lanes from copied accounts, old burned
identities): 10 of 20 sequential gateway requests returned 200, 8 returned 429
and 2 hit the client timeout; 49 lane redraws happened during the run. This
proves rotation works end-to-end, not that the current identity set has
enough fresh `/64`s for production.

The safe order is separate for the two daemons, with a rollback point at every
step.

### 7.0 One-command production start (Windows)

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start-rust-stack.ps1 -Restart
```

The script stops only processes started from `D:\rust-router` and the
production data roots, copies the live Go configs, appends the WARP driver and
accounts directory, starts `wrouter` on `8787`, `arouter` on `9001` (UI
`9002`), waits for authenticated readiness, then opens the native panel.
Runtime state and logs default to `D:\rust-router` (`RR_HOME` overrides);
nothing in the start path writes to a full `C:` drive. Cutover from the Go
daemons additionally needs `-StopLegacy`, which stops only processes running
from the installed live binaries (`%LOCALAPPDATA%\ai-router\ai-router.exe` and
`%LOCALAPPDATA%\warp-router\warp-router.exe`), so use it only in a maintenance
window. Without `-StopLegacy`, the normal start path refuses while a live
`ai-router.exe`/`warp-router.exe` process exists or its guard tasks/HKCU Run
entry are still active; a momentary listener gap does not make `:9001` safe.

Rollback (one command):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-go-stack.ps1
```

It stops only the Rust production processes whose command line names
`D:\rust-router`, starts the Go `warp-router -cli` and
`ai-router serve --config <live> --minimized` daemons, and waits for both
listeners. It leaves a listener that is already up alone and never edits either
config. Use `-KeepRust` to skip the stop step and `-WhatIf` to preview.
The Go autostart/watchdog ownership is not modified by this repository.

A Rust daemon with `enc:v1` provider keys needs the same
`STORAGE_ENCRYPTION_KEY` User environment variable that wrote them. Preview the
whole cutover without touching processes, scheduled tasks or live ports:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start-rust-stack.ps1 -PreflightOnly
```

The Windows start script measures decryption with the User key. It fails early
only when an undecryptable key leaves a provider with a non-empty models list
without any usable key; otherwise it names the dropped providers/models and
continues. The shell launcher still requires `STORAGE_ENCRYPTION_KEY` to be
exported before start.

`-PreflightOnly` is read-only: it does not stop a process, bind a listener, or
change a scheduled task. It treats the live stack as busy when the installed
`ai-router.exe`/`warp-router.exe` process exists, or when its guard tasks/HKCU
Run entry are active, even if no `LISTENING` row is present at that instant.
On this host the `127.0.0.1:9001` listener flaps while the Go process persists
(observed both present and absent in a 65 s sample), and `netstat -p tcp` can
omit a live listener; the probe reads the unfiltered TCP table and falls back
to the live process identity. A normal start without `-StopLegacy` refuses with
`live Go stack process(es) running ...; rerun with -StopLegacy -TakeOver`.

### 7.0.1 Linux cutover (systemd user units)

`scripts/start-rust-stack.sh` is the supported Linux cutover path. With
`RR_LINUX_TAKEOVER=1` it discovers the installed Go user units and timers
(`ai-router*` / `warp-router*`, plus `RR_GO_EXTRA_UNITS`), records their
enable/active state in `<RUST_ROUTER_HOME>/takeover.units`, disables and stops
them, refuses if `8787` or `9001` is still held by a raw process, copies both
Go configs under `<RUST_ROUTER_HOME>/config`, and starts `wrouter`, `arouter`
and the panel. It never kills an unrecorded PID and never edits a live config.

Read-only preview, then cutover:

```bash
# No unit is stopped, no port is bound, no file is written.
RR_LINUX_TAKEOVER=1 scripts/start-rust-stack.sh --preflight

# Maintenance window only.
systemctl --user status ai-router warp-router    # optional inspection
RR_LINUX_TAKEOVER=1 scripts/start-rust-stack.sh
```

Rollback restores the recorded units and waits for both Go listeners:

```bash
scripts/rollback-go-stack.sh --what-if   # preview
scripts/rollback-go-stack.sh             # stop Rust, enable/start recorded Go units
```

If the Go stack was not managed by systemd user units, the start script refuses
when the live ports are held; there is no safe generic way to restart an
unknown raw daemon. Start it through its owner and install the units under
`packaging/linux` first. The packaging units are the post-cutover service path
(`packaging/linux/README.md`), including the desktop entry, XDG autostart and
the privilege notes for a future TUN mode.

### 7.1 Freeze and copy (read-only)

1. Record the live listener owners without killing them. Prefer
   `scripts/start-rust-stack.ps1 -PreflightOnly`, which reads the unfiltered
   `netstat -ano` table and the installed process identity. On this host
   `Get-NetTCPConnection -State Listen` can throw an enum-conversion error and
   `netstat -p tcp` can omit the `:9001` listener while the process persists.
2. Copy live configs and a consistent `state.db` **copy** to `.run/migration/`.
   Never open the live database for writes. If a WAL exists, copy the database
   plus its `-wal`/`-shm` companions while the old daemon is paused, or use the
   store importer only against a copy.
3. Produce shadow configs that bind the test ports (`18787`, `19001`,
   `19002`) and point at test/mock upstreams. Do not put live provider keys in
   a shadow ledger.

### 7.2 Shadow run

```powershell
cargo run -p wrouter -- --config .run/migration/wrouter-shadow.yaml --data-root .run/migration/wrouter
cargo run -p arouter -- --config .run/migration/arouter-shadow.yaml --data-root .run/migration/arouter
```

Send mirrored or synthetic traffic. `scripts/shadow-replay.py` is the paired
A/B driver: identical JSONL requests go to two test endpoints in ABBA order and
the report compares status, content, tool calls, finish reason, SSE `[DONE]`
and p95 latency while ignoring ids/timestamps/usage. `scripts/soak.py` drives
the pool v1/v2 lease lifecycle in parallel. Both refuse live ports.

```powershell
# A = Go oracle on a test port, B = Rust gateway on another test port.
python scripts/shadow-replay.py `
  --a http://127.0.0.1:28091 --a-token <test-admin-token> `
  --b http://127.0.0.1:28092 --b-token <test-admin-token> `
  --model mock --requests 20 --stream-every 5 `
  --report D:/OMP_TMP/shadow-replay.json

python scripts/soak.py --base http://127.0.0.1:28053 `
  --seconds 7200 --workers 8 --report D:/OMP_TMP/pool-soak.json
```

Required gates before considering a cutover:

- pool v1/v2 shape and lease semantics: acquire, release, heartbeat, epoch,
  events, `429` and disabled-pool errors;
- gateway semantic cases: split tool deltas, renamed/undeclared tools, empty
  arguments, finish-frame content, reasoning-only turns, usage synthesis;
- no 5xx from either daemon, and no live listener or live data-root touched;
- panel snapshot/SSE renders the same state as the shadow APIs;
- rollback has been rehearsed with the previous binary and a copied data root
  (section 7.5).

The full 72-hour plan, including the UTC reset and chaos cases, is section 7.6.

### 7.3 Cutover one daemon at a time

Do this only with explicit owner approval and a maintenance window. The live
ports are not test ports.

1. Take a backup of the current binary, config, and data directory.
2. Stop the old daemon through its normal service/task mechanism; verify the
   listener is gone. Do not kill an unrelated PID.
3. Start the Rust daemon with the live config/data root using the same
   firewall and autostart ownership as the old one.
4. Verify liveness, authenticated pool/UI APIs, and one end-to-end request.
5. If any gate fails, stop the new daemon, restore the old binary and data,
   and restart it. Rollback is part of the cutover, not an afterthought.

`wrouter` can be cut first only after the Go arouter v1/v2 compatibility test
has passed on the target pool and the measured WARP stand meets the shadow
criteria (section 7.6); the in-process WARP dataplane exists, but production
capacity depends on fresh identities. `arouter` can be cut first against the
existing Go pool only after the provider/config translation and gateway gates
pass; the two cutovers must remain independently reversible.

### 7.4 What never changes

- Test commands never bind `9001` or `8787`.
- A shadow process never uses the live data root or live provider keys.
- Live binaries/configs are copied, not edited in place, for a rehearsal.
- A failed cutover is rolled back, not debugged on the live port.

### 7.5 Rehearsed rollback (2026-12-12)

The executable artifact is `port/reports/ROLLBACK-REHEARSAL.md`. The script is
`scripts/rollback-rehearsal.ps1`; it binds only `28051-28055` and `28070-28071`
and never reads a live config or data root.

```powershell
cd D:/С_PROJECTS/rust-router
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-rehearsal.ps1
```

Recorded result: **13/13 checks PASS**, including the actual stop-Rust /
start-Go rollback on the same gateway port and the reverse roll-forward.

| Step | Observed |
|---|---|
| Rust pool + gateway up | pool v1 health `up=2`; chat `200` with `content:"mock ok"` |
| Go oracle beside Rust | direct chat `200`; chat through the Rust mock pool v2 `200`; lane proxy log confirms the pool path |
| Stop Rust | gateway and pool ports both free |
| Rollback | Go serves the same gateway port: `200` + `mock ok`; Rust pool listener gone |
| Roll forward | Rust serves again: `200` + `mock ok` |
| Live guard | installed `ai-router.exe`/`warp-router.exe` PIDs identical before/after; no rehearsal PID owned a live listener |

The live `:9001` listener was absent at the start and present at the end
(owner PID 30888) while the daemon process set was unchanged. That is the
documented listener flap, not a cutover: the guard compares process identity
and the listener observation is recorded separately.

Honest limits: the provider is the mock upstream, so this proves the
stop/start data path, ports and pool handoff, not a live provider/key cutover.
The Go **warp-router** binary was not started because it has no mock/no-network
mode: `service.Start()` calls `startAutoScan()`
(`D:/С_PROJECTS/warp-router/.worktrees/impl/internal/service/service.go`,
`func (s *Service) Start`), which would scan Cloudflare and create real WARP
state. Its pool compatibility is covered by the Go arouter v1/v2 client path
above and by `port/reports/GO-INTEROP.md` (38/38, pinned live Go binary).

### 7.6 72-hour shadow through the UTC reset

This is the plan for the Phase-5 shadow gate. It is deliberately not a live
mirror: both stacks run on test ports, with disposable identities and
test/mirror provider keys. A green shadow is evidence for a maintenance-window
cutover, not permission to skip the rehearsal.

#### Topology

| Role | Port(s) | Notes |
|---|---|---|
| Go oracle gateway | `28091` gateway, `28092` UI | `D:/src/ai-router/ai-router.exe serve --cli --no-autostart`; isolated `LOCALAPPDATA`, own session DB |
| Go oracle pool | `28093` | Only for the pool-parity arm; a disposable WARP/account set, never the live identities |
| Rust gateway | `28081` gateway, `28082` UI | `dist/arouter`/`target/release/arouter`, own data root |
| Rust pool | `28083` | `dist/wrouter`/`target/release/wrouter`, mock/static/WARP test driver |
| Mock or mirror upstream | `28084` | Standalone `mockup` for parity; a recording proxy for replay |
| Lane proxies | `28090-28099` | Only when a real/mock pool lease must be dialed |

All listeners bind `127.0.0.1`. The live block is never bound or read. The Go
and Rust sides use separate identity directories so a `/64` budget burn on one
side cannot explain a difference on the other.

#### Corpus

1. Copy the Go `state.db` read-only and take a request-journal export from the
   copy (`docs/RUNBOOK.md` section 7.1). Never open the live database.
2. Keep only requests that are safe to replay: no API keys in bodies, no
   cookies, no user identifiers. Record `path`, JSON body and stream flag in
   JSONL (`scripts/shadow-replay.py --corpus`).
3. Freeze two corpora: `fit` (first 70% by time) and `holdout` (last 30%).
   The 72h run replays the `fit` corpus; the holdout is replayed once at the
   end. Do not tune the Rust stack against the holdout.
4. Add deterministic synthetic cases for split tool deltas, renamed/undeclared
   tools, empty arguments, finish-frame content, reasoning-only turns and
   usage synthesis; these are the semantic cases that a plain chat corpus
   misses.

#### Schedule

| Window | Action |
|---|---|
| T-1 h | Record live listener/process identity, copy configs/DB, start both test stacks, run the smoke in `scripts/ci-smoke.sh` and one `shadow-replay` cycle |
| T0 | Start the 72h clock; replay one 200-request paired cycle every 5 minutes (ABBA), stream every 5th request |
| T0+0..24 h | Warm-up and baseline; record p50/p95, 429 classes, pool lane counts, RSS/fd/threads every 30 s |
| around 00:00 UTC | Do not restart either daemon. Record the quota-reset edge: first 200 after reset, 429 share before/after, lane/identity changes |
| T0+24..48 h | Chaos injections (below), each followed by a 30-minute clean observation |
| T0+48..71 h | Steady-state load; no code/config changes, no restarts |
| T0+72 h | Holdout replay, final rollback rehearsal, export evidence and a signed verdict |

The UTC reset is the reason for the 72h length: a 24h run can pass entirely
inside one daily budget and miss a reset bug. If the shadow uses only the mock
upstream, the reset window is not exercised; use a disposable real provider
pool for that arm.

#### Paired A/B protocol

- Same body bytes to A and B; alternate order A→B / B→A per request (ABBA) to
  cancel diurnal drift and cache warming.
- Compare status, assistant content, tool names/arguments, finish reason and
  SSE `[DONE]` (`scripts/shadow-replay.py`). Ignore ids, timestamps and usage
  counters; compare usage separately if the provider is deterministic.
- Run at least one cycle per 5 minutes for 72h (about 860 cycles at 200
  requests). Keep the corpus order fixed; do not randomize per run. A driver
  loop, with the operator supplying tokens, corpus and an evidence directory:
  ```powershell
  $end = (Get-Date).AddHours(72)
  while ((Get-Date) -lt $end) {
    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    python scripts/shadow-replay.py `
      --a http://127.0.0.1:28091 --a-token $env:GO_TOKEN `
      --b http://127.0.0.1:28081 --b-token $env:RUST_TOKEN `
      --corpus D:/OMP_TMP/shadow/corpus-fit.jsonl `
      --report "D:/OMP_TMP/shadow/SHADOW-$stamp.json"
    Start-Sleep -Seconds 300
  }
  ```
- Replay tool calls in both directions, not only plain chat. A tool-call
  disagreement is a blocker even if the final text matches.
- Attribute every non-200: 429 class, provider 5xx, pool 409/503, client
  timeout. An unexplained 5xx is a failure, not noise.
- The deterministic parity criterion applies to the mock/mirror arm. On the
  disposable real-provider arm, exact prose may vary: require 0 unexplained
  status/tool-structure differences, and compare content only where the
  provider is deterministic (`temperature: 0`, fixed seed/model); record
  text-only differences separately from contract differences.

#### Chaos cases

| Injection | Expected behavior | Recovery gate |
|---|---|---|
| `kill -9`/`Stop-Process` the Rust wrouter | in-flight leases fail; API returns a structured error; restart reuses the data root | pool health ready and a fresh acquire/chat succeeds within 60 s |
| `kill -9` the Rust arouter mid-stream | client stream ends without a false success; ledger has no partial success row | restart, new chat `200`, journal row count consistent |
| `POST /api/v1/pool {"enabled":false}` | acquire returns `409 pool not enabled`; status reports disabled | re-enable, `up=size`, acquire works |
| Kill one lane proxy (mock/static) | pool health marks the lane down; rotation/redraw replaces or parks it | no endless retry storm; healthy chat resumes, no orphan listeners |
| Inject `429` then `500` from the mock upstream | classified retry/rotation; no unexplained 5xx to the client; no duplicate charge | classes in the report match the injected sequence |
| Stop the Rust daemon during a paired cycle | both replay sides show connection errors, never a fake `200` | restart, next cycle matches A/B again |
| Cross 00:00 UTC without restart | quota window resets, first request after reset is admitted | both sides record the edge; no burned identity is reused as fresh |
| Read-only/locked ledger directory | arouter reports a truthful storage error, does not answer `200` and lose the row | restore the directory, next request is journaled |

#### Decision criteria

A 72h shadow is a **GO** for the maintenance-window cutover only when all of
the following hold:

- **Semantic parity:** 0 differences on the frozen fit corpus and 0 on the
  holdout against the deterministic mock/mirror upstream (status, content,
  tool calls, finish reason, SSE termination), and the semantic suite covers
  the six cases above. On the real-provider arm, 0 unexplained status/tool
  structure differences; prose-only differences are recorded and judged
  separately.
- **Stability:** 0 unplanned daemon exits; 0 unexplained 5xx; every 429/409/503
  attributed to a known class; all leases drained at the end; no orphan
  listener/process after stop.
- **Latency:** paired p95 of Rust ≤ 1.10 × Go; p50 ≤ 1.10 × Go. A p95 above
  1.25 × Go is an abort, not a tuning target for the shadow.
- **Resources:** RSS after warm-up grows ≤ 20% over 72h with no monotonic
  > 5 MiB/h slope; fd/thread counts stable; SQLite/WAL size bounded by
  retention.
- **UTC reset:** both sides cross 00:00 UTC without a restart and the first
  post-reset request is admitted; the 429 share before/after is recorded and
  explained. A reset that requires a daemon restart is a blocker.
- **Rollback:** the final binaries pass `scripts/rollback-rehearsal.ps1` again
  (13/13) and the Windows live rollback path is previewed with `-WhatIf`; the
  measure is stop-Rust→Go chat `200` under 60 s.
- **Isolation:** live ports/configs/state untouched; the only processes with
  test ports are the recorded stand PIDs.

#### Abort criteria

Stop the shadow and do not promote if any of these occurs:

- a live port, live config or live data root is touched;
- a request succeeds to the client while the ledger row is missing/partial;
- unexplained 5xx above 1% in any 30-minute window, or any 5xx in the final
  hour;
- p95 regression above 25% for two consecutive windows;
- pool capacity does not recover within 15 minutes after a chaos injection;
- a provider key or token appears in a log, report or response body;
- the UTC reset fails to admit the first post-reset request on either side.

#### Evidence

Retain under `port/reports/` (or a dated subdirectory) and link from the
verdict:

- `SHADOW-<stamp>.json` from every replay cycle (paired rows, diffs, p95);
- pool soak reports from `scripts/soak.py`;
- per-30s RSS/fd/thread/lane samples and per-minute 429/5xx series;
- chaos timeline with injection command, start/end, observed recovery;
- live listener/process snapshots before/after;
- final rollback rehearsal output (`13/13`) and the holdout replay.

The verdict is `GO` only with all criteria above and an explicit owner
approval; otherwise it is `NO-GO` with the blocking evidence attached.


## 8. Troubleshooting

| Symptom | Check |
|---|---|
| `wrouter` exits with "refusing live port" | You pointed it at `9001`/`8787` or another forbidden port. Choose `18787`. |
| `wrouter` exits with "refusing non-loopback" | Set `api.allow_lan: false` (default) and bind `127.0.0.1`; only opt in deliberately. |
| `/api/v1/pool` returns `401` | Missing/wrong bearer; use the configured token or `WROUTER_TOKEN`. |
| `wrouter` starts but every static lane is down | Each lane needs `public_ip`; `StaticDriver` does not probe unknown fronts. |
| `mock` lease has a `proxy_url` that refuses connections | Expected when `proxy.enabled: false`: mock mode has no dataplane listener behind that metadata address. |
| arouter UI returns `503` | No `ui_token`/`admin_token` was configured for the UI listener. |
| arouter OpenAI returns `401` | `admin_token`/`api_keys` is set; send `Authorization: Bearer ...`. |
| Panel shows `unavailable` entries | The daemon honestly reports subsystems not wired yet; see `docs/DROPPED.md`. |
| Port already in use | Do not stop an unknown process. Pick a free test port or stop only the stand script's recorded PIDs. |
