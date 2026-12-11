# MAP_WARP.md

> Historical analysis of the Go stack used to plan the Rust port. The WARP
> dataplane since landed in `crates/warp` and is wired through `bins/wrouter`;
> current status and measurements are in `docs/WARP_DATA_PLANE.md` and
> `docs/WARP_STAND.md`.

## 1. Executive summary

Warp-router is two different products sharing one repository:

1. **Daemon mode** (`warp-router.exe`, Wails/tray): REST control API on `127.0.0.1:8787`, authenticated proxy front on `1080`/`8118`, one supervised OS process per pool slot, optional TUN/VPN helper. This is the historical product.
2. **Stand mode** (`-pool-inproc-stand`): one process, N in-process WARP devices, N SOCKS5 + N HTTP listeners, tiny unauthenticated control API (live fleet uses `8788`). This is what the current ai-router production stack actually consumes (`start-stack.ps1`, `start-stack-masque.ps1`).

The one-process Rust port should primarily reproduce **stand mode plus the v1/v2 pool contract**, then keep daemon compatibility where cheap. The hard unported part is not the API or lane bookkeeping: it is the WARP dataplane. Go gets it from vendored `shahradelahi/cloudflare-warp` + `wiresocks` + `amneziawg-go`, including a userspace netstack. A Rust port needs an equivalent WireGuard userspace stack and IPv6/TCP termination; nothing in `rust-router` currently supplies that. `crates/pool` today has only lane state and mock/static drivers (`rust-router/crates/pool/src/driver.rs:1-20`).

The second hard dependency is the transport path ladder: the live stand optionally runs a Rust `pathladder.dll` and a Go opencode gate. That is not WARP plumbing, but it decides which lanes are published (`W/path-ladder.md`, `W/internal/pathladder/rust/src/lib.rs`).

Base root used for citations:

`W = D:/С_PROJECTS/warp-router/.worktrees/impl`

## 2. Inventory and measured sizes

| Area | Files | Size / lines | Role |
|---|---|---:|---|
| Pool manager | `internal/pool/pool.go` | 59.1 KB, 1823 lines | Child workers, health monitor, rotation/redraw/retunnel, v1 leases |
| v2 lease layer | `internal/pool/leases.go` | 11.8 KB, 408 lines | TTL leases, epoch, events, lease table |
| Service facade | `internal/service/service.go` | 74.8 KB, 2593 lines | Owns config/accounts/engine/pool/front, all API operations |
| Control API | `internal/server/server.go`, `handlers.go`, `v2pool.go` | 5.9 KB; 13.4 KB/434; 6.0 KB/192 | Auth, routes, v1/v2 handlers |
| Proxy front | `internal/frontproxy/frontproxy.go` | 23.8 KB, 907 lines | SOCKS5/HTTP front, auth, pick/connect, relay |
| Accounts | `internal/accounts/accounts.go` | 9.8 KB, 356 lines | WARP device registration, identity files, activation |
| Endpoint scanner | `internal/scanner/scanner.go` | 14.5 KB, 506 lines | Endpoint discovery, RTT/colo cache |
| Probe | `internal/probe/probe.go` | 5.7 KB, 214 lines | Readiness/egress trace through a lane |
| Daemon engine | `internal/engine` | 4.6 KB, 179 lines | Legacy single-engine wrapper |
| TUN/VPN | `internal/tun/manager.go` | 324 lines | Elevated helper; separate from pool |
| Stand | `cmd/warp-router/inproc.go` | 49.9 KB, 1522 lines | In-process lanes, control API, spares, rotate/heal, wide mode |
| Opencode gate | `cmd/warp-router/laddergate.go`, `gatelts.go` | 14.9 KB/547; 2.2 KB | 200/429 qualification of lanes; uTLS fingerprint |
| Transport paths | `cmd/warp-router/ssbind.go`, `socks5bind.go` | 9.3 KB/337; 10.9 KB/407 | Shadowsocks UDP-over-TCP bind, SOCKS5 UDP ASSOCIATE bind |
| Child worker | `cmd/warp-router/poolbackend.go`, `proxiedpool.go` | 4.4 KB/143; 8.1 KB/277 | Per-slot worker, direct or proxied WARP |
| Path ladder | `internal/pathladder/rust/src/lib.rs` | 29.6 KB, 884 lines | Rust cdylib; class ladder + fingerprint; `pathladder.dll` 412.8 KB |
| Config | `internal/config/config.go` | 17.1 KB, 481 lines | YAML schema, tokens, data paths, migration |
| Binaries | `build/warp-router-stand-ext.exe` etc. | ~20.9 MB stand, ~20.3 MB daemon, 14.3 MB CLI | Built artifacts, not source |

Concurrency baseline: one Go child costs ~43 MB measured (`inproc.go:7-9`); the stand exists to replace N children with N devices in one runtime. `amneziawg-go` + netstack is why the Go stand is still heavy but far below N×43 MB.

## 3. Runtime topology

### 3.1 Daemon mode

`cmd/warp-router/main.go:30-90` enforces a named singleton, supports `-cli`, `-pool-backend`, `-pool-inproc-stand`, wide-inproc and account registration modes. In normal mode:

- `Service.Start` loads config/state, starts the pool manager, and creates the authenticated front (`internal/service/service.go:603-760`).
- `PoolSet` stops any legacy engine and gives the pool the proxy ports `:1080`/`:8118`. The front picks only from the pool; there is no direct fallback (`frontproxy.go:337-360`).
- Each pool slot is a separate child process: `warp-router.exe -pool-backend -slot … -socks … -http … -endpoint … [-proxy …]` (`pool.go:1559-1695`).
- The child builds a userspace netstack TUN, an amneziawg device, and wiresocks SOCKS/HTTP servers (`proxiedpool.go:60-270`, `poolbackend.go`), then waits for a handshake.
- The manager probes all children in parallel every 5 s through their listeners and maintains state (`pool.go:1344-1510`).

### 3.2 Stand mode (current live fleet)

`start-stack.ps1:1-25` and `start-stack-masque.ps1:1-60` launch:

- `warp-router-stand.exe -pool-inproc-stand -n 200 -socks-base 8000 -http-base 9400 -ctrl 127.0.0.1:8788 -accounts … -paths-file … [-external-file …]`.
- 200 in-process devices; lane i owns `127.0.0.1:(8000+i)` SOCKS and `127.0.0.1:(9400+i)` HTTP.
- Control API on `8788` (stand), not the daemon's `8787`.
- Optionally one external mihomo process with 349 MASQUE listeners on `21000+`, plus 7 backup WARP-identity mihomo processes on `30100+`; 213 of those listeners are passed as external pool backends (`start-stack-masque.ps1:7-10,25-50`).
- ai-router `:9001` consumes the stand's `/api/v1/pool`.

The stand binds its control API before starting lanes, so readiness is observable during hundreds of handshakes (`inproc.go:830-840`). `/stats`, `/rotate`, `/api/v1/pool`, `/api/v1/pool/redraw`, `/api/v1/pool/rotate` are served there; `/api/v1/ladder` and `/ladder` when the gate is enabled (`inproc.go:836-949`). The stand API has **no authentication**; ai-router may send a bearer token, but the stand ignores it. The Rust port's documented `18787` is bearer-authenticated (`rust-router/docs/PLAN.md:16`), which is a compatible hardening because the Go client already sends `Authorization` when configured.

### 3.3 Wide mode

`runWideInproc` is a second in-process mode (`inproc.go:1205-1522`). It reads `wide_state.json` rows `{i,node,acc,socks,http}`, exposes `/stats`, `/restart?port=`, `/rotate`, and rotates lanes onto the **next transport node**, not a new WARP account. Its rationale: the egress `/64` follows the transport node. It was merged into ai-router earlier through `merge_shim`/`wide_state`, and is now largely superseded by the canonical stand + external MASQUE. It should be folded into one unified lane supervisor, not preserved as a separate mode, unless ai-router still reads `wide_state.json` during migration.

## 4. Pool API v1 (compatibility-critical)

### 4.1 Transport and auth

- Control server timeouts: `ReadHeader 10s`, `Read 15s`, `Write 30s`, `Idle 60s` (`server.go:77-92`).
- `GET /api/v1/health` and `GET /healthz` are unauthenticated; all other endpoints require `Authorization: Bearer <api.auth_token>` with constant-time comparison (`server.go:30-110`).
- Request bodies: max 1 MiB, strict JSON (`DisallowUnknownFields`) (`server.go:144-149`).
- v1 errors are free-text envelopes `{"error":{"code":...,"message":...}}`; v2 uses machine-readable codes (`v2pool.go:25-37`).

### 4.2 Endpoints

| Method/path | Contract |
|---|---|
| `GET /api/v1/status` | Full daemon state, including pool snapshot (`service.go:518-548`). |
| `GET/POST /api/v1/pool` | GET = `PoolStatus`; POST = enable/disable + size + optional countries. POST stops the legacy engine first. `strategy` only accepts `round_robin` (`handlers.go:118-146`, `service.go:603-760`). |
| `GET /api/v1/pool/health` | Availability/rotation without secrets (`handlers.go`; `service.go:1092-1133`). |
| `GET /api/v1/pool/stats` | Full telemetry + backends (`service.go:1052-1090`). |
| `POST /api/v1/pool/acquire` | Returns `{proxy_url, public_ip, country, anycast, id, lease_id}`; `lease_id == backend ID`; ignores the request body (`handlers.go:149-157`; `service.go:924-960`). |
| `POST /api/v1/pool/release` | Body `{"lease_id":"..."}`; no-op confirmation, not exclusivity (`handlers.go:159-173`; `leases.go:12-17`). |
| `POST /api/v1/pool/rotate` | Fleet-wide account+handshake rotation. Response `{"rotated":true,"respawned":n}`; `409` on busy/error (`handlers.go:175-198`). |
| `POST /api/v1/pool/redraw` | One slot, same account, new handshake. Body one of `slot`, `port`, `id`. Response `{redrawn,slot,id,http_addr,state,public_ip}` (`handlers.go:200-234`). |
| `POST /api/v1/pool/retunnel` | Every managed slot re-handshakes on its **current** account; new `/64` without spending accounts (`handlers.go:236-255`). |
| `GET /api/v1/accounts`, `PUT /api/v1/accounts/rotate`, etc. | Account list/registration/activation and legacy auto-rotation (`handlers.go:301-434`). |

`GET /api/v1/pool` response keys (`service.go:867-923`): `enabled`, `state` (`ready|starting|degraded|stopping`), `size`, `up`, `starting`, `down`, `unique_egresses`, `anycast_egresses`, `backends`. Each backend has `id`, `socks_addr`, `http_addr`, `public_ip`, `colo`, `country`, `state`, `err`, `endpoint`, `anycast`, `up_at`, `requests`, `errors` (`pool.go:28-55`). ai-router only requires `state=="up"`, `http_addr`, `public_ip` (`D:/src/ai-router/internal/route/transport_cli.go:737-760`).

`GET /api/v1/pool/stats` reuses those fields and adds `acquire_total/ok/fail`, `release_total`, `rotate_total`, `restarts`, `started_at`, `uptime_s`, `last_acquire_*`, `last_rotate_at`, `api`, `front_http`, `front_socks` (`service.go:1052-1090`).

### 4.3 v1 state machine

`Backend.State` is `starting | up | down` (`pool.go:28-55`). Monitoring every 5 s, probe timeout 4 s, all backends in parallel (`pool.go:1353-1510`):

- up + 3 failures → `down`, trigger change callback, restart with `restartNeighbour` after a future probe.
- down + 3 failures → restart worker.
- starting + 5 failures → kill and restart; static backends are exempt and stay `starting` until they answer.
- success → `up`, update IP/colo/country, reset fails, clock `UpAt`.
- stale probe generations are discarded by comparing index, pointer and `gen` before mutating (`pool.go:1394-1400,1482-1490`).
- zero-up callback only after 6 consecutive zero cycles, ≥3 min since start, and ≤1 per 5 min (`pool.go:1517-1530`).

The v1 front never dials the destination itself: no healthy backend → SOCKS5 `0x01` / HTTP 503 (`frontproxy.go:337-360,820-825`).

## 5. Pool API v2 (used by ai-router when `pool_api: v2`)

### 5.1 Endpoints and formats

All under `/api/v2/pool/`, same bearer auth and strict JSON. v2 exists to add what v1 cannot express (`leases.go:1-17`):

| Endpoint | Request | Response |
|---|---|---|
| `POST /api/v2/pool/acquire` | `{n, country, affinity, ttl_s, owner}` | `{epoch, leases:[...]}`; `country` non-empty → `409 COUNTRY_UNSUPPORTED`; `n` clamped 1..16; TTL default 300, max 3600 (`v2pool.go:45-80`; `leases.go:32-47,139-155`). |
| `POST /api/v2/pool/heartbeat` | `{lease_ids:[...], ttl_s}` | `{epoch, extended, unknown}`; unknown IDs do not fail the batch (`v2pool.go:81-104`; `leases.go:240-267`). |
| `POST /api/v2/pool/release` | `{lease_ids:[...]}` | `{epoch, released, unknown}`; idempotent (`v2pool.go:105-125`; `leases.go:269-285`). |
| `GET /api/v2/pool/leases` | — | Live unexpired lease table (`v2pool.go:126-138`; `leases.go:293-310`). |
| `POST /api/v2/pool/rotate` | optional `{keep_leases}` | Fleet rotate; `keep_leases` is echoed but has no effect (`v2pool.go:139-166`). |
| `GET /api/v2/pool/events?since=` | — | Long-poll ≤8 s, 250 ms slices; event ring 512, sampler 1 s; kinds `backend.up/down/starting`, `pool.rotated`, `pool.epoch` (`v2pool.go:167-192`; `leases.go:32-47,335-408`). |

Lease object (`leases.go:49-72`): `lease_id` (`lz_<n>`), `backend_id`, `proxy_url`, `public_ip`, `country`, `endpoint`, `anycast`, `epoch`, `acquired_at`, `expires_at`, `heartbeats`, `affinity`, `owner`.

### 5.2 Semantics and limits

- Leases are **non-exclusive client handles**. They do not remove a backend from rotation, and expiry does not touch the worker (`leases.go:5-17,293-310`).
- Batch acquire picks distinct `/48` prefixes within the call; `m.recent` (recently handed out by v1) seeds the seen-set. If fewer distinct healthy backends exist, it falls back to any healthy backend rather than returning 503 (`leases.go:139-230`).
- Earlier v2 bugs are fixed but important: `affinity` must not collapse the pool to one lease (ai-router deliberately omits it; see `D:/src/ai-router/internal/route/transport_pool.go:4610-4618`), and empty batches are treated by ai-router as “pool hot, wait”, not as a hard error (`transport_pool.go:4720-4755`).
- ai-router v2 uses `n=1`, `ttl_s=300` today (`transport_pool.go:5076-5082`), takes the first lease, and immediately releases any extras (`transport_pool.go:4723-4755`).
- Epoch is bumped by `Rotate`, `Retunnel`, and `RedrawOne`; clients use it to invalidate identity-keyed bans (`pool.go:625-645,705-725,860-890`).

## 6. Lane lifecycle and data plane

### 6.1 One lane, in-process

`startInprocLane` (`inproc.go:177-321`):

1. Resolve account identity from `<accounts>/<id>` (`loadWARPIdentity`, `proxiedpool.go:164-191`).
2. Create a netstack TUN with `10.0.0.2/30` plus the account's IPv6 `/128` (`proxiedpool.go:164-191`; `inproc.go:200-215`).
3. Choose the UDP transport bind:
   - `ss://` → Shadowsocks UDP-over-TCP bind (`ssbind.go:1-13,68-100`).
   - `socks5://` or bare host:port → SOCKS5 UDP ASSOCIATE bind (`socks5bind.go:1-15,78-160`).
   - empty → direct WARP UDP.
4. Configure amneziawg with fixed obfuscation parameters `jc=10,jmin=50,jmax=1000,s1=0,s2=0,h1..h4=1..4`, keepalive 10 s, `allowed_ip=0.0.0.0/0` and `::/0` (`proxiedpool.go:193-206`).
5. Wait for handshake with a **12 s** timeout (`inproc.go:250`).
6. Start SOCKS5 and HTTP proxy servers on the lane's loopback ports. Binding retries 12 times with 3 s sleep to survive TIME_WAIT/EADDRINUSE (`inproc.go:258-283`).
7. State becomes `up`; a listener failure closes both listeners and marks the lane `down` (`inproc.go:284-320`).

A lane is not one request: it is a WARP tunnel plus two multiplexing proxy listeners. Concurrency is whatever the proxy servers allow; no per-lane request queue is implemented here.

### 6.2 Egress address and `/64` accounting

- The stand probes the lane through its own HTTP listener to `https://api6.ipify.org`, 12 s timeout, and **rejects IPv4** (`strings.Count(ip, ":") < 2`) (`inproc.go:327-345`). An empty `public_ip` causes ai-router to drop the backend.
- The quota unit is the IPv6 `/64`: `egress64()` keeps the first four hextets (`inproc.go:42-52`). One lane must own one `/64`; a duplicate is redrawn, capped at 2 duplicate attempts (`inproc.go:1040-1072`).
- `/stats` reports `up`, `total`, `spares`, and per-lane `i`, `slot`, `socks`, `http`, `public_ip`, `state`, `rotations`, `nextTry`, `pathFails`, direct flag, gate fields (`inproc.go:94-148,836-860`).

### 6.3 Lane selection and spares

At startup the stand picks the `n` **freshest** account directories by mtime and treats all other usable accounts as spares (`inproc.go:520-565`).

- `nextSpare` must skip accounts already bound to any lane. The comparison uses `filepath.Base(l.Slot)` because `Slot` stores the full path; comparing the path to a bare name previously caused one account to serve several lanes (`inproc.go:50-76,634-705`).
- If the startup spare snapshot is exhausted, it rescans the accounts directory before declaring failure (`inproc.go:656-684`).
- Rotation swaps account **and** transport path. The old account is not marked spent: its identity remains valid and the next handshake draws a new `/64`; only the path/egress burned (`inproc.go:780-830`).
- A failed replacement rolls back to the old account up to 3 times with 1.5 s delays; if that fails, the lane is left failed and retried by the healer (`inproc.go:742-820`).

### 6.4 Healer and probers

- Egress prober: every 15 s, probes lanes whose `public_ip` is empty or older than 90 s; 24 concurrent probes; failures retry after 20 s (`inproc.go:996-1076`).
- External prober: 15 s tick, 16 concurrent probes of external mihomo backends (`inproc.go:1078-1090`).
- Healer: 10 s ticker, 8 concurrent handshakes; failed lane retried after 15 s; direct-lane fallback after `pathFails >= 2` (`inproc.go:1128-1175`).
- Listener watchdog: every 60 s checks every up lane's HTTP listener; a vanished listener marks the lane down and triggers heal (`inproc.go:1340-1360`).

## 7. Rotation, redraw, cooldown semantics

There is **no warp-router-side 429 cooldown**. Warp only knows up/down/starting and restart. 429 attribution, lane parking, per-IP head windows and redraw decisions live in ai-router's pool transport. Warp's job is to replace an egress that ai-router identifies as burned.

| Operation | Identity | Handshake | `/64` | Epoch | Concurrency | Result |
|---|---|---|---|---|---|---|
| `Rotate` | Next account (`restartFresh`) | New | New | ++ | Rolling, 1 s stagger; static slots skipped | `n` backends or `-1` if another rotate/redraw holds the lock (`pool.go:625-695`). |
| `Retunnel` | Same account (`restartKeep`) | New | New | ++ | Rolling, 1 s stagger; waits ≤15 s for starting slots; two collision passes | `n` or `-1` busy (`pool.go:705-858`). |
| `RedrawOne` | Same account | New | New | ++ | One slot; waits ≤12 s for `up`/`down` | `{slot,id,http_addr,state,public_ip}`; `ErrRedrawBusy` if busy; rejects static (`pool.go:860-940`). |
| In-proc stand rotate | Spare account + next path | New | New | n/a | Up to `count`; 800 ms before rebind; probe new egress | Count rotated; rollback on failure (`inproc.go:686-830`). |
| Wide rotate | Next transport node | New | New | n/a | 1.5 s rebind delay | Count rotated (`inproc.go:1243-1335`). |
| Account rotate (`PUT /accounts/rotate`) | Legacy active engine | Slot copy + reconnect | n/a | n/a | Manual/interval | Not the pool rotate; do not conflate (`service.go:2396+`, `accounts.go:253+`). |

Important measured fact encoded in the source: the `/64` is drawn by the **handshake**, not by the account. One account answered multiple handshakes with different `/64`s (`pool.go:1525-1535`). Therefore retunnel/redraw is the cheap fresh-window lever; rotating accounts is for dead/blocked identities, not for a new quota window.

In-proc duplicate `/64` behavior: an egress shared with another up lane is logged, not rejected, because the fleet has far more accounts than distinct prefixes; capacity is guarded by the prober's duplicate redraw, not by failing the rotation (`inproc.go:726-740`).

## 8. Accounts and identity

- Cap: 1000 accounts (`accounts.go:21`).
- Accounts directory: `<data>/accounts/<id>/` containing `reg.json` (`registration_id`, `token`, `private_key`), `conf.json` (`account`, `config`), `meta.json` (`id`, `created_at`, `virtual_ip`) (`accounts.go:175-220`).
- The legacy active slot is `<data>/identity`, used only by the single engine; pool workers and in-process lanes use the per-account directory directly (`accounts.go:88-100`; `config.go:166-187`).
- Registration is serial, 20–60 s jitter by default; `delay_s` overrides; 3 attempts with 30/60/90 s backoff; 429-aware; max account check is repeated under lock (`accounts.go:103-173`; `service.go:2195-2260`).
- `ActivateAccount` copies identity into the slot before reconnecting, so a failed activation does not tear down a live tunnel (`accounts.go:233-270`).
- Identity files are the **interop contract** with Go. The Rust port must read and write the same layout if both apps may run against the same data root.
- Never run two devices on one account: they tear each other down. The in-proc `slotBusy` guard exists for exactly this (`inproc.go:50-76`).

## 9. Transports, mihomo/MASQUE, external backends

- **Direct WARP**: default UDP bind; endpoint defaults differ by mode (`188.114.96.2:908` stand/wide, `162.159.192.1:2408` daemon default in `service.go`, scripts use `162.159.192.6:2408`).
- **SOCKS5 UDP transport**: `NewSocks5UDPBind` wraps datagrams in UDP ASSOCIATE; used per-slot when `pool.socks5_proxies` is configured. Per-slot path means each handshake can leave from a different mihomo node, so the assigned WARP `/64` follows that path (`config.go:72-90`; `socks5bind.go:1-15`).
- **Shadowsocks transport**: `ss://method:password@host:port`, deliberately not SIP002; AEAD via `golang.org/x/crypto`, replay window, UDP-over-TCP framing, 30 s restore cooldown after a failed open (`ssbind.go:1-13,68-140,311-337`). Dead paths: after 2 consecutive failed launches a lane heals on direct WARP (`inproc.go:87-94`).
- **mihomo/MASQUE**: not implemented in warp-router. It is an external process; the stand appends its listeners as static backends. External file format: `host:port` or `host:port|sockshost:socksport`; external lanes are probed live and are never rotated/redrawn (`inproc.go:359,437-492`). The live script uses one mihomo with 349 MASQUE listeners plus 7 backup WARP-identity processes (`start-stack-masque.ps1:7-10,25-50`).
- **Static backends in daemon mode**: `pool.static` entries `id|socks[|http][|country]`; no child process; monitor probes them and keeps them in the table; `Rotate` skips them (`pool.go:430-490,1545-1555`). A static backend that is down stays `starting` until it answers.
- **TUN/VPN mode**: separate elevated helper, one WARP identity for the machine, IPv4-only dataplane, native IPv6 blackholed; it is not pool-backed (`DESIGN_NOTES.md`, `internal/tun/manager.go:1-123`; spec `docs/compose/spec/warp-router.md` marks TUN as phase 2). Do not blend it into lane semantics.

## 10. Config and state files

| Path | Contents |
|---|---|
| `%LOCALAPPDATA%\warp-router\config.yaml` or `WARP_CONFIG` | YAML config; test instances must use `WARP_CONFIG` (`config.go:166-172`). |
| `data_dir/state.json` | Persisted active account, server, rotate mode/interval; `state.json` exists → config seeding is ignored (`config.go:173-193`; `service.go:114-220`). |
| `data_dir/accounts/<id>/` | Go-compatible WARP identity (`accounts.go:175-220`). |
| `data_dir/identity/` | Legacy active slot only. |
| `data_dir/endpoints.json` | Endpoint scanner cache: `addr`, `rtt_ms`, `scanned_at`, `colo`, country, coordinates, `dead`, fail count, last probe/OK (`scanner.go:28-55`). |
| `<accounts>/../ladder_events.jsonl` | Path-ladder bind/report events; defaults derive swap thresholds (`path-ladder.md`). |
| `wide_state.json` | Wide-mode rows `{i,node,acc,socks,http}`; separate legacy supervisor contract (`inproc.go:1210-1235`). |
| `fleet/paths_ss.txt`, `fleet/paths_free.txt`, `fleet/external_masque.txt` | Stand path/external inputs; build-relevant inputs now live in the repo (paths themselves are runtime, not build). |
| `fleet/logs/*` | Runtime logs. |

Config keys most relevant to the port (`config.go:65-115`): `pool.enabled/size/countries/base_socks/socks5_proxy/socks5_proxies/proxy_endpoint/static/rotation/rotation_ttl_s`; `api.host/port/auth_token/allow_lan`; `proxy.socks_addr/http_addr/dns/auth_mode/auth_token/max_conns/allow_lan`; `accounts.rotate_mode/interval_s`; `data_dir`; `log_level`; `warp_plus_exe`; `allow_native_ipv6`.

Token rules: API and proxy tokens are independent, auto-minted when weak/missing, minimum 32 chars; weak placeholders are replaced on load (`config.go:135-160,249-340`). Listener validation refuses non-loopback unless `allow_lan`; `auth_mode=loopback` cannot be combined with LAN listeners (`config.go:386-470`).

## 11. Proxy front contract

`internal/frontproxy/frontproxy.go`:

- Auth modes: `token` (default) or `loopback`; token ≥32 chars; SOCKS5 RFC 1929, HTTP Basic/Bearer; constant-time comparison (`:39-41,188-243,722-840`).
- SOCKS5: no-auth method accepted from client after front auth; CONNECT only; UDP ASSOCIATE returns `0x07` because no UDP dataplane exists (`:461-560`). Requests are rejected with `0x01` if no lane.
- HTTP: CONNECT tunnel or absolute-form HTTP rewrite; `Proxy-Authorization`/`Proxy-Connection` stripped; origin-form rejected; 503 `transport unavailable` if no lane (`:687-830`).
- Pick/connect: 10 s overall deadline, 5 s dial + 5 s SOCKS handshake per attempt, tries distinct healthy backends until exhausted; never dials the target directly (`:337-403`).
- Rotation modes: `per_connection`, `sticky_destination` (default, sliding 600 s TTL), `sticky_slot`; sticky choices are revalidated against live health on every pick (`pool.go:974-1090`; `config.go:91-110`).
- Connection cap: default 256 (`config.go:135-148`); over cap → 503 + Retry-After 1 (`frontproxy.go:688-699`).

## 12. Probes and timers

| Probe/timer | Period / timeout | Evidence |
|---|---|---|
| Daemon monitor | 5 s; all backends parallel | `pool.go:1353-1390` |
| Daemon trace | 4 s; `http://connectivity.cloudflareclient.com/cdn-cgi/trace`, HTTPS fallback | `probe.go:134-214` |
| Stand lane egress | 90 s refresh, 12 s timeout, 24 concurrent | `inproc.go:996-1076` |
| Stand external probe | 15 s tick, 16 concurrent | `inproc.go:1078-1090` |
| Stand healer | 10 s tick, 8 concurrent, 15–20 s retry schedule | `inproc.go:1128-1175` |
| Listener watchdog | 60 s, 1.5 s TCP dial | `inproc.go:1340-1360` |
| Handshake timeout | 12 s in-process; 30 s proxied child | `inproc.go:250`; `proxiedpool.go:250` |
| Bind retry | 12 × 3 s | `inproc.go:258-283` |
| v2 events | 1 s sampler, 8 s long-poll, 250 ms slices | `leases.go:32-47`; `v2pool.go:167-192` |
| v2 TTL | default 300 s, max 3600 s, max batch 16 | `leases.go:32-47,139-155` |
| Redraw answer wait | 12 s | `pool.go:698-700` |
| Rotation stagger | 1 s | `retunnelStagger`, `pool.go:697-700` |
| Front pick deadline | 10 s overall, 5 s dial, 5 s CONNECT | `frontproxy.go:337-403` |
| API server | read header 10 s, read 15 s, write 30 s, idle 60 s | `server.go:77-92` |

Extended handler deadlines: rotate 180 s, redraw 60 s, retunnel 3 min (`handlers.go:181-255`). ai-router's redraw client timeout is 30 s (`D:/src/ai-router/internal/route/transport_cli.go:3995-4010`); a slow kill+handshake can therefore time out client-side even though warp completed the work.

## 13. Path ladder and opencode gate

This is in the warp-router tree and affects what is published, but it is not WARP transport:

- Rust cdylib exports `add_path`, `next`, `bind`, `report`, `snapshot`, `derive` (`internal/pathladder/rust/src/lib.rs:213,237,278,297,362,419`). It drains classes in order: subscription SS, free SOCKS, direct; parks a class after a run of no-200 binds; derives `swap_after`, `max_binds`, `class_limit` from `ladder_events.jsonl` (`path-ladder.md`).
- Go gate probes every lane with an opencode-shaped request: 32 workers, 30 s OK interval, 20 s dead interval, 90 s per-lane rotation cooldown, 4 rotate workers, queue 4096, wall = 429 with `Retry-After >= 3600` (no rotate for a daily wall) (`laddergate.go:34-100,190-230,282-340`).
- Fingerprint assets are embedded in the DLL: `system_prompt.txt`, `tools.json`; `gatelts.go:54` uses uTLS for the exact ClientHello (`path-ladder.md:1-50`).
- `/api/v1/pool` sorts gate-200 lanes first but does not filter them unless strict mode; ai-router walks in order, so qualification order matters (`inproc.go:876-920`).

Port decision: absorb the ladder into `crates/gate`/`crates/pool` as native Rust modules; do not port the C ABI or the DLL loader. Keep the event-derived thresholds and gate semantics. The fingerprint/body shape belongs to the gate transport milestone, not the WARP lane supervisor.

## 14. What a one-process Rust port must preserve

### P0 — contract/behavioral parity

1. **v1 pool API byte-compatible**, especially `/api/v1/pool` GET fields, acquire flat shape, release `lease_id`, redraw body `{port}`, rotate query/body, stats keys. Go ai-router must work unchanged (`PLAN.md:96`).
2. **v2 API**: acquire wrapped `{epoch,leases}`, TTL/heartbeat, batch release, live leases, epoch, events. ai-router selects v2 when configured (`D:/src/ai-router/internal/config/config.go:181-186`; `transport_pool.go:4610-4630`).
3. **Non-exclusive lanes/leases**; no request pinning, no exclusivity, no worker replacement on lease expiry.
4. **Lane state truthfulness**: `state=="up"` only with a working listener and non-empty IPv6 `public_ip`; otherwise ai-router drops the lane.
5. **One lane = one account + one transport path + one `/64`**, with duplicate-prefix detection and bounded redraw.
6. **Handshake is the `/64` draw**; redraw/retunnel preserve the account; rotate advances identity.
7. **Failure isolation**: one lane/device failure must never take down the process or the rest of the fleet.
8. **Fail-closed front**: no direct target fallback; SOCKS `0x01`, HTTP 503; SOCKS UDP `0x07`.
9. **Auth and loopback rules**, token length, `WARP_CONFIG`/`--data-root` isolation, singleton for daemon mode.
10. **Go-compatible account files and state/config import** so cutover/shadow can share registrations and roll back.
11. **Redraw/rotate concurrency guard**, `409`/busy semantics, and a truthful "not rotated" answer. Never return success when the operation was skipped.
12. **Observability**: `/healthz`, `/api/v1/pool/health`, `/stats`, per-lane IP/colo/country/errors, v2 events/leases.
13. **Static/external egress support** for mihomo/MASQUE listeners and live probing of them.
14. **Endpoint cache/probe and zero-up rescan**; anycast means never trust static GeoIP location.
15. **Stand control ordering**: bind ctrl API before lanes and keep it answerable during handshakes/rotation.

### P1 — keep if cutover needs it

- Daemon child-worker mode and OS process supervision (can be a compatibility mode; Rust process ownership replaces Windows Job Objects).
- `pool.rotation` sticky modes for the front.
- Endpoint scanner with colo enrichment; can be simplified to cached endpoints + periodic liveness.
- Endpoint scan/deep scan API; panel/GUI-only consumers.
- Legacy single-engine mode (can be removed after panel migration).
- mihomo child supervision (optional; static external backends are the interface).

### P2 — safe to drop/defer, record in `docs/DROPPED.md`

- Wails GUI, tray, bindings, frontend dist, WebView2, autostart/firewall UI. The new panel is egui (`PLAN.md`).
- Psiphon country mode (`warp_plus_exe`, `countries`): separate product, high process count; optionally revisit as a driver.
- TUN/VPN elevated helper and IPv6/NAT routing: not pool semantics; separate phase-5 Linux/Windows decision.
- Separate `wide-inproc` mode and `wide_state.json`: fold into the single lane list; ai-router's wide merge can be retired after shadow.
- `merge_shim`/wide trace merge compatibility.
- GUI server map/deep AS13335 sweep; keep only endpoint cache and probe.
- `pool.go.bak-reap`, `.exe.bak*`, `.new.exe`, logs, `build/`, `vendor/`, node_modules for the Wails frontend.
- Dead Go helpers: `probe.Check`, `probe.CountryIP` (no production callers found), `frontproxy.StaticPicker` legacy-only, `keep_leases` flag behavior (echoed, inert), `pool.Anycast` on leases (field is never set on the live backend).
- Stand's unauthenticated control API as a security posture: preserve the routes but require bearer on the Rust port; Go clients already send it.

## 15. Known traps (verified in source)

1. **Hardcoded stats ports.** `/api/v1/pool/stats` reports `api=http://127.0.0.1:8787`, `front_http=8118`, `front_socks=1080` regardless of configured addresses (`service.go:1080-1090`). Do not use this endpoint to discover actual test ports.
2. **Two control ports.** Live stand is `8788`, daemon is `8787`; test API is `18787`. The stand has no auth (`inproc.go:833-949`; scripts).
3. **`Anycast` lease field is always false** because no code assigns `Backend.Anycast`; only `Snapshot`/`Acquire` copies set the *copy* (`pool.go:1124-1180,1294-1300`). v2 `Lease.Anycast` copies `b.Anycast` (`leases.go:206`). If ai-router ever trusts it, it lies. Emit correct values in the Rust port.
4. **v2 batch distinctness is per call only.** `AcquireLeases` does not update `m.recent`; v1 `Acquire` does (`leases.go:160-165`; `pool.go:1160-1170`). Non-exclusive leases can point at the same backend across concurrent calls.
5. **v2 empty batch contract mismatch.** ai-router treats `200 {leases:[]}` as “pool hot, wait” (`transport_pool.go:4720-4755`), while Go's current v2 handler returns `409 NO_HEALTHY_BACKEND` when no healthy backend (`v2pool.go:67-72`; `leases.go:229-231`). Either behavior can be argued, but the Rust port must match whichever contract tests are frozen in `docs/CONTRACTS.md`.
6. **Lease TTL is not a reservation.** Expiry returns nothing to a free set and never kills a worker; all leases are advisory handles (`leases.go:5-17,293-310`).
7. **Rotate/Retunnel return `-1` when busy**, not a count. Callers must not interpret `-1` as “rotated” (`pool.go:625-632,705-712`). Redraw returns `ErrRedrawBusy`.
8. **Kill must be followed by reap/wait.** A worker that ignores kill parks rotation; `killAndReap` bounds this at 5 s but leaves it unreaped (`pool.go:601-620`). Rust must own child lifetimes or use a job object if mihomo/child processes remain.
9. **Rebind after stop is asynchronous.** Listeners keep TIME_WAIT; immediate rebind → `Only one usage of each socket address`. The Go stand retries 12×3 s and sleeps 800 ms/1.5 s in rotation (`inproc.go:258-283,714-720`; `pool.go:1650-1665`).
10. **Stale monitor results.** A probe from a previous generation must not mutate the new lane. Compare index/pointer/`gen` under the lock (`pool.go:1394-1400,1482-1490`).
11. **Static backends are not restartable.** They stay `starting` until they answer; `Rotate` skips them; `RedrawOne` rejects them (`pool.go:1515-1560,860-875`).
12. **Rotate endpoint advance uses a global `restarts` counter.** Initial assignment is `slotEndpoint(i)`, every respawn is `slotEndpoint(i+restarts)`; with a short endpoint list and concurrency this is a shared sequence, not per-slot (`pool.go:1690-1705`).
13. **The stand probe rejects IPv4.** `api6.ipify.org` plus `strings.Count(ip, ":") < 2` means an IPv4-only egress never gets a `public_ip` and is silently dropped by ai-router (`inproc.go:327-345`).
14. **Duplicate accounts tear down devices.** Account names are directory basenames; any `slotBusy` comparison using the full path returns “free” and lets one identity serve several lanes (`inproc.go:50-76`). The same applies to Rust if `Slot` is stored as a path.
15. **Ports collide across test instances.** Base SOCKS 8120 / HTTP +500, front 1080/8118, legacy engine 1091/1092, stand 8000+/9400+, wide 9700+/94xx, test 28000+. Never use live ports for a stand (`PORTS.md`; `config.go:65-75`).
16. **API body strictness.** `DisallowUnknownFields` + 1 MiB means any new client field must be added to the Rust DTO exactly; ai-router v2 currently sends only `n` and `ttl_s` (`server.go:144-149`).
17. **HTTP write timeout vs long operations.** The base server kills at 30 s; rotate handlers extend to 180 s; ai-router clients may still use 30 s. Do not hide long work in a normal handler.
18. **TUN is not a pool lane.** TUN mode is one identity for the whole machine, IPv4-only, with deliberate IPv6 blackhole; mixing it with pool semantics breaks the `1 lane = 1 /64` model (`DESIGN_NOTES.md`; `internal/tun/manager.go`).
19. **MASQUE is external.** warp-router has no MASQUE code; it only consumes mihomo listeners. If the Rust port drops mihomo, it loses the CF-native external egress class. If it keeps mihomo, it must supervise one process and still probe every listener; 1138 dead entries were observed in an earlier external file (`inproc.go:437-492`).
20. **SS path capacity is mostly dead.** The live fleet tolerates dead paths for only 2 launches; after that it heals direct. Do not treat a path file as a guaranteed egress source (`inproc.go:87-94`).
21. **`accounts/rotate` is not pool rotate.** The former rotates the active slot/legacy engine; the latter respawns pool identities. `SetRotate` persists into `state.json`; pool rotation is runtime-only (`service.go:2396+`; `config.go:57-65`).
22. **Zero-up rescan is deliberately slow.** 6 consecutive zero cycles + 3 min from start + 5 min debounce. A quick start with 0 up is not an outage (`pool.go:1517-1530`).
23. **Path ladder is optional in code, but essential to capacity quality.** Without it the stand publishes lanes that completed a handshake but fail the opencode gate; with strict mode off, ai-router still receives them, sorted after gate-200 lanes (`inproc.go:876-920`; `path-ladder.md`).
24. **The in-proc front has no max-connections accounting.** Unlike the daemon front, the stand relies on the OS and ai-router; do not assume a 256-connection cap there.

## 16. Dead/duplicated code and artifacts

- `internal/pool/pool.go.bak-reap` (59.2 KB): stale backup, not compiled.
- Root `build/warp-router-stand*.exe`, `.bak_*`, `.new.exe`, `warp-router.exe`, `warp-router-cli.exe`, `warp-plus.exe`: built binaries.
- `dist/`, Wails `frontend/`, `wailsjs/`, `node_modules/`, `build/bin`: GUI stack, not needed for a headless Rust daemon/panel.
- `vendor/`: Go dependency vendor tree; no Rust build role.
- `probe.Check` and `probe.CountryIP`: defined but no production callers; `Trace`/`TraceHTTP` are the live probes.
- `frontproxy.StaticPicker`: only legacy single-engine path (`frontproxy.go:51-60`, `service/secure_proxy.go:51`).
- `wide-inproc`: duplicates lane lifecycle with a different state file; fold into one supervisor.
- `keep_leases` in v2 rotate: parsed and echoed, no effect on behavior (`v2pool.go:139-166`).
- `Affinity`: stored in lease, never used to pick (`leases.go:60-64,200-210`).
- `Anycast` on `Lease`: field exists but is never true in practice.
- `psiphon` country worker branch: whole alternate spawn/restart path, live only if `warp_plus_exe` + countries configured (`pool.go:430-465,1590-1635`).

## 17. Suggested Rust landing (for CoderPool)

- `crates/pool/src/lane.rs`: extend the existing `Lane`/`LaneSeed` with `Down`, `Failed`, `Rotating`, `next_retry`, `path_fails`, `gate` fields, and `/64` helpers. It already has `BackendView` and static parsing (`rust-router/crates/pool/src/lane.rs:1-392`).
- `crates/pool/src/driver.rs`: keep `MockDriver`/`StaticDriver`; add:
  - `WarpDriver`: start/probe/stop an in-process WARP device; returns `ProbeInfo { public_ip, colo, country, endpoint }`.
  - `ExternalDriver`: static mihomo/MASQUE listener, probe through HTTP CONNECT, never rotate.
  - A transport bind abstraction for direct UDP / SOCKS5 UDP / Shadowsocks.
- `crates/pool/src/lease.rs`: v1 flat acquire/release plus v2 registry, epoch, events; preserve `lz_` IDs and non-exclusive semantics.
- `crates/pool/src/api.rs`: axum v1/v2 routes, bearer auth, strict JSON, extended deadlines for long operations.
- `bins/wrouter`: config/state importer, data-root isolation, singleton, health/stats, stand-compatible `/stats`, `/api/v1/pool`, `/api/v1/pool/redraw`.
- **Ownership blocker:** the WARP userspace dataplane is not owned by `crates/pool` today. `crates/net` belongs to CoderGate. The Rust pool needs either a new `crates/warp` (owned by CoderPool) or an agreed `crates/net` interface. The plan's gate expects `Go arouter both modes work against the Rust pool for 2 h`, so this must be resolved before Phase 2 acceptance (`PLAN.md:87-96`).

## 18. Verification commands and observed results

**Observed results: none.** This was a read-only investigation; I did not run `go test`, `cargo check`, a stand, or any live probe. The commands that should gate the eventual implementation are:

```powershell
# from rust-router
$env:CARGO_HOME='D:/Rust/cargo'
$env:RUSTUP_HOME='D:/Rust/rustup'
$env:PATH='D:/Rust/cargo/bin;C:/msys64/ucrt64/bin;' + $env:PATH
$env:TEMP='D:/OMP_TMP/rr-build'; $env:TMP='D:/OMP_TMP/rr-build'
$env:CARGO_TARGET_DIR='D:/rr-target-coderpool'
cargo check --workspace
cargo test -p rr-pool
```

Acceptance per plan:

- wrouter API `127.0.0.1:18787`, lanes `28000-28099`; every test process uses its own `--data-root .run/<name>/`.
- Go ai-router against the Rust pool for 2 h, both `mode: cli` and `mode: pool`, 0 5xx.
- v1/v2 contract matrix, including heartbeat and epoch after rotate.
- `kill -9` leaves no orphan lane listeners.
- Redraw on one up lane leaves the other lanes serving; duplicate `/64` redraw bounded.
- No live-port use: `9001`, `8787`, `8750-8769`, `8250-8269`, `17890`, `1080`, `8118`.

## 19. Blockers / open questions

1. **WARP dataplane ownership is unresolved.** Without a native userspace WG + netstack, a one-process Rust port can expose only mock/static lanes, not real WARP egress.
2. **Contract freeze depends on `docs/CONTRACTS.md`.** It was not read (not in the repo listing at investigation time). The v2 empty-batch behavior and auth on the stand API need an explicit decision there.
3. **Live fleet wiring is script-defined, not config-defined.** The canonical `8788` stand and external MASQUE files are in the worktree; `D:\omp_watch` holds the mihomo configs. Those are runtime inputs, not build inputs, but a migration must import them deliberately.
4. **Path ladder/gate ownership.** The existing Rust DLL is a ready reference, but `crates/gate` belongs to CoderGate. CoderPool should not reimplement the fingerprint in `crates/pool`; coordinate the gate API.
5. **Go-compatible state migration.** The port must either import `state.json`/`config.yaml`/accounts or run with a separate data root for shadow; both need explicit acceptance.
