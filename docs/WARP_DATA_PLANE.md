# WARP data plane (`crates/warp`, crate `rr-warp`)

Status: implemented, live-verified 2026-12-11. One process holds many independent
WARP tunnels, userspace TCP stacks and loopback proxy fronts; there is no child
process per lane and no TUN/administrator requirement.

This crate deliberately contains no pool accounting, policy, HTTP API or UI.
`rr-pool` owns those. The seam is `WarpDriver` (synchronous) or `WarpLane`
(async).

## 1. What is real

- Cloudflare WARP registration (`POST /v0a2158/reg`) with a fresh X25519 key,
  saved in the same `reg.json` / `conf.json` / `meta.json` layout as the Go
  stand, so existing account directories can be reused.
- A real WireGuard tunnel to Cloudflare using `boringtun` over a direct UDP
  socket. Handshake, keepalive, rekey and timers are boringtun's.
- A real userspace IPv4/IPv6 TCP stack using `smoltcp` (`Medium::Ip`), so TCP
  connections terminate inside the process and stream through the tunnel.
- Real SOCKS5 `CONNECT` and HTTP `CONNECT` / absolute-form fronts bound to
  per-lane loopback ports, relaying bytes with `copy_bidirectional`.
- Real egress measurement through the tunnel (`/cdn-cgi/trace` by IPv6
  literal), giving public IPv6, `/64`, colo, country, `warp=on` and latency.
- Endpoint selection: registration endpoint first, then anycast fallbacks,
  each attempt with a fresh `Tunn`; a separate `probe_endpoint` health check.
- Rotation: same-account re-handshake (`retunnel`/`redraw`) and spare-account
  rotation (`rotate`), both rebinding the same listeners.

Not implemented (recorded here, not hidden): MASQUE, AmneziaWG obfuscation,
SOCKS5 UDP ASSOCIATE, a TUN/VPN mode, account activation against a separate
slot, tunnel-internal DNS, and colo selection by an upstream SOCKS path.

## 2. Architecture

```
lane slot (rr-pool)
  |
  |-- WarpLane / WarpDriver
        |
        |-- registration cache: accounts/<id>/{reg.json,conf.json,meta.json}
        |-- tunnel: boringtun Tunn <-- UDP --> 162.159.192.x:2408 / :908
        |-- stack: smoltcp IF (v4/32 + v6/128, default routes, Medium::Ip)
        |     |-- TCP socket per proxied connection, bounded buffers
        |     `-- per-lane semaphore: max 256 live connections
        |-- SOCKS5 listener 127.0.0.1:<socks>  (CONNECT only)
        `-- HTTP listener   127.0.0.1:<http>   (CONNECT + absolute-form)
```

Key implementation files:

| File | Responsibility |
|---|---|
| `crates/warp/src/account.rs` | registration, identity files, account listing, key parsing |
| `crates/warp/src/transport.rs` | endpoint candidates, WireGuard handshake, endpoint health |
| `crates/warp/src/netstack.rs` | smoltcp device/interface, TCP dials, streaming, connection cap |
| `crates/warp/src/proxy/socks5.rs` | SOCKS5 CONNECT front |
| `crates/warp/src/proxy/http.rs` | HTTP CONNECT and absolute-form front |
| `crates/warp/src/lane.rs` | one lane: start / probe / rotate / stop |
| `crates/warp/src/driver.rs` | synchronous pool-facing driver and account selection |

Memory shape per lane: one UDP socket, two TCP listeners, one smoltcp
interface, one tokio task for the stack and two listener tasks. Per active
connection: two `tcp_buffer` buffers (64 KiB each by default) plus two bounded
8-chunk channels. Idle lanes allocate no TCP buffers. The per-lane
`max_connections` cap (default 256) bounds the worst case even if pool
accounting drifts.

## 3. Live measured result

Setup: fresh WARP free account registered by this crate into
`D:/OMP_TMP/2026-12-11_warp-dataplane/accounts`, direct UDP data plane, host
uplink in Moldova. No account or key from the live 8787/9001 stack was used.

```
host direct egress: 62.221.64.128
endpoint health: endpoint=162.159.192.10:2408 ok=true rtt=20ms
WARP handshake=7ms probe=73ms
  ip=2a09:bac5:48f4:682::a6:13
  /64=2a09:bac5:48f4:682::/64
  colo=KIV country=MD warp=on
  endpoint=162.159.192.10:2408
HTTP absolute-form egress: 2a09:bac5:48f4:682::a6:13
HTTP CONNECT egress:       2a09:bac5:48f4:682::a6:13
SOCKS5 CONNECT egress:     2a09:bac5:48f4:682::a6:13
rotate (same account): handshake=8ms
  ip=2a09:bac5:48f1:682::a6:11  /64=2a09:bac5:48f1:682::/64
```

The first cold lane on this machine took 567 ms for the handshake; warm lanes
are single-digit to low-hundreds of milliseconds. All measured lanes exited
via Cloudflare `KIV` (Chisinau) with country `MD`, including a 50-lane run.

Exact live commands (PowerShell-compatible paths, bash syntax):

```bash
export RUSTUP_HOME=D:/Rust/rustup CARGO_HOME=D:/Rust/cargo
export CARGO_TARGET_DIR=D:/rr-target-warp
cd D:/С_PROJECTS/rust-router

# unit tests (live tests skip without env)
cargo test -p rr-warp

# register one fresh device
cargo run -p rr-warp --example register -- D:/OMP_TMP/<session>/accounts

# one lane, HTTP + CONNECT + SOCKS + rotation through a public trace endpoint
WARP_ACCOUNT_DIR=D:/OMP_TMP/<session>/accounts/<id> \
  cargo test -p rr-warp --test live_warp -- --nocapture

# synchronous driver: two lanes, spare-account rotate, same-account retunnel
WARP_ACCOUNTS_DIR=D:/OMP_TMP/<session>/accounts \
  cargo test -p rr-warp --test live_driver -- --nocapture

# memory / multi-lane one-process bench
cargo run -p rr-warp --example lane_bench -- D:/OMP_TMP/<session>/accounts 10
```

### RSS table

All numbers are process working set (`GetProcessMemoryInfo`) for the test or
example process, debug profile. `lane_bench` does not stop lanes until the end.

| Lanes in one process | RSS | Marginal cost | Evidence |
|---:|---:|---:|---|
| 0 (process baseline) | 6.3 MiB | - | local `lane_bench 5` |
| 5 | 12.5 MiB | +6.1 MiB total, 1.2 MiB/lane | local run |
| 10 | 19.3 MiB | 1.2 MiB/lane | independent parent run |
| 50 | 20.8 MiB | allocator-warm; all 50 KIV IPv6 | independent parent run |

After stopping 5 lanes RSS fell to 11.7 MiB (allocator retains the rest).
This is not a per-lane thread or process model: 50 lanes still fit in ~21 MiB
of working set in the debug build. The practical lane count is bounded by
account supply, listener ports (`28000-28099` gives 100 lanes per block in the
test plan), file handles (3 per lane) and CPU, not by 43 MB-per-child.

## 4. Account format

`accounts/<id>/`:

- `reg.json`: `registration_id`, `token`, `private_key` (base64 X25519).
- `conf.json`: `account` (Cloudflare account object) and `config` with
  `peers[0].public_key`, `endpoint.v4/v6/host/ports`, and
  `interface.addresses.v4/v6` plus optional `services`.
- `meta.json` (optional): `id`, `created_at`, `virtual_ip`.

`rr_warp::register(dir)` performs a fresh registration and writes all three.
`rr_warp::list_accounts(dir)` returns valid directories newest first (same
freshest-first rule as the Go stand). `Identity::load(path)` accepts a
supplied bundle. Private keys are written with mode `0600` on Unix; on Windows
they inherit the directory ACL, so keep the accounts directory private.

One account must not back two live lanes: two WireGuard devices on one
registration tear each other down. `WarpDriver` enforces one account per live
slot by canonical path. The pool should also avoid duplicate `/64` groups:
in one measured run two different accounts both drew
`2a09:bac5:48f5:682::/64`; that is legal WARP behavior, and the Go stand
redraws duplicates. `EgressInfo.group64` exposes the value for that policy.

## 5. Endpoint and colo limits

- Direct UDP endpoints are anycast. Changing between
  `162.159.192.10:2408`, `162.159.192.3:2408`, `188.114.96.2:908` and the
  other built-ins did not change the measured colo: all runs landed on `KIV`.
  The colo is selected by Cloudflare from the UDP source address.
- To obtain another country/colo, the Go stand dials the WireGuard endpoint
  through a per-slot SOCKS5 UDP ASSOCIATE proxy. That transport is not in this
  slice; direct UDP gives one geography (the host's).
- `probe_endpoint` reports handshake RTT only; it is not a packet-loss or
  throughput test.
- The probe requires IPv6 by default (`LaneConfig.require_ipv6 = true`), as
  the Go stand rejects IPv4-only egress. `public_ip` is the real address from
  the trace, `group64` is the first four IPv6 hextets, and `colo`/`country`
  come from the same trace.
- Host-name resolution inside the fronts currently uses the host resolver
  with IPv6 preference and a 120 s cache. If Windows has no usable global IPv6
  route, `getaddrinfo` can return A records only; the front then exits through
  the WARP **IPv4** address, which is shared across lanes. The probe still
  measures the IPv6 `/64` via a literal. This is the remaining parity gap with
  the Go stand (whose resolver runs inside the netstack). Until tunnel DNS is
  added, either target IPv6 literals from the fronts or treat IPv4 front
  traffic as out-of-account shared egress.

## 6. `rr-pool` integration recipe

The workspace already lists `crates/warp` as a member. Add the dependency to
`crates/pool`:

```toml
rr-warp = { path = "../warp" }
```

`rr-pool` already has a synchronous `LaneDriver` trait. A thin adapter is
enough; do not move accounting into this crate.

```rust
use rr_warp::{loopback, EgressInfo, WarpDriver, WarpDriverConfig};

struct WarpLanes(WarpDriver);

impl rr_pool::LaneDriver for WarpLanes {
    fn name(&self) -> &'static str { "warp-inproc" }

    fn start(&self, lane: &rr_pool::LaneRuntime) -> Result<rr_pool::ProbeInfo, String> {
        let socks = lane.socks.parse().map_err(|e| format!("socks: {e}"))?;
        let http = lane.proxy.parse().map_err(|e| format!("http: {e}"))?;
        let e = self.0.start(lane.slot, socks, http)?;
        Ok(rr_pool::ProbeInfo {
            public_ip: e.public_ip,
            colo: e.colo,
            country: e.country,
            endpoint: e.endpoint,
        })
    }

    fn probe(&self, lane: &rr_pool::LaneRuntime) -> Result<rr_pool::ProbeInfo, String> {
        let e = self.0.probe(lane.slot)?;
        Ok(rr_pool::ProbeInfo {
            public_ip: e.public_ip,
            colo: e.colo,
            country: e.country,
            endpoint: e.endpoint,
        })
    }

    fn stop(&self, lane: &rr_pool::LaneRuntime) { self.0.stop(lane.slot); }
}
```

Initialization:

```rust
let driver = WarpDriver::new(WarpDriverConfig {
    accounts_dir: data_dir.join("accounts"),
    ..Default::default()
})?;
// lanes i -> 127.0.0.1:(socks_base+i) and 127.0.0.1:(http_base+i)
```

Operational rules:

1. `WarpDriver` owns a small tokio runtime and blocks for the duration of a
   start/probe/rotate. Call it from the pool manager thread, not from inside a
   tokio runtime (use `WarpLane` directly in async code). Cold start is ~0.2-2 s
   per lane; probes are ~10-100 ms warm.
2. Bind test lanes only in `28000-28099` (test plan). Use `loopback(0)` for
   ephemeral ports in unit tests.
3. `start` picks the newest account not used by another live slot, handshakes,
   starts both fronts and probes; it returns only when the egress is real.
4. `probe` is side-effect free and keeps the address. Poll it periodically
   (the Go stand uses 15 s); call `rotate` (spare account) or `retunnel` /
   `redraw` (same account, cheap fresh `/64`) on failure.
5. `ProbeInfo` does not carry `group64`/latency. Either extend the shared
   `ProbeInfo` or read `driver.status(slot)?.last_egress` for `group64`,
   `latency_ms`, `handshake_ms`.
6. `stop`/`stop_all` abort both fronts and the stack; dropping the driver also
   aborts. No child process is left behind.
7. Registration is out-of-band and must be throttled/backed off by the account
   manager; `register` itself is one serial request. Keep one account per lane
   and never share a registration between slots.

## 7. Failure layers and diagnosis

The live run passed every layer; the first failing layer was none. When a lane
does fail, errors map to these layers in order:

| Layer | Symptom / error prefix | Check |
|---|---|---|
| registration HTTPS | `registration: ...` | direct TCP 443 to `api.cloudflareclient.com`; body/status in error |
| endpoint DNS | `Endpoint("resolve ...")` | endpoint literal reachable; use a literal from `DEFAULT_ENDPOINTS` |
| WireGuard UDP | `HandshakeTimeout(12s)` | outbound UDP 2408/908; endpoint health via `probe_endpoint` |
| smoltcp route/TCP | probe `trace: ...` / dial timeout | IPv6 literal trace `2606:4700:4700::1111`; per-lane probe |
| host-name resolution | front 502 while probe is green | host resolver returned IPv4/invalid; use IPv6 literal or add tunnel DNS |
| front bind | `bind ...` after retries | leftover listener / port collision; SO_REUSEADDR is set |

`tracing` debug logs from `rr-warp` show `WARP handshake complete`,
`WARP endpoint failed`, `wireguard ...` and dial events.

## 8. Tradeoffs

- `boringtun + smoltcp` is a small, auditable userspace stack that works with
  plain WireGuard. It does not provide gVisor's full POSIX socket coverage:
  only outbound TCP is implemented; SOCKS5 UDP ASSOCIATE and inbound
  connections are absent.
- Plain WireGuard worked to Cloudflare from this host. If a network blocks
  plain WireGuard, the next step is AmneziaWG obfuscation or MASQUE; neither
  is implemented here.
- Fronts are unauthenticated and loopback-only. Never expose their ports.
- The front resolver is host DNS (see section 5). This is the one known
  correctness gap versus the Go stand for hostname traffic.
