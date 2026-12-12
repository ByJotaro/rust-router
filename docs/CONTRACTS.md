# CONTRACTS - frozen wire surfaces

Status: **frozen v1**, 2026-12-11. Owner: CoderStore (`crates/store`, this
document). Implementations: CoderPool (`bins/wrouter`), CoderGateway
(`bins/arouter`), CoderPanel (`crates/ui`, `bins/panel`).

Normative sources read for this freeze:

- pool: `D:/С_PROJECTS/warp-router/.worktrees/impl/internal/{server,pool,service,config,accounts,activity,connlist,scanner}`
- gateway/UI: `D:/src/ai-router/internal/{gateway,gui,store,config,events}`
- shared Rust DTOs: `crates/common/src/lib.rs`
- config and SQLite schema: `crates/store/src/{config,schema,db}.rs`

Any change to a field name, JSON type, status code, or semantic below requires
editing this file first and notifying all three implementers.

---

## 0. Conventions shared by every API

### 0.1 Transport and encoding

- HTTP/1.1, JSON UTF-8, `Content-Type: application/json`.
- Control listeners bind loopback only (`127.0.0.1`) unless the config sets
  `allow_lan: true` explicitly. A non-loopback bind without that flag is a
  startup error.
- Field names are `snake_case`. Unknown request fields are rejected on v2 pool
  endpoints (`DisallowUnknownFields`) with `400 BAD_REQUEST`; v1 endpoints
  reject only malformed JSON. UI endpoints reject unknown fields too.
- Request bodies are capped at **1 MiB** on control/UI paths. `413` is
  `PAYLOAD_TOO_LARGE`.
- Empty JSON bodies are accepted where the Go schema tolerated
  `ContentLength == 0` (connect, pool set, scan, v2 rotate). A body with
  unknown keys is still an error.

### 0.2 Auth

All control and UI endpoints except the two health probes require:

```
Authorization: Bearer <token>
```

- `wrouter` token: `api.auth_token` (`config.yaml`, 64 hex on first run).
- `arouter` control/UI token: `admin_token` (`config.yaml`, 64 hex).
- Comparison is constant-time. Missing/empty/malformed header: `401`
  `UNAUTHORIZED` (v1 error envelope uses `code: "Unauthorized"`).
- Tokens never appear in a response body, log line, URL, or error message.
- The OpenAI data plane (`/v1/*`) on `arouter` accepts either the admin token
  or a configured virtual key; that surface keeps the OpenAI error shape
  (section 3.6), not the control envelope.

Public probes:

| Daemon | Method/path | Response |
|---|---|---|
| both | `GET /healthz` | `{"ok":true,"version":"…"}`; wrouter adds `proxy_active`,`proxy_requests`,`proxy_failures`,`proxy_rejected` |
| both | `GET /api/v1/health` | `{"ok":true,"version":"…"}` (authenticated on wrouter; public on arouter by convention) |

`/healthz` must never expose pool topology, accounts, tokens, or provider
catalog.

### 0.3 Error envelope

Control/UI errors:

```json
{"error":{"code":"CONFLICT","message":"human readable","request_id":"..."}}
```

- `code` is stable and machine-readable; `message` is for humans and may
  change. `request_id` equals the inbound `X-Request-ID` or a generated one.
- v1 pool endpoints are the exception: their `code` is the Go HTTP status
  text (`Unauthorized`, `Conflict`, `Bad Request`, `Not Found`,
  `Method Not Allowed`, `Internal Server Error`) and there is no `request_id`.
  This is frozen for byte-compatible Go clients. New code uses v2/UI.
- `Retry-After` is set on `429` and `503` where a retry is possible.
- Error responses never include stack traces, filesystem paths, tokens, keys,
  or upstream bodies.

Shared codes:

| HTTP | code | meaning |
|---:|---|---|
| 400 | `BAD_REQUEST` | malformed JSON, unknown field, missing required value |
| 401 | `UNAUTHORIZED` | missing/invalid token |
| 403 | `FORBIDDEN` | valid token, admin-only action |
| 404 | `NOT_FOUND` | unknown path/job/row |
| 405 | `METHOD_NOT_ALLOWED` | method not in route table |
| 409 | `CONFLICT` | state changed under the request |
| 409 | `IDEMPOTENCY_CONFLICT` | same `Idempotency-Key`, different body |
| 413 | `PAYLOAD_TOO_LARGE` | body over 1 MiB |
| 429 | `RATE_LIMITED` | local limiter or quota |
| 500 | `INTERNAL` | unexpected failure |
| 503 | `UNAVAILABLE` | dependency/state not ready |
| 504 | `GATEWAY_TIMEOUT` | upstream/cleanup exceeded its deadline |

Pool v2 adds `POOL_NOT_ENABLED`, `NO_HEALTHY_BACKEND`, `COUNTRY_UNSUPPORTED`
(section 2). v1 uses `Conflict` for all three.

Internally every upstream 429 is classified with
`rr_common::GateErrorKind` (`shape|session|group|account|short_window|
transport|pool_empty`). That classification is not a new wire field: the
client sees the HTTP status and `Retry-After`, and only the gateway may turn
it into a retry/rotation action. Do not collapse every 429 into one kind.

### 0.4 IDs, time, money, tokens

- Timestamps: RFC3339 UTC with seconds precision, `YYYY-MM-DDTHH:MM:SSZ`.
  Unix seconds are integers only where the Go shape already used them
  (`acquired_at`, `expires_at`, `at`, `up_at`, `started_at`, `last_*_at`).
- `rid`: request correlation id, opaque string. The gateway accepts an inbound
  `X-Request-ID`; otherwise it generates one. Every response echoes
  `X-Request-ID`.
- `lease_id`: v2 mints `lz_<monotonic int>` and never reuses it after
  expiry/release; v1 deliberately uses the reusable backend id (for example
  `b0`) for compatibility.
- Money is **integer USD cents** (`cost_usd`, `cost_cents`, `budget_usd`,
  `usage_usd`, `cost_per_1m_*` are decimal dollars only in YAML config).
  A turn's `cost_cents` is `round((prompt_tokens*cost_per_1m_in +
  completion_tokens*cost_per_1m_out)/1_000_000*100)`, using the price row of the
  effective provider; no price row means `0`, never an invented price.
- Token counters are raw integers; `total_tokens` in UI views is
  `prompt + completion` unless a view says otherwise.
- Percent fields are `0.0..1.0`; `-1.0` means unlimited/not applicable.
- Empty strings are emitted where Go used `string` without `omitempty`.
  Optional fields are `null` only where the shared `Lane` type uses
  `Option<String>`; otherwise omitted (`omitempty`).

### 0.5 Idempotency

Applies to every **mutating** UI/control request (`POST`, `PUT`, `DELETE`)
that changes config, keys, accounts, logs, or pool identity. It does not
apply to `GET`/`HEAD` and is not retrofitted onto v1 pool acquire.

- Client header: `Idempotency-Key: <8..200 printable ASCII>` (optional).
- Server scope: daemon + method + path + SHA-256 of the raw body. Header
  values are not part of the key except `Idempotency-Key` itself.
- First execution stores `(status, content_type, body)` for **24 h**.
- Replay with the same key and body returns the stored status/body and
  `Idempotency-Replayed: true`; no side effects run twice.
- Same key, different body: `409 IDEMPOTENCY_CONFLICT`, no side effect.
- Missing header: no dedupe. A retry may repeat a side effect; clients must
  use the header for account creation, key rotation, config save, pool rotate,
  and log clearing.
- `heartbeat` and `release` are naturally idempotent without the header.
- `arouter` `/v1/chat/completions` uses a different mechanism:
  `idempotency.enabled` + `X-Request-ID`/body hash with
  `idempotency.ttl_seconds` (default 5 s). It does not use
  `Idempotency-Key`.

### 0.6 SSE framing

Live event stream on both daemons:

```
GET /api/v1/ui/events?since=<cursor>
Accept: text/event-stream
```

Response `200`, `Content-Type: text/event-stream`, `Cache-Control: no-cache`,
`X-Accel-Buffering: no`, `Connection: keep-alive`.

```
retry: 3000

id: 41
event: status
data: {"daemon":"wrouter","…":true}

: keepalive
```

- `id` is the durable event cursor (SQLite `events.id` in `rr-store`). It is
  strictly increasing per daemon.
- `data` is exactly one JSON object on one line (no embedded raw newlines).
- `event` names are in section 3.2 (arouter) and 4.2 (wrouter).
- `since` or `Last-Event-ID` selects `id > cursor`. Header wins when both are
  present. Invalid/missing cursor = 0 (oldest retained event).
- Server sends an immediate `status` snapshot, then changes and at most one
  status per second. A `: keepalive` comment every 15 s keeps proxies open.
- If the requested cursor is older than the 24 h detail retention, send
  `event: gap` with `{"dropped_before":<cursor>,"oldest":<id>}` before replaying
  from the oldest available event.
- Delivery is at-least-once across reconnects. Clients dedupe by `id`.
- The stream never sends the OpenAI `data: [DONE]` sentinel; that belongs to
  `/v1/chat/completions` only.

### 0.7 Pagination and limits

- List limits are clamped: default 200, max 5000 (`requests`, `logs`,
  `events`), default 200, max 1000 (`activity`, `logs`). Out-of-range values
  are clamped, not rejected.
- Keyset pagination is `before_id` (exclusive) on request logs. The response
  `next_before_id` is the smallest returned id when the page is full, else
  `null`.
- `since` cursors are exclusive (`id > since`).

---

## 1. warp-router pool API v1 (frozen byte-compatible)

Base: `http://127.0.0.1:18787` in tests, `http://127.0.0.1:8787` live.
All paths below require the bearer token except `/healthz` and (per current
Go code) `/api/v1/health`.

### 1.1 Route table

| Method | Path | Success | Request | Response |
|---|---|---|---:|---|
| GET | `/api/v1/health` | 200 | - | `{"ok":true,"version":string}` |
| GET | `/healthz` | 200 | - | `{"ok":true,"version":string,"proxy_active":bool,"proxy_requests":int,"proxy_failures":int,"proxy_rejected":int}` |
| GET | `/api/v1/status` | 200 | - | `Status` (1.2) |
| POST | `/api/v1/connect` | 202 | `{"server"?:string}` | `{"status":"connecting"}`; 409 on an active connect |
| POST | `/api/v1/disconnect` | 200 | - | `{"status":"disconnected"}` |
| POST | `/api/v1/mode` | 200 | `{"mode":"proxy"\|"vpn"}` | `{"mode":string}`; 400 invalid |
| GET | `/api/v1/logs?n=200` | 200 | - | `{"logs":[string]}` (oldest first) |
| GET | `/api/v1/servers` | 200 | - | `{"servers":[Endpoint]}` (1.3) |
| GET | `/api/v1/activity?n=200` | 200 | - | `[ActivityEntry]` (1.3) |
| GET | `/api/v1/connections` | 200 | - | `{"count":int,"connections":[Conn]}` (1.3) |
| GET | `/api/v1/pool` | 200 | - | `PoolStatus` (1.4) |
| POST | `/api/v1/pool` | 200 | `{"enabled":bool,"size":int,"strategy"?:"round_robin","countries"?:[string]}` | `PoolStatus`; 400 bad strategy/body; 409 pool busy |
| POST | `/api/v1/pool/acquire` | 200 | - | `AcquireV1` (1.4); 409 no pool/no egress |
| POST | `/api/v1/pool/release` | 200 | `{"lease_id":string}` | `{"released":true}`; 400 missing id; 409 unknown |
| POST | `/api/v1/pool/rotate` | 200 | - | `{"rotated":true,"respawned":int}`; 409 rotate busy |
| POST | `/api/v1/pool/redraw` | 200 | `{"slot"?:int,"port"?:int,"id"?:string}` (at least one) | `{"redrawn":true,"slot":int,"id":string,"http_addr":string,"state":string,"public_ip"?:string}`; 400/409 |
| POST | `/api/v1/pool/retunnel` | 200 | - | `{"retunneled":true,"respawned":int}`; 409 busy/burned |
| GET | `/api/v1/pool/stats` | 200 | - | `PoolStats` (1.4) |
| GET | `/api/v1/pool/health` | 200 | - | `PoolHealth` (1.4) |
| POST | `/api/v1/servers/scan` | 202 | `{"timeout_ms"?:int,"ipv4"?:bool}` | `{"scan_id":string}`; 400 |
| POST | `/api/v1/servers/scan/deep` | 202 | same | `{"scan_id":string}`; 400 |
| GET | `/api/v1/jobs/{id}` | 200 | - | `Job` (1.3); 404 |
| PUT | `/api/v1/server` | 200 | `{"addr":string}` | `{"selected":string}`; 400/500 |
| GET | `/api/v1/accounts` | 200 | - | `{"accounts":[AccountView],"active":string}`; 500 |
| POST | `/api/v1/accounts` | 202 | `{"count":int,"delay_s":int}` (count<1 → 1) | `{"job_id":string}`; 400 |
| PUT | `/api/v1/accounts/active` | 200 | `{"id":string}` | `{"active":string}`; 400 |
| DELETE | `/api/v1/accounts/{id}` | 200 | - | `{"deleted":string}`; 400 |
| PUT | `/api/v1/accounts/rotate` | 200 | `{"mode":string,"interval_s":int}` | `{"mode":string}`; 400 |

Operational deadlines (frozen because clients wait on them):

- `pool/rotate` and `v2/pool/rotate`: server write deadline **180 s**.
- `pool/redraw`: **60 s** (waits up to 12 s for a fresh probe).
- `pool/retunnel`: **180 s** (1 s stagger per slot).
- A timeout means the work may still have run. Callers must not treat a
  read timeout as "nothing happened" and immediately mint a new account.

### 1.2 `Status`

```json
{
  "connected": false,
  "active_account_id": "",
  "public_ip": "",
  "warp_on": false,
  "latency_ms": 0,
  "socks_addr": "127.0.0.1:1080",
  "http_addr": "127.0.0.1:8118",
  "server": "162.159.192.1:2408",
  "colo": "DME",
  "rotate_mode": "manual",
  "rotate_interval_s": 0,
  "mode": "proxy",
  "tun_up": false,
  "tun_adapter": "",
  "connecting": false,
  "connect_step": "",
  "helper_ram_mb": 0,
  "helper_heap_mb": 0,
  "main_ram_mb": 0,
  "admin": false,
  "last_error": "",
  "version": "dev",
  "pool_enabled": true,
  "pool_active": 2,
  "pool_backends": [],
  "pool_size": 5,
  "pool_unique": 2,
  "pool_anycast": 0,
  "proxy_auth_mode": "token",
  "pool_rotation": "sticky_destination",
  "egress_semantics": "WARP exit = Cloudflare AS13335 (anti-rate-limit, not anonymity); proxy mode = per-app pool; VPN/TUN mode = one WARP identity for the whole system (no pool-backed TUN)"
}
```

`pool_backends` is omitted when empty (`omitempty`). `colo`, `last_error`,
`tun_adapter`, `connect_step` are omitted when empty. `pool_active` counts
healthy backends.

`Backend` inside `pool_backends`:

```json
{"id":"b0","socks_addr":"127.0.0.1:8120","http_addr":"127.0.0.1:8620",
 "public_ip":"104.28.1.2","colo":"DME","country":"US","state":"up",
 "endpoint":"162.159.192.1:2408"}
```

`state` is `starting|up|down`. `http_addr`, `public_ip`, `colo`, `country`,
`endpoint`, `err` and `anycast` are omitted when empty/false. `anycast: true`
means the egress IP is shared with another backend and therefore is one
upstream budget. `pool_backends` carries no request/error counters; those
live only in `BackendStat` from `pool/stats`.

### 1.3 Support objects

`Endpoint`:

```json
{"addr":"162.159.192.1:2408","rtt_ms":12,"scanned_at":"2026-12-11T10:00:00Z",
 "colo":"DME","country":"RU","lat":55.75,"lon":37.61,
 "dead":false,"fail_count":0,"last_probe":"2026-12-11T10:00:00Z",
 "last_ok":"2026-12-11T10:00:00Z"}
```

`ActivityEntry`:

```json
{"time":"2026-12-11T10:00:00.123456789Z","action":"pool.rotate",
 "detail":"respawned 5","ok":true,"err":""}
```

`time` is RFC3339Nano here, not seconds. `detail`/`err` are omitted when empty.

`Conn`:

```json
{"proto":"TCP","local":"127.0.0.1:8118","remote":"1.2.3.4:5678",
 "state":"ESTABLISHED","pid":"12924"}
```

`Job`:

```json
{"id":"job-1","kind":"scan","state":"running|done|failed",
 "message":"probing","progress":42,"created":"2026-12-11T10:00:00Z"}
```

`AccountView`:

```json
{"id":"acct-1","created_at":"2026-12-11T10:00:00Z",
 "virtual_ip":"172.16.0.2","active":true}
```

### 1.4 Pool objects

`PoolStatus` (exactly these four keys; unique/anycast counts live only in
`PoolStats`):

```json
{
  "enabled": true,
  "state": "ready|starting|degraded|stopping|off",
  "size": 5,
  "backends": [Backend]
}
```

`AcquireV1` (all values are JSON **strings**, including object-typed names):

```json
{
  "proxy_url": "http://127.0.0.1:8620",
  "public_ip": "104.28.1.2",
  "country": "US",
  "anycast": "false",
  "id": "b0",
  "lease_id": "b0"
}
```

`lease_id` is the backend id in v1 (`b0`), not a fresh `lz_*`. Release is a
confirmation; workers are shared and release never kills one. Clients must key
their cooldown/rotation by `lease_id`; dropping it breaks rotation.

`PoolStats` (without a manager the object is just
`{"enabled":false,"state":"off"}`; `front_http`/`front_socks` are omitted
without a front):

```json
{
  "enabled": true,
  "state": "ready|starting|degraded|stopping",
  "size": 5,
  "up": 5,
  "starting": 0,
  "down": 0,
  "unique_egresses": 4,
  "anycast_egresses": 1,
  "acquire_total": 100,
  "acquire_ok": 99,
  "acquire_fail": 1,
  "release_total": 99,
  "rotate_total": 2,
  "restarts": 0,
  "started_at": 1796947200,
  "uptime_s": 3600,
  "last_acquire_at": 1796950800,
  "last_acquire_err": "",
  "last_rotate_at": 1796947500,
  "backends": [BackendStat],
  "api": "http://127.0.0.1:8787",
  "front_http": "http://127.0.0.1:8118",
  "front_socks": "127.0.0.1:1080"
}
```

`BackendStat`:

```json
{"id":"b0","state":"up","public_ip":"104.28.1.2","country":"US",
 "socks_addr":"127.0.0.1:8120","http_addr":"127.0.0.1:8620",
 "endpoint":"162.159.192.1:2408","up_at":1796947200,
 "requests":42,"errors":0,"fails":0}
```

`PoolHealth`:

```json
{
  "enabled": true,
  "total": 5,
  "up": 5,
  "healthy": true,
  "rotation": "sticky_destination",
  "rotation_ttl_s": 600,
  "front": {"requests":10,"failures":0,"rejected":0,"active":2}
}
```

`front` is omitted when no front proxy exists. When no manager exists the
object is only `{"enabled":false,"healthy":false}`. Otherwise `healthy` is
`enabled && up > 0`.

---

## 2. warp-router pool API v2 (additive lease layer)

Base same as v1. All endpoints require the bearer token. v2 adds TTL leases,
heartbeat, batch acquire with distinct egresses, epoch, idempotent batch
release, a live lease table, and a long-poll event stream.

Every v2 error uses the structured envelope:

```json
{"error":{"code":"NO_HEALTHY_BACKEND","message":"no healthy backend"}}
```

### 2.1 Route table

| Method | Path | Success | Request | Response |
|---|---|---|---:|---|
| POST | `/api/v2/pool/acquire` | 200 | `AcquireV2Request` | `{"epoch":uint64,"leases":[Lease]}` |
| POST | `/api/v2/pool/heartbeat` | 200 | `{"lease_ids":[string],"ttl_s"?:int}` | `{"epoch":uint64,"extended":[string],"unknown":[string]}` |
| POST | `/api/v2/pool/release` | 200 | `{"lease_ids":[string]}` | `{"epoch":uint64,"released":[string],"unknown":[string]}` |
| GET | `/api/v2/pool/leases` | 200 | - | `{"epoch":uint64,"leases":[Lease]}` |
| POST | `/api/v2/pool/rotate` | 200 | `{"keep_leases"?:bool}` | `{"rotated":true,"respawned":int,"epoch":uint64,"keep_leases":bool}` |
| GET | `/api/v2/pool/events?since=<uint64>` | 200 | - | `{"events":[PoolEvent],"last_seq":uint64,"epoch":uint64}` |

`AcquireV2Request`:

```json
{"n": 2, "country": "", "affinity": "model-name", "ttl_s": 300, "owner": "arouter"}
```

- `n`: number of leases, default 1, clamped to `1..=16` and to the number of
  healthy backends. Distinct-RR runs inside the batch: one batch never returns
  two leases on the same `/48` budget unless the pool cannot fill the request.
- `ttl_s`: `<= 0` means default 300; values above 3600 clamp to 3600.
- `country`: non-empty is refused with `409 COUNTRY_UNSUPPORTED`; the pool has
  no per-lease country selection.
- `affinity`/`owner`: advisory strings copied to the lease; never affect
  which backend is picked.
- The endpoint is **not** idempotent (each call mints new `lz_*` ids). Use an
  `Idempotency-Key` at the UI layer, or heartbeat/release to manage an
  already-acquired lease.

`Lease`:

```json
{
  "lease_id": "lz_17",
  "backend_id": "b0",
  "proxy_url": "http://127.0.0.1:8620",
  "public_ip": "104.28.1.2",
  "country": "US",
  "endpoint": "162.159.192.1:2408",
  "anycast": false,
  "epoch": 3,
  "acquired_at": 1796947200,
  "expires_at": 1796947500,
  "heartbeats": 1,
  "affinity": "model-name",
  "owner": "arouter"
}
```

`country`, `endpoint`, `affinity`, `owner` are omitted when empty. TTL expiry
returns the lease to the free set but **never kills a worker**; leases are
client-side handles, not exclusivity. A released or expired id appearing in a
later heartbeat/release is reported in `unknown`, not an error.

`PoolEvent`:

```json
{"seq":41,"kind":"backend.up","at":1796947200,"epoch":3,
 "data":{"id":"b0","public_ip":"104.28.1.2"}}
```

Kinds: `backend.up`, `backend.down`, `backend.starting`, `backend.restarted`,
`pool.rotated`, `pool.epoch`. `data` is omitted when empty. Current Rust
events carry `{"backend","from","to","ip"}` (plus `id`/`public_ip` once the
compatibility alias lands); consumers should accept extra fields. `seq` is
monotonic per process; `at` is unix seconds.

### 2.2 Semantics

- `epoch`: starts at 1 when the pool starts; increments on every rotate that
  actually respawned slots (v1 or v2) and on a single-slot redraw. A client
  compares `lease.epoch` to the current epoch; a mismatch means "the pool was
  rebuilt under this lease" and the identity is stale for ban bookkeeping.
- `POST /rotate`: `keep_leases` only records the caller's intent in the
  response; expiry never kills workers, so both values are safe. A rotate
  takes 20-120 s; the handler extends its write deadline to 180 s. If another
  rotate/redraw holds the mutex, `409 POOL_NOT_ENABLED` with message
  `pool busy: a rotate or redraw is already running`.
- `GET /events`: long-poll for up to **8 s**, checking every **250 ms**;
  returns immediately with any events with `seq > since`, or with an empty
  `events` array at the deadline. Clients re-poll with `last_seq`. The ring
  keeps the newest 512 events.
- Batch operations are idempotent: a repeated heartbeat/release can only
  extend/report, never fail the whole batch because one id is bad.

### 2.3 v2 error mapping

| HTTP | code | trigger |
|---:|---|---|
| 400 | `BAD_REQUEST` | malformed JSON, unknown field, empty `lease_ids` |
| 409 | `POOL_NOT_ENABLED` | no pool manager, pool disabled, rotate/redraw busy |
| 409 | `NO_HEALTHY_BACKEND` | acquire found no usable backend |
| 409 | `COUNTRY_UNSUPPORTED` | non-empty `country` on acquire |

`INTERNAL` is reserved for the panic recoverer (`500`); handlers should not
produce it deliberately.

---

## 3. arouter UI API

Base: `http://127.0.0.1:19002` in tests, `http://127.0.0.1:9001` live (the
gateway and UI share the listener today; the panel only uses `/api/v1/ui/*`).
All endpoints require `Authorization: Bearer <admin_token>`.

Purpose: replace the Go Wails bindings with plain HTTP + SSE so the egui panel
never links WebView2. `GET` responses are snapshots; `POST`/`PUT`/`DELETE`
actions are idempotent per section 0.5.

### 3.1 Route table (target vs implemented)

The table below is the Go-compatibility target. The current Rust panel uses a
narrower, implemented surface: `GET /api/v1/ui/snapshot`, SSE
`GET /api/v1/ui/events`, `POST /api/v1/ui/actions`, and `GET /healthz`.
Everything not listed in that sentence is **not yet served by the Rust
gateway**, even though it remains in this target table. The Go-compatible
`/admin/*` routes are listed in section 3.6 with their current Rust answers.

| Method | Path | Request | Response |
|---|---|---|---|
| GET | `/api/v1/ui/status` | - | `UiStatus` (3.3) |
| GET | `/api/v1/ui/proxy` | - | `ProxyStatusView` (3.3) |
| GET | `/api/v1/ui/config` | - | `{"config":object,"redacted":true}` |
| PUT | `/api/v1/ui/config` | `{"config":object}` | `SaveResult` (3.4); blank secrets keep disk values |
| POST | `/api/v1/ui/config/reload` | - | `SaveResult` |
| GET | `/api/v1/ui/providers` | - | `{"providers":[ProviderView]}` |
| POST | `/api/v1/ui/providers` | `ProviderInput` | `SaveResult` |
| PUT | `/api/v1/ui/providers/{name}` | `ProviderInput` | `SaveResult` |
| DELETE | `/api/v1/ui/providers/{name}` | - | `SaveResult` |
| GET | `/api/v1/ui/providers/{name}/keys` | - | `{"keys":[PoolKeyView]}` |
| POST | `/api/v1/ui/providers/{name}/keys` | `{"values":[string]}` | `SaveResult` |
| PUT | `/api/v1/ui/providers/{name}/keys/{hash}` | `{"enabled"?:bool,"default"?:bool,"proxy"?:string}` | `SaveResult` |
| POST | `/api/v1/ui/providers/{name}/test` | `{"model"?:string}` | `TestResult` |
| POST | `/api/v1/ui/models/sync` | `{"provider":string,"prune"?:bool}` | `SaveResult` |
| GET | `/api/v1/ui/keys` | - | `{"keys":[KeyView]}` |
| GET | `/api/v1/ui/keys/by-provider` | - | `{"groups":{"<provider>":[KeyView],"глобальные":[KeyView]}}` |
| GET | `/api/v1/ui/breakers` | - | `{"breakers":[BreakerView]}` |
| GET | `/api/v1/ui/lockouts` | - | `{"lockouts":[LockoutView]}` |
| PUT | `/api/v1/ui/keys/{name}` | `{"quota_tokens"?:int,"quota_reqs"?:int,"budget_usd"?:int,"revoked"?:bool}` | `SaveResult` |
| POST | `/api/v1/ui/keys/{name}/test` | - | `TestResult` |
| GET | `/api/v1/ui/usage?days=30` | - | `UsageAnalyticsView` (3.5) |
| GET | `/api/v1/ui/daily?days=30` | - | `DailyUsageView` (3.5) |
| GET | `/api/v1/ui/logs?limit=200&q=&before_id=` | - | `{"rows":[RequestLogView],"next_before_id":int\|null}` |
| GET | `/api/v1/ui/logs/{id}` | - | `RequestLogView`; 404 |
| GET | `/api/v1/ui/proxies?limit=200` | - | `{"rows":[ProxiesLogView]}` |
| POST | `/api/v1/ui/logs/clear` | `{"kind":"requests"\|"proxies"}` | `SaveResult` |
| GET | `/api/v1/ui/logs/export?kind=requests&format=json\|csv` | - | file body, `Content-Disposition: attachment`; max 20 000 rows |
| GET | `/api/v1/ui/risks` | - | `{"risks":[RiskView]}` |
| GET | `/api/v1/ui/health` | - | `{"channels":[ChannelHealth],"checked_at":string}` |
| POST | `/api/v1/ui/health/test` | `{"model":string}` | `TestResult` |
| GET | `/api/v1/ui/combos` | - | `{"combos":[ComboView]}` |
| POST | `/api/v1/ui/combos` | `{"name":string,"model":string,"steps":[ComboStep]}` | `{"id":int}` |
| PUT | `/api/v1/ui/combos/{id}` | same | `SaveResult` |
| DELETE | `/api/v1/ui/combos/{id}` | - | `SaveResult` |
| POST | `/api/v1/ui/combos/{id}/test` | `{"steps":[ComboStep],"model":string}` | `TestResult` |
| GET | `/api/v1/ui/pool` | - | `ArouterPoolView` (3.6) |
| POST | `/api/v1/ui/pool/rotate` | `{}` | `{"rotated":bool,"respawned":int,"epoch":int}` |
| POST | `/api/v1/ui/pool/redraw` | `{"slot"?:int,"port"?:int,"id"?:string}` | same redraw shape as 1.1 |
| POST | `/api/v1/ui/pool/reload-book` | `{}` | `{"reloaded":bool,"lanes":int}` |
| GET | `/api/v1/ui/bypass` | - | `{"active":object,"catalog":object,"template":object,"state"?:object}` |
| POST | `/api/v1/ui/bypass/run?fresh=3&model=&all=&base=&current=` | - | sweep state object |
| POST | `/api/v1/ui/bypass/apply` | `{"id":string}` | active object |
| POST | `/api/v1/ui/bypass/reset` | - | active object |
| GET | `/api/v1/ui/events?since=0` | - | SSE (3.2) |

`config/reload` re-reads `config.yaml` and rebuilds routing state. It must
refuse (`409 CONFLICT`) if the reload would leave no admin token or an invalid
provider map rather than dropping auth.

The Go-only Wails methods `SetUILanguage`, `SetTheme`, `GetTheme`, `Modules`,
`ModuleStart/Stop/Auto`, `ProxyConnect/Disconnect/Rotate`, `DeepAILogin`,
`OpenCodeConfigMerge`, `AddProvider` legacy aliases are **not** daemon
endpoints. Language/theme are panel-local. Module control and DeepAI social
login are deferred and must not be exposed as stubs; a missing feature returns
`404 NOT_FOUND`.

### 3.2 SSE events (arouter)

`GET /api/v1/ui/events` uses the framing in 0.6. Event names and `data`:

| event | data | when |
|---|---|---|
| `status` | `UiStatus` | on connect, then on change / at most 1 Hz |
| `pool` | `ArouterPoolView` | pool snapshot changed |
| `request` | `RequestLogView` | one completed gateway request |
| `usage` | `{"day":string,"requests":int,"prompt_tokens":int,"completion_tokens":int,"cost_cents":int}` | usage row changed |
| `log` | `{"level":"info\|warn\|error","line":string}` | a new daemon log line |
| `gap` | `{"dropped_before":int,"oldest":int}` | cursor older than retention |

`request` events are emitted once per completed streaming or non-streaming
chat/completion, after the DB insert commits. A dropped SSE connection never
affects the request path.

### 3.3 `UiStatus`

```json
{
  "daemon": "arouter",
  "version": "0.1.0",
  "uptime_s": 3600,
  "gateway": "127.0.0.1:19001",
  "config": "…/config.yaml",
  "hub_configured": true,
  "hub_online": false,
  "admin_configured": true,
  "providers": 3,
  "models": 12,
  "keys": 2,
  "pool": {
    "enabled": true,
    "backend": "warp",
    "api_url": "http://127.0.0.1:18787",
    "state": "ready",
    "epoch": 3,
    "up": 5,
    "total": 5,
    "unique_groups": 4
  }
}
```

`pool` is `null` when the daemon has no pool transport. The path uses forward
slashes in JSON only; never leak the directory outside the local panel.

`ProxyStatusView` (the egress tab; the Go embedded `PoolStatus` fields are
flattened):

```json
{
  "enabled": true, "total": 20, "alive": 18, "dead": 1, "connecting": 1,
  "connect_rate": 0.95, "failures_24h": 3, "degraded": false,
  "avg_latency_ms": 42, "last_latency_ms": 38, "latency_updated_at": 1796947200,
  "active_account_id": "acct-1", "public_ip": "104.28.1.2",
  "accounts": [{"id":"acct-1","virtual_ip":"172.16.0.2","healthy":true,
                "fail_count":0,"latency_ms":42,"country":"US","city":"",
                "asn":"AS13335"}],
  "servers": [{"name":"us-1","status":"up","colo":"DME","latency_ms":42,
               "country":"US","city":"","asn":"AS13335"}],
  "egress_enabled": true, "hub_enabled": true,
  "provider_pool": [{"name":"opencode","mode":"pool","api_url":"http://127.0.0.1:18787"}],
  "warp_pool": {
    "api_url":"http://127.0.0.1:18787","enabled":true,
    "state":"ready","size":5,"up":5,"starting":0,"down":0,
    "unique_egresses":4,"anycast_egresses":1,"acquire_total":100,
    "acquire_ok":99,"acquire_fail":1,"release_total":99,"rotate_total":2,
    "restarts":0,"started_at":1796947200,"uptime_s":3600,
    "backends":[BackendStat]
  }
}
```

`provider_pool[].mode` is `pool|warp|iprotate`; `warp_pool.err` is set when the
wrouter probe fails and the rest of the counters are then stale. `accounts`
and `servers` here are the arouter egress-proxy shapes above, not the wrouter
`AccountView`/`Endpoint` shapes from 1.3.

### 3.4 Provider and key views

`ProviderView` (all fields always present unless marked optional; secrets
masked):

```json
{
  "name": "opencode",
  "type": "openai-compatible",
  "base_url": "https://opencode.ai/zen/v1",
  "egress": "",
  "egress_mode": "pool|warp|iprotate|static|off",
  "transport_ready": true,
  "models": ["m1"],
  "disabled_models": [],
  "hidden_models": [],
  "quota_mode": "auto",
  "wildcard": false,
  "catalog": true,
  "auth_kind": "no-auth|api-key|",
  "auth_hint": "sk-…",
  "status": "connected|unconfigured",
  "fallback": ["other"],
  "timeout_s": 120,
  "tier": "free",
  "key_swap": "round_robin",
  "error_policy": {"429":"retry"},
  "auth_mode": "bearer",
  "user_agent": "opencode/1.0",
  "responses_models": [],
  "transport": {"mode":"pool","fanout":5,"rounds":2,"cooldown_s":30,
                 "api_url":"http://127.0.0.1:18787","direct_fallback":false,
                 "allow_home_ip_direct":false,"jitter_tail":0},
  "model_reasoning": {"m1":"high"},
  "keys": 2,
  "keys_healthy": 2,
  "keys_backoff": 0,
  "keys_pct": 1.0,
  "backoff_max_s": 0,
  "last_err": "",
  "breaker": "closed|open|half_open",
  "breaker_until_s": 0,
  "breaker_failures": 0
}
```

Optional arrays/maps are omitted when empty (`disabled_models`,
`hidden_models`, `quota_mode`, `error_policy`, `auth_mode`, `user_agent`,
`responses_models`, `transport`, `model_reasoning`).

`ProviderInput` (write shape): `name`, `base_url`, `type`, `api_keys`,
`models`, `disabled_models?`, `hidden_models?`, `quota_mode?`, `timeout_s`,
`egress?`, `key_swap?`, `error_policy?`, `auth_mode?`, `user_agent?`,
`responses_models?`, `transport_mode?`, `transport_fanout?`,
`transport_rounds?`, `transport_cooldown?`, `model_reasoning?`,
`disabled_keys?`, `key_proxies?`, `default_key?`. `api_keys` is write-only and
never returned.

`PoolKeyView`:

```json
{"hash":"ab12…","masked":"sk-…def","enabled":true,"backoff_secs":0,
 "failures":0,"default":false,"proxy":""}
```

`KeyView`:

```json
{"name":"home","key":"sk-…xyz","models":[],"revoked":false,"no_log":false,
 "quota_tokens":0,"quota_reqs":0,"budget_usd":0,
 "usage_tokens":0,"usage_reqs":0,"usage_usd":0,
 "token_pct":-1.0,"req_pct":-1.0,"usd_pct":-1.0}
```

`BreakerView`:

```json
{"provider":"p","state":"closed|open|half_open","opened_until_s":0,
 "failures":0,"consecutive_failures":0,"last_error":""}
```

`LockoutView`:

```json
{"model":"m","locked":true,"until_s":300,"failures":5,"last_err":"…"}
```

`GET /keys/by-provider` groups virtual keys by the provider serving most of
their model allowlist; keys with no models (wildcard) or unmatched models go
to the `глобальные` bucket. It is a pure view over `GET /keys` plus
`GET /providers`; no new state.

`TestResult`:

```json
{"model":"m1","provider":"p","status":200,"latency_ms":120,
 "content":"…","usage":"prompt=1 completion=2",
 "error":"","combo_name":"","combo_step":""}
```

`SaveResult`:

```json
{"ok":true,"message":"config saved; restart required"}
```

`SaveResult.ok=false` is a normal 200 result for a rejected edit (validation
message in `message`), not a transport error.

`ComboStep`:

```json
{"id":"s1","kind":"start|step|condition|finish","provider":"p","model":"m",
 "on":["quota","429"],"to":"s2","stop":false,"params":{},
 "quota_only":false}
```

Only `provider`/`model` are required; `id`, `kind`, `on`, `to`, `stop`,
`params`, `quota_only` are optional. `ComboView`:

```json
{"id":1,"name":"combo","model":"m","steps":[ComboStep],
 "created_at":"…","updated_at":"…"}
```

### 3.5 Usage and journal views

`UsageAnalyticsView`:

```json
{
  "days": 30,
  "requests": 100,
  "prompt": 1000,
  "completion": 500,
  "cache_read": 100,
  "cache_write": 20,
  "reasoning": 30,
  "compressed": 0,
  "cost_usd": 12,
  "streak": 3,
  "by_model": [UsageModelRow],
  "by_provider": [UsageProviderRow],
  "series": [DailyPointView],
  "activity_map": {"2026-12-11": 1500},
  "daily_trend": [DailyTrendPoint],
  "weekly": [WeeklyPoint]
}
```

- `days` is the number of active days in the window (rollup days with a row).
- `cost_usd` is cents.
- The truth source is the 90-day `usage` rollup; `activity_map`/`weekly` are
  bounded by the requested window (max 730 days).
- `UsageModelRow`: `{"model","provider","requests","prompt","completion","total","errors","last_used","cost_usd"}`.
- `UsageProviderRow`: `{"provider","requests","prompt","complete","total","errors","cost_usd"}`.
- `DailyPointView`: `{"day","requests","prompt","completion","cache_read","cache_write","reasoning","cost_usd"}`.
- `DailyTrendPoint`: `{"date","requests","prompt","completion","total","cost_usd","cache_read","cache_write"}`.
- `WeeklyPoint`: `{"day_of_week":0..6,"days","requests","total"}`; 0 = Sunday.
- `total` is computed without double-counting cache:
  `completion + cache_read + cache_write + (prompt - min(cache_read, prompt))`.

`DailyUsageView`:

```json
{"days":2,"requests":10,"prompt":100,"completion":50,"cache_read":0,
 "cache_write":0,"cost_usd":3,"series":[DailyPointView]}
```

`RequestLogView` (list and single-row shape):

```json
{
  "id": 123, "ts": "2026-12-11T10:00:00Z", "rid": "…",
  "model": "m1", "requested_model": "m1", "provider": "p", "account": "a",
  "lane_id": "lz_3", "group64": "2001:db8::/64", "public_ip": "104.28.1.2",
  "duration_ms": 1200, "prompt": 10, "completion": 5,
  "cache_read": 0, "cache_write": 0, "reasoning": 0,
  "status": "ok|error", "http_status": 200,
  "error": "masked/truncated to 512", "proxy": "http://…@…",
  "method": "POST", "path": "/v1/chat/completions",
  "combo_name": "", "combo_step_id": "", "combo_path": [],
  "waited_ms": 0, "attempts": 0, "retry_ms": 0
}
```

- `lane_id`, `group64`, `public_ip` are the store's newer fields; older rows
  may be empty strings.
- `error` is redacted for `Bearer`, `api_key=`, `token=`, `password=`,
  `secret=` patterns and truncated to 512 bytes.
- `proxy` redacts userinfo (`scheme://…@host`).
- `status` is the stored outcome (`ok` or `error`). The journal categories
  `retried` (`attempts > 0`) and `waited` (`waited_ms >= 1000`) are derived by
  the panel from the raw counters; they are not new `status` values.
- `combo_path` is an array of graph-walk strings, `[]` when absent.

`ProxiesLogView`:

```json
{"id":7,"ts":"…","proxy":"127.0.0.1:28000","action":"acquire",
 "ok":true,"latency_ms":4,"error":""}
```

`RiskView`: `{"level":"high|warn|info","msg":"…","detail":"…"}`.

`ChannelHealth`: `{"name","type","endpoint","route","transport_ready",
"latency_ms","http","ok","last_err"}`.

### 3.6 Arouter pool view and admin mirror

`ArouterPoolView` is the panel's pool card:

```json
{
  "enabled": true,
  "backend": "warp|egress|direct|none",
  "api_url": "http://127.0.0.1:18787",
  "state": "ready|starting|degraded|stopping|off",
  "epoch": 3,
  "up": 5,
  "total": 5,
  "unique_groups": 4,
  "lanes": [Lane]
}
```

`Lane` is `crates/common/src/lib.rs::Lane` exactly:

```json
{"id":"b0","proxy":"http://127.0.0.1:8620","public_ip":"104.28.1.2",
 "group64":"2001:db8::/64","state":"starting|up|cooldown|dead",
 "score":0.9,"last_ok_ms":1796947200000,"last_error":""}
```

`public_ip`, `group64`, `last_ok_ms`, `last_error` are `null` when unknown.
`score` is a monotone health/latency score in `0.0..=1.0`; the panel must not
invent semantics beyond ordering.

The admin endpoints are the Go-client compatibility surface:

| Method | Path | Response |
|---|---|---|
| GET | `/admin/pool` | `{"pool":<wrouter /api/v1/pool body>,"recent_calls":[<newest 40 completed journal rows>]}`; `pool:null` plus a `detail` when no live pool is configured |
| POST | `/admin/pool/rotate` | `{"rotated":bool,"provider":""}` (real wrouter rotate); `?provider=` is a structured `501 not_implemented` because the pool is one shared egress set |
| POST | `/admin/reload-book` | Live v2 pool snapshot refresh: `{"reloaded":true,"lanes":<up lanes>}`; `502 upstream_error` on a failed refresh; `{"reloaded":false,"lanes":null,"detail":...}` only when no live pool exists |
| GET | `/admin/status` | `UiStatus` (daemon, version, uptime, provider/model/key counts, pool summary) |
| GET | `/admin/stats` | `GatewayStats` (persisted totals plus the in-process 5-minute window) |
| GET | `/admin/health` | Daemon liveness plus `module_api.available:false`; no module SDK is faked |
| POST | `/admin/health/test?provider=` | Provider healthcheck rows from the cached live `GET /models` probe |
| GET | `/admin/usage?days=90` or `365` | Usage analytics (the store computes only these two windows) |
| GET | `/admin/daily?days=N` | Daily usage rollup (1..730) |
| GET | `/admin/requests?limit=&offset=&model=&status=&since=&q=` | Request-journal rows, newest first |
| GET | `/admin/requests/{id}` | One request row; `404 not_found` when absent |
| GET | `/admin/proxies?limit=&since=` | Egress events; proxy URLs are redacted on read |
| GET | `/admin/config` | Redacted YAML and source path; `503 config_unavailable` without a config file |
| POST | `/admin/rotate`, `/admin/proxy/rotate` | Aliases of `/admin/pool/rotate` |
| POST | `/admin/reload` | Structured `501 config_reload_unavailable` (global settings need a restart) |
| GET | `/admin/modules`; POST `/admin/modules/{name}/{action}`; POST `/admin/actions/{name}` | Structured `501 module_api_unavailable` (the Go module SDK/action mux is not ported) |
| POST | `/admin/deepai/login` | Structured `501 deepai_login_unavailable` |
| POST | `/admin/opencode/config-merge` | Structured `501 opencode_config_merge_unavailable` |
| POST | `/admin/proxy/connect`, `/admin/proxy/disconnect` | Structured `501 proxy_control_external` with the wrouter control-plane replacement |
| GET/POST | `/admin/bypass`, `/admin/bypass/run`, `/apply`, `/reset` | Bypass sweep subsystem (`bypass_sweep.rs`, peer-owned): admin-guarded action results; the sweep's response shape is defined there, not in this diagnostics table |

Admin endpoints require the admin token; a virtual key is `403 FORBIDDEN`.
The Rust panel reads `/api/v1/ui/bypass` for the catalog and sends
`bypass_run`/`bypass_apply`/`bypass_reset` through the bypass sweep subsystem;
its pool controls go through the wrouter API client. The `/admin/*` diagnostics
are the Go-compatible admin surface; the module SDK, DeepAI login, OpenCode
config merge and proxy connect/disconnect are explicit 501s, never bare 404s.

### 3.7 arouter OpenAI data plane (unchanged)

Not part of the UI API, frozen here so the gateway coder does not drift:

- `POST /v1/chat/completions`, `POST /v1/responses`, `POST /responses`,
  `GET /v1/models`.
- Auth: `Authorization: Bearer <admin_token | virtual_key>`.
- SSE `data: <json>` frames, terminated by `data: [DONE]`; no whole-response
  buffering; tool-call argument deltas relayed byte-faithfully; usage is
  synthesized when the upstream omits it.
- Errors use `{"error":{"message":string,"type":string,"code":string}}`.
  `429`/`503` set `Retry-After` (upstream 1-2 s values kept; longer/absent
  becomes 30 s). Do not change this to the control envelope.

---

## 4. wrouter UI API

Base same as the pool API (`http://127.0.0.1:18787` test, `:8787` live).
The UI API is a thin alias over v1/v2 so the panel can use one shape per
resource. Auth and errors follow sections 0.2/0.3; the Go-compatible v1
handlers keep their own v1 error strings when called directly.

### 4.1 Route table

| Method | Path | Request | Response |
|---|---|---|---|
| GET | `/api/v1/ui/status` | - | `Status` (1.2) |
| GET | `/api/v1/ui/pool` | - | `{"epoch":int,"pool":PoolStatus,"stats":PoolStats,"health":PoolHealth}` |
| GET | `/api/v1/ui/lanes` | - | `{"epoch":int,"lanes":[Lane]}` |
| GET | `/api/v1/ui/leases` | - | `{"epoch":int,"leases":[Lease]}` |
| GET | `/api/v1/ui/accounts` | - | `{"accounts":[AccountView],"active":string,"limit":1000}` |
| GET | `/api/v1/ui/logs?n=200` | - | `{"logs":[string]}` |
| GET | `/api/v1/ui/activity?n=200` | - | `{"activity":[ActivityEntry]}` |
| GET | `/api/v1/ui/connections` | - | `{"count":int,"connections":[Conn]}` |
| GET | `/api/v1/ui/servers` | - | `{"servers":[Endpoint]}` |
| GET | `/api/v1/ui/jobs/{id}` | - | `Job`; 404 |
| POST | `/api/v1/ui/connect` | `{"server"?:string}` | `{"status":"connecting"}` (202) |
| POST | `/api/v1/ui/disconnect` | `{}` | `{"status":"disconnected"}` |
| POST | `/api/v1/ui/mode` | `{"mode":"proxy"\|"vpn"}` | `{"mode":string}` |
| POST | `/api/v1/ui/rotate/accounts` | `{"mode":string,"interval_s":int}` | `{"mode":string}` |
| GET | `/api/v1/ui/autostart` | - | `{"enabled":bool}` |
| PUT | `/api/v1/ui/autostart` | `{"enabled":bool}` | `{"enabled":bool}` |
| POST | `/api/v1/ui/swap-ip` | `{}` | `{"swapped":true}`; 409 when fewer than 2 accounts |
| POST | `/api/v1/ui/open-config-dir` | `{}` | `{"opened":string}` (local daemon only) |
| GET | `/api/v1/ui/pool/settings` | - | `PoolStatus` |
| POST | `/api/v1/ui/pool/settings` | `{"enabled":bool,"size":int,"strategy"?,"countries"?}` | `PoolStatus` |
| POST | `/api/v1/ui/pool/rotate` | `{}` | `{"rotated":true,"respawned":int}` |
| POST | `/api/v1/ui/pool/redraw` | `{"slot"?:int,"port"?:int,"id"?:string}` | redraw object (1.1) |
| POST | `/api/v1/ui/pool/retunnel` | `{}` | `{"retunneled":true,"respawned":int}` |
| GET | `/api/v1/ui/pool/stats` | - | `PoolStats` |
| GET | `/api/v1/ui/pool/health` | - | `PoolHealth` |
| POST | `/api/v1/ui/scan` | `{"timeout_ms"?:int,"ipv4"?:bool}` | `{"scan_id":string}` (202) |
| POST | `/api/v1/ui/scan/deep` | same | `{"scan_id":string}` (202) |
| PUT | `/api/v1/ui/server` | `{"addr":string}` | `{"selected":string}` |
| POST | `/api/v1/ui/accounts` | `{"count":int,"delay_s":int}` | `{"job_id":string}` (202) |
| PUT | `/api/v1/ui/accounts/active` | `{"id":string}` | `{"active":string}` |
| DELETE | `/api/v1/ui/accounts/{id}` | - | `{"deleted":string}` |
| GET | `/api/v1/ui/leases/events?since=0` | - | SSE (4.2) |

`swap-ip` cycles to the next registered account, makes it active and redraws
every lane managed by that account; the lane redraw is what actually changes
the public IP. A swap with no alternative account, or a redraw that fails
while the account switch succeeded, is reported as `409` (never a silent
success). `pool/redraw` remains the single-slot form. `autostart` toggles the
HKCU Run entry on Windows and is a no-op/`409` where unsupported.

The UI aliases are implemented by calling the same service methods as v1/v2;
they must not duplicate pool logic. `GET /api/v1/ui/leases` is v2's live lease
table; `GET /api/v1/ui/lanes` merges `Backend` state with v2 lease ids and the
shared `Lane` shape (state `starting|up|cooldown|dead`; a backend with
`state=down` and no lease is `dead`, a backend cooling down from a redraw is
`cooldown`).

### 4.2 SSE events (wrouter)

`GET /api/v1/ui/leases/events` uses the framing in 0.6. Event names and
`data`:

| event | data | when |
|---|---|---|
| `status` | `Status` | on connect and on any status change (coalesced ≤1 Hz) |
| `pool` | `{"epoch":int,"pool":PoolStatus,"stats":PoolStats,"health":PoolHealth}` | pool snapshot changed |
| `lane` | `Lane` | a lane state/ip/score changed |
| `lease` | `Lease` | lease acquired/released/expired/heartbeat extended |
| `activity` | `ActivityEntry` | a new activity-ring entry |
| `log` | `{"level":string,"line":string}` | a new daemon log line |
| `gap` | `{"dropped_before":int,"oldest":int}` | cursor older than retention |

The existing v2 long-poll `GET /api/v2/pool/events` stays available for
machine clients; the UI SSE stream is the panel's only live source.
`seq`/`id` cursors are per stream, not the v2 event ring sequence.

### 4.3 Limits

- Account registration cap: 1000 (`AccountLimit`). `POST /accounts` starts a
  job; if `existing + count > 1000`, the job fails with
  `account limit reached (1000)` and no accounts are created.
- `logs`/`activity` default 200; `n=0` means "all retained" for activity and
  logs in the Go service. Keep that behavior; the panel must not rely on
  unbounded output for a 10k-line log at 60 fps (use SSE or cap at 2000).
- `connections` is a best-effort `netstat` snapshot; a platform without
  `netstat` returns `500 INTERNAL`, never an empty success.

---

## 5. Config schemas (owned by `rr-store`)

The Rust types in `crates/store/src/config/{arouter,wrouter}.rs` are the
normative schema. Both loaders apply Go `Default()` then fill sentinel zeros;
a partial file is valid. Save is atomic (temp + rename). Unknown keys are
ignored (Go `yaml.v3` behavior), except the arouter top-level map preserves
unknown keys on round-trip.

### 5.1 arouter `config.yaml`

Top level:

| key | type | default | notes |
|---|---|---|---|
| `server` | `{host,port,log_level}` | `127.0.0.1`, `9001`, `info` | listener |
| `admin_token` | string | empty (mint on first run) | 64 hex; never logged |
| `hub` | `{url,module,token,addr,register}` | `http://127.0.0.1:8700`, `ai-router`, ``, `127.0.0.1:9002`, `true` | |
| `providers` | map name→`ProviderConf` | `{}` | insertion order is priority order |
| `keys` | `[KeyConf]` | `[]` | virtual client keys |
| `resilience` | `{breaker,cooldown,lockout}` | `5/30/2`, `60/3600/2.0/true`, `10/300/900` | |
| `routing` | `{strategy,tiers,default_tier,costs}` | `priority`, `[subscription,api,cheap,free]`, `free`, `false` | |
| `encryption` | `{key_env}` | `STORAGE_ENCRYPTION_KEY` | |
| `telemetry` | `{headers,metrics}` | both `true` | |
| `sanitize` | `{strip_headers,errors}` | `[]`, `true` | |
| `idempotency` | `{enabled,ttl_seconds}` | `false`, `5` | data plane only |
| `egress` | `{enabled,base_url,token,strategy,rotation{per_request,rotate_after}}` | disabled | hub egress module |
| `provider_defaults` | `{key_swap,error_policy}` | `round_robin`, Go error map | inherited by providers |
| `modules` | `{egress,warp,hub}` each `{bin,args,health,auto}` | `auto: true` | |
| `autostart` | bool | `false` | HKCU Run |

`ProviderConf` keys: `type`, `base_url`, `api_keys`, `auth_mode`,
`headers`, `user_agent`, `responses_api`, `responses_models`, `models`,
`disabled_models`, `model_map`, `hidden_models`, `quota_mode`, `fallbacks`,
`egress`, `transport`, `request`, `timeout_s`, `tier`, `weight`,
`cost_per_1m_in`, `cost_per_1m_out`, `key_swap`, `error_policy`,
`disabled_keys`, `key_proxies`, `keys_file`, `default_key`,
`model_reasoning`, `canary`.

`TransportConf`: `mode`, `api_url`, `self_rotating`, `cli_upstream`,
`wide_state`, `wide_traces`, `pool_api` (`v1|v2`), `proxy_url`, `token`,
`per_request`, `rotate_after`, `direct_fallback`, `allow_home_ip_direct`,
`jitter_tail`, `max_egress_inflight`, `wait_for_lease_s`, `fanout`, `rounds`,
`cooldown_s`, `storm_collapse`, `resolve_ttl_s`, `seed_ips`.

`KeyConf`: `name`, `key` (write-only), `quota_tokens`, `quota_reqs`, `models`,
`budget_usd` (cents), `no_log`.

`CanaryConf`: `base_url`, `api_key`, `max_requests`, `max_failures`, `window`,
`cooldown_s`, `timeout_s`.

Redaction (`ArouterConfig::redacted`) removes `admin_token`, `hub.token`,
`egress.token`, provider `api_keys`/`transport.token`, and virtual-key `key`.
`PUT /api/v1/ui/config` treats an absent/blank secret as "keep disk value"
(`merge_redacted`).

### 5.2 wrouter `config.yaml`

Top level:

| key | type | default | notes |
|---|---|---|---|
| `api` | `{host,port,auth_token,allow_lan}` | `127.0.0.1`, `8787`, minted, `false` | control API |
| `proxy` | `{socks_addr,http_addr,dns,allow_lan,auth_mode,auth_token,max_conns}` | `:1080`, `:8118`, `1.1.1.1`, `false`, `token`, minted, `256` | front proxy |
| `server` | `{selected_endpoint,scan_timeout_ms,scan_max_rtt_ms}` | ``, `60000`, `800` | endpoint scanner |
| `accounts` | `{rotate_mode,rotate_interval_s}` | `manual`, `0` | seeding-only; state.json wins later |
| `pool` | `WrouterPoolConfig` | see below | |
| `data_dir` | string | first-run default | identity/accounts/state files |
| `log_level` | string | `info` | |
| `warp_plus_exe` | string | empty | optional path |
| `allow_native_ipv6` | bool | `false` | keep native IPv6 outside TUN |

`WrouterPoolConfig`: `enabled` (`false`), `size` (`5`), `countries` (`[]`),
`base_socks` (`0`), `socks5_proxy` (``), `socks5_proxies` (`[]`),
`proxy_endpoint` (``), `static` (`[]`, entries `id|socks[|http|country]`),
`rotation` (`sticky_destination`), `rotation_ttl_s` (`600`).

Validation (Go `Validate`): loopback listeners unless `allow_lan: true`;
`auth_mode=token` requires a proxy token of at least 32 chars and not a known
placeholder; `auth_mode=loopback` cannot combine with `allow_lan`; rotation
must be one of `per_connection|sticky_destination|sticky_slot`; API host must
be loopback without `allow_lan`. Token generation is the binary's job; the
store only rejects weak values.

### 5.3 Go state files imported by `rr-store`

- arouter `state.db` (SQLite, read-only): `request_log`, `daily_usage`,
  `keys`, `pool_keys`, `audit`, `proxies_log`. For import, copy the database
  to `.run/` (plus its `-wal`/`-shm` peers if present, or checkpoint the
  source first): a read-only connection cannot create a missing WAL shm.
- `state.json` legacy keys are not imported by `rr-store`; the surviving
  source of truth is the SQLite `keys` table. A daemon that needs the legacy
  file must migrate it before opening the Rust store.
- warp-router `state.json` (`active_account_id`, `rotate_mode`,
  `rotate_interval_s`, `mode`, `pool_enabled`, `pool_size`,
  `pool_countries`) seeds runtime state; it is not a store table.
- warp-router accounts live in `<data_dir>/accounts/<id>/meta.json`
  (`id`, `created_at`, `virtual_ip`) plus `reg.json`; the importer for those
  directories is out of scope for the SQLite importer but the `accounts`
  table has `kind`, `virtual_ip`, and `meta_json` ready for it.

### 5.4 Rust `arouter` config subset

The Rust gateway reads its own top-level subset (not the Go nested
`transport` block): `listen`, `ui_listen`, `admin_token`, `ui_token`,
`api_keys`, `virtual_keys`, `control`, `data_root`, `ledger`, `pool_url`,
`pool_token`, `pool_api`, `pool_static`, `model_aliases`, `retired_models`,
`fallbacks`, `resilience`, `routing`, `telemetry`, `providers`.

- `pool_api: v1` (default) keeps the legacy acquire/release/rotate calls.
  `v2` uses `POST /api/v2/pool/acquire` (one lease, `owner: arouter`),
  `/release` with `lease_ids`, and `/rotate`; snapshots, marks, redraw and
  status stay on v1 because v2 has no endpoints for them. An empty batch is a
  503-style failure, never a fake lane.
- `fallbacks` maps a model id to model ids or `provider/model` pins, expanded
  once per turn after a retryable verdict. A provider's own `fallbacks` list
  plus the target provider's `model_map` is the Go pin-path equivalent: the
  mapped id is rewritten on the wire, and the fallback is tried only when the
  primary failed with 408/425/429/5xx/transport.
- `key_proxies` is preserved on a provider round-trip but not consulted: the
  gate lane takes its egress from the pool lease, and direct providers carry
  one static proxy. See `docs/DROPPED.md` (deferred).

---

## 6. SQLite schema and retention (owned by `rr-store`)

`Store::open` applies `crates/store/src/schema.rs` with
`PRAGMA journal_mode=WAL`, `busy_timeout=5000`, `synchronous=NORMAL`,
`foreign_keys=ON`, one connection per process. `Store::open_readonly` never
migrates.

Tables:

| table | purpose | retention |
|---|---|---|
| `requests` | detailed journal (all `RequestLogView` fields + `external_id`) | 24 h |
| `usage` | 90-day aggregate keyed `(day,source,provider,model,account)`; `source` is `live`, `go-import`, `go-daily` | 90 days |
| `lanes` | current lane snapshot (`rr_common::Lane` + `epoch`) | current row only |
| `accounts` | imported/current accounts and keys (ciphertext only in `secret_enc`) | current row only |
| `events` | durable SSE/audit journal (`id` cursor, `seq`, `kind`, `data_json`) | 24 h |
| `idempotency` | UI/control idempotency responses, `expires_at` unix ms | until `expires_at` |
| `meta` | schema metadata | - |

`requests` uniqueness: `external_id` unique when non-null; live rows leave it
null. `events`/`accounts` use the same partial unique index for idempotent Go
imports.

Retention (`Store::prune(now_ms)`):

1. delete `requests` with `ts < now - 24 h`;
2. delete `events` with `ts < now - 24 h`;
3. delete `usage` with `day < (now - 90 days).UTC day`;
4. delete `idempotency` with `expires_at <= now`.

Public `rr-store` surface the daemons code against:

| API | purpose |
|---|---|
| `Store::open(path)` | create/migrate WAL store; rejects `user_version > 1` |
| `Store::open_readonly(path)` | inspect a copied Go DB; never migrates |
| `record_request(&NewRequest)` | detailed row + `live` usage in one transaction |
| `request_logs(limit)` / `search_requests(q,limit,before_id)` | journal reads |
| `usage_totals(days)` / `usage_days(days)` / `usage_by_model(days)` / `usage_by_provider(days)` | rollups; the gateway derives `daily_trend`/`weekly` from `usage_days` |
| `insert_event` / `events_after(cursor,limit)` / `recent_events(limit)` | durable event cursor |
| `replace_lanes(&[Lane], epoch)` / `list_lanes` | current lane snapshot |
| `upsert_account` / `list_accounts(kind)` / `delete_account` | accounts/keys |
| `idempotency_get/check/put` | control-request replay |
| `prune(now_ms)` | the 24 h/90 day job |
| `replace_usage_source(source,&rows)` | importer-owned aggregate rows |

`record_request` inserts the detailed row and increments the `live` usage row
in one transaction. The importer writes `go-import`/`go-daily` rows with
`replace_usage_source`, so a re-run replaces rather than doubles. `VACUUM` and
`wal_checkpoint(TRUNCATE)` are explicit operator methods, never automatic on
startup.

Config import is one-shot: `detect_go_config` uses top-level keys
(`providers|admin_token|provider_defaults` → arouter,
`api|proxy|pool|data_dir` → wrouter). `import_go_state` opens the Go DB with
`SQLITE_OPEN_READ_ONLY`, maps Go timestamps through
`strftime('%Y-%m-%dT%H:%M:%SZ', ts)`, keeps only the last 24 h as detailed
rows, folds the last 90 days into usage, and imports keys/pool keys/audit/
proxy events with deterministic external ids. It never writes to the source
database.

---

## 7. Compatibility and change control

Shared Rust types live in `crates/common`: `Lane`/`LaneState` are the lane
shape used by `rr-store`, the pool and the panel; `GateError`/`GateErrorKind`
are the internal 429 classification. `rr_common::Lease` is a non-exclusive
internal lease (`lane_id`, `proxy`, `ttl_s`) and is **not** the v2 wire
`Lease` in section 2; the wire type stays in the pool crate or
`docs/CONTRACTS.md` until a second consumer needs it. No addition to
`rr_common` is required by `rr-store`.


- v1 pool endpoints are frozen byte-compatible for the Go `arouter` client
  (`mode: pool` / `mode: cli`): field names, string-typed `anycast`, `lease_id`
  as backend id, v1 error strings, and status codes do not change.
- v2 is additive. A v2 client must send `pool_api: v2` in the provider
  transport; a v1 client must keep working against the same daemon.
- UI API is v1; additive optional fields are allowed, removing/renaming a
  field or changing a type is a breaking change and requires a new
  `/api/v2/ui/*` prefix.
- The store schema is versioned by `PRAGMA user_version`; adding a table or a
  nullable column is additive, changing a column type is a migration.
- Test ports only: `wrouter` `18787` and lanes `28000-28099`, `arouter`
  `19001/19002`, mock upstream `19100`, ephemeral `29000-29999`. Live ports
  `9001, 8787, 8750-8769, 8250-8269, 17890, 1080, 8118` are never touched.
