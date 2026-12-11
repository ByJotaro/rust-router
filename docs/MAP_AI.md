# MAP_AI — compressed implementation map of `D:/src/ai-router`

Source snapshot: `D:/src/ai-router`, HEAD `b3fbf01` per `docs/RUST_REWRITE_PLAN_REVIEWS.md:4`. Read 2026-12-11. This map covers only `ai-router`; `warp-router` is `MAP_WARP.md` territory.

Purpose: tell the Rust port what to preserve, what to rewrite, and what to drop. Every behavioral claim below has a `file:line` anchor in the Go source.

---

## 0. Size and package map

| Area | Approx size | Notes |
|---|---:|---|
| Go total | 61,137 LOC | `docs/RUST_REWRITE_PLAN.md:18` |
| non-test / test | 39,892 / 21,245 | `REVIEWS.md:109` |
| `internal/route` | 120 files; four files alone 15,377 LOC | `route.go` 2,560; `transport_pool.go` 7,193; `transport_cli.go` 4,347; `responses.go` 1,277 |
| `internal/gateway` | ~3.3k LOC | `gateway.go` 1,570; `responses_in.go` 1,399; `admin.go` 160 |
| `internal/stream` | 1,417 LOC | SSE relay + tool-call safety |
| `internal/gui` | 31 files + frontend | frontend: 349 HTML lines, 12,375 JS lines, ~355 KB CSS (review `:215`) |
| `internal/store` | 875 LOC | SQLite schema/retention |
| config | 630 LOC | YAML + defaults |
| packages | 20 | `docs/RUST_REWRITE_PLAN.md:18` |

Dependency graph (production path):

```
cmd/ai-router
  ├─ config ── provider
  ├─ store (SQLite)
  ├─ route ── pool, breaker, lockout, routing, provider, proxypool, store, buntransport
  │    ├─ transport_{hub,warp,iprotate,pool,cli}.go
  │    ├─ sessionpool.go, opencode_headers.go, opencode_canon_*.go
  │    └─ responses.go, chat_destream.go, stream (via gateway)
  ├─ gateway ── route, stream, keys, events, store, logring
  ├─ keys ── crypto, config
  ├─ keyfeed ── config, route
  ├─ hubmod ── sdk (optional hub module)
  └─ gui (Wails v2) ── route, keys, config, store, proxypool, modmgmt, opencode
```

Four distinct “pools”/identities must not be conflated:

1. **Provider API keys** (`internal/pool`) — upstream credentials, key health/backoff/disable.
2. **Egress lanes** (`transport_pool.go`, `transport_cli.go`, warp-router) — IP/proxy ports, /64 budget groups, lane book.
3. **Sessions** (`sessionpool.go`, `opencode_headers.go`) — `ses_*` identity bound to one egress/conversation.
4. **Virtual keys** (`internal/keys`) — downstream client auth, quotas, model allowlists.

---

## 1. Exact request path: OpenAI chat completion through `opencode` (`transport.mode: cli`)

This is the live/canonical path described by `docs/CUTOVER.md:1-13`. The older `mode: direct` path to a local `:9109` bridge is the same until step 5, then plain HTTP to the bridge. `mode: pool` uses `PoolTransport` instead of `CLITransport`.

| # | Step | Code anchor | What happens |
|---|---|---|---|
| 1 | Listener | `gateway.Handler` `gateway.go:129-166` | `POST /v1/chat/completions`, `/v1/responses`, `/responses`, `GET /v1/models`, 7 `/admin/*` routes. Wrapped by idle watchdog: 180 s with no data, 30 min absolute; `AI_ROUTER_GATEWAY_TIMEOUT_S=0` disables it (`gateway.go:145-166`). |
| 2 | Inbound auth | `handleChat` `gateway.go:423-445` | Auth **before** body read. Bearer admin token or virtual key (`gateway.go:1468-1490`). 64 MB body cap with explicit 413 (`:432-441`). |
| 3 | Body shaping | `gateway.go:445-553` | `dumpWriter`; `opencode/*` max output raised to 32,000 (whichever of `max_tokens`/`max_completion_tokens` the client used; never both) `:465-495`; reasoning policy `:496`; JSON/model validation `:498-517`; key quota/model allowlist `:523-536`; idempotency `:535-551`. |
| 4 | Router entry | `Router.Call` `route.go:905-1003` | Alias rewrite `:906-914`; strip up to 3 `ai-router/` prefixes `:916-924`; `withAgentTools` `:931`; `provider/model` pin branch `:933-980`; candidate resolve + tier sort `:984-985`; model lockout `:991-993`. |
| 5 | Provider attempt | `tryProvider` `route.go:1435-1945` | Strip `provider/` from model `:1455-1459`; for `isOpencodeUpstream` apply canonical shaping `:1464-1478`; set gate-shape verdict in ctx `:1479-1481`; breaker check; canary; pick key; `Transport.Acquire`; `doRequestWithLease`. |
| 6 | Gate shaping | `tryProvider:1472` | `withCanonicalSystem(breakCanonMarkerOutsideSystem(withAgentTools(body)))`. Order matters: sanitize echoed marker **before** injecting head. |
| 7 | Transport selection | `BuildTransportOption` `transport_build.go:31-59` | Precedence: hub egress → per-provider `pool`/`cli` → warp → iprotate → direct. `poolGroup` gives each pool/cli provider its own `PoolTransport`/`CLITransport` and state file `:61-140, 193-290`. |
| 8 | CLI lease | `CLITransport.Acquire` `transport_cli.go:615-624` | Returns an `http.Client` with `cliSweep` RoundTripper and **Timeout 0** (client-level timeout would cut healthy long streams). |
| 9 | Request build | `doRequest` `route.go:1977-2175` | Responses branch `:1990-2008`; chat: force `stream:true` for gated lane `:2018-2025`; normalize tool_choice `:2026`; URL `base_url + /chat/completions` `:2028`; strip upstream headers; UA pin `:2049-2054`; auth mode (bearer/public/api-key) `:2056-2065`; provider headers `:2067-2069`; session headers `:2074-2080`; `cliSweep.RoundTrip`. |
| 10 | Sweep | `cliSweep.RoundTrip` `transport_cli.go:1695-2430` | Read body once `:1701-1714`; rename `old_string/new_string` in tool schemas `:1716-1723`; optional `opencode serve` bridge `:1728-1731`; optional BoringSSL fanout `:1734-1747`; sweep budget 20 s, 30 s for bodies >256 KB `:1780-1785`; day-wall bail 12 groups / 8 s `:1806-1816`; walk lanes until 200 or deadline. |
| 11 | Lane pick / session bind | `pick:1315`, `bind:1466-1515` | One lane per `/64` group (main), one lane per fleet account (wide); session pinned per `(conversation, proxy, public IP)`; harvested id only when `AI_ROUTER_SESSION_DB` is set, else deterministic per-egress `ses_` formula. |
| 12 | Raw wire | `cliDoUA` `transport_cli.go:2494-2628` | Path forced to `/inference/openai/v1/chat/completions` `:2504-2515`; optional BoringSSL `:2519-2525`; uTLS `HelloCustom` via `dialCLITLS` `:2856`; exact raw header order/case `:2549-2568`; head+body optionally one TLS record `:2583-2585`; response status/headers/chunked or Content-Length body. |
| 13 | Response verdict | `tryProvider` `route.go:1669-1945` | 401/403/404/408/429/524/5xx classification; 403 terminal account gate; region/key-pin swaps; session swap on opencode 429; breaker/key backoff; 200 path decodes compressed body and strips internal sid header `:1900-1928`. |
| 14 | Client response | `respondNonStream:1164-1200`, `handleStream:1201-1264` | Non-stream: filter undeclared tool calls, write JSON, usage, idempotency. Stream: raw mode or `stream.Passthrough`; honest upstream >=400 JSON; think-only retry loop `:638-750`. |
| 15 | Journal | `events.RequestEvent` `events.go:1-60`, `enqueueRecord` `gateway.go:72-91` | Async SQLite `request_log`: model/provider/proxy/tokens/cost/status/attempts/retry_ms/waited_ms/combo path. |

### `mode: pool` variant

`PoolTransport.Acquire` (`transport_pool.go:4035`) obtains a lease from warp-router (v1 or v2), then `poolRetryRT.RoundTrip` (`:5482`) retries inside the lease: retryable = 429/5xx; fanout×rounds; /48 group trying; global-burn latch; home-IP direct only with **both** `direct_fallback` and `allow_home_ip_direct` (`config.go:189-202`). `poolTryDeadline` = 100 s (`transport_pool.go:5181`). Pool state is persisted in `pool_state_<provider>__<port>.json` (`config.go:538-563`).

### `/v1/responses` variant

`gateway.handleResponses` (`responses_in.go:72`) converts Responses request → chat (`chatToResponses` `responses.go:259`), calls the same `Router.Call`, then maps back (`responsesUpstream` `:478`, `wrapResponsesStream` `:631`, `transcodeResponsesSSE` `:925`). Non-stream chat clients on the gated lane are forced upstream to SSE and de-streamed (`chat_destream.go:27-90`).

---

## 2. The opencode gate contract (must survive the port)

### 2.1 Body shape

- Canonical head is the `<env>` block, computed **per request** with `Working directory`, `Workspace root folder`, git flag, platform, today's date (`opencode_canon_system.go:41-70`). The implementation returns `canonEnvBlock()` only (`:89-99`), despite comments mentioning a larger 8,874-byte capture. Port the code, not the comment.
- Required lines: `Working directory` and `Workspace root folder`; byte-exact leading spaces matter (`:42-58`).
- The gate needs at least **two tools**; `read` + `bash` are backfilled only up to that minimum (`route.go:2344-2480`, `gateToolNames` `opencode_canon_system.go:29`).
- Any `-free` model id is gated; `agentGateModels` (`route.go:2324-2340`) is redundant today because every listed id also ends in `-free`. Keep the suffix rule.
- Tool schema property names `old_string`/`new_string` are refused by the gate; rename to `oldString`/`newString` in the request and reverse in the response (`bssl_shape.go:35-39`, `transport_cli.go:1716-1723`, `bssl.go:86-88`).
- A canonical-persona marker echoed outside a system message is a gate signal; insert U+200B into non-system copies (`opencode_canon_sanitize.go:58-113`).
- The gate rejects `stream:false`; ship `stream:true` and destream for non-stream callers (`chat_destream.go:15-35`, `route.go:2018-2025`).
- Max output: raise to 32k, never send `max_tokens` and `max_completion_tokens` together (`gateway.go:465-495`).

### 2.2 Headers and identity

- Path: `/inference/openai/v1/chat/completions`.
- Raw header order/case in `cliDoUA` (`transport_cli.go:2549-2568`): `Host`, `Authorization: Bearer public`, `Content-Type`, `User-Agent`, `x-opencode-client: cli`, `x-opencode-project`, `x-opencode-request`, `x-opencode-session`, `x-opencode-session-id`, `Connection`, `Accept`, `Accept-Encoding`, `Content-Length`.
- `x-opencode-project` = `global` for 1.x pins, content hash `5c789beb…` for 2.x pins (`opencode_headers.go:311-318`).
- UA tuple: `opencode/<version> ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4`, or `opencode/latest/<version>/cli` for 2.x (`transport_pool.go:1129-1138`). Version pinned at 1.19.6, refreshed every 6 h from npm, GitHub fallback (`:1122-1128`, `:1189-1264`).
- Session shape: `ses_` + 12 hex + 14 base62. The 12-hex half is a **descending** clock: `((0x1B000000000 - unixMilli) << 12) | 0xFFE` (`opencode_headers.go:174-189`). Wrong direction/decoding yields 429.
- `msg_*` request id formula is `Date.now()*4096+counter` with FNV seed, 12 hex + 14 base62 (`transport_cli.go:2937-2960`).
- One session per egress, never shared across IPs. Session pin is `(conversation, proxy, public IP)`; synthetic fallback per egress, 45-min TTL (`opencode_headers.go:150-196`, `transport_cli.go:1466-1515`).
- Harvested `opencode.db` ids are **off by default** (`AI_ROUTER_SESSION_DB` empty); they have already spent their day allowance (`sessionpool.go:204-218`). Minter spawns 3 `opencode run` every 5 min (`cmd/ai-router/main.go:480-519`).

### 2.3 TLS / wire

- Current exact engine: BoringSSL via `bssl_shim.c`. It is **probe-grade**, not a production transport: one static `SSL*` per `(proxy,host)`, global mutex held for the whole exchange (`bssl_shim.c:71-82,153`), response read wholly into a buffer until `[DONE]` (`:218-264`), 128 MB allocation per attempt (`bssl_attempt.go:45`), Go copies/replacements (`bssl.go:29-35,86-88`).
- uTLS spec is in `cliHelloSpec` (`transport_cli.go:75-104`): cipher list, curve 4588, sigalgs, ALPN `http/1.1`.
- The gate is measured to bind free-tier identity to the live TLS session/ticket: second request on the same connection 200, fresh handshakes 429 (`bssl_shim.c:79-82`). Whether BoringSSL is strictly required or merely the current accepted engine is **not settled**; the plan selects `shaped-rustls` as primary and BoringSSL as oracle (`docs/TLS_OPTIONS.md`).
- Raw HTTP/1.1 head/order/case and head+body coalescing are part of the fingerprint. `hyper` cannot produce this out of the box; write a raw HTTP/1.1 writer/reader over the TLS engine.

---

## 3. Transport / session / gate / error classes

| Class | Trigger / evidence | Go behavior | Rust port requirement |
|---|---|---|---|
| **Shape** | No canonical head, <2 tools, `stream:false`, bad JSON, forbidden tool props (`transport_cli.go:2260-2290`) | 429 is a verdict about the **body**, not the egress: do not park lane, do not mint session | `GateErrorKind::Shape`; never poison lane/session ledger |
| **ShortWindow** | 429 `FreeUsageLimitError`, `Retry-After <= 10` (`:2216-2229`) | Sleep RA, retry the **same** lane | Same-lane retry; no swap/rotate |
| **Group / /64** | 429 without day-scale RA; lane book/`burnt` group (`:1634-1642`, `:2044`) | Mark lane bad, skip burned /64, redraw slot; park ~3 min, not hours | `Group`; lane book keyed by public IP + /64; redraw with active-stream guard |
| **Account / day** | 429 with RA >= `quotaWallMinRA` (1800 s) across distinct groups (`:2044`, `:3469-3473`) | Do **not** redraw/rotate; answer 429; `X-Ai-Wall: fleet-day`; retire account group only after proven | `Account`; reset instant, no naive `throttled(until)` on the whole pool |
| **Session / day** | Day-scale 429 on opencode id (`route.go:1832-1860`) | One in-request session swap (<50 s); retire id for 10 min if RA >= 1800; short RA only release | `Session`; one swap, do not drain shared supply |
| **Transport** | dial/TLS/EOF/timeout (`route.go:1645-1667`) | Mark lane bad, rotate; TLS/cert/refused stop candidate | `Transport`; separate from upstream verdicts |
| **Pool empty / saturation** | no ready egress, wait-for-lease exhausted (`transport_pool.go:4035-4130`) | 503; wait up to 20 s default; do not trip breaker | `PoolEmpty`; honest 503, bounded wait |
| **Account gate 403** | `FreeTier`/billing 403 (`route.go:1700-1725`) | Terminal; surface `account_gate`, no swap/breaker burn | Preserve distinct code |
| **Region 403** | body `region_error` (`route.go:1726-1765`) | Swap lease/key up to budget; final `region_error` | Preserve |
| **Image 400** | text-only engine (`route.go:2085-2125`, `gateway.go:568-587`) | Strip images and retry once; still 400 → 503 for client retry | Preserve exact retry/strip |
| **SSE error inside 200** | `{"type":"error"}` event before content (`stream.go:240-260`) | Hold before content; retry on fresh lease; relay verbatim only if content already flowed | Preserve |
| **Think-only / empty** | reasoning without content (`gateway.go:638-750`) | Two retries with an “answer now” nudge; final promotes reasoning to answer | Preserve, including agent-vs-plain nudge distinction |
| **Undeclared tool call** | model invents name (`stream.go:1091-1256`) | Drop call; finish becomes `stop`; non-stream filter too (`gateway.go:1290-1365`) | Preserve |
| **Tool-call cut / empty args** | transport cut mid-call (`stream.go:330-430,1049-1090`) | Hold all calls until turn close; backfill `{}` args; synthesize finish | Preserve |
| **Outward 429/503** | client retry policy (`gateway.go:1547-1560`) | Always advertise 30 s, preserve 1–2 s; never hours | Preserve |

Test/evidence surface: `internal/fakeopencode` is a test-only upstream with ban modes (`fakeopencode.go:1-2`; only `detector_matrix_test.go` imports it). Port it as a Rust test fixture or drop it; it is not production.

---

## 4. Config and state

### 4.1 YAML

`config.Config` (`config.go:16-40`) contains: `server`, `admin_token`, `hub`, `providers`, `keys`, `resilience` (breaker/cooldown/lockout), `routing` (strategy/tiers/costs), `encryption`, `telemetry`, `sanitize`, `idempotency`, `egress`, `provider_defaults`, `modules`, `autostart`. Defaults: port 9001, strategy `priority`, tiers `subscription,api,cheap,free`, breaker 5/30 s, cooldown 60–3600 s ×2, lockout 10/300 s→900 s, idempotency off/5 s (`config.go:374-430`).

`ProviderConf` (`config.go:245-312`) includes `base_url`, `api_keys`, `auth_mode` (`bearer|none|public|api-key`), `headers`, `user_agent`, `responses_api`/`responses_models`, `models`/`disabled_models`, `model_map`, `fallback`, `egress`, `transport`, `timeout_s`, tier/weight/cost, `key_swap`, `error_policy`, `disabled_keys`, `key_proxies`, `keys_file`, `default_key`, `model_reasoning`, `canary`.

`TransportConf` (`config.go:163-235`) modes in code: `direct`, `pool`, `cli`, `warp`, `iprotate`; also `pool_api: v1|v2`, `cli_upstream`, `wide_state`, `wide_traces`, `self_rotating`, `direct_fallback`, `allow_home_ip_direct`, `wait_for_lease_s`, `fanout`, `rounds`, `storm_collapse`, `jitter_tail`, `max_egress_inflight`.

### 4.2 Paths (`config.go:513-564`)

- `%LOCALAPPDATA%/ai-router/config.yaml`
- `%LOCALAPPDATA%/ai-router/state.db`
- legacy `state.json` (imported once into SQLite)
- `pool_state.json` / `pool_state_<provider>.json` / `pool_state_<provider>__<port>.json`
- `cli_egress_book_<port>.json` (`transport_cli.go:410`)
- `router.log*` rotated 64 MiB (`main.go:566-574`)
- `%TEMP%` dumps only under explicit env (`AI_ROUTER_DUMP_DIR`, `AI_ROUTER_MITM_DIR`, `AI_ROUTER_CLI_DUMP`)
- external wide fleet: `D:\omp_watch\vpnpool\wide_state.json`, `wide_traces.txt` (`transport_cli.go:410-413`)

### 4.3 SQLite (`internal/store/schema.go`)

Tables: `providers`, `pool_keys`, `keys`, `breakers`, `quota`, `usage`, `models_catalog`, `audit`, `idempotency`, `request_log`, `daily_usage`, `combo_presets`, `proxies_log`. WAL, `busy_timeout=5000`, single connection, `synchronous=NORMAL`, 0600 files (`store.go:25-58`). Retention: delete `request_log` older than 24 h and rotated logs older than 24 h hourly (`main.go:448-471`); disk guard below 300 MiB truncates logs/vacuums DB every 5 min (`main.go:525-565`).

### 4.4 Secrets

`STORAGE_ENCRYPTION_KEY` → scrypt → AES-256-GCM `enc:v1:<iv>:<ct>:<tag>` (`crypto.go:1-90`). Missing env = plaintext passthrough. Virtual keys stored by sha256 hash; GUI redacts all secrets (`gui/config.go:20-68`).

---

## 5. GUI structure (what the Rust panel must replace)

- Wails v2 + WebView2, one binary; GUI closure does **not** stop the gateway (`main.go:824-860`). Tray via `energye/systray` (`gui/run.go:27-71`, `gui/tray.go:1-80`). Window 1080×700, dark, hide-on-close, start hidden/minimized support.
- Canonical assets: `internal/gui/frontend/dist`; exact mirror at `cmd/ai-router/frontend/dist` is enforced by CI (`/.github/workflows/ci.yml:17-19`). `wails.json` has no npm build (`frontend:build = echo skip`), assets are embedded (`gui/embed.go:5-10`).
- 7 tabs (`index.html:39-56`): Home, Providers, Combos, Usage, Logs, Proxies, Settings. Providers tab has list/detail cards, search/filter/sort, key tables, per-key proxy/default/enable; Combos is a chain editor; Usage has SVG charts and heatmap; Logs has filters/detail/CSV; Proxies is the egress pool; Settings edits config/modules/autostart.
- 61 exported Wails methods across `internal/gui/*.go` (review `:215`): `Status`, `Endpoints`, `Keys`, `PoolKeys`, `ComboList/Save/Update/Delete/Test`, `Usage*`, `Logs*`, `Proxies*`, `GetConfig/SaveConfig/ReloadConfig`, `TestProvider/TestKey/Test`, `Risks`, `HealthCheck`, modules, theme/language, bypass, DeepAILogin. Frontend has ~38 API calls.
- Auto-refresh every 25 s; pauses when hidden/modal/log-reading (`shell.js:446-467`). Demo mode is `?demo=1&seed=N` (`shell.js:13-23`).
- `SaveConfig` persists YAML but **does not hot-apply**; it tells the user to restart (`gui/config.go:81-136`). `ReloadConfig` explicitly returns an error. A Rust panel needs a real authenticated UI API + explicit hot-reload semantics; none exists over HTTP today (only 7 `/admin/*` routes, `gateway.go:129-144`).

---

## 6. Dead code, duplicates, and non-production material

| Item | Evidence | Verdict |
|---|---|---|
| 9 `.bak-*` transport/route variants | `internal/route/*.bak-*` (e.g. `route.go.bak-swaps`, `transport_cli.go.bak-review`) | Not compiled; delete. |
| `probeLease` | `transport_pool.go:3089-3092` says “DEAD BY DESIGN (zero call sites)” | Delete. |
| Four `if false { … }` preamble injectors | `transport_pool.go:1426,1459,5495,5528` | Dead; delete. |
| `doRequestPooled` | `route.go:2226-2228` “retained only for source compatibility” | Delete; use generic transport. |
| `Result.Body` | `route.go:656-660` “retained for compatibility but not populated” | Delete field. |
| `responsesModel` in `tryProvider` | computed `route.go:1438-1444`, only `_ = responsesModel` at `:1935` | Dead; the home-IP Responses fallback block was removed (`:1930-1935`). |
| Embedded title/agent prompts | `bssl_shape.go:14-19`; no references anywhere | Dead; delete, but keep actual env block logic. |
| `agentGateModels` | `route.go:2324-2340`; every entry ends `-free`, same as suffix rule | Redundant now; drop map or retain as explicit allowlist for future non-suffix ids. |
| `internal/fakeopencode` | only imported by `detector_matrix_test.go:18` | Test fixture; not production. |
| Wails/WebView2/systray/tray | `gui/run.go`, `gui/tray.go`, `gui/app.go` | Replace with egui + HTTP UI API. |
| `buntransport` Bun sidecar | `internal/buntransport/manager.go`; `route.go:2078` | Drop once Rust transport is native; it is a sidecar workaround. |
| `opencode_server.go` local `opencode serve`/CLI bridge | `opencode_server.go:37-98,285-445` | Optional fallback only; not the core transport. |
| `bssl_shim.c` / `bssl_attempt.go` / `bssl_fanout.go` | one-shot buffering, global mutex, 128 MB | Do **not** port as-is; use as byte oracle. Build a streaming transport. |
| `third_party/boringssl` | untracked, 411 MB (review F1) | Not a clean-clone build input; vendor or use shaped-rustls. |
| `extract_js.js`, `script/*.py`, `docs/gui-audits`, `script/` | dev/one-off tools | Not build-critical; archive or drop. |
| `state.json` legacy import | `keys.go:70-110` | One-shot migration; drop after importer. |
| Duplicate frontend mirror | `cmd/ai-router/frontend/dist` | Keep only while Go GUI is built; one asset source in Rust. |

---

## 7. What the Rust port must preserve

### 7.1 Non-negotiable behavior

1. **No whole-response buffering, no request truncation.** SSE must stream to first byte, 8–16 concurrent streams, one connection per lane with a queue. The current `bssl_shim.c` fails this and must not be the model.
2. **Raw wire fidelity:** HTTP/1.1 request line, header names/case/order, body bytes, optional single TLS write, path `/inference/openai/v1/chat/completions`, exact UA/session/request headers.
3. **Body canonicalization as a first-class crate:** env block with current date/platform, `read`+`bash` backfill, `stream:true`, forbidden-prop rename, marker sanitization. Golden fixtures required; comments in Go contradict code in places (8,874-byte prompt vs actual 154-byte env block).
4. **Four-level 429 ledger:** Shape, ShortWindow, Group(/64), Account(day), Session(day), plus Transport/PoolEmpty. Each has a different action. A single `(sid,lane)` throttled map is wrong.
5. **Session identity:** per-egress `ses_` formula, one owner per egress, 45-min fallback TTL, 10-min dead TTL, no sharing; one swap per request; retirement only on day-scale 429.
6. **Lane book / fleet:** merge warp-router `/api/v1/pool` with wide state/traces; dedupe per `/64` (main) or per account (wide); persist book; redraw/rotate only when no active stream; one rotate per 15 min; gate probe every 5 min.
7. **SSE/tool-call safety:** hold partial calls, filter undeclared names, backfill `{}` args, synthesize finish, relay error events honestly, think-only retries with nudges, usage synthesis, non-SSE→delta conversion.
8. **Gateway semantics:** `/v1/chat/completions`, `/v1/responses`, `/responses`, `/v1/models`; admin/virtual-key auth; quotas; idempotency; fallback/combo; breaker/lockout; 30 s outward `Retry-After` cap; image strip/503.
9. **State/migration:** read Go `config.yaml`, `state.db`, pool books; preserve request journal fields and GUI data; encrypt keys at rest; 0600; fail closed on direct egress.
10. **UI API:** freeze authenticated HTTP endpoints for all 61 Wails methods before building the panel. Without this, panel-first is impossible (review `:215`).

### 7.2 Can drop or defer

- Wails/WebView2, WebView2 process management, systray/tray shell.
- All `.bak-*`, dead branches, compatibility stubs, unused embedded prompts, test-only fake upstream (port as fixture if useful).
- Bun sidecar and BoringSSL probe shim; replace with shaped-rustls/BoringSSL streaming.
- `opencode serve`/CLI bridge, hub module, warp/iprotate transports, canary, jitter-tail, legacy `state.json` import, scalar combo legacy — **only after** live config proves them unused; mark each in `docs/DROPPED.md`.
- Duplicate frontend mirror and Go GUI asset pipeline.

### 7.3 Suggested crate mapping

| Go | Rust |
|---|---|
| `internal/config`, `provider` | `crates/common` + `crates/gateway` config |
| `internal/route` routing/resilience | `crates/gateway` (routing, ledger) |
| `internal/route/transport_*` | `crates/net` (proxy, raw HTTP) + `crates/pool` (lanes/leases) |
| `internal/route/opencode_*` | `crates/gate` (shape, session, gate errors) |
| `internal/route/sessionpool` | `crates/gate::session` |
| `internal/route/responses`, `chat_destream` | `crates/gateway::protocol` |
| `internal/stream` | `crates/gateway::sse` |
| `internal/gateway` | `crates/gateway` + `bins/arouter` |
| `internal/store` | `crates/store` (SQLite) |
| `internal/gui` | `crates/ui` + `bins/panel` |
| `internal/buntransport` | drop |

---

## 8. Open questions / evidence gaps

1. **Is BoringSSL strictly required?** The shim comment claims only BoringSSL is admitted; `docs/TLS_OPTIONS.md` selects shaped-rustls with BoringSSL oracle. The review notes the shim’s hello differs from uTLS yet reportedly gets 200, so “byte-exact hello” may be less strict than assumed. Resolve with a paired A/B on the same lane and positive control.
2. **Header order contradiction.** `cliDo` puts `Host` first but its comment says “Authorization first”; `bssl_attempt.go` puts `Host` later. Do not freeze a golden from repo comments; capture a fresh official CLI request.
3. **Session harvest vs generation.** Code default is generation (`opencodeDBPath` empty), but a background minter still spawns the CLI every 5 min. Confirm what live config/env actually runs on `:9001`.
4. **Live transport mode.** `docs/CUTOVER.md` documents live `mode: direct` to `:9109`; the code supports `mode: cli`. The repo does not contain the live `%LOCALAPPDATA%/ai-router/config.yaml`; inspect it read-only before claiming which path is live.
5. **Wide fleet files.** `wide_state.json`/`wide_traces.txt` are external (`D:\omp_watch\vpnpool`), not repo build inputs. The Rust pool must either own these or keep the existing producer contract.
6. **Panel auth.** Loopback is not a user boundary. Any UI API needs Bearer auth, 0600 config/state, and a documented multi-user model; no such API exists in Go today.
