# GO-INTEROP — current Go arouter against the Rust wrouter pool

Date: 2026-12-12 (Europe/Chisinau). Verdict: **PASS — 38/38 checks**, including a
real chat request through the unchanged Go arouter into the Rust wrouter's pool
and out to the mock upstream.

This is the practical interop gate for the cutover: the current live Go binary
(md5 `ab75b80e12ed5fb051f5084633d3906c`) speaks the Rust pool API on isolated
test ports, both v1 and v2 lease dialects, without any product-code change.

## What was tested

| Component | Value |
|---|---|
| Go arouter | `C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe`, md5 `ab75b80e12ed5fb051f5084633d3906c`, `ai-router dev` |
| Rust wrouter | `D:/OMP_TMP/rr-target-main/debug/wrouter.exe`, md5 `c8a083b1d11fd19400b891e3783520b5`, `wrouter 0.1.0`, repo HEAD `3c6fc44` |
| Rust mock upstream | `D:/OMP_TMP/rr-target-main/debug/mockup.exe`, md5 `f1c13a17f5c6dc45e564e779eee53bdb` |
| Rust source scope | `crates/pool` and `bins/wrouter` clean at HEAD; no edits made by this gate |
| Go isolation | separate `LOCALAPPDATA`, separate session DBs (`session-v1.db`, `session-v2.db`), `autostart: false`, `--no-autostart`, hub on the stand port, `direct_fallback: false`, `allow_home_ip_direct: false` |

Hashes above are the exact binaries used by the recorded run. The scratch
`D:/OMP_TMP/rr-target-main` is shared and can be rebuilt by another agent; the
authoritative Rust provenance is the clean source at HEAD `3c6fc44` plus the
retained run logs (a post-run `mockup` rebuild was observed, same source).

### Chosen ports and test PIDs (run `20261212-044613`)

| Role | Port | PID |
|---|---|---|
| Go arouter (v1 phase / v2 phase) | 19011 | 27652 / 34700 |
| Rust wrouter API | 19012 | 29916 |
| Rust mock upstream | 19013 | 32640 |
| Lane HTTP proxies (mock lanes 0..2) | 19014, 19015, 19016 | 9708 (one Python process) |
| Go hub module | 19017 | — |
| Live ai-router (never touched) | 9001 | 30888 |
| Live warp-router (never touched) | 8787 | 4740 |

The wrouter config is `driver: mock`, `pool.size: 3`, `base_http: 19014`,
`proxy.enabled: false`. Mock lanes are synthetic; the three lane proxies are
listeners standing in for the per-lane WARP/mihomo front so the Go client can
actually dial `proxy_url` and reach the mock upstream.

## Reproduce

```powershell
cd D:/С_PROJECTS/rust-router
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/go-interop.ps1
# optional: -Build  (cargo build -p wrouter -p mockup into D:/OMP_TMP/rr-target-main)
```

The script picks the first free candidate set (A: `19011-19017`, B: `19014-19020`,
C: `19024-19030`), refuses live/reserved ports, writes configs/state/logs under
`D:/OMP_TMP/go-interop-<stamp>/`, and stops only the PIDs it launched (verified
by image path). It does not touch `crates/**`, contracts, the lock file, docs or
existing scripts.

## Pass/fail table

| # | case | request | expected | status | result |
|---|------|---------|----------|--------|--------|
| 1 | mock upstream /health | GET mock /health | 200 + mockup | 200 | PASS |
| 2 | wrouter /health | GET wrouter /health | 200 | 200 | PASS |
| 3 | v1 pool health | GET /api/v1/pool/health | 200 healthy, up=3 | 200 | PASS |
| 4 | v1 pool status | GET /api/v1/pool | 200 size=3, backends up with http_addr/public_ip | 200 | PASS |
| 5 | v1 pool stats (Go GUI shape) | GET /api/v1/pool/stats | 200 Go WarpPoolStats fields | 200 | PASS |
| 6 | v1 acquire #1 | POST /api/v1/pool/acquire | 200 lease_id + proxy_url | 200 | PASS |
| 7 | v1 acquire #2 | POST /api/v1/pool/acquire | 200 lease_id + proxy_url | 200 | PASS |
| 8 | v1 acquire #3 | POST /api/v1/pool/acquire | 200 lease_id + proxy_url | 200 | PASS |
| 9 | v1 acquire diversity | 3 x acquire | distinct proxy_url and public_ip per lease | 3 | PASS |
| 10 | v1 release known lease | POST /api/v1/pool/release [lane-2] | 200 {"released":true} | 200 | PASS |
| 11 | v1 release unknown lease | POST /api/v1/pool/release [unknown] | 409 unknown lease | 409 | PASS |
| 12 | v1 redraw (Go port selector) | POST /api/v1/pool/redraw {port:19016} | 200 redrawn one lane, new address | 200 | PASS |
| 13 | v1 redraw invariants | redraw {port:19016} then GET /api/v1/pool | size unchanged, one address changed | 200 | PASS |
| 14 | v1 redraw unknown port | POST /api/v1/pool/redraw {port:65530} | 409 slot not found | 409 | PASS |
| 15 | v1 pool disable | POST /api/v1/pool {enabled:false} | 200 "enabled":false | 200 | PASS |
| 16 | v1 acquire while disabled | POST /api/v1/pool/acquire [disabled] | 409 pool not enabled | 409 | PASS |
| 17 | v1 pool enable | POST /api/v1/pool {enabled:true} | 200 enabled | 200 | PASS |
| 18 | v1 pool re-enable readiness | GET /api/v1/pool/health after enable | up=3 | 200 | PASS |
| 19 | v1 busy error | POST /api/v1/pool {enabled:true} [already enabled] | 409 "pool already enabled" | 409 | PASS |
| 20 | v1 rotate (Go heal path) | POST /api/v1/pool/rotate?n=1 | 200 respawned=1 | 200 | PASS |
| 21 | v2 snapshot | GET /api/v2/pool/snapshot | 200 epoch + lanes | 200 | PASS |
| 22 | v2 acquire batch | POST /api/v2/pool/acquire {n:2,ttl_s:60} | 200 leases[] with lease_id/proxy_url/epoch | 200 | PASS |
| 23 | v2 acquire batch size | v2 acquire n=2 | 2 distinct leases | 200 | PASS |
| 24 | v2 heartbeat | POST /api/v2/pool/heartbeat | 200 extended both leases | 200 | PASS |
| 25 | v2 leases list | GET /api/v2/pool/leases | 200 leases[] | 200 | PASS |
| 26 | v2 release | POST /api/v2/pool/release | 200 released both leases | 200 | PASS |
| 27 | v2 rotate | POST /api/v2/pool/rotate | 200 rotated>=1 + epoch | 200 | PASS |
| 28 | Go /v1/models | GET go /v1/models | 200 includes mock-model | 200 | PASS |
| 29 | Go chat via Rust pool (v1) | POST go /v1/chat/completions -> rust pool v1 -> mock | 200 "mock ok" | 200 | PASS |
| 30 | request path proof (v1) | lane proxy log after v1 chat | POST /v1/chat/completions status=200 via lane proxy | 200 | PASS |
| 31 | Go selected pool API v1 | arouter-v1.err.log | pool: api=v1 |  | PASS |
| 32 | Go chat via Rust pool (v2) | POST go /v1/chat/completions -> rust pool v2 -> mock | 200 "mock ok" | 200 | PASS |
| 33 | request path proof (v2) | lane proxy log after v2 chat | POST /v1/chat/completions status=200 via lane proxy | 200 | PASS |
| 34 | Go selected pool API v2 | arouter-v2.err.log | pool: api=v2 |  | PASS |
| 35 | Go streaming chat via Rust pool (v2) | POST go /v1/chat/completions stream=true | 200 SSE with mock ok and [DONE] | 200 | PASS |
| 36 | live listeners unchanged | psutil TCP listener table :8787,:9001 before/after | same listener PIDs |  | PASS |
| 37 | no test process owns a live port | owned PIDs vs live listener PIDs | empty intersection |  | PASS |
| 38 | test ports released | bind test after Stop-Owned | all interop ports free |  | PASS |

Machine-readable evidence: `results.json`, `summary.md`, one
`<case>.body` / `<case>.evidence.json` pair per request in the retained log
directory below.

## Real chat path (the interop proof)

Request sent to the Go gateway (admin bearer, model `mock-model`), no Go changes:

```text
POST http://127.0.0.1:19011/v1/chat/completions
{"model":"mock-model","messages":[{"role":"user","content":"ping interop v1"}]}
```

Go's own log (`arouter-v1.err.log`) shows the exact path:

```text
msg="ai-router listening" addr=127.0.0.1:19011
msg="pool: api=v1 (single lease, batch selection inert)" url=http://127.0.0.1:19012/api/v1/pool/acquire
msg="pool: attempt" req=2 lease=http://127.0.0.1:19015 ip=2a09:bac:0:a::2 attempt=0 acquire_ms=0
msg="pool: ok" req=2 lease=http://127.0.0.1:19015 ip=2a09:bac:0:a::2 status=200 acquire_ms=0 header_ms=81 sniff_ms=1 total_ms=121
msg=resp status=200 provider=mock stream=false dur_ms=423
```

Response body (status 200):

```json
{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-model","choices":[{"index":0,"message":{"role":"assistant","content":"mock ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}}
```

Lane proxy log (`lane-proxy.jsonl`) proves the request left the Go process
through the lease Rust handed out and reached the mock:

```json
{"port": 19015, "method": "POST", "target": "http://127.0.0.1:19013/v1/chat/completions", "status": 200, "req_bytes": 79, "resp_bytes": 235, "provider_path": "/v1/chat/completions"}
```

The same test was repeated after restarting the Go arouter with `pool_api: v2`.
Go logged `pool: api=v2 (batch lease selection active)` and
`pool: acquire batch req=1 n=1 distinct48=1`, then served the same `mock ok`
body through lane 19016. A third request with `"stream": true` returned SSE
(`data: ... "content":"mock ok" ... data: [DONE]`) with status 200 and
`stream: sse done finish=stop content_bytes=7`.

## Go expectations vs Rust responses

Source references are the current Go tree at `D:/src/ai-router` (the same code
in the pinned binary); the Rust side is `crates/pool/src/api.rs` and
`manager.rs`.

| Exchange | Go expectation | Rust response (observed) | Verdict |
|---|---|---|---|
| `POST /api/v1/pool/acquire` | Flat JSON; client reads `lease_id`, `proxy_url`, `public_ip`, `country` (`transport_pool.go:1373-1386`); non-empty `lease_id` and `proxy_url` required (`:4753-4767`); `proxy_url` is a full HTTP URL | `200 {"proxy_url":"http://127.0.0.1:19016","public_ip":"2a09:bac:0:2::3","country":"MD","anycast":"false","id":"lane-2","lease_id":"lane-2","account":"acct-02"}` | PASS |
| `POST /api/v1/pool/release` | Body `{"lease_id":"<id>"}`; any 2xx means released (`transport_pool.go:5013-5046`) | Known: `200 {"released":true}`. Unknown: `409 {"error":{"code":"Conflict","message":"unknown lease: lane-does-not-exist"}}` | PASS |
| `POST /api/v1/pool/redraw` | **Go sends `{"port":<proxied lane port>}`**, not a slot (`transport_cli.go:3987`); any 2xx accepted | `200 {"redrawn":true,"slot":2,"id":"lane-2","http_addr":"127.0.0.1:19016","state":"up","public_ip":"2a09:bac:0:3::3"}`; unknown port `409 {"error":{"code":"Conflict","message":"slot not found: give slot, port or id"}}` | PASS |
| `POST /api/v1/pool/rotate?n=1` | Go heal path always uses v1 rotate, even with `pool_api: v2` (`transport_pool.go:3014`, `:3374`); reads `respawned` | `200 {"rotated":1,"respawned":1,"requested":1}` | PASS |
| Pool disabled | Go special-cases a 409 body containing `not enabled` (`transport_pool.go:4650-4670`) | Disable `200 {"enabled":false,...}`; acquire `409 {"error":{"code":"Conflict","message":"pool not enabled"}}` | PASS |
| Busy enable | Go treats 409 as conflict/transient, not success | `409 {"error":{"code":"Conflict","message":"pool already enabled"}}` | PASS |
| `GET /api/v1/pool/health` | UI/status consumer shape: `enabled`, `total`, `up`, `healthy` (not on the chat path) | `200 {"enabled":true,"total":3,"up":3,"healthy":true,"rotation":"sticky_destination","rotation_ttl_s":600}` | PASS |
| `GET /api/v1/pool` | Go CLI `mainLanes` reads `backends[].http_addr`, `public_ip`, `state` (`transport_cli.go:984-1040`); UI status reads `size`/`backends` | `200 {"enabled":true,"state":"ready","size":3,"backends":[{"id":"lane-0","socks_addr":"127.0.0.1:19074","http_addr":"127.0.0.1:19014","public_ip":"2a09:bac:0:0::1","state":"up",...},...]}` | PASS |
| `GET /api/v1/pool/stats` | Go Wails panel decodes `gui.WarpPoolStats`: `enabled,state,size,up,starting,down,unique_egresses,anycast_egresses,acquire_total,acquire_ok,acquire_fail,release_total,rotate_total,restarts,front_*,backends[]` (`internal/gui/proxy.go:41-78`, `:107-165`) | `200 {"enabled":true,"state":"ready","size":3,"total":3,"up":3,"starting":0,"down":0,"spares":1,"unique_egresses":3,"anycast_egresses":0,"acquire_total":0,"acquire_ok":0,"acquire_fail":0,"release_total":0,"rotate_total":0,"restarts":0,...,"backends":[{"id":"lane-0","state":"up","public_ip":"2a09:bac:0:0::1","http_addr":"127.0.0.1:19014","requests":0,"errors":0,"fails":0,...},...]}` | PASS |
| `POST /api/v2/pool/acquire` | Go sends `{"n":1,"ttl_s":300}` (`transport_pool.go:4611-4638`) and decodes the wrapped `{"epoch":N,"leases":[{lease_id,proxy_url,public_ip,country,epoch}]}`; extra leases are released via v2 release (`:4710-4750`, `:5021-5026`) | `200 {"epoch":5,"leases":[{"lease_id":"lz_1","backend_id":"lane-0","proxy_url":"http://127.0.0.1:19014","public_ip":"...","country":"MD","endpoint":"mock:0","anycast":false,"epoch":5,...},...]}` | PASS |
| `POST /api/v2/pool/release` | Body `{"lease_ids":["..."]}`; 2xx expected (`transport_pool.go:5021-5046`) | `200 {"epoch":5,"released":["lz_1","lz_2"],"unknown":[]}` | PASS |
| `GET /api/v2/pool/snapshot` | Not used by the chat path; exposed by Rust for panel/ops | `200 {"epoch":5,"enabled":true,"state":"ready","size":3,"up":3,"unique_groups":3,"lanes":[...]}` | PASS |
| `POST /api/v2/pool/heartbeat` | TTL lease maintenance (direct API test) | `200 {"epoch":5,"extended":["lz_1","lz_2"],"unknown":[]}` | PASS |
| `GET /api/v2/pool/leases` | Ops/panel listing | `200 {"epoch":5,"leases":[...]}` | PASS |
| `POST /api/v2/pool/rotate` | Not used by Go (Go always uses v1 rotate), but exposed by Rust | `200 {"rotated":3,"respawned":3,"epoch":6,"keep_leases":false}` | PASS |

A detail worth keeping: Go's redraw selector is a **port**, and the Rust v1
handler already accepts `port` (it resolves `lane.proxy` / `lane.socks` by port
in `manager.rs:2394-2397`). Before this run the gate itself used `slot`, which
would have missed that contract; the final script exercises Go's real body
`{"port":19016}` and it passes.

## Mismatches

**Blocking mismatches: none.** The Go binary's v1 and v2 client code paths both
complete a real chat against the Rust pool without modification.

Non-blocking observations, no action required for the gate:

1. **v1 `anycast` type.** Rust returns `anycast` as a JSON string (`"false"`),
   the Go client does not declare that field and ignores it. Cosmetic only.
2. **Extra fields.** Rust adds `account` on v1 acquire and `backend_id`,
   `endpoint`, `expires_at`, `heartbeats` on v2 leases. Go's structs ignore
   unknown fields; no effect.
3. **v1 pool `state` string.** Rust reports `"ready"`; the Go chat path does not
   gate on this field. (The GUI's separate stats consumer was not part of this
   gate; its shape is covered by `GET /api/v1/pool` cases.)
4. **v2 batch width.** The Go client sends `n=1` (`batch=1`) by default; the
   Rust batch endpoint was separately exercised with `n=2` and returned two
   distinct leases, so the batch shape is proven beyond the Go default.

## Live-stack guard

- Listener identities before the run (psutil TCP table, `live-ports-before.json`):
  `8787 -> PID 4740 (warp-router)`, `9001 -> PID 30888 (ai-router)`.
- Listener identities after the run (`live-ports-after.json`): identical.
- Test PIDs `32640, 29916, 9708, 27652, 34700`; intersection with live listener
  PIDs `{4740, 30888}` is empty.
- After the run every interop port (`19011-19016`, hub `19017`) passed a fresh
  exclusive bind test: no test process remained, no stand port leaked.
- `Get-NetTCPConnection` is not used for the guard: on this host it
  intermittently reports a live listener as missing (measured 2026-12-12:
  `8787`/`9001` still answered 404/401 while the cmdlet returned nothing).
  The gate reads the TCP table through psutil instead.
- The script refuses live/reserved ports (`8787, 9001, 9002, 1080, 8118`,
  `8750-8769`, `8250-8269`, `19100`) and other agents' stands
  (`18887, 18901, 18902, 19001-19003`). It stops only PIDs it launched after
  matching their image path.
- One exploratory run before the scripted gate hit a transient foreign listener
  on `19011/19012` (another stand answered 404 / `invalid API key`); nothing was
  killed. The script now bind-tests candidate sets and remaps automatically;
  the recorded run above used set A (`19011-19017`) cleanly.

## Retained evidence

All raw logs/state from the recorded run:

```text
D:/OMP_TMP/go-interop-20261212-044613/
  config/wrouter.yaml, arouter-v1.yaml, arouter-v2.yaml
  logs/results.json          # all 38 rows with exact bodies
  logs/summary.md            # pass/fail table
  logs/live-ports-before.json, live-ports-after.json
  logs/pids-final.json, ports-used.json
  logs/arouter-v1.err.log, arouter-v2.err.log
  logs/wrouter.err.log, mockup.log
  logs/lane-proxy.jsonl      # per-request proxy path proof
  logs/go_v1_chat.body, go_v2_chat.body, go_v2_stream.body
  logs/v1_*.body, v2_*.body  # one evidence file per API case
```

The script keeps this directory on purpose (`D:/OMP_TMP` only; no product files
are written outside the repository). Rerun the command above to regenerate an
equivalent directory with a fresh stamp.
