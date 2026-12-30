# examples

These files are for the isolated test ports only. The tokens are obvious
test-only placeholders, not secrets.

| File | Purpose |
|---|---|
| `arouter.yaml` | Gateway on `19001`, panel API on `19002`, embedded mock upstream on `19100` (test tokens included). |
| `wrouter.yaml` | Control-plane pool on `18787`, two synthetic mock lanes. Proxy fronts are disabled to keep the stand control-plane-only. |
| `wrouter-static.yaml` | Static pool on `18787` with two externally managed fronts and documentation egress addresses (`203.0.113.10/11`). No front is started; each lane must answer the live front probe before it becomes `up`. |

## Run

From the repository root, in two terminals:

```powershell
# terminal 1
cargo run -p wrouter -- --config examples/wrouter.yaml --data-root .run/examples/wrouter

# terminal 2
cargo run -p arouter -- --config examples/arouter.yaml --data-root .run/examples/arouter
```

Or use `.\scripts\stand.ps1` for the same two daemons in one command.

Verify the control plane (the `wrouter` health endpoints are unauthenticated;
the pool routes need the bearer):

```powershell
curl.exe -sS http://127.0.0.1:18787/healthz
curl.exe -sS -H "Authorization: Bearer test-only-wrouter-token" `
  http://127.0.0.1:18787/api/v1/pool
curl.exe -sS -H "Authorization: Bearer test-only-wrouter-token" `
  http://127.0.0.1:18787/api/v2/pool/snapshot
```

Verify the gateway/UI:

```powershell
curl.exe -sS http://127.0.0.1:19001/healthz
curl.exe -sS -H "Authorization: Bearer test-only-admin-token" `
  http://127.0.0.1:19001/v1/models
curl.exe -sS -H "Authorization: Bearer test-only-admin-token" `
  -H "Content-Type: application/json" `
  -d '{"model":"mock","messages":[{"role":"user","content":"ping"}]}' `
  http://127.0.0.1:19001/v1/chat/completions
curl.exe -sS -H "Authorization: Bearer test-only-ui-token" `
  http://127.0.0.1:19002/api/v1/ui/snapshot
```

Panel:

```powershell
cargo run -p panel -- --api http://127.0.0.1:19002 --token test-only-ui-token
cargo run -p panel -- --demo --headless
```

## Static pool

Stop the mock control plane first (same `18787` port), then:

```powershell
cargo run -p wrouter -- `
  --config examples/wrouter-static.yaml `
  --data-root .run/examples/wrouter-static
```

`StaticDriver` probes each lane through the front it hands to clients. When
the HTTP and SOCKS front addresses differ, it sends
`GET http://www.cloudflare.com/cdn-cgi/trace` through the HTTP front and
requires HTTP 200 with an `ip=` line in the trace body. Otherwise it performs a
SOCKS5 CONNECT to `www.cloudflare.com:80` and requests `/cdn-cgi/trace`. The
probe result supplies `public_ip` (and `colo`/`loc` when present), so the
`public_ip` in YAML is only the starting hint. A lane whose front is not
reachable or does not return a valid trace stays down.

Replace the documentation addresses and front ports with real local/external
listeners before starting `wrouter`. Do not point the example at live ports.

## Notes

- `proxy.enabled: false` means no HTTP/SOCKS front is started. The pool
  control API still leases lanes; the lease `proxy_url` is metadata in mock
  mode, not a live listener.
- To exercise a proxy front, enable it in a copy of the config and use test
  ports from `docs/PORTS.md`. Do not point a front at a live port.
- The examples bind `127.0.0.1` only. Do not reuse the test tokens outside an
  isolated stand.
- `examples/arouter.yaml` uses the embedded mock upstream and needs no pool.
  To exercise `transport: gate` end to end, use an HTTPS provider base URL, a
  running `wrouter` pool (for example the static example), `pool_url` plus
  `pool_token` in the arouter config, and optionally `pool_api: v2` for v2
  leases. `gate` requests acquire a lane, are sent through that lane's HTTP
  proxy front, and release the lease on completion.
- Virtual keys are scoped OpenAI-compatible credentials for external clients
  (`Authorization: Bearer <secret>`); the admin and UI tokens are control-plane
  credentials and should not be distributed to clients.
