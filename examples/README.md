# examples

These files are for the isolated test ports only. The tokens are obvious
test-only placeholders, not secrets.

| File | Purpose |
|---|---|
| `arouter.yaml` | Gateway on `19001`, panel API on `19002`, embedded mock upstream on `19100` (test tokens included). |
| `wrouter.yaml` | Control-plane pool on `18787`, two synthetic mock lanes. Proxy fronts are disabled to keep the stand control-plane-only. |
| `wrouter-static.yaml` | Static pool on `18787` with two externally managed fronts and documentation egress addresses (`203.0.113.10/11`). No front is started. |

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

`StaticDriver` trusts `public_ip`; it does not probe the external front in this
build. A static lane with no `public_ip` stays down. Replace the documentation
addresses and front ports with the real external listeners.

## Notes

- `proxy.enabled: false` means no HTTP/SOCKS front is started. The pool
  control API still leases lanes; the lease `proxy_url` is metadata in mock
  mode, not a live listener.
- To exercise a proxy front, enable it in a copy of the config and use test
  ports from `docs/PORTS.md`. Do not point a front at a live port.
- The examples bind `127.0.0.1` only. Do not reuse the test tokens outside an
  isolated stand.
Validation measured in this pass:

- `wrouter` loaded the mock example and served `/api/v1/pool` with two `up`
  mock lanes; a no-auth request returned `401`; `/api/v2/pool/acquire`
  returned two leases.
- `wrouter` loaded the static example and served two `up` static lanes with
  the configured documentation addresses.
- `arouter` served `/v1/models` (`401` without the admin bearer, `200` with
  it), `/v1/chat/completions` (`200`), the UI snapshot (`401` without the UI
  bearer, `200` with it), and the snapshot SSE frame.
- `panel --headless` read the live UI snapshot (`panel headless ok`,
  `mode=live`, `snapshot: providers=1`).

The standard `19001`/`19100` listeners were occupied by another test during
the measurement, so arouter was run with CLI port overrides; the checked-in
example uses the standard test ports. The final example files were also
YAML-parsed after the `proxy` blocks were added.
