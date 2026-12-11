# SECURITY - trust boundaries, auth, caps, redaction

This document describes the security policy for the Rust rewrite and the
current implementation gaps. A gap is called out explicitly; it is not a
promise that the gap is safe. The frozen wire contracts are in
`docs/CONTRACTS.md`.

## 1. Trust boundaries

```text
untrusted client
      |
      | OpenAI bearer / UI bearer
      v
arouter :19001 / :19002  ---> provider base_url (operator-configured)
      |
      | loopback HTTP
      v
wrouter :18787           ---> lane proxy fronts (operator-managed)

panel (local client) ---> arouter UI API
```

- `arouter` and `wrouter` are local control-plane daemons. Their listeners
  are loopback-only by default.
- `wrouter` control clients are trusted local programs; the bearer token
  prevents accidental cross-process access, not a compromised local account.
- Provider base URLs and lane front addresses are **operator-supplied
  configuration**, not request-supplied URLs. They are nevertheless a
  privileged SSRF boundary: a malicious config can point at anything the
  process can reach.
- The panel is a client only. It does not expose a listener and does not
  execute provider requests itself.
- No daemon terminates TLS in this tree. Do not expose either listener beyond
  loopback; use an authenticated TLS reverse proxy if a LAN client is ever
  required.

## 2. Listener and authentication matrix

| Surface | Bind policy | Auth |
|---|---|---|
| `wrouter` `/health`, `/healthz`, `/api/v1/health` | loopback | unauthenticated liveness only |
| `wrouter` `/api/v1/*`, `/api/v2/*` | loopback (`api.allow_lan` explicit opt-in) | `Authorization: Bearer <api token>` |
| `wrouter` optional HTTP/SOCKS proxy front | loopback by default; `allow_lan` opt-in needs token auth | `auth_mode: token` (Go default; RFC 1929 / HTTP Basic / Bearer) or `auth_mode: loopback` (no credentials, loopback-only ACL). There is no open mode |
| `arouter` `/healthz` | loopback intended | unauthenticated liveness only |
| `arouter` `/v1/*` | loopback intended | bearer when `admin_token`, `api_keys` or `virtual_keys` are configured; otherwise open by design for local mock. Virtual keys are scope/model checked and quota-admitted; legacy `admin_token`/`api_keys` compare directly |
| `arouter` `/api/v1/ui/*` | loopback intended | `ui_token`, falling back to `admin_token`; if neither exists the listener is disabled with `503` |
| `panel` | no listener | consumes the arouter UI token as a client |

### wrouter

- Every non-liveness route passes through bearer middleware. A missing or
  malformed header is `401`; a wrong token is `401`. Token comparison is
  length-checked and constant-time (`different` accumulated over bytes).
- The token is `api.auth_token`, `WROUTER_TOKEN`, or
  `<data-root>/api.token`, in that order. A generated token is written to the
  data root.
- Non-loopback control binds are refused unless `api.allow_lan: true`; the
  flag is deliberately opt-in. The listener also refuses the live ports
  encoded in the binary.
- `healthz` reports proxy counters but not pool topology or credentials.
- The proxy front authenticates every CONNECT/SOCKS dial. `auth_mode: token`
  requires `auth_token` (>= 8 chars) and accepts SOCKS5 username/password,
  HTTP Basic or Bearer. `auth_mode: loopback` allows credential-free use only
  from loopback listeners and is refused with `allow_lan`. An unknown or
  empty mode is an error, never an open proxy.
- A generated proxy token is written to `<data-root>/proxy.token` with the
  same CSPRNG helper as the API token.

### arouter

- The OpenAI listener checks `admin_token`, `api_keys` and configured virtual
  keys. When all are empty, it intentionally allows unauthenticated traffic so
  a loopback mock stand works without setup. This is safe only on a loopback
  test listener.
- Virtual keys are stored hashed, resolved by hash, checked for scope, model
  allow-list, daily request/token quota, concurrency and lifetime USD budget,
  and never returned by the control plane. The default control store is SQLite
  (`<data-root>/arouter.db`): key records, quota reservations and idempotency
  survive a restart. `--ledger jsonl|none` keeps only the request ledger
  non-SQLite; it does not make the control plane in-process.
- The UI listener always requires a bearer; without a configured
  `ui_token`/`admin_token` it returns `503` rather than serving an open panel.
  The UI token comparison uses the constant-time helper.
- Legacy `admin_token` and `api_keys` comparisons use a length-checked
  constant-time byte diff. Virtual-key verification hashes the presented
  secret and resolves a stored hash.
- The arouter binary refuses the live ports (9001/9002/8787/17890/1080/8118,
  8060-9000, the 8750-8769 and 8250-8269 lane blocks) unless
  `--allow-live-ports` or `AROUTER_ALLOW_LIVE_PORTS=1`, and refuses a
  non-loopback bind unless `AROUTER_ALLOW_LAN=1`. The cutover script is the only
  launcher that sets the live opt-in.

### Token generation and rotation

- `wrouter` generated tokens are 64 lowercase hex characters from
  `rand::rngs::OsRng`.
- `arouter`'s last-resort per-process UI token is 32 bytes from `getrandom`
  and the process exits if the OS RNG is unavailable.
- **Policy:** generate production tokens with a CSPRNG (for example 32 random
  bytes encoded as hex) and supply them explicitly through config or
  environment. Never rely on the generated fallback for a non-loopback
  listener.
- Rotation: stop the daemon, replace the config/env token (or delete the
  generated token file), start it, verify the old token is `401` and the new
  token is `200`. Rotate each daemon independently. The arouter daemon does
  not yet persist API-key revocations across restart; do not describe a
  restart as durable key management until the store is wired.
- Do not pass panel tokens on a command line in shared process listings when
  avoidable. The panel currently accepts `--token`; prefer a private wrapper
  or environment injection until a panel config file exists.

## 3. Request body caps

- **wrouter control API:** 1 MiB (`MAX_BODY_BYTES`). A declared
  `Content-Length` over the cap is rejected with `413` and a structured error;
  `DefaultBodyLimit` covers chunked bodies as well. JSON decode errors are
  `400`.
- **arouter UI actions:** capped at 1 MiB (`ui_api.rs`); a larger body is
  `413`. JSON decode errors are `400` with the supported action list.
- **arouter `/v1/*`:** the request is read whole and forwarded whole so raw
  OpenAI/tool bytes are preserved. It is intentionally **not** a 1 MiB
  control path and is not silently truncated. Any public deployment must put a
  size limit in front of the listener; a limit inside the relay would break
  the byte-preservation contract.
- **Never truncate** a model request or response to satisfy a cap. Reject the
  request explicitly or stream it; silent truncation is a functional and
  security bug.

## 4. Secrets in logs and files

### Current implementation

- Provider keys in the panel snapshot are masked (`first4…last4` for keys
  longer than 8 characters; short keys become `••••`). Raw keys are not put in
  the snapshot structs.
- `arouter`'s JSONL ledger records the full request/response envelopes for
  debugging, including raw request/response bodies. The upstream record also
  includes the request headers that were sent to the provider. If a provider
  key is configured, that header list contains `Authorization: Bearer ...`.
- The ledger file therefore can contain **prompts, completions, and provider
  credentials**. It is sensitive. Do not attach it to an issue, commit it, or
  copy it to a shared drive.
- `wrouter` logs the token *source* (`config`, `env`, or a file path), not the
  token value.
- `arouter` prints the generated UI token once on stdout when no token is
  configured. That is a credential in the process output; redirect stdout to a
  private file if it is not being used interactively.
- `api.token` and `gateway-ledger.jsonl` are created with the process/default
  filesystem permissions. The code does not explicitly `chmod 0600` them or
  create the data root with `0700`. **Current gap:** set restrictive
  permissions on Unix and an appropriate DACL on Windows in deployment.
- Upstream error text is passed through (up to 4096 characters) to the
  gateway error response. It is not guaranteed to be secret-free; do not
  treat arbitrary upstream errors as safe public text.

### Redaction rules (mandatory for new code)

1. Never log or serialize `Authorization`, `Proxy-Authorization`, `Cookie`,
   `Set-Cookie`, `X-Api-Key`, or provider key values.
2. Mask keys with the existing `mask_key` rule; never add an unmasked key to a
   snapshot, event, error, or log line.
3. The JSONL ledger must eventually use a redacted header record and a
   redaction policy for bodies (`no_log` keys and request opt-outs). Until
   then it is a privileged debug artifact.
4. Error messages may name a provider and an HTTP status; they must not echo
   the request URL's userinfo, query tokens, or bearer value.
5. The panel must render masked values only. It must not reconstruct a secret
   from an ID.
6. Logs and artifacts copied into tests or reports must be scrubbed; a test
   fixture never uses a real provider key.

## 5. Provider URL and SSRF policy

- Provider endpoints come only from the operator-controlled YAML
  (`providers[].base_url`). There is no request field that selects a URL.
- Accept only `http://` and `https://` in production configs. Do not accept
  `file:`, `ftp:`, `unix:`, or unspecified schemes. The current gateway
  constructs an HTTP URI from the configured base; enforce the scheme at the
  config boundary.
- Treat loopback and private-network provider URLs as test-only unless that is
  the intended egress. Do not point a provider at cloud metadata addresses
  (`169.254.169.254`, `fd00:ec2::254`) or arbitrary internal services.
- Redirects are capped at 3. **Current gap:** the redirect follower keeps the
  provider request headers, including `Authorization`, across a cross-host
  redirect. Restrict provider base URLs to trusted hosts, or strip auth on an
  origin change before production use.
- The panel's "test provider" action only probes a configured provider's
  `/models`; it does not accept a user-supplied URL.
- The wrouter control API does not fetch arbitrary URLs. Static lane fronts
  are operator-configured loopback listeners. Never expose a static front or
  the optional proxy front to an untrusted network without its own
  authentication; the Rust front currently has none.

## 6. Loopback, CORS, and browser exposure

- All test listeners bind `127.0.0.1`; wrouter rejects non-loopback binds
  unless `api.allow_lan: true`.
- Bearer headers are not ambient browser credentials, so a random web page
  cannot read the UI API without the token. Do not add permissive CORS or
  cookie-based auth to these endpoints without an explicit threat model.
- No daemon serves a browser UI in this tree. The panel is a native process.
  Do not expose the UI API through a browser-facing reverse proxy without TLS
  and a hardened auth layer.
- If `api.allow_lan` is enabled, the bearer token is the only access control;
  put the listener behind a firewall and TLS terminator. Treat LAN access as
  trusted-network access, not as a security boundary.

## 7. Failure behavior

- Missing/invalid auth: `401`. Missing UI token configuration: `503`, never an
  open panel.
- Unknown JSON fields on control/UI requests: `400` where the handler uses
  strict decoding; unsupported actions return an explicit failure result.
- Pool disabled: structured `409`/typed error, not a fabricated lease.
- No healthy backend: explicit no-healthy error, not a direct/live fallback.
- Stub features (accounts, scanner, book reload, quota) return a visible
  failure or honest empty result; they must not silently succeed. See
  `docs/DROPPED.md`.

## 8. Deployment checklist

- [ ] Bind both control listeners to `127.0.0.1` (or a deliberate,
      firewall-protected LAN address with `allow_lan: true`).
- [ ] Supply CSPRNG tokens explicitly; do not ship generated defaults.
- [ ] Restrict the data root: `0700` on Unix, owner-only DACL on Windows;
      `api.token` and `gateway-ledger.jsonl` owner-only.
- [ ] Do not ship or commit `gateway-ledger.jsonl`; treat it as containing
      prompts and possibly provider credentials until the redaction gap is
      closed.
- [ ] Use only trusted provider base URLs; restrict redirects/egress; do not
      point at metadata or internal services.
- [ ] Put a body-size limit in front of the arouter OpenAI listener; do not
      truncate inside the relay.
- [ ] Rotate tokens on a schedule and after any suspected exposure; verify old
      and new tokens explicitly.
- [ ] Re-run the security-relevant tests after changing auth, headers, or
      ledger code: `cargo test -p rr-pool`, `cargo test -p rr-gateway`,
      `cargo test -p rr-store`.
