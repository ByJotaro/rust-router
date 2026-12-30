# rust-router

A Rust workspace for running an OpenAI-compatible gateway and an egress pool
behind it:

- **`arouter`** — OpenAI-compatible HTTP gateway, provider router, response
  relay, request ledger, and control/UI API.
- **`wrouter`** — egress pool daemon: lanes, leases, rotation, health probes,
  and the v1/v2 pool control API.
- **`panel`** — native desktop client (`egui`) for the gateway and pool
  control surfaces.
- **Support crates/binaries** — gate transport and request shaping, response
  adapter, control-plane storage, WARP transport, UI/widget libraries, and
  diagnostic tools.

Repository: <https://github.com/ByJotaro/rust-router>

## Workspace layout

| Path | Role |
|---|---|
| `bins/arouter` | Gateway daemon (`/v1/models`, `/v1/chat/completions`, `/v1/responses`, UI/control API) |
| `bins/wrouter` | Pool daemon (`/api/v1/pool/*`, `/api/v2/pool/*`, lane drivers) |
| `bins/panel` | Native panel binary |
| `bins/wpanel` | Pool-oriented widget binary |
| `bins/mockup` | Standalone mock upstream used by examples and tests |
| `crates/gateway` | Gateway routing, streaming, tools, ledger, UI API, embedded mock |
| `crates/pool` | Lane manager, pool API, static/mock drivers, leases |
| `crates/gate` | Gate transport, CLI-shaped TLS, headers, session and error classes |
| `crates/responses` | OpenAI Responses API adapter |
| `crates/warp` | WARP/WireGuard data plane and proxy frontends |
| `crates/store`, `crates/control` | Config, SQLite stores, keys, quotas, idempotency |
| `crates/net`, `crates/common` | Framing/transport helpers and shared DTOs |
| `crates/ui`, `crates/wui` | Panel and widget UI crates |
| `examples/` | Isolated mock and static-pool configuration examples |
| `docs/` | Wire contracts, security policy, port policy, adapter notes |
| `packaging/` | Linux install/systemd packaging files |

## Requirements

- Rust **1.85 or newer** (the CI workflow uses a stable toolchain with
  `rustfmt` and `clippy`).
- Linux desktop builds need the X11/Wayland, OpenGL, fontconfig, and related
  development packages installed by `.github/workflows/ci.yml`.
- For the isolated stack smoke script: `bash`, `curl`, and the built binaries.
- No external database is required; state is stored in per-data-root SQLite
  databases and JSON/JSONL files.

## Build

```bash
cargo build --workspace --release
```

or use the helper scripts, which copy the main binaries into `dist/`:

```bash
scripts/build.sh
```

```powershell
.\scripts\build.ps1
```

The release build produces `arouter`, `wrouter`, `panel`, `mockup`, and the
supporting workspace binaries under `target/release/` (or your configured
`CARGO_TARGET_DIR`).

## Quick start (isolated mock stand)

The examples bind loopback test ports only and use obvious placeholder tokens.
They never need real provider credentials.

```bash
# terminal 1: pool control plane with synthetic mock lanes
cargo run -p wrouter -- \
  --config examples/wrouter.yaml \
  --data-root .run/examples/wrouter

# terminal 2: gateway + panel API + embedded mock upstream
cargo run -p arouter -- \
  --config examples/arouter.yaml \
  --data-root .run/examples/arouter
```

Check the pool and gateway:

```bash
curl -sS http://127.0.0.1:18787/healthz
curl -sS -H "Authorization: Bearer test-only-wrouter-token" \
  http://127.0.0.1:18787/api/v2/pool/snapshot

curl -sS http://127.0.0.1:19001/healthz
curl -sS -H "Authorization: Bearer test-only-admin-token" \
  http://127.0.0.1:19001/v1/models

curl -sS -H "Authorization: Bearer test-only-admin-token" \
  -H "Content-Type: application/json" \
  -d '{"model":"mock","messages":[{"role":"user","content":"ping"}]}' \
  http://127.0.0.1:19001/v1/chat/completions
```

A scoped virtual key is configured in `examples/arouter.yaml` for external
OpenAI-compatible clients:

```bash
curl -sS -H "Authorization: Bearer sk-test-demo" \
  -H "Content-Type: application/json" \
  -d '{"model":"mock-text","messages":[{"role":"user","content":"ping"}]}' \
  http://127.0.0.1:19001/v1/chat/completions
```

Run the native panel headlessly against the stand or in demo mode:

```bash
cargo run -p panel -- --api http://127.0.0.1:19002 --token test-only-ui-token --headless --frames 3
cargo run -p panel -- --mock --headless --frames 3
```

The full mock/static stand notes, including the static lane front-probe
requirements, are in [`examples/README.md`](examples/README.md).

## Pool and gate overview

`wrouter` exposes a bearer-protected loopback control API:

- `GET /health`, `/healthz`
- v1: `GET /api/v1/pool`, `/api/v1/pool/health`, `/api/v1/pool/stats`;
  lease/rotate/redraw/retunnel operations under `/api/v1/pool/*`
- v2: `GET /api/v2/pool/snapshot`, `/api/v2/pool/leases`,
  `/api/v2/pool/events`; `POST /api/v2/pool/acquire`, `/heartbeat`,
  `/release`, `/mark`, `/rotate`

A `wrouter` static lane is an operator-managed HTTP/SOCKS proxy front that
already exists on loopback or another network. The static driver probes each
lane through that front (Cloudflare trace over the HTTP proxy or a SOCKS5
CONNECT) and only marks it `up` after a valid trace response. A lane whose
front is missing or unreachable stays down.

`arouter` can attach to the pool with `pool_url`, `pool_token`, and
`pool_api: v1` or `v2` in its configuration. Providers with
`transport: gate` use the shaped gate client and acquire/release a pool lane
per attempt. Gate providers require an **HTTPS** `base_url`; plaintext HTTP is
rejected for gate transport. Providers with `transport: direct` call their
configured endpoint directly and do not lease pool lanes.

Provider credentials, admin tokens, UI tokens, pool tokens, and virtual-key
secrets belong in local configuration/environment files that are not
committed. The tokens in `examples/` are placeholders for loopback tests only.

## HTTP surface summary

`arouter` gateway:

- `GET /healthz`
- `GET /v1/models`
- `POST /v1/chat/completions` (non-streaming JSON and SSE)
- `POST /v1/responses` (Responses API adapter)
- `GET /api/v1/ui/snapshot` and `/api/v1/ui/actions` on the UI/control
  listener

Authentication accepts the configured admin bearer, provider keys where
applicable, and scoped virtual keys for OpenAI-compatible client calls.
Streaming supports tool-call deltas, termination markers, and the
non-streaming reassembly path used by gate transport. See
[`docs/CONTRACTS.md`](docs/CONTRACTS.md),
[`docs/CONTROL.md`](docs/CONTROL.md), and
[`docs/RESPONSES.md`](docs/RESPONSES.md).

## Verification

Local checks used by this workspace and its CI workflow:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace -- --test-threads=1
cargo build --workspace --release
```

After building binaries, the isolated stack smoke test can be run on Unix-like
shells (it starts only its own test processes and refuses live/reserved ports):

```bash
cargo build -p arouter -p wrouter -p panel
bash scripts/ci-smoke.sh target/debug
```

See [`.github/workflows/ci.yml`](.github/workflows/ci.yml) for the Linux and
Windows check matrix, headless panel smoke, and Linux stack smoke.

## Documentation

- [`examples/README.md`](examples/README.md) — example configurations and isolated stands
- [`docs/PORTS.md`](docs/PORTS.md) — test port block and reserved deployment ports
- [`docs/CONTRACTS.md`](docs/CONTRACTS.md) — frozen pool/UI wire contracts
- [`docs/CONTROL.md`](docs/CONTROL.md) — gateway control plane, virtual keys, quotas
- [`docs/SECURITY.md`](docs/SECURITY.md) — trust boundaries, auth, caps, redaction
- [`docs/RESPONSES.md`](docs/RESPONSES.md) — OpenAI Responses adapter
- [`docs/RELEASING.md`](docs/RELEASING.md) — release checklist
- [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) — third-party components

## License

MIT. See [`LICENSE`](LICENSE). Third-party notices are in
[`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md).
