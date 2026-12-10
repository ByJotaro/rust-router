# TLS engine options for the gate (research, 2026-12-11)

The gate needs a ClientHello that survives the opencode free-tier check, raw
HTTP/1.1 byte control, streaming, and Windows/Linux builds. BoringSSL is the
current exact engine, but it costs a C build and FFI. Options found:

| Option | Engine | ClientHello control | Build | Verdict |
|---|---|---|---|---|
| `shaped-rustls 0.23.4600` | rustls 0.23.46 fork | `ClientHelloPlan`: cipher/extension order, raw/exact extensions, raw key shares, X25519MLKEM768 classical component, GREASE, HRR, capture | Rust + aws-lc-rs or ring | **Primary candidate.** No BoringSSL; designed byte-for-byte for uTLS/browser hellos. Fork; needs direct rustls API (tokio-rustls adapter). |
| `impit` (apify) | reqwest + patched rustls/h2/reqwest | `TlsFingerprint`: ciphers, groups incl. X25519MLKEM768, sigalgs, extension order, ALPN, GREASE | Rust + aws-lc-rs | High-level, active (2026-12); easiest client, but git-pinned forks and browser-oriented; less raw control. |
| `wreq 0.16` | **BoringSSL** | JA3/JA4, custom TLS/HTTP2, header case | Rust + BoringSSL + libclang | Not an engine alternative; simplest API if exact BoringSSL is mandatory. |
| `craftls 0.0.2` | rustls 0.22 fork | Fingerprint builder, predefined browsers | Rust | Old base; no X25519MLKEM768; not recommended. |
| `openssl` / upstream `rustls` | OpenSSL / rustls | Cipher/group/ALPN knobs only; no arbitrary extension order/raw hello | C/Rust | Cannot reproduce the measured hello. |
| hand FFI to `third_party/boringssl` | BoringSSL | Full | C + custom FFI | Reference oracle; fallback only. |

## Decision

Use `shaped-rustls` as the production gate transport. Keep the BoringSSL source
and/or the Go `cliHelloSpec()` as the byte oracle. Acceptance:

1. `ClientHelloPlan::with_capture` produces a hello that matches the captured
   Bun/opencode hello on cipher list, extension list/order, supported groups,
   ALPN, and record framing; random/keyshare bytes may vary.
2. A real minimal request through one test lane returns 200 with the OMP body.
3. If the handshake fails because Cloudflare selects X25519MLKEM768 and the
   chosen provider cannot complete it, fall back to `aws-lc-rs`; if that still
   fails, use `wreq`/BoringSSL.

## Sources

- https://docs.rs/crate/shaped-rustls/latest
- https://docs.rs/shaped-rustls/latest/rustls/client/struct.ClientHelloPlan.html
- https://github.com/aimalygin/shaped-rustls
- https://github.com/apify/impit
- https://raw.githubusercontent.com/apify/impit/master/Cargo.toml
- https://github.com/0x676e67/wreq
- https://docs.rs/craftls/latest/rustls/craft/struct.Fingerprint.html
- https://github.com/rustls/rustls/issues/1932
