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

## Decision — measured 2026-12-11

**Adopt `shaped-rustls 0.23.4600` + `aws-lc-rs`.** Do not use the `ring`
backend for this profile: it cannot generate the required X25519MLKEM768 key
share (`ClientHello key share group is not supported by this config`). Ring can
only inject a placeholder share for a structural diff.

Measured evidence:
- The Go `cliHelloSpec()` oracle captured 1502 bytes.
- `shaped-rustls` capture matched it with **0 differing unmasked bytes**: same
  record length 1497, cipher list, 13-extension order, groups, sigalgs, ALPN,
  key-share groups, and bodies; only random/session-id/keyshare payloads vary.
- A real TLS 1.3 handshake through two independent live WARP lanes succeeded
  (AES_128_GCM, ALPN http/1.1) and reached Cloudflare's quota accounting.
- Earlier live POSTs on an exhausted prefix returned `429
  FreeUsageLimitError` with `Retry-After` summing exactly to UTC midnight — a
  per-lane/`/64` day budget, not a TLS refusal. A later stand run recorded
  8/8 gate-probe 200s and 20/20 arouter 200s (`docs/WARP_STAND.md`), which is
  the positive control; that run is a dev-machine observation and its raw
  probe output was not retained in the repository.

BoringSSL remains only a byte oracle/fallback. Fall back only if a measured
failure appears under load; do not add FFI pre-emptively.

## Sources

- https://docs.rs/crate/shaped-rustls/latest
- https://docs.rs/shaped-rustls/latest/rustls/client/struct.ClientHelloPlan.html
- https://github.com/aimalygin/shaped-rustls
- https://github.com/apify/impit
- https://raw.githubusercontent.com/apify/impit/master/Cargo.toml
- https://github.com/0x676e67/wreq
- https://docs.rs/craftls/latest/rustls/craft/struct.Fingerprint.html
- https://github.com/rustls/rustls/issues/1932
