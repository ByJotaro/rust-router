# Third-party notices

This repository includes or depends on the following third-party components.
Their own license files remain authoritative.

## BoringSSL

`third_party/boringssl/` contains a vendored BoringSSL source tree used for
cryptographic functionality and interop tooling. Its license and copyright
notices are in `third_party/boringssl/LICENSE` and the headers of that tree.

## Bundled fonts

The panel UI bundles fonts under `crates/ui/assets/fonts/`:

- **Inter Tight** — SIL Open Font License 1.1; see `OFL-InterTight.txt`.
- **JetBrains Mono** — SIL Open Font License 1.1; see `OFL-JetBrainsMono.txt`.

## Rust crates

The workspace dependencies are pinned in `Cargo.lock`. Each crate is
distributed under the license declared by its upstream package; consult the
crate metadata (`cargo metadata`) and the upstream repositories for the exact
license texts.

## Other references

Other names, protocols, and APIs mentioned in documentation (for example
OpenAI-compatible HTTP APIs, WARP/Cloudflare, and third-party providers) are
the property of their respective owners. Test placeholder tokens and example
addresses in this repository are not credentials.
