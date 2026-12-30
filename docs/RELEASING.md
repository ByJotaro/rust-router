# Releasing

Checklist for a public `rust-router` release snapshot:

1. **Format and lint**
   ```bash
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets -- -D warnings
   ```
2. **Tests**
   ```bash
   cargo test --workspace -- --test-threads=1
   ```
3. **Release build**
   ```bash
   cargo build --workspace --release
   ```
4. **Isolated stand smoke** (Unix-like shell with `curl`; test ports only)
   ```bash
   cargo build -p arouter -p wrouter -p panel
   bash scripts/ci-smoke.sh target/debug
   ```
   For a manual check, see `examples/README.md`. Never point release checks at
   production or reserved deployment ports.
5. **Tree hygiene**
   - Include source, build files, tests, packaging, public docs, and examples.
   - Exclude local run directories, build outputs, local configuration,
     credential files, logs, live state databases, and machine-specific paths.
   - Scan the candidate tree for personal absolute paths, private keys, bearer
     tokens, provider keys, proxy subscriptions, and live configuration data.
   - Confirm every relative link in the README points to a file in the tree.
   - Confirm `LICENSE` and `THIRD_PARTY_NOTICES.md` are present.
6. **Publish and verify**
   - Push the clean snapshot commit.
   - Verify the remote commit, tree listing, and public URL.
   - Do not post release announcements until the remote commit and tree checks
     have passed.
