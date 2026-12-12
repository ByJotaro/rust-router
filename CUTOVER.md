# Cutover restore notes

Measured on 2026-12-12. The current live stack, not `port/UPSTREAM.lock`, is the
behavioural oracle for the Rust port. Do not stop or rebind live ports while
collecting these facts.

## Upstream / rotation state

- Current live Go rotation: about **5,000,000,000 tokens/day**, user-confirmed in
  another session. The Rust cutover must match this current rotation, not the
  historical lock snapshot.
- Live Go binary: `C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe`,
  md5 `ab75b80e12ed5fb051f5084633d3906c` (measured).
- `port/UPSTREAM.lock` was repinned at 2026-12-12T01:56:33Z to commit
  `ee51a1d63b05a540c532a48a6b0adc2d2cf50ce1`, live binary md5
  `ab75b80e12ed5fb051f5084633d3906c` and dirty-diff sha256
  `dda163e21f3f1e2681df5fa667d41b4b13bfbc0e355de39c15fe8d50fa4e00cd`.
  The previous lock is preserved as `port/UPSTREAM.lock.historical-88ad`
  (md5 `88ad883376d8d1aa7ea942879228f20f`); reports stamped with 88ad are
  historical.
- `D:/src/ai-router` measured HEAD: `ee51a1d63b05a540c532a48a6b0adc2d2cf50ce1`
  (the parent report said `20e9055`; record the measured value unless a newer
  source checkout is confirmed). Working tree is dirty: 8 files, 719
  insertions and 295 deletions, including
  `internal/route/transport_cli.go`, `internal/route/transport_cli_hedge.go`
  and `internal/route/route.go`.

## Encryption / cutover preflight

- Live config has 79 providers and 270 `enc:v1` keys.
- The current User `STORAGE_ENCRYPTION_KEY` decrypts **0 of 270** values.
- 40 providers lose at least one key. Only one provider with a non-empty
  `models` list is affected: `gitlawb` (`mimo-v2.5-pro`) loses 2 encrypted keys
  but retains 1 plaintext key, so it does not depend on an undecryptable key.
- 38 providers with `models: []` lose all encrypted keys and have no
  credentials left after the drops. They are reported but are not a hard
  cutover blocker under the current contract.
- `scripts/start-rust-stack.ps1 -PreflightOnly` is read-only and reports
  configs, binaries, tokens, WARP accounts, live process identity, ports, guard
  tasks, HKCU Run values and the exact decryption loss. The normal start path
  hard-fails only when a provider with a non-empty models list is left with
  zero usable keys; it warns otherwise.
- The live `127.0.0.1:9001` listener flaps while `ai-router.exe` (PID 30888)
  persists; the preflight treats an installed live process or active
  guard/autostart as busy even when no listener row is visible. A normal start
  without `-StopLegacy` refuses with
  `live Go stack process(es) running (ai-router=30888; warp-router=4740; pool workers=20); rerun with -StopLegacy -TakeOver`,
  so a listener gap cannot grab `:9001`.
- Read-only proof: the preflight's only arouter child is `--dump-config`; it
  spawns no daemon, and the refusal test left test ports 19051/19052 closed and
  live PID 30888 running. A controlled netstat-filter simulation (not a live
  change) verified `9001=live-process(ai-router:30888)` when the listener row
  is absent.
- Evidence: `port/reports/CUTOVER-PREFLIGHT.json`.
