# rust-router

Rust port of the ai-router gateway and the warp-router egress pool, plus one
egui control panel. One process per daemon, no WebView, Windows + Linux.

## Build

Windows (PowerShell):
```powershell
.\scripts\build.ps1
```
Linux:
```bash
./scripts/build.sh
```

Toolchain: Rust 1.85+ with the GNU x86_64 Windows toolchain on Windows.
All build inputs are in this repository; run data goes to `.run/`.

## Test ports

See `docs/PORTS.md`. The live stack (9001, 8787, 875x, 825x, 17890, 1080,
8118) is never touched by tests.

## Layout

- `crates/net` — proxy CONNECT + raw HTTP/1.1 framing
- `crates/gate` — TLS/ClientHello, body canonicalization, session/error classes
- `crates/pool` — lanes, leases, rotation, redraw
- `crates/gateway` — OpenAI API, SSE, tool-call relay, ledger
- `crates/store` — config, SQLite, retention, importer
- `crates/ui` — egui panel
- `bins/arouter`, `bins/wrouter`, `bins/panel`, `bins/mockup`
