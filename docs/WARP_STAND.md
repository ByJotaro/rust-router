# One-process WARP stand

Status: implemented and live-verified on 2026-12-11.

The stand is two Rust processes:

```text
OpenAI client / OMP
        |
        v
arouter :18901  (OpenAI API, gate transport, SSE, ledger)
        |
        |  pool acquire / release / redraw
        v
wrouter :18887  (control API, lane manager)
        |
        v
8 WARP lanes in ONE process
  127.0.0.1:28010.. + SOCKS5
  127.0.0.1:28070.. + HTTP CONNECT / absolute-form
        |
        v
Cloudflare WARP -> opencode.ai
```

There is no per-lane child process, no TUN, and no administrator requirement.
`rr-warp` owns one boringtun tunnel and one smoltcp stack per lane; `rr-pool`
owns lane state and rotation; `arouter` owns the provider/gate path.

## Start

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File `
  D:/С_PROJECTS/rust-router/scripts/stand-warp.ps1
```

Defaults:

- accounts: `%LOCALAPPDATA%\warp-router\data\accounts`
- 8 lanes, SOCKS `28010+`, HTTP `28070+`
- wrouter `127.0.0.1:18887`, arouter `127.0.0.1:18901`
- arouter UI API `127.0.0.1:18902`
- test tokens: pool `test-token`, admin `test-admin-token`, UI `test-ui-token`
- runtime data and logs: `.run/warp-stand/` in the repository

Use `-Size`, `-BaseSocks`, `-BaseHttp`, `-WrouterPort`, `-ArouterPort`,
`-UiPort`, `-AccountsDir` to change them. `-NoBuild` reuses the existing
`target/debug` binaries; without it the script builds both crates. Stop only
what this script started:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File `
  D:/С_PROJECTS/rust-router/scripts/stand-warp.ps1 -Stop
```

The launcher writes UTF-8 without BOM. `serde_yaml` rejects a BOM with
"deserializing from YAML containing more than one document"; the first launcher
version hit exactly that and was corrected.

## Verified result

All numbers below were measured on this machine with the WARP account directory
from the existing stand, at `2026-12-11 02:50–03:15` local time. They are
developer observations; the raw probe logs were not retained in the repo.

| Check | Result |
|---|---|
| WARP lanes in one process | 8/8 up |
| Distinct egress `/64` over 8 lanes | 5–7 (WARP allocation varies run to run) |
| Colo / country | `KIV` / `MD` for the sampled lane |
| `gate-probe` on 8 lanes | 8/8 HTTP 200 |
| `arouter` small streaming requests | 20/20 200 |
| OMP-like 32 KB body (`stream:true`) | 5/5 200 |
| Non-stream OpenAI request | 200 `application/json` (reassembled from SSE) |
| Tool call | 200, split `tool_calls` arguments reassembled |
| WARP process working set, 8 idle lanes | ~21 MiB |
| Redraw of one lane | HTTP address changed (`…48f2:682::a6:f` → `…48f4:682::a6:9`) |

The 8-lane probe used `gate-probe` with the OpenCode 2.5.1 CLI shape and the
canonical `<env>` system prefix. `arouter` uses the same canonical body and
gate headers. The non-stream path is reassembled in the gateway, so an OpenAI
client that sends `stream:false` receives one completion object, not SSE.

## Rotation semantics

The WARP driver redraws a lane after one failed probe
(`redraw_after_failures: 1`) with a 1 s floor. The pool driver remembers the
last account used for each slot and picks a different free account first; if
none is free it falls back to the normal picker. This prevents a redraw from
immediately handing the same identity back.

A redraw is a fresh handshake. It is not a retry of the 429 body: the gateway
releases the lane, obtains another lane from the pool, and sends the same
client request there. Do not add a fixed cooldown or a parked provider; both
only concentrate the next burst.

Measured limits:

- This stand uses direct WARP only. It does not use mihomo, MASQUE, a
  proxy-chain, or account rotation.
- All sampled lanes exited through the local `KIV` colo, so the `/64` diversity
  here is WARP's allocation, not geo-diversity.
- The WARP crate supports registration, same-account retunnel, spare-account
  rotate, SOCKS5 CONNECT, HTTP CONNECT and absolute-form. It does not support
  SOCKS5 UDP ASSOCIATE, TUN, MASQUE, or a separate activation slot.
- Tokens in the launcher are test-only. The UI API and control API bind to
  loopback. Do not expose them on a LAN interface.

## Manual checks

```powershell
$H = @{ Authorization = "Bearer test-token" }
Invoke-RestMethod http://127.0.0.1:18887/healthz
Invoke-RestMethod -Headers $H http://127.0.0.1:18887/api/v1/pool |
  ConvertTo-Json -Depth 6

$body = @{
  model = "opencode/deepseek-v4.1-flash-free"
  messages = @(
    @{ role = "system"; content = "<env>`nWorking directory: /workspace`nWorkspace root folder: /workspace`n</env>`n`nYou are a helpful coding agent." },
    @{ role = "user"; content = "reply with the single word ok" }
  )
  stream = $true
  max_tokens = 32
} | ConvertTo-Json -Depth 6

Invoke-WebRequest -UseBasicParsing http://127.0.0.1:18901/v1/chat/completions `
  -Method Post -Headers @{ Authorization = "Bearer test-admin-token" } `
  -ContentType "application/json" -Body $body
```

The UI is served by arouter at `http://127.0.0.1:18902` with
`ui_token=test-ui-token`. The native `panel` is optional; the daemon's built-in
UI API does not require a second process.
