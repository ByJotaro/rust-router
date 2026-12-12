# Go → Rust parity matrix

**This file is an inventory, not an acceptance record.** A row saying
"wired" proves only that a route exists. Acceptance is defined by
[`PORTING-RULES.ru.md`](PORTING-RULES.ru.md): G0 audit, G1 differential judge
with a mutation check, G2 executable counterexample. No surface is "done"
until its contract under `port/contracts/` is `contract` with green evidence.

One row per user-visible surface. Keep gaps explicit: a control that has no
wire route is listed as a gap, not as wired.

| Surface | Go reference | Rust implementation | State |
|---|---|---|---|
| wrouter Network tab (control plane) | `internal/gui/app.go`, `internal/service/service.go`, `cmd/warp-router/frontend/src/views/{Home,Servers,Settings,Accounts}.vue` | `crates/ui/src/pool_api.rs`, `crates/ui/src/app.rs` (`Screen::Network`) | live v1 API; see below |

## wrouter Network tab

All HTTP runs on the shared `rr-ui-pool` thread through `PoolSession`; the
render path only drains messages (`app.rs:3370`). The tab renders no demo rows
when a live endpoint is attached and a failed refresh surfaces its error text
with Retry (`app.rs:212`, `app.rs:3464`, `app.rs:7686`).

Wired controls and routes:

| Control | Route | Code |
|---|---|---|
| Status, public IP, mode/TUN, connect step | `GET /api/v1/status` | `app.rs:3653` |
| Connect / disconnect | `POST /api/v1/connect`, `POST /api/v1/disconnect` | `app.rs:4100`, `app.rs:4109`, `pool_api.rs:840`, `pool_api.rs:848` |
| WARP mode proxy/VPN (VPN answers 501 when the build lacks TUN) | `POST /api/v1/mode` | `app.rs:3790`, `pool_api.rs:795` |
| Swap IP | `POST /api/v1/swap-ip` | `app.rs:3804`, `app.rs:3935`, `pool_api.rs:791` |
| Account rotation mode + interval | `PUT /api/v1/accounts/rotate` | `app.rs:3920`, `pool_api.rs:711` |
| Create / activate / delete account | `POST /api/v1/accounts`, `PUT /api/v1/accounts/active`, `DELETE /api/v1/accounts/{id}` | `app.rs:3862`, `pool_api.rs:685` |
| Scan / deep scan endpoints | `POST /api/v1/servers/scan[/deep]` | `app.rs:4052`, `pool_api.rs:725` |
| Select endpoint (per-row and combo) | `PUT /api/v1/server` | `app.rs:4201`, `pool_api.rs:737` |
| Pool enable/size | `POST /api/v1/pool` | `app.rs:4366`, `pool_api.rs:804` |
| Rotate pool | `POST /api/v1/pool/rotate` | `app.rs:4273`, `pool_api.rs:771` |
| Redraw one lane (per-row) | `POST /api/v1/pool/redraw` with `{"id"}` | `app.rs:4463`, `pool_api.rs:765` |
| Redraw every lane (composite, sequential per-lane calls) | `POST /api/v1/pool/redraw` per id | `app.rs:4339`, `pool_api.rs:461` |
| Retunnel (fresh `/64` per worker) | `POST /api/v1/pool/retunnel` | `app.rs:4309`, `pool_api.rs:781` |
| Logs / activity / connections | `GET /api/v1/logs`, `/activity`, `/connections` | `app.rs:4487`, `pool_api.rs:827` |
| Polled state (3 s refresh, age shown) | all GETs above | `app.rs:1772`, `app.rs:3413` |

Known gaps (no wire route; not invented):

- Go `AccountLimit()` (slots left) has no v1 route. The daemon keeps
  `ACCOUNT_LIMIT` internally (`crates/pool/src/api.rs:32`) but `/status` and
  `/accounts` do not expose it, so the panel cannot show slots remaining.
- `GET /api/v1/mode` exists but carries only the active mode; `/status.mode` is
  used instead of a second request.
- Go `PoolStatus()` exposes `unique_egresses`/`anycast_egresses`; the frozen v1
  `/api/v1/pool` body used here carries `enabled`, `state`, `size`, `backends`
  (and lenient `epoch`), so those two counters are not rendered.
- Autostart and "open config dir" are GUI-local Go bindings, not wrouter API
  routes; they live on the Rust Settings screen, not Network.
