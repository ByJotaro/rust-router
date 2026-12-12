# POOL-V2 judge report

Status: **PASS 44/44** — the Rust v2 HTTP surface matches the current Go
warp-router handler. No live port was touched.

## Run and isolation

- Judge: `scripts/port-judge-pool-v2.py`
- Rust wrouter: `127.0.0.1:19021` (`D:/OMP_TMP/rr-target-main/debug/wrouter.exe`,
  md5 `cdefeb8a3b9b47434792e321f6c42bdc`)
- Mock pool upstream: `127.0.0.1:19023` (`mockup.exe`, driver `mock`, pool size 4)
- Reserved Go comparison port `19022`: checked free, not started (the Go oracle
  runs its own handler/lease tests in-process)
- Isolated config/data, `LOCALAPPDATA`/`TEMP`/`TMP` in the judge scratch, proxy
  listeners disabled
- Live 8787/9001: read-only owning-PID snapshot before/after; ai-router 9001
  owner PID 30888 present and unchanged.

## Coverage

snapshot (v1 status + Rust v2 alias), auth 401, unknown-field 400, country 409,
acquire 200 with `lz_` leases and distinct backends, TTL/affinity/owner, negative
n/ttl clamps, ttl/n upper clamps, heartbeat known/unknown/default ttl, leases
table, idempotent release, rotate envelope (`rotated:true`, numeric
`respawned`, advanced epoch, `keep_leases` echo), events envelope and sampler
rows/pool.rotated, disabled-pool 409 on every v2 route, re-enable, busy 409
(unit), empty-batch 409 `NO_HEALTHY_BACKEND` and client never fabricates a lane
(unit), Go v2 handler/lease oracle tests, live owner snapshot.

## Rotate shape fix

`crates/pool/src/api.rs` v2 rotate now returns `"rotated": true` and the count
in `respawned` (Go shape). Test
`v2_rotate_reports_the_go_boolean_shape` asserts the boolean, and
`v2_snapshot_leases_and_rotate` was updated to the same shape. The v1/UI rotate
counts are unchanged.

## Raw evidence

- `port/reports/POOL-V2.json` — 44/44 PASS (final run)
- `port/reports/PORT-GATE-20261212-062512-full.log` — full port-gate exit 0; POOL-V2 PASS 44/44
- `D:/OMP_TMP/pool-v2-judge-2t6q43ps/logs/` — mockup, wrouter, unit and Go logs
- `port/reports/MUT-POOL-V2.json` + `MUT-POOL-V2-country-guard-off.log` —
  mutation: disabling the country guard makes the judge exit 1
- `port/judge/cases/pool/pool-v2.toml`, `port/contracts/POOL-V2.json`
