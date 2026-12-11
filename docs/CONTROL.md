# CONTROL - gateway control plane (`rr-control`)

Status: **implemented v1**, 2026-12-11. Crate: `crates/control` (`rr-control`).
Owner surface: virtual keys, quotas, idempotency, provider breakers and model
lockouts. `rr-store`/`bins/arouter` wire this crate; they do not reimplement
the rules.

Normative source read for parity: `D:/src/ai-router/internal/{keys,breaker,
lockout,store,gateway}` at the snapshot named in `docs/MAP_AI.md`. The Rust
crate changes only where the Go behavior is unsafe or underspecified; the
deliberate differences are listed in 0.1 (and repeated where they matter).

Non-goals: HTTP handlers/SSE, provider transport, reply bodies, the request
journal, the UI, and any SQLite schema owned by `rr-store`. This crate never
opens a socket.

### 0.1 Deliberate parity deltas

- **Keys at rest.** Go kept an encrypted plaintext copy (`value_enc`) for GUI
  display. The Rust control plane stores only the SHA-256 hash; a key can be
  issued once and cannot be revealed, re-read or recovered. GUI reveal must be
  dropped, not emulated.
- **No USD budget or per-model fair-share.** Go's `keys.Key` also had
  `BudgetUSD` and split a multi-model allowlist's quota by model. This crate
  implements the agreed budgets only: per-key daily request/token limits,
  global daily request/token limits and in-flight concurrency. Model
  allowlisting remains an auth decision, not a quota split.
- **Tenant-scoped idempotency.** Go keyed idempotency by request id/body hash
  alone. The Rust identity adds the authenticated scope (virtual key id or
  `"admin"`), so one tenant cannot replay another tenant's response.
- **Persistence ownership.** `rr-store` owns SQLite schema/migrations and its
  file; this crate only defines the trait and the in-memory reference
  implementation. See section 7.

---

## 0. Module map

| Module | Purpose |
|---|---|
| `key` | Virtual-key lifecycle, hash/verify, scopes, model allowlists, expiry/disable. |
| `quota` | UTC-day request/token budgets, global limits, concurrency, reserve/commit/release. |
| `idempotency` | `(scope, idempotency key, request hash)` replay, conflict, TTL. |
| `breaker` | Per-provider closed/open/half-open circuit, failure and recovery transitions. |
| `lockout` | Per-model sliding-failure lock with one probe per interval. |
| `store` | `ControlStore` trait + `MemoryControlStore` executable reference. |
| `clock` | `Clock`, `SystemClock`, `ManualClock`, UTC-day helpers. |
| `error` | `ControlError` union and HTTP-status mapping. |

Dependency direction: `key`/`quota`/`idempotency`/`breaker`/`lockout` depend on
`store`; `store` never depends on the services. `rr-store` implements the
trait; this crate has no SQLite code, schema or migrations. `gateway` is not
imported here.

---

## 1. Gateway wiring order

The gateway owns the only copy of this sequence; every branch must settle the
grant it holds.

1. **Authenticate.** Admin token is exempt from key checks (Go parity). For a
   virtual bearer:
   ```rust
   let key = keys.verify(&bearer, Scope::Chat, Some(&requested_model))?;
   ```
   `verify` hashes the presented secret, looks up the hash, and checks
   `disabled`, expiry, the endpoint scope and the model allowlist in that
   order. It never compares plaintext secrets from storage.
2. **Idempotency lookup** (non-stream, when `idempotency.enabled`):
   ```rust
   let idem = Idempotency::new(store.clone(), clock.clone(), ttl);
   match idem.lookup(key.id.as_str(), &idem_key, &request_hash)? {
       IdempotencyLookup::Replay(rec) => return replay(rec), // status + headers + body
       IdempotencyLookup::Conflict { .. } => return 409 conflict,
       IdempotencyLookup::Miss => {}
   }
   ```
   `idem_key` is `X-Request-ID` or `body:<sha256(body)>`;
   `request_hash = hash_request(raw_body_bytes)`.
3. **Quota reserve** (after auth and after replay, so replays cost nothing):
   ```rust
   let grant = quota.reserve(&key, estimated_prompt_plus_completion_tokens)?;
   ```
   This is one atomic store operation. A `ControlError::Quota` is a client
   refusal; any other error is a server error, not a quota error.
4. **Provider breaker.** For the selected provider:
   ```rust
   let decision = breaker.check(clock.now_ms());
   // Allowed / Probe -> attempt; Denied { until_ms } -> try another provider
   // or answer 503/429 with Retry-After derived from until_ms.
   ```
   The `Probe` permit is single-flight. The gateway must call
   `record_success` / `record_failure` on the same `Breaker` and persist
   `breaker.snapshot()` after a transition (`store.breaker_save`).
5. **Model lockout.** Before attempting a model:
   ```rust
   let check = lockout.check(&model, clock.now_ms());
   // Denied { retry_after_ms, .. } -> skip this model;
   // Probe -> exactly one attempt; Allowed -> attempt.
   ```
   On upstream failure call `lockout.record_failure(model, error, now)`;
   on success call `lockout.record_success(model, now)`. `record_failure`
   returns `Some(transition)` when it locks or extends; persist with
   `lockout.persist(&store, model, now)` after a transition and on startup
   restore with `lockout.load(&store)`.
6. **Run the request.**
7. **Settle quota on every path.**
   - Completed response with usage: `quota.commit(&grant, actual_tokens)`.
   - Failure before any upstream completion / client cancellation:
     `quota.release(&grant)` (the daily request stays counted, tokens are
     returned).
   - Long stream: `quota.renew(&grant)` before the configured reservation TTL
     elapses.
8. **Store the idempotent response** only after a completed non-stream
   response: `idem.store(scope, idem_key, request_hash, status,
   content_type, body)`. The gateway adds `X-AiRouter-Idempotent: replay`
   when it serves a stored response; that header is a gateway concern.
9. **Record usage.** `RecordUsageByKey` parity is journal work in `rr-store`,
   not this crate. The key/quota decisions above already enforce budgets.

Dropping a `QuotaGrant` without commit/release leaks its token reservation
until the reservation TTL expires; that is the crash-safe behavior. Do not
clone/reuse a grant: `quota_commit` is exactly-once and the second attempt
returns an error.

---

## 2. Virtual keys

### 2.1 Formats

- Public id: `vk_` + 16 random hex chars.
- Secret: `sk-rr-` + 64 hex chars (32 bytes from the OS RNG).
- At rest: only `KeyRecord::key_hash = sha256(secret)` (lowercase hex) and the
  public fields. There is no `value`, `value_enc`, or reversible copy in this
  crate. `KeyRecord` and its `Debug` output never contain a secret.
- `IssuedKey` carries the one-time plaintext only in memory; its `Debug` is
  masked. Give the secret to the client and drop it. If it is lost, delete and
  reissue; it cannot be recovered.
- `KeyService::register(secret, spec)` is the migration path for an existing
  plaintext secret (Go state import): it hashes the supplied value and stores
  the same `KeyRecord` shape, never the value.

### 2.2 Record and checks

`KeyRecord` fields: `id`, `name`, `key_hash`, `scopes`, `models`, `disabled`,
`expires_at` (Unix seconds; `None` = never), `created_at`, `quota`,
`no_log`.

`KeyService::verify(secret, scope, model)` order and errors (`KeyAuthError`):

| Condition | Error | HTTP |
|---|---|---|
| empty bearer | `Missing` | 401 |
| hash not found | `Unknown` | 401 |
| `disabled` | `Disabled` | 401 |
| expired at `clock.now_ms()` | `Expired` | 401 |
| scope absent | `Scope { required }` | 403 |
| model not in non-empty allowlist | `Model { model }` | 403 |
| store failure | `Control(ControlError)` | 500 |

Empty `models` means all models. `scopes` is a `BTreeSet<Scope>` with four
variants: `Scope::Chat`, `Scope::Responses`, `Scope::Models`, `Scope::Admin`.
`data_plane_scopes()` is `{chat, responses, models}`; an empty scope set also
grants those three for migrated Go keys. Admin is never implied. An admin key
is minted only by an admin/control path.

Admin token comparison is the gateway's job (constant-time compare, no virtual
key record).

### 2.3 Lifecycle API

```rust
let keys = KeyService::new(store.clone(), clock.clone());
let issued: IssuedKey = keys.issue(NewKey { name, models, quota, ..Default::default() })?;
let hash = hash_secret(&secret);           // sha256 hex
let ok = verify_secret(&secret, &hash);   // constant-time compare
let record = keys.verify(&secret, Scope::Chat, Some("deepseek-chat"))?;
keys.set_disabled(&id, true)?;
keys.delete(&id)?;                         // true when removed
keys.list()?;                              // hashes, never secrets
```

`NewKey::named(label)` creates a data-plane key with unlimited budgets. An
explicit `NewKey.id` is accepted for migration and is not re-randomized.

---

## 3. Quotas

### 3.1 Counters

A daily budget is keyed by the **UTC civil day** (`YYYY-MM-DD`,
`utc_day_from_ms`). A request is charged to the day it reserved in; a stream
crossing midnight settles against the same day. Limits are
`Option<u64>`/`Option<u32>`:

| Limit | Meaning |
|---|---|
| `requests_per_day` | Admitted requests for the key (or all keys, global). Replays do not reserve. |
| `tokens_per_day` | Prompt+completion tokens; `used + reserved + request` must fit. |
| `max_concurrency` | In-flight grants for the key (or all keys). |

`None` = unlimited; `Some(0)` = block everything. `QuotaConfig.global` holds
the daemon-wide limits. `QuotaConfig.reservation_ttl` defaults to 3600 s
(longer than the gateway's 30 min absolute request watchdog); the gateway
should `renew` before it expires.

### 3.2 Protocol

```rust
let grant = quota.reserve(&key, estimate)?; // atomic check+reserve, day = now
// ... upstream ...
let snap = quota.commit(&grant, actual_tokens)?;
// or, when no token usage was produced:
quota.release(&grant)?;
quota.renew(&grant)?;                       // long stream
quota.snapshot(&key)?;                      // today's key + global counters
quota.prune_expired()?;                     // crash cleanup (stores also prune lazily)
```

Rules:

- `reserve` is one atomic store call. Concurrent requests for the last unit:
  exactly one succeeds; the others receive `ControlError::Quota`.
- Commit removes the reservation and replaces `tokens_reserved` with
  `tokens_used += actual_tokens` in the same transaction; a second commit of
  the same grant returns `NotFound` (or `Conflict` for a mutated grant).
- Release removes the reservation and the token hold but **keeps the request
  counted** (matching the gateway: an accepted request consumed a request
  slot even if it failed). There is deliberately no request refund.
- Expired reservations are reclaimed by the next `reserve`/`prune`: their
  request count stays, token holds and in-flight counts are returned.
- A global refusal sets `scope = Global`; a key refusal sets `scope = Key`.
  Both carry the key id that was being admitted.

### 3.3 Refusal shape

`ControlError::Quota(QuotaExceeded)` is the stable client-facing record:

```text
scope:       key | global
limit:       requests | tokens | concurrency
key:         vk_... (when a virtual key is involved)
day:         YYYY-MM-DD
limit_value: configured limit
used:        already counted (for tokens: used + reserved)
requested:   amount this request tried to add
resets_at_ms: next UTC midnight (daily) or now+1000 ms (concurrency)
```

Gateway mapping:

| Method | Value |
|---|---|
| status | `429` |
| `error.type` | `rate_limit_error` |
| `error.code` | `rate_limit` |
| `Retry-After` | `QuotaExceeded::retry_after_secs(now)` (ceil seconds) |
| body | `QuotaExceeded::as_openai_error()` |

`ControlError::http_status()` also maps `NotFound` -> 404 and `Conflict` -> 409;
`Backend` -> 500. A store error must never be turned into a 429.

---

## 4. Idempotency

Identity is `(scope, idempotency key, request hash)`:

- `scope` is the authenticated virtual key id (or `"admin"`); it prevents one
  tenant replaying another tenant's response.
- `key` is `X-Request-ID` when present, else `body:<sha256(raw body)>`.
- `request_hash = hash_request(raw_body_bytes)` (lowercase sha256 hex).
- Keys are 1..=200 printable ASCII; hashes must be non-empty.

`Idempotency::store` stores a completed response only:

```rust
let lookup = idem.lookup(scope, idem_key, &request_hash)?;
match lookup {
    IdempotencyLookup::Replay(rec) => {
        // rec.status, rec.content_type, rec.body, rec.created_ms
    }
    IdempotencyLookup::Conflict { stored_hash } => { /* 409, do not execute */ }
    IdempotencyLookup::Miss => { /* execute */ }
}
```

- `Replay` only when the record is live (`expires_ms > now`) and the hash
  matches. The stored status/body are replayed verbatim; no upstream call.
- `Conflict` when the record is live and the hash differs. `idem.store`
  itself also returns `IdempotencyError::Conflict` on that race, so the
  gateway can handle both paths identically.
- `Miss` for no record or an expired record. Storing again with the same hash
  refreshes the record (same TTL rule); a live different hash is never
  overwritten.
- TTL is `IdempotencyConfig.ttl_seconds` (Go default 5 s when enabled; the
  service clamps zero to 1 ms). `Idempotency::prune` removes expired rows;
  lookup already treats them as a miss.
- Only completed non-stream responses are stored. Do not store stream bodies,
  partial responses, or responses whose status is not final.
- `scope`/`key` validation happens before storage; invalid inputs are
  `IdempotencyError::InvalidKey` / `InvalidRequestHash`, not a conflict.

The gateway sets `X-AiRouter-Idempotent: replay` on a replay (Go parity); this
crate does not write headers.

---

## 5. Provider breaker

Per-provider state machine, one instance per provider:

```text
closed --(consecutive_failures >= max_failures)--> open (opened_until = now + recovery)
open --(now > opened_until)--> half_open (single probe)
half_open --(probe success; after half_open_successes successes)--> closed
half_open --(probe failure)--> open (new cooldown)
open --(record_success, in-flight request from before opening)--> closed (parity rule)
```

API:

```rust
let breaker = Breaker::new(provider, BreakerConfig {
    max_failures: 5,                 // < 0 disables the breaker
    recovery: Duration::from_secs(30),
    half_open_successes: 2,
});
let decision = breaker.check(now_ms);
// decision.permit: Allowed | Probe | Denied { until_ms }
// decision.transition: Option<BreakerTransition>
breaker.record_failure(now_ms, error); // Some(transition) on open/extend
breaker.record_success(now_ms);        // Some(transition) on close
breaker.reset(now_ms, BreakerReason::ManualReset); // administrative close
breaker.snapshot();                       // persistable row
Breaker::restore(snapshot, config);       // startup restore
```

Explicit reason codes (`BreakerReason::as_str`): `consecutive_failures`,
`recovery_elapsed`, `half_open_success`, `half_open_failure`,
`success_while_open`, `manual_reset`.
States serialize as `closed` / `open` / `half_open`. A zero
`max_failures`/`recovery`/`half_open_successes` is normalized to the Go
defaults (5, 30 s, 2); only `max_failures < 0` disables the circuit.

Persistence: `store.breaker_save(&snapshot)` after every transition and on
shutdown; `store.breaker_load(provider)` at startup, then
`Breaker::restore`. A restart inside the cooldown must deny, not reset the
circuit. The single-flight `half_open_probe` flag is intentionally transient;
after a restart a half-open breaker admits one fresh probe.

Semantics that matter:

- `Probe` is a permit; the caller must make exactly one attempt and report its
  outcome. A `Probe` denial (`until_ms = now`) means another probe is in
  flight; do not emit `Retry-After` for it.
- `record_success` while `open` closes immediately (Go parity), not after the
  cooldown.
- `max_failures < 0` disables the breaker: every check is `Allowed`, failure
  recording is a no-op, and restore remains faithful to the snapshot.

---

## 6. Model lockout

Per-model sliding-window lock (Go `internal/lockout` parity):

```rust
let lockout = ModelLockout::new(LockoutConfig {
    max_failures: 10,                 // < 0 disables
    window: Duration::from_secs(300),
    lockout: Duration::from_secs(900),
    probe_interval: Duration::from_secs(5),
});
let check = lockout.check(model, now_ms);
// Allowed | Probe { until_ms } | Denied { until_ms, retry_after_ms }
lockout.record_failure(model, error, now_ms); // Some(transition) when locked/extended
lockout.record_success(model, now_ms);        // clears failures and lock
lockout.snapshot(now_ms);                     // Vec<LockoutSnapshot>
lockout.persist(&store, model, now_ms)?;      // save/delete row
lockout.load(&store)?;                        // startup restore
lockout.export_state(model, now_ms);          // exact persistable state
lockout.reset_all();                          // pool rebuild / manual clear
```

Events (`LockoutEvent::as_str`): `locked`, `extended`, `probe_granted`,
`unlocked_expired`, `unlocked_success`. A lock admits one probe per
`probe_interval`; a failed probe is a new failure and extends the lock; a
success clears the model. Zero durations or `max_failures == 0` are
normalized to the Go defaults (10 failures / 300 s window / 900 s lock /
5 s probe); only `max_failures < 0` disables the tracker.

Persistence: the row is saved after a lock/extension and after success (which
deletes it). Restoring a lock keeps the remaining cooldown and the failure
window, so a restart does not silently unlock a model.

---

## 7. `ControlStore` and persistence

The trait is in `crates/control/src/store.rs`; `MemoryControlStore` is the
executable specification. `rr-store` implements the same trait on SQLite and
owns the schema, migrations, file permissions and connection settings.

### 7.1 Trait groups

| Group | Methods |
|---|---|
| Keys | `key_put`, `key_get`, `key_get_by_hash`, `key_list`, `key_delete` |
| Quota | `quota_reserve`, `quota_commit`, `quota_release`, `quota_renew`, `quota_snapshot`, `quota_prune` |
| Idempotency | `idem_get`, `idem_put`, `idem_prune` |
| Breaker | `breaker_save`, `breaker_load` |
| Lockout | `lockout_save`, `lockout_load`, `lockout_list`, `lockout_delete`, `lockout_clear` |

Contract:

- `quota_reserve` is atomic check+reserve and returns a unique `QuotaGrant`;
  concurrent calls across processes/instances cannot overspend.
- `quota_commit` is exactly-once: reservation removed + counters settled in
  one transaction; a reused grant is `NotFound`/`Conflict`.
- `idem_put` is atomic: expired row -> replace; live same hash -> refresh;
  live different hash -> `Conflict`, never overwrite.
- `key_put` rejects sharing one key hash between two ids (`Conflict`).
- `breaker_save`/`lockout_save` preserve transition state for restart; a
  lockout save must write the lock row and its failure window atomically.

### 7.2 Obligations for the `rr-store` implementation

The SQLite schema and migrations are `rr-store`'s decision; the control plane
only requires the following observable behavior. No table or column names are
prescribed here.

- **Atomic reserve.** One transaction must read the per-key and global
  counters, evaluate both limit sets, increment requests/token holds/inflight
  and insert the reservation. A check in one transaction followed by a write
  in another is a bug: two requests can both pass the last unit.
- **Exactly-once settle.** Commit must delete the reservation row and settle
  `tokens_reserved -> tokens_used`/`inflight` in the same transaction, and
  must fail if the reservation is absent. Release returns token holds but
  leaves the request count; renew only extends expiry.
- **Idempotent insert.** The uniqueness key is `(scope, idempotency key)`.
  Insert-or-replace must be one transaction that rejects a live different
  request hash. Expired rows may be replaced.
- **Key uniqueness.** The key hash is unique; a `key_put` collision with a
  different id is `ControlError::Conflict`. No column or value may contain the
  plaintext secret (the gateway must not pass it to the store at all).
- **Restart state.** Breaker and lockout rows are read at startup and written
  after transitions. Restoring a breaker inside its cooldown must still deny;
  restoring a model lock must keep its remaining cooldown and failure window.
- **Consistency.** `quota_snapshot` should read the key and global counters
  from one snapshot/transaction so the payload is coherent. `idem_get` and
  key reads never need a write transaction.
- **Failure mapping.** Storage failures surface as `ControlError::Backend`;
  never translate them into `Quota`, `Conflict` or a key-auth verdict.

A SQLite implementation should use WAL, a busy timeout and immediate write
transactions (the Go store uses WAL, `busy_timeout=5000`, one connection and
`synchronous=NORMAL`), but those are `rr-store` startup concerns. This crate
does not open a database.

### 7.3 Startup / housekeeping

1. Open the `rr-store` control store (or an in-memory store for tests/mock).
2. Seed/import keys through `KeyService::register` (hash only) or `key_put`.
3. `breaker_load` each provider and `Breaker::restore`.
4. `ModelLockout::load(&store)`.
5. Schedule `idem.prune()` and `quota.prune_expired()` on the normal
   maintenance tick; both are also pruned lazily by their hot paths.
6. On shutdown, save any transition not already saved. Counters need no
   flush: each reserve/commit/release is its own atomic store call.

---

## 8. Error mapping summary

| Source | Gateway behavior |
|---|---|
| `KeyAuthError::Missing/Unknown/Disabled/Expired` | 401 `invalid_request_error` / `unauthorized`; message from the error. |
| `KeyAuthError::Scope/Model` | 403 `invalid_request_error`; message names the missing scope/model. |
| `KeyAuthError::Control` | 500, never a key verdict. |
| `ControlError::Quota` | 429 with the shape in 3.3. |
| `ControlError::Conflict` | 409 (idempotency/key conflict). |
| `ControlError::NotFound` | 404 (stale grant/key lookup). |
| `ControlError::Backend` | 500; log, do not expose the store text. |
| `IdempotencyError::InvalidKey/InvalidRequestHash` | 400. |
| `IdempotencyError::Conflict` | 409. |
| `BreakerPermit::Denied` | Try another provider; if none, 503/429 with `Retry-After` from `until_ms`. |
| `LockoutDecision::Denied` | Skip the model; `retry_after_ms` is the lock remainder. |

The gateway must not map `Backend` or a key store failure to 429: only
`ControlError::Quota` is a budget refusal.

---

## 9. Tests and acceptance

Command (isolated target directory):

```powershell
$env:RUSTUP_HOME='D:/Rust/rustup'; $env:CARGO_HOME='D:/Rust/cargo';
$env:CARGO_TARGET_DIR='D:/rr-target-control';
/d/Rust/cargo/bin/cargo.exe test -p rr-control
```

Coverage that must stay green:

- key generation/hash/verify, hash-only records, scope/model/expiry/disable;
- quota daily reset at UTC midnight, token settle, concurrency, concurrent
  reserve exactly-once;
- idempotent replay, conflict, TTL expiry;
- breaker open/half-open/close and restore inside cooldown;
- lockout lock/probe/unlock and persisted restart.

`src/lib.rs` test module `gateway_flow` is the end-to-end control-plane
walkthrough for the gateway: auth -> quota reserve -> idempotent replay /
conflict -> commit. Breaker and lockout have dedicated transition and
restart tests in their modules. It uses only the public API.
