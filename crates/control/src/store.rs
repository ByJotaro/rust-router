//! Persistence boundary and the in-memory reference implementation.
//!
//! [`ControlStore`] is the only thing `rr-store` has to implement on SQLite.
//! Every method that can race is a single atomic call by contract; the
//! in-memory implementation is the executable specification and
//! `docs/CONTROL.md` carries the persistence obligations for `rr-store` and
//! the gateway wiring.
//!
//! A store MUST:
//! * persist only `KeyRecord.key_hash`, never a plaintext secret;
//! * treat `quota_reserve` as check-and-increment (one transaction);
//! * treat reservations whose `expires_ms <= now_ms` as expired before
//!   admitting new work;
//! * reject `idem_put` when a live key holds a different request hash;
//! * never return secrets in errors or logs.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use crate::breaker::BreakerSnapshot;
use crate::clock::next_utc_midnight_ms;
use crate::error::{ControlError, ControlResult};
use crate::key::{KeyHash, KeyId, KeyRecord};
use crate::lockout::LockoutState;
use crate::quota::{
    GlobalLimits, QuotaExceeded, QuotaLimit, QuotaLimits, QuotaScope, QuotaSnapshot,
};

/// Atomic request passed to [`ControlStore::quota_reserve`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaReserve {
    /// Key being charged.
    pub key: KeyId,
    /// UTC day (`YYYY-MM-DD`) the request starts in.
    pub day: String,
    /// Reservation creation time, Unix ms.
    pub now_ms: i64,
    /// Requests to count (normally 1).
    pub requests: u64,
    /// Tokens to hold until commit.
    pub tokens: u64,
    /// The key's budgets.
    pub limits: QuotaLimits,
    /// Shared budgets.
    pub global: GlobalLimits,
    /// Crash-cleanup TTL for the reservation.
    pub reservation_ttl_ms: i64,
}

/// Proof of an admitted request. Commit or release it; dropping it leaks the
/// reservation until its TTL expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaGrant {
    /// Store-unique reservation id.
    pub id: String,
    /// Key being charged.
    pub key: KeyId,
    /// UTC day the budget was charged to.
    pub day: String,
    /// Requests charged at reserve time.
    pub requests: u64,
    /// Tokens held until commit.
    pub tokens_reserved: u64,
    /// Reservation creation time, Unix ms.
    pub created_ms: i64,
    /// Lease expiry; a stale lease is reclaimed by the next reserve/prune.
    pub expires_ms: i64,
}

/// Stored idempotent response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredIdempotency {
    /// Tenant/key namespace (`KeyId` or `"admin"`).
    pub scope: String,
    /// Client idempotency key (`X-Request-ID` or a body hash).
    pub key: String,
    /// Hash of the request the response belongs to.
    pub request_hash: String,
    /// HTTP status of the stored response.
    pub status: u16,
    /// Content type of the stored response.
    pub content_type: String,
    /// Raw response body.
    pub body: Vec<u8>,
    /// Storage instant, Unix ms.
    pub created_ms: i64,
    /// Expiry instant, Unix ms.
    pub expires_ms: i64,
}

/// Persistence contract for the whole control plane.
pub trait ControlStore: Send + Sync {
    /// Insert or replace a key record. Must reject a hash already owned by a
    /// different key id with [`ControlError::Conflict`].
    fn key_put(&self, record: KeyRecord) -> ControlResult<()>;
    /// Fetch by id.
    fn key_get(&self, id: &KeyId) -> ControlResult<Option<KeyRecord>>;
    /// Fetch by secret hash (the authentication path).
    fn key_get_by_hash(&self, hash: &KeyHash) -> ControlResult<Option<KeyRecord>>;
    /// List every key (order unspecified).
    fn key_list(&self) -> ControlResult<Vec<KeyRecord>>;
    /// Delete by id. Returns `false` when absent.
    fn key_delete(&self, id: &KeyId) -> ControlResult<bool>;

    /// Atomic check-and-reserve. MUST prune expired reservations first, then
    /// reject if any key or global budget would be exceeded, otherwise charge
    /// the request counter and hold the token reservation.
    fn quota_reserve(&self, request: &QuotaReserve) -> ControlResult<QuotaGrant>;
    /// Settle a reservation: release its token hold, add `actual_tokens` to
    /// usage, drop one in-flight slot. The request count stays charged.
    fn quota_commit(&self, grant: &QuotaGrant, actual_tokens: u64) -> ControlResult<QuotaSnapshot>;
    /// Drop a reservation without token charges (request count stays).
    fn quota_release(&self, grant: &QuotaGrant) -> ControlResult<()>;
    /// Extend a live reservation before its TTL elapses.
    fn quota_renew(&self, grant: &QuotaGrant, now_ms: i64, ttl_ms: i64) -> ControlResult<()>;
    /// Counters for one key on one UTC day, plus that day's global counters.
    fn quota_snapshot(&self, key: &KeyId, day: &str) -> ControlResult<QuotaSnapshot>;
    /// Reclaim expired reservations. Returns how many were dropped.
    fn quota_prune(&self, now_ms: i64) -> ControlResult<usize>;

    /// Fetch an idempotency record, expired or not; the service applies TTL.
    fn idem_get(&self, scope: &str, key: &str) -> ControlResult<Option<StoredIdempotency>>;
    /// Store a completed response. MUST reject with [`ControlError::Conflict`]
    /// when a live record for `(scope, key)` holds another request hash.
    fn idem_put(&self, record: StoredIdempotency) -> ControlResult<()>;
    /// Delete expired idempotency rows. Returns how many were removed.
    fn idem_prune(&self, now_ms: i64) -> ControlResult<usize>;

    /// Persist one provider's breaker state.
    fn breaker_save(&self, snapshot: &BreakerSnapshot) -> ControlResult<()>;
    /// Restore one provider's breaker state.
    fn breaker_load(&self, provider: &str) -> ControlResult<Option<BreakerSnapshot>>;

    /// Replace the persisted sliding-window state for one model.
    ///
    /// The write must be atomic with its failure timestamps: a crash between
    /// the model row and its window would either resurrect an old lock or lose
    /// the failures that justify one. Implementations that keep failures in a
    /// second table do both inside one transaction.
    fn lockout_save(&self, state: &LockoutState) -> ControlResult<()>;
    /// Load one model's persisted lockout state.
    fn lockout_load(&self, model: &str) -> ControlResult<Option<LockoutState>>;
    /// Load every persisted lockout row (startup restore).
    fn lockout_list(&self) -> ControlResult<Vec<LockoutState>>;
    /// Delete one model's persisted lockout state. Returns `false` when absent.
    fn lockout_delete(&self, model: &str) -> ControlResult<bool>;
    /// Delete every persisted lockout row. Returns how many models were removed.
    fn lockout_clear(&self) -> ControlResult<usize>;
}

#[derive(Clone, Default, Debug)]
pub(crate) struct Counter {
    pub(crate) requests: u64,
    pub(crate) tokens_used: u64,
    pub(crate) tokens_reserved: u64,
    pub(crate) inflight: u64,
}

#[derive(Default)]
struct MemoryState {
    keys: BTreeMap<KeyId, KeyRecord>,
    hashes: BTreeMap<KeyHash, KeyId>,
    quota: BTreeMap<(KeyId, String), Counter>,
    global: BTreeMap<String, Counter>,
    reservations: BTreeMap<String, QuotaGrant>,
    idempotency: BTreeMap<(String, String), StoredIdempotency>,
    breakers: BTreeMap<String, BreakerSnapshot>,
    lockouts: BTreeMap<String, LockoutState>,
    next_reservation: u64,
}

/// In-memory [`ControlStore`] used by tests and by the gateway's `--mock`
/// stand. One mutex makes every compound operation atomic.
#[derive(Default)]
pub struct MemoryControlStore {
    state: Mutex<MemoryState>,
}

impl MemoryControlStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, MemoryState> {
        // A panic in one request must not wedge the process: recover the guard.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl ControlStore for MemoryControlStore {
    fn key_put(&self, record: KeyRecord) -> ControlResult<()> {
        let mut st = self.state();
        if let Some(owner) = st.hashes.get(&record.key_hash) {
            if owner != &record.id {
                return Err(ControlError::Conflict(format!(
                    "key hash already owned by {owner}"
                )));
            }
        }
        let stale_hash = st
            .keys
            .get(&record.id)
            .filter(|existing| existing.key_hash != record.key_hash)
            .map(|existing| existing.key_hash.clone());
        if let Some(stale_hash) = stale_hash {
            st.hashes.remove(&stale_hash);
        }
        st.hashes.insert(record.key_hash.clone(), record.id.clone());
        st.keys.insert(record.id.clone(), record);
        Ok(())
    }

    fn key_get(&self, id: &KeyId) -> ControlResult<Option<KeyRecord>> {
        Ok(self.state().keys.get(id).cloned())
    }

    fn key_get_by_hash(&self, hash: &KeyHash) -> ControlResult<Option<KeyRecord>> {
        let st = self.state();
        Ok(st.hashes.get(hash).and_then(|id| st.keys.get(id)).cloned())
    }

    fn key_list(&self) -> ControlResult<Vec<KeyRecord>> {
        Ok(self.state().keys.values().cloned().collect())
    }

    fn key_delete(&self, id: &KeyId) -> ControlResult<bool> {
        let mut st = self.state();
        let Some(record) = st.keys.remove(id) else {
            return Ok(false);
        };
        st.hashes.remove(&record.key_hash);
        Ok(true)
    }

    fn quota_reserve(&self, request: &QuotaReserve) -> ControlResult<QuotaGrant> {
        let mut st = self.state();
        expire_reservations(&mut st, request.now_ms);

        let key_day = (request.key.clone(), request.day.clone());
        let kc = st.quota.get(&key_day).cloned().unwrap_or_default();
        let gc = st.global.get(&request.day).cloned().unwrap_or_default();

        check_values(
            QuotaScope::Key,
            Some(&request.key),
            &request.day,
            request.now_ms,
            request.requests,
            request.tokens,
            request.limits.requests_per_day,
            request.limits.tokens_per_day,
            request.limits.max_concurrency,
            &kc,
        )?;
        check_values(
            QuotaScope::Global,
            Some(&request.key),
            &request.day,
            request.now_ms,
            request.requests,
            request.tokens,
            request.global.requests_per_day,
            request.global.tokens_per_day,
            request.global.max_concurrency,
            &gc,
        )?;

        st.next_reservation = st.next_reservation.wrapping_add(1);
        let id = format!("qres_{:016x}", st.next_reservation);
        let grant = QuotaGrant {
            id,
            key: request.key.clone(),
            day: request.day.clone(),
            requests: request.requests,
            tokens_reserved: request.tokens,
            created_ms: request.now_ms,
            expires_ms: request
                .now_ms
                .saturating_add(request.reservation_ttl_ms.max(1)),
        };

        let kc = st.quota.entry(key_day).or_default();
        kc.requests = kc.requests.saturating_add(request.requests);
        kc.tokens_reserved = kc.tokens_reserved.saturating_add(request.tokens);
        kc.inflight = kc.inflight.saturating_add(1);

        let gc = st.global.entry(request.day.clone()).or_default();
        gc.requests = gc.requests.saturating_add(request.requests);
        gc.tokens_reserved = gc.tokens_reserved.saturating_add(request.tokens);
        gc.inflight = gc.inflight.saturating_add(1);

        st.reservations.insert(grant.id.clone(), grant.clone());
        Ok(grant)
    }

    fn quota_commit(&self, grant: &QuotaGrant, actual_tokens: u64) -> ControlResult<QuotaSnapshot> {
        let mut st = self.state();
        let stored = st
            .reservations
            .remove(&grant.id)
            .ok_or_else(|| ControlError::NotFound(format!("reservation {}", grant.id)))?;
        if !grant_matches(&stored, grant) {
            st.reservations.insert(stored.id.clone(), stored);
            return Err(ControlError::Conflict(format!(
                "reservation {} does not match the grant",
                grant.id
            )));
        }
        let kd = (grant.key.clone(), grant.day.clone());
        if let Some(kc) = st.quota.get_mut(&kd) {
            kc.tokens_reserved = kc.tokens_reserved.saturating_sub(grant.tokens_reserved);
            kc.tokens_used = kc.tokens_used.saturating_add(actual_tokens);
            kc.inflight = kc.inflight.saturating_sub(1);
        }
        if let Some(gc) = st.global.get_mut(&grant.day) {
            gc.tokens_reserved = gc.tokens_reserved.saturating_sub(grant.tokens_reserved);
            gc.tokens_used = gc.tokens_used.saturating_add(actual_tokens);
            gc.inflight = gc.inflight.saturating_sub(1);
        }
        Ok(snapshot_locked(&st, &grant.key, &grant.day))
    }

    fn quota_release(&self, grant: &QuotaGrant) -> ControlResult<()> {
        let mut st = self.state();
        let stored = st
            .reservations
            .remove(&grant.id)
            .ok_or_else(|| ControlError::NotFound(format!("reservation {}", grant.id)))?;
        if !grant_matches(&stored, grant) {
            st.reservations.insert(stored.id.clone(), stored);
            return Err(ControlError::Conflict(format!(
                "reservation {} does not match the grant",
                grant.id
            )));
        }
        release_slots(&mut st, grant);
        Ok(())
    }

    fn quota_renew(&self, grant: &QuotaGrant, now_ms: i64, ttl_ms: i64) -> ControlResult<()> {
        let mut st = self.state();
        let stored = st
            .reservations
            .get_mut(&grant.id)
            .ok_or_else(|| ControlError::NotFound(format!("reservation {}", grant.id)))?;
        if !grant_matches(stored, grant) {
            return Err(ControlError::Conflict(format!(
                "reservation {} does not match the grant",
                grant.id
            )));
        }
        stored.expires_ms = now_ms.saturating_add(ttl_ms.max(1));
        Ok(())
    }

    fn quota_snapshot(&self, key: &KeyId, day: &str) -> ControlResult<QuotaSnapshot> {
        Ok(snapshot_locked(&self.state(), key, day))
    }

    fn quota_prune(&self, now_ms: i64) -> ControlResult<usize> {
        Ok(expire_reservations(&mut self.state(), now_ms))
    }

    fn idem_get(&self, scope: &str, key: &str) -> ControlResult<Option<StoredIdempotency>> {
        Ok(self
            .state()
            .idempotency
            .get(&(scope.to_string(), key.to_string()))
            .cloned())
    }

    fn idem_put(&self, record: StoredIdempotency) -> ControlResult<()> {
        let mut st = self.state();
        // Go's IdempotencyPut deletes expired rows on every write. Pruning
        // before the conflict check means an expired record with another hash
        // is replaced rather than reported as a conflict.
        st.idempotency
            .retain(|_, existing| existing.expires_ms > record.created_ms);
        let slot = (record.scope.clone(), record.key.clone());
        if let Some(existing) = st.idempotency.get(&slot) {
            if existing.expires_ms > record.created_ms
                && existing.request_hash != record.request_hash
            {
                return Err(ControlError::Conflict(
                    "idempotency key reused with a different request hash".into(),
                ));
            }
        }
        st.idempotency.insert(slot, record);
        Ok(())
    }

    fn idem_prune(&self, now_ms: i64) -> ControlResult<usize> {
        let mut st = self.state();
        let before = st.idempotency.len();
        st.idempotency
            .retain(|_, record| record.expires_ms > now_ms);
        Ok(before - st.idempotency.len())
    }

    fn breaker_save(&self, snapshot: &BreakerSnapshot) -> ControlResult<()> {
        self.state()
            .breakers
            .insert(snapshot.provider.clone(), snapshot.clone());
        Ok(())
    }

    fn breaker_load(&self, provider: &str) -> ControlResult<Option<BreakerSnapshot>> {
        Ok(self.state().breakers.get(provider).cloned())
    }

    fn lockout_save(&self, state: &LockoutState) -> ControlResult<()> {
        self.state()
            .lockouts
            .insert(state.model.clone(), state.clone());
        Ok(())
    }

    fn lockout_load(&self, model: &str) -> ControlResult<Option<LockoutState>> {
        Ok(self.state().lockouts.get(model).cloned())
    }

    fn lockout_list(&self) -> ControlResult<Vec<LockoutState>> {
        Ok(self.state().lockouts.values().cloned().collect())
    }

    fn lockout_delete(&self, model: &str) -> ControlResult<bool> {
        Ok(self.state().lockouts.remove(model).is_some())
    }

    fn lockout_clear(&self) -> ControlResult<usize> {
        let mut st = self.state();
        let count = st.lockouts.len();
        st.lockouts.clear();
        Ok(count)
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn check_values(
    scope: QuotaScope,
    key: Option<&KeyId>,
    day: &str,
    now_ms: i64,
    requests: u64,
    tokens: u64,
    max_requests: Option<u64>,
    max_tokens: Option<u64>,
    max_concurrency: Option<u32>,
    counter: &Counter,
) -> ControlResult<()> {
    let refuse = |limit: QuotaLimit, limit_value: u64, used: u64, requested: u64| {
        let resets_at_ms = match limit {
            QuotaLimit::Concurrency => now_ms.saturating_add(1_000),
            QuotaLimit::Requests | QuotaLimit::Tokens => next_utc_midnight_ms(now_ms),
        };
        ControlError::Quota(QuotaExceeded {
            scope,
            limit,
            key: key.cloned(),
            day: day.to_string(),
            limit_value,
            used,
            requested,
            resets_at_ms,
        })
    };

    if let Some(max) = max_concurrency {
        let max = max as u64;
        if counter.inflight >= max {
            return Err(refuse(QuotaLimit::Concurrency, max, counter.inflight, 1));
        }
    }
    if let Some(max) = max_requests {
        if max == 0 || counter.requests.saturating_add(requests) > max {
            return Err(refuse(
                QuotaLimit::Requests,
                max,
                counter.requests,
                requests,
            ));
        }
    }
    if let Some(max) = max_tokens {
        let held = counter.tokens_used.saturating_add(counter.tokens_reserved);
        if max == 0 || held.saturating_add(tokens) > max {
            return Err(refuse(QuotaLimit::Tokens, max, held, tokens));
        }
    }
    Ok(())
}

pub(crate) fn grant_matches(stored: &QuotaGrant, presented: &QuotaGrant) -> bool {
    stored.id == presented.id
        && stored.key == presented.key
        && stored.day == presented.day
        && stored.requests == presented.requests
        && stored.tokens_reserved == presented.tokens_reserved
        && stored.created_ms == presented.created_ms
}

fn expire_reservations(st: &mut MemoryState, now_ms: i64) -> usize {
    let expired: Vec<String> = st
        .reservations
        .iter()
        .filter(|(_, grant)| grant.expires_ms <= now_ms)
        .map(|(id, _)| id.clone())
        .collect();
    for id in &expired {
        if let Some(grant) = st.reservations.remove(id) {
            release_slots(st, &grant);
        }
    }
    expired.len()
}

fn release_slots(st: &mut MemoryState, grant: &QuotaGrant) {
    if let Some(kc) = st.quota.get_mut(&(grant.key.clone(), grant.day.clone())) {
        kc.tokens_reserved = kc.tokens_reserved.saturating_sub(grant.tokens_reserved);
        kc.inflight = kc.inflight.saturating_sub(1);
    }
    if let Some(gc) = st.global.get_mut(&grant.day) {
        gc.tokens_reserved = gc.tokens_reserved.saturating_sub(grant.tokens_reserved);
        gc.inflight = gc.inflight.saturating_sub(1);
    }
}

fn snapshot_locked(st: &MemoryState, key: &KeyId, day: &str) -> QuotaSnapshot {
    let kc = st
        .quota
        .get(&(key.clone(), day.to_string()))
        .cloned()
        .unwrap_or_default();
    let gc = st.global.get(day).cloned().unwrap_or_default();
    QuotaSnapshot {
        day: day.to_string(),
        requests: kc.requests,
        tokens_used: kc.tokens_used,
        tokens_reserved: kc.tokens_reserved,
        inflight: kc.inflight.min(u32::MAX as u64) as u32,
        global_requests: gc.requests,
        global_tokens_used: gc.tokens_used,
        global_tokens_reserved: gc.tokens_reserved,
        global_inflight: gc.inflight.min(u32::MAX as u64) as u32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{hash_secret, KeyId};

    fn record(id: &str, secret: &str) -> KeyRecord {
        KeyRecord {
            id: KeyId::new(id),
            name: id.into(),
            key_hash: hash_secret(secret),
            scopes: Default::default(),
            models: Vec::new(),
            disabled: false,
            expires_at: None,
            created_at: 0,
            quota: QuotaLimits::default(),
            budget_cents: 0,
            spent_cents: 0,
            no_log: false,
        }
    }

    #[test]
    fn key_hash_cannot_be_shared_by_two_ids() {
        let store = MemoryControlStore::new();
        store.key_put(record("vk_a", "same")).unwrap();
        let err = store.key_put(record("vk_b", "same")).unwrap_err();
        assert!(matches!(err, ControlError::Conflict(_)));
        assert!(store
            .key_get_by_hash(&hash_secret("same"))
            .unwrap()
            .is_some());
        assert!(store
            .key_get_by_hash(&hash_secret("other"))
            .unwrap()
            .is_none());
        assert!(store.key_delete(&KeyId::new("vk_a")).unwrap());
        assert!(!store.key_delete(&KeyId::new("vk_a")).unwrap());
    }

    #[test]
    fn failed_hash_move_keeps_both_old_lookups() {
        let store = MemoryControlStore::new();
        store.key_put(record("vk_a", "secret-a")).unwrap();
        store.key_put(record("vk_b", "secret-b")).unwrap();

        // Moving vk_a onto vk_b's hash must fail without unpublishing vk_a.
        let err = store.key_put(record("vk_a", "secret-b")).unwrap_err();
        assert!(matches!(err, ControlError::Conflict(_)));
        let a = store
            .key_get_by_hash(&hash_secret("secret-a"))
            .unwrap()
            .expect("old hash still resolves");
        assert_eq!(a.id, KeyId::new("vk_a"));
        let b = store
            .key_get_by_hash(&hash_secret("secret-b"))
            .unwrap()
            .expect("owner hash still resolves");
        assert_eq!(b.id, KeyId::new("vk_b"));
    }

    #[test]
    fn renewed_grant_still_commits() {
        let store = MemoryControlStore::new();
        let key = KeyId::new("vk_renew");
        let grant = store
            .quota_reserve(&QuotaReserve {
                key: key.clone(),
                day: "2026-12-11".into(),
                now_ms: 0,
                requests: 1,
                tokens: 10,
                limits: QuotaLimits::default(),
                global: GlobalLimits::default(),
                reservation_ttl_ms: 1_000,
            })
            .unwrap();
        store.quota_renew(&grant, 500, 5_000).unwrap();
        let snap = store.quota_commit(&grant, 4).unwrap();
        assert_eq!(snap.requests, 1);
        assert_eq!(snap.tokens_used, 4);
        assert_eq!(snap.inflight, 0);
    }

    #[test]
    fn reservation_commit_is_exactly_once() {
        let store = MemoryControlStore::new();
        let key = KeyId::new("vk_once");
        let grant = store
            .quota_reserve(&QuotaReserve {
                key: key.clone(),
                day: "2026-12-11".into(),
                now_ms: 0,
                requests: 1,
                tokens: 10,
                limits: QuotaLimits::default(),
                global: GlobalLimits::default(),
                reservation_ttl_ms: 1000,
            })
            .unwrap();
        store.quota_commit(&grant, 7).unwrap();
        assert!(store.quota_commit(&grant, 7).is_err());
        let snap = store.quota_snapshot(&key, "2026-12-11").unwrap();
        assert_eq!(snap.requests, 1);
        assert_eq!(snap.tokens_used, 7);
        assert_eq!(snap.inflight, 0);
    }

    #[test]
    fn idempotency_conflict_is_atomic() {
        let store = MemoryControlStore::new();
        let rec = StoredIdempotency {
            scope: "vk_a".into(),
            key: "rid-1".into(),
            request_hash: "aaaa".into(),
            status: 200,
            content_type: "application/json".into(),
            body: b"{}".to_vec(),
            created_ms: 100,
            expires_ms: 1_000,
        };
        store.idem_put(rec.clone()).unwrap();
        let mut other = rec.clone();
        other.request_hash = "bbbb".into();
        assert!(matches!(
            store.idem_put(other).unwrap_err(),
            ControlError::Conflict(_)
        ));
        // Same hash refreshes.
        let mut same = rec.clone();
        same.created_ms = 200;
        same.expires_ms = 2_000;
        store.idem_put(same).unwrap();
        assert_eq!(store.idem_prune(2_001).unwrap(), 1);
    }
}
