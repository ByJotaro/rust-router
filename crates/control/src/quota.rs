//! Daily request/token quotas, global limits and the atomic
//! check-reserve-commit protocol.
//!
//! The unit of a daily budget is the **UTC civil day**. A reservation is
//! counted against the day it starts in; a request that runs across midnight
//! is committed to the day it reserved from, so a long stream never silently
//! moves budget between days.
//!
//! `check + reserve` happens inside one atomic store call
//! ([`ControlStore::quota_reserve`]); two concurrent requests can never both
//! spend the last unit. Tokens are reserved pessimistically from a
//! caller-supplied estimate and settled with the upstream's real counts on
//! commit.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::clock::{utc_day_from_ms, Clock};
use crate::error::ControlError;
use crate::key::{KeyId, KeyRecord};
use crate::store::{ControlStore, QuotaGrant, QuotaReserve};

/// Per-key budgets. `None` means unlimited; zero is a valid (blocking) limit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QuotaLimits {
    /// Maximum requests per UTC day.
    pub requests_per_day: Option<u64>,
    /// Maximum prompt+completion tokens per UTC day.
    pub tokens_per_day: Option<u64>,
    /// Maximum simultaneously in-flight requests for the key.
    pub max_concurrency: Option<u32>,
}

impl QuotaLimits {
    /// True when no per-key budget is configured.
    pub fn is_unlimited(&self) -> bool {
        self.requests_per_day.is_none()
            && self.tokens_per_day.is_none()
            && self.max_concurrency.is_none()
    }
}

/// Limits shared by every virtual key.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalLimits {
    /// Maximum requests per UTC day across all keys.
    pub requests_per_day: Option<u64>,
    /// Maximum tokens per UTC day across all keys.
    pub tokens_per_day: Option<u64>,
    /// Maximum simultaneously in-flight requests across all keys.
    pub max_concurrency: Option<u32>,
}

impl GlobalLimits {
    /// True when no global budget is configured.
    pub fn is_unlimited(&self) -> bool {
        self.requests_per_day.is_none()
            && self.tokens_per_day.is_none()
            && self.max_concurrency.is_none()
    }
}

/// A consistent snapshot of the counters for one key on one UTC day, plus
/// the global counters for that day.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaSnapshot {
    /// UTC day (`YYYY-MM-DD`).
    pub day: String,
    /// Requests admitted for the key.
    pub requests: u64,
    /// Tokens settled for the key.
    pub tokens_used: u64,
    /// Tokens currently held by in-flight reservations for the key.
    pub tokens_reserved: u64,
    /// In-flight reservations for the key.
    pub inflight: u32,
    /// Requests admitted for all keys on this day.
    pub global_requests: u64,
    /// Tokens settled for all keys on this day.
    pub global_tokens_used: u64,
    /// Tokens currently held by in-flight reservations across all keys.
    pub global_tokens_reserved: u64,
    /// In-flight reservations across all keys.
    pub global_inflight: u32,
}

/// Which counter hit its limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaLimit {
    /// Daily request budget.
    Requests,
    /// Daily token budget.
    Tokens,
    /// In-flight concurrency cap.
    Concurrency,
}

impl QuotaLimit {
    /// Stable machine-readable name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Requests => "requests",
            Self::Tokens => "tokens",
            Self::Concurrency => "concurrency",
        }
    }
}

/// Whether the per-key or the shared budget refused the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaScope {
    /// The virtual key's own budget.
    Key,
    /// The daemon-wide budget.
    Global,
}

/// Stable refusal record returned by the atomic reserve step and forwarded by
/// the gateway as an OpenAI `429 rate_limit_error`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error(
    "{scope:?} {limit:?} limit exceeded on {day}: used {used}, requested {requested}, limit {limit_value}"
)]
pub struct QuotaExceeded {
    /// Key budget or global budget.
    pub scope: QuotaScope,
    /// Which counter was exhausted.
    pub limit: QuotaLimit,
    /// Key that was refused (absent for a global refusal before a key was
    /// charged is never the case here; present for both scopes).
    pub key: Option<KeyId>,
    /// UTC day of the counters.
    pub day: String,
    /// Configured limit.
    pub limit_value: u64,
    /// Amount already counted (for token limits: used + reserved).
    pub used: u64,
    /// Amount the request tried to add.
    pub requested: u64,
    /// When capacity can return: next UTC midnight for daily budgets, roughly
    /// one second ahead for a concurrency refusal.
    pub resets_at_ms: i64,
}

impl QuotaExceeded {
    /// HTTP status the gateway must return (`429`).
    pub fn http_status(&self) -> u16 {
        429
    }

    /// OpenAI error `type`.
    pub fn error_type(&self) -> &'static str {
        "rate_limit_error"
    }

    /// Stable OpenAI error `code`.
    pub fn code(&self) -> &'static str {
        "rate_limit"
    }

    /// Human-readable message (safe to send to a client).
    pub fn message(&self) -> String {
        let scope = match self.scope {
            QuotaScope::Key => "key",
            QuotaScope::Global => "global",
        };
        match self.limit {
            QuotaLimit::Requests => format!(
                "{scope} daily request quota exhausted: {}/{} used",
                self.used, self.limit_value
            ),
            QuotaLimit::Tokens => format!(
                "{scope} daily token quota exhausted: {}/{} used (including reservations)",
                self.used, self.limit_value
            ),
            QuotaLimit::Concurrency => format!(
                "{scope} concurrency limit reached: {}/{} in flight",
                self.used, self.limit_value
            ),
        }
    }

    /// Milliseconds until the limit can admit work again (never negative).
    pub fn retry_after_ms(&self, now_ms: i64) -> i64 {
        self.resets_at_ms.saturating_sub(now_ms).max(0)
    }

    /// Whole seconds for an HTTP `Retry-After` header (rounded up).
    pub fn retry_after_secs(&self, now_ms: i64) -> u64 {
        let ms = self.retry_after_ms(now_ms);
        ((ms + 999) / 1000) as u64
    }

    /// The exact OpenAI error body the gateway can write verbatim.
    pub fn as_openai_error(&self) -> serde_json::Value {
        serde_json::json!({
            "error": {
                "message": self.message(),
                "type": self.error_type(),
                "code": self.code(),
            }
        })
    }
}

/// Quota policy that is not stored per key.
#[derive(Clone, Debug)]
pub struct QuotaConfig {
    /// Shared daily/concurrency limits.
    pub global: GlobalLimits,
    /// How long a reservation survives without a commit. A crash leaks at most
    /// this much budget; it must exceed the longest request the gateway allows.
    pub reservation_ttl: Duration,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            global: GlobalLimits::default(),
            // Longer than the gateway's 30 min absolute request watchdog.
            reservation_ttl: Duration::from_secs(3600),
        }
    }
}

/// Atomic quota front end used by the gateway.
///
/// Every admitted request takes a [`QuotaGrant`]; the caller then either
/// commits real token counts or releases the grant. A grant that is dropped
/// without either action stays counted until its TTL expires (crash safety).
pub struct QuotaGate {
    store: Arc<dyn ControlStore>,
    clock: Arc<dyn Clock>,
    config: QuotaConfig,
}

impl QuotaGate {
    /// Build a gate over `store`; `config` carries the global limits.
    pub fn new(store: Arc<dyn ControlStore>, clock: Arc<dyn Clock>, config: QuotaConfig) -> Self {
        Self {
            store,
            clock,
            config,
        }
    }

    /// Build a gate with a system clock and default global limits.
    pub fn with_defaults(store: Arc<dyn ControlStore>) -> Self {
        Self::new(
            store,
            Arc::new(crate::clock::SystemClock),
            QuotaConfig::default(),
        )
    }

    /// Current quota policy.
    pub fn config(&self) -> &QuotaConfig {
        &self.config
    }

    /// Atomically admit one request for `key`, reserving `tokens_estimate`.
    ///
    /// Callers should estimate the prompt tokens plus the maximum completion
    /// they allow. A reservation of `0` tokens still enforces request and
    /// concurrency budgets but leaves token budgets unguarded until commit.
    pub fn reserve(
        &self,
        key: &KeyRecord,
        tokens_estimate: u64,
    ) -> Result<QuotaGrant, ControlError> {
        let now = self.clock.now_ms();
        let day = utc_day_from_ms(now);
        let ttl_ms = self
            .config
            .reservation_ttl
            .as_millis()
            .min(i64::MAX as u128) as i64;
        let reserve = QuotaReserve {
            key: key.id.clone(),
            day,
            now_ms: now,
            requests: 1,
            tokens: tokens_estimate,
            limits: key.quota.clone(),
            global: self.config.global.clone(),
            reservation_ttl_ms: ttl_ms.max(1),
        };
        self.store.quota_reserve(&reserve)
    }

    /// Settle a grant with the upstream's real token count. The request stays
    /// counted; the token reservation is replaced by `actual_tokens`.
    pub fn commit(
        &self,
        grant: &QuotaGrant,
        actual_tokens: u64,
    ) -> Result<QuotaSnapshot, ControlError> {
        self.store.quota_commit(grant, actual_tokens)
    }

    /// Release a grant without token charges. The request itself remains
    /// counted against its daily request budget.
    pub fn release(&self, grant: &QuotaGrant) -> Result<(), ControlError> {
        self.store.quota_release(grant)
    }

    /// Extend a long-running grant before its TTL elapses.
    pub fn renew(&self, grant: &QuotaGrant) -> Result<(), ControlError> {
        let ttl_ms = self
            .config
            .reservation_ttl
            .as_millis()
            .min(i64::MAX as u128) as i64;
        self.store
            .quota_renew(grant, self.clock.now_ms(), ttl_ms.max(1))
    }

    /// Today's counters for `key`.
    pub fn snapshot(&self, key: &KeyRecord) -> Result<QuotaSnapshot, ControlError> {
        let day = utc_day_from_ms(self.clock.now_ms());
        self.store.quota_snapshot(&key.id, &day)
    }

    /// Drop reservations whose TTL elapsed. Returns how many were removed.
    /// Stores also prune lazily inside `quota_reserve`.
    pub fn prune_expired(&self) -> Result<usize, ControlError> {
        self.store.quota_prune(self.clock.now_ms())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;

    use super::*;
    use crate::clock::ManualClock;
    use crate::key::{hash_secret, KeyId, ScopeSet};
    use crate::store::MemoryControlStore;

    // 2026-12-11T00:00:00Z
    const DAY: i64 = 1_796_947_200_000;

    fn record(id: &str, quota: QuotaLimits) -> KeyRecord {
        KeyRecord {
            id: KeyId::new(id),
            name: id.to_string(),
            key_hash: hash_secret(id),
            scopes: ScopeSet::new(),
            models: Vec::new(),
            disabled: false,
            expires_at: None,
            created_at: 0,
            quota,
            budget_cents: 0,
            spent_cents: 0,
            no_log: false,
        }
    }

    fn gate(clock: Arc<ManualClock>, global: GlobalLimits) -> Arc<QuotaGate> {
        let store: Arc<dyn ControlStore> = Arc::new(MemoryControlStore::new());
        Arc::new(QuotaGate::new(
            store,
            clock,
            QuotaConfig {
                global,
                reservation_ttl: Duration::from_secs(60),
            },
        ))
    }

    #[test]
    fn daily_budget_resets_at_utc_midnight() {
        let clock = Arc::new(ManualClock::new(DAY + 5_000));
        let g = gate(clock.clone(), GlobalLimits::default());
        let key = record(
            "vk_day",
            QuotaLimits {
                requests_per_day: Some(1),
                ..QuotaLimits::default()
            },
        );

        let grant = g.reserve(&key, 0).expect("first request fits");
        g.commit(&grant, 0).unwrap();

        let err = g.reserve(&key, 0).unwrap_err();
        let quota = err.quota().expect("quota refusal");
        assert_eq!(quota.limit, QuotaLimit::Requests);
        assert_eq!(quota.used, 1);
        assert_eq!(quota.limit_value, 1);
        assert_eq!(quota.resets_at_ms, DAY + crate::clock::DAY_MS);

        clock.advance(crate::clock::DAY_MS);
        let next = g.reserve(&key, 0).expect("new UTC day restores budget");
        g.commit(&next, 0).unwrap();
        assert_eq!(g.snapshot(&key).unwrap().requests, 1);
    }

    #[test]
    fn concurrent_reservations_cannot_overspend() {
        let clock = Arc::new(ManualClock::new(DAY + 1_000));
        let g = gate(clock, GlobalLimits::default());
        let key = record(
            "vk_race",
            QuotaLimits {
                requests_per_day: Some(5),
                ..QuotaLimits::default()
            },
        );

        let admitted = AtomicUsize::new(0);
        thread::scope(|s| {
            for _ in 0..32 {
                let g = Arc::clone(&g);
                let key = key.clone();
                let admitted = &admitted;
                s.spawn(move || {
                    if g.reserve(&key, 0).is_ok() {
                        admitted.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        });

        assert_eq!(admitted.load(Ordering::SeqCst), 5);
        assert_eq!(g.snapshot(&key).unwrap().requests, 5);
    }

    #[test]
    fn global_and_key_concurrency_caps_hold() {
        let clock = Arc::new(ManualClock::new(DAY + 2_000));
        let g = gate(
            clock,
            GlobalLimits {
                max_concurrency: Some(2),
                ..GlobalLimits::default()
            },
        );
        let key = record("vk_conc", QuotaLimits::default());

        let first = g.reserve(&key, 0).unwrap();
        let second = g.reserve(&key, 0).unwrap();
        let err = g.reserve(&key, 0).unwrap_err();
        let q = err.quota().unwrap();
        assert_eq!(q.scope, QuotaScope::Global);
        assert_eq!(q.limit, QuotaLimit::Concurrency);
        assert_eq!(q.used, 2);

        g.release(&first).unwrap();
        let third = g.reserve(&key, 0).expect("a released slot is reusable");
        g.release(&second).unwrap();
        g.release(&third).unwrap();

        // Per-key concurrency is enforced independently of the global cap.
        let g = gate(
            Arc::new(ManualClock::new(DAY + 3_000)),
            GlobalLimits::default(),
        );
        let key = record(
            "vk_conc2",
            QuotaLimits {
                max_concurrency: Some(1),
                ..QuotaLimits::default()
            },
        );
        let held = g.reserve(&key, 0).unwrap();
        let err = g.reserve(&key, 0).unwrap_err();
        let q = err.quota().unwrap();
        assert_eq!(q.scope, QuotaScope::Key);
        assert_eq!(q.limit, QuotaLimit::Concurrency);
        g.release(&held).unwrap();
    }

    #[test]
    fn global_daily_request_limit_is_shared_across_keys() {
        let clock = Arc::new(ManualClock::new(DAY + 3_500));
        let g = gate(
            clock,
            GlobalLimits {
                requests_per_day: Some(1),
                ..GlobalLimits::default()
            },
        );
        let first = record("vk_global_a", QuotaLimits::default());
        let second = record("vk_global_b", QuotaLimits::default());

        let grant = g.reserve(&first, 0).expect("first global slot");
        let err = g.reserve(&second, 0).unwrap_err();
        let quota = err.quota().expect("global refusal");
        assert_eq!(quota.scope, QuotaScope::Global);
        assert_eq!(quota.limit, QuotaLimit::Requests);
        assert_eq!(quota.used, 1);

        // Releasing the in-flight request does not refund the request slot.
        g.release(&grant).unwrap();
        assert!(g.reserve(&second, 0).is_err());
    }

    #[test]
    fn global_daily_token_limit_is_shared_across_keys() {
        let clock = Arc::new(ManualClock::new(DAY + 3_600));
        let g = gate(
            clock,
            GlobalLimits {
                tokens_per_day: Some(10),
                ..GlobalLimits::default()
            },
        );
        let first = record("vk_gtok_a", QuotaLimits::default());
        let second = record("vk_gtok_b", QuotaLimits::default());

        let grant = g.reserve(&first, 6).expect("6 global tokens fit");
        let err = g.reserve(&second, 5).unwrap_err();
        let quota = err.quota().expect("global token refusal");
        assert_eq!(quota.scope, QuotaScope::Global);
        assert_eq!(quota.limit, QuotaLimit::Tokens);
        assert_eq!(quota.used, 6);
        g.commit(&grant, 10).unwrap();
        assert!(g.reserve(&second, 1).is_err());
    }

    #[test]
    fn zero_token_budget_blocks_even_a_zero_estimate() {
        let clock = Arc::new(ManualClock::new(DAY + 3_700));
        let g = gate(clock, GlobalLimits::default());
        let key = record(
            "vk_zero_tokens",
            QuotaLimits {
                tokens_per_day: Some(0),
                ..QuotaLimits::default()
            },
        );
        let err = g.reserve(&key, 0).unwrap_err();
        let quota = err.quota().expect("zero token budget refuses");
        assert_eq!(quota.scope, QuotaScope::Key);
        assert_eq!(quota.limit, QuotaLimit::Tokens);
        assert_eq!(quota.limit_value, 0);
    }

    #[test]
    fn token_reservation_is_settled_by_commit() {
        let clock = Arc::new(ManualClock::new(DAY + 4_000));
        let g = gate(clock, GlobalLimits::default());
        let key = record(
            "vk_tokens",
            QuotaLimits {
                tokens_per_day: Some(100),
                ..QuotaLimits::default()
            },
        );

        let first = g.reserve(&key, 40).expect("40 reserved");
        let second = g.reserve(&key, 40).expect("80 reserved");
        // 40 reserved + 40 committed + 40 new = 120 > 100.
        let err = g.reserve(&key, 40).unwrap_err();
        assert_eq!(err.quota().unwrap().limit, QuotaLimit::Tokens);

        let snap = g.commit(&first, 10).unwrap();
        assert_eq!(snap.tokens_used, 10);
        assert_eq!(snap.tokens_reserved, 40);
        assert_eq!(snap.inflight, 1);

        let third = g.reserve(&key, 40).expect("commit refunded the unused 30");
        let snap = g.commit(&second, 40).unwrap();
        assert_eq!(snap.tokens_used, 50);
        assert_eq!(snap.tokens_reserved, 40);
        let snap = g.commit(&third, 50).unwrap();
        assert_eq!(snap.tokens_used, 100);
        assert!(g.reserve(&key, 1).is_err());
    }

    #[test]
    fn expired_reservations_free_capacity() {
        let clock = Arc::new(ManualClock::new(DAY + 6_000));
        let g = gate(clock.clone(), GlobalLimits::default());
        let key = record(
            "vk_ttl",
            QuotaLimits {
                max_concurrency: Some(1),
                ..QuotaLimits::default()
            },
        );
        let _leaked = g.reserve(&key, 0).unwrap();
        assert!(g.reserve(&key, 0).is_err());
        clock.advance(61_000);
        g.prune_expired().unwrap();
        g.reserve(&key, 0).expect("expired reservation released");
    }
}
