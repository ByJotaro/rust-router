//! `rr-control`: the gateway control plane.
//!
//! Pure decision logic and persistence contracts for the parts of the Go
//! `ai-router` that sit **before** routing:
//!
//! * [`key`] — virtual API keys generated from OS entropy, stored as SHA-256
//!   hashes only, with scopes, model allowlists, disable and expiry;
//! * [`quota`] — per-key daily request/token budgets plus daemon-wide
//!   request/token/concurrency limits, reset at UTC midnight, admitted through
//!   one atomic check-reserve-commit step;
//! * [`idempotency`] — tenant-scoped `(idempotency key, request hash)` replay,
//!   conflict rejection and TTL;
//! * [`breaker`] — per-provider closed/open/half-open circuit with an explicit
//!   transition and reason code for every move;
//! * [`lockout`] — per-model sliding-window lockout with spaced half-open
//!   probes and explicit events.
//!
//! Persistence is injected through [`store::ControlStore`]:
//! [`store::MemoryControlStore`] is the executable reference implementation
//! used by tests and `--mock`; `rr-store` implements the same trait on SQLite.
//! `docs/CONTROL.md` carries the gateway wiring and the atomicity contract for
//! that implementation.
//!
//! # Gateway call order
//!
//! ```text
//! bearer ── KeyService::verify(scope, model) ── KeyAuthError on refusal (401/403)
//!        └─ Idempotency::lookup(scope=key id, X-Request-ID|body hash, body hash)
//!            ├─ Replay  -> write stored status/body (no quota charge)
//!            ├─ Conflict-> 409 (no quota charge)
//!            └─ Miss    -> QuotaGate::reserve(key, token_estimate) ── 429 + QuotaExceeded
//!                └─ route the request
//!                    ├─ model lockout check / provider breaker check
//!                    ├─ upstream attempt; record success/failure transitions
//!                    └─ QuotaGate::commit(grant, real tokens)
//!                        Idempotency::store(...)
//! ```
//!
//! The crate performs no network or filesystem I/O (key generation uses the
//! OS RNG), has no HTTP types, and never stores a plaintext virtual-key
//! secret. SQLite is owned by `rr-store`; this crate only defines the store
//! contract its methods must make atomic.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod breaker;
pub mod clock;
pub mod error;
pub mod idempotency;
pub mod key;
pub mod lockout;
pub mod quota;
pub mod store;

pub use breaker::{
    Breaker, BreakerConfig, BreakerDecision, BreakerPermit, BreakerReason, BreakerSnapshot,
    BreakerState, BreakerTransition,
};
pub use clock::{next_utc_midnight_ms, utc_day_from_ms, Clock, ManualClock, SystemClock, DAY_MS};
pub use error::{ControlError, ControlResult};
pub use idempotency::{hash_request, Idempotency, IdempotencyError, IdempotencyLookup};
pub use key::{
    data_plane_scopes, generate_secret, hash_secret, mask_secret, verify_secret, IssuedKey,
    KeyAuthError, KeyError, KeyHash, KeyId, KeyRecord, KeyService, NewKey, Scope, ScopeSet,
    KEY_PREFIX,
};
pub use lockout::{
    LockoutCheck, LockoutConfig, LockoutDecision, LockoutEvent, LockoutSnapshot, LockoutState,
    LockoutTransition, ModelLockout,
};
pub use quota::{
    GlobalLimits, QuotaConfig, QuotaExceeded, QuotaGate, QuotaLimit, QuotaLimits, QuotaScope,
    QuotaSnapshot,
};
pub use store::{ControlStore, MemoryControlStore, QuotaGrant, QuotaReserve, StoredIdempotency};

/// Crate marker used by build/status surfaces.
pub const CRATE: &str = "rr-control";

#[cfg(test)]
mod gateway_flow {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::{
        hash_request, ControlStore, GlobalLimits, Idempotency, IdempotencyLookup, KeyService,
        ManualClock, MemoryControlStore, NewKey, QuotaConfig, QuotaGate, QuotaLimits, Scope,
    };

    #[test]
    fn key_quota_idempotency_flow() {
        let store: Arc<dyn ControlStore> = Arc::new(MemoryControlStore::new());
        let clock = Arc::new(ManualClock::new(1_796_947_200_000));
        let keys = KeyService::new(store.clone(), clock.clone());
        let quotas = QuotaGate::new(
            store.clone(),
            clock.clone(),
            QuotaConfig {
                global: GlobalLimits::default(),
                reservation_ttl: Duration::from_secs(60),
            },
        );
        let idem = Idempotency::new(store, clock, Duration::from_secs(5));

        let issued = keys
            .issue(NewKey {
                models: vec!["fast".into()],
                quota: QuotaLimits {
                    requests_per_day: Some(2),
                    tokens_per_day: Some(100),
                    ..QuotaLimits::default()
                },
                ..NewKey::named("integration")
            })
            .unwrap();
        let key = keys
            .verify(&issued.secret, Scope::Chat, Some("fast"))
            .unwrap();
        assert!(keys
            .verify(&issued.secret, Scope::Chat, Some("slow"))
            .is_err());

        let body = br#"{"model":"fast"}"#;
        let request_hash = hash_request(body);
        assert_eq!(
            idem.lookup(key.id.as_str(), "rid-1", &request_hash)
                .unwrap(),
            IdempotencyLookup::Miss
        );

        let grant = quotas.reserve(&key, 60).unwrap();
        let response = b"{\"ok\":true}".to_vec();
        idem.store(
            key.id.as_str(),
            "rid-1",
            &request_hash,
            200,
            "application/json",
            response.clone(),
        )
        .unwrap();
        quotas.commit(&grant, 12).unwrap();

        match idem
            .lookup(key.id.as_str(), "rid-1", &request_hash)
            .unwrap()
        {
            IdempotencyLookup::Replay(record) => {
                assert_eq!(record.status, 200);
                assert_eq!(record.body, response);
            }
            other => panic!("expected replay, got {other:?}"),
        }
        assert!(matches!(
            idem.lookup(key.id.as_str(), "rid-1", &hash_request(b"other"))
                .unwrap(),
            IdempotencyLookup::Conflict { .. }
        ));

        let snap = quotas.snapshot(&key).unwrap();
        assert_eq!(snap.requests, 1);
        assert_eq!(snap.tokens_used, 12);
        assert_eq!(snap.tokens_reserved, 0);
    }
}
