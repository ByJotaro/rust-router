//! Idempotent request replay for the gateway.
//!
//! Identity is `(scope, idempotency key, request hash)`:
//! * `scope` keeps tenants apart (a virtual key id or `"admin"`), so one
//!   client can never replay another client's stored response;
//! * the idempotency key is the client's `X-Request-ID` or, when absent, a
//!   body hash (`body:<sha256>`);
//! * the request hash detects a reused key with a different body.
//!
//! Only completed responses are stored (Go parity). Expiry is checked on
//! lookup, so a record past its TTL behaves as a miss even before pruning.

use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::clock::Clock;
use crate::error::ControlError;
use crate::key::to_hex;
use crate::store::{ControlStore, StoredIdempotency};

/// Outcome of looking up an idempotency key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdempotencyLookup {
    /// No live record: execute the request.
    Miss,
    /// A completed response for the same request hash: replay it verbatim.
    Replay(StoredIdempotency),
    /// The key is live but belongs to a different request body.
    Conflict {
        /// Hash stored for the existing request.
        stored_hash: String,
    },
}

/// Invalid use of the idempotency API.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdempotencyError {
    /// Scope or key is empty/oversized/non-printable.
    #[error("idempotency key must be 1..=200 printable ASCII characters")]
    InvalidKey,
    /// Empty request hash.
    #[error("request hash must not be empty")]
    InvalidRequestHash,
    /// A concurrent or previous request stored a different hash.
    #[error("idempotency key already used with a different request hash")]
    Conflict {
        /// Hash already stored for the key.
        stored_hash: String,
    },
    /// Persistence failure.
    #[error(transparent)]
    Control(#[from] ControlError),
}

/// Idempotency service over a [`ControlStore`].
pub struct Idempotency {
    store: Arc<dyn ControlStore>,
    clock: Arc<dyn Clock>,
    ttl: Duration,
}

impl Idempotency {
    /// Build with an explicit TTL. A zero TTL is clamped to 1 ms.
    pub fn new(store: Arc<dyn ControlStore>, clock: Arc<dyn Clock>, ttl: Duration) -> Self {
        Self { store, clock, ttl }
    }

    /// Go default: 5 s.
    pub fn with_default_ttl(store: Arc<dyn ControlStore>, clock: Arc<dyn Clock>) -> Self {
        Self::new(store, clock, Duration::from_secs(5))
    }

    /// Configured TTL.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Look up a completed response.
    pub fn lookup(
        &self,
        scope: &str,
        key: &str,
        request_hash: &str,
    ) -> Result<IdempotencyLookup, IdempotencyError> {
        validate(scope, key, request_hash)?;
        let now = self.clock.now_ms();
        let Some(record) = self.store.idem_get(scope, key)? else {
            return Ok(IdempotencyLookup::Miss);
        };
        if record.expires_ms <= now {
            return Ok(IdempotencyLookup::Miss);
        }
        if record.request_hash == request_hash {
            Ok(IdempotencyLookup::Replay(record))
        } else {
            Ok(IdempotencyLookup::Conflict {
                stored_hash: record.request_hash,
            })
        }
    }

    /// Store a completed response. Re-storing the same hash refreshes the TTL;
    /// a live different hash is a conflict and is never overwritten.
    pub fn store(
        &self,
        scope: &str,
        key: &str,
        request_hash: &str,
        status: u16,
        content_type: &str,
        body: Vec<u8>,
    ) -> Result<StoredIdempotency, IdempotencyError> {
        validate(scope, key, request_hash)?;
        let now = self.clock.now_ms();
        let ttl_ms = self.ttl.as_millis().max(1).min(i64::MAX as u128) as i64;
        let record = StoredIdempotency {
            scope: scope.to_string(),
            key: key.to_string(),
            request_hash: request_hash.to_string(),
            status,
            content_type: if content_type.is_empty() {
                "application/json".to_string()
            } else {
                content_type.to_string()
            },
            body,
            created_ms: now,
            expires_ms: now.saturating_add(ttl_ms),
        };
        match self.store.idem_put(record.clone()) {
            Ok(()) => Ok(record),
            Err(ControlError::Conflict(_)) => {
                let stored_hash = self
                    .store
                    .idem_get(scope, key)?
                    .map(|existing| existing.request_hash)
                    .unwrap_or_default();
                Err(IdempotencyError::Conflict { stored_hash })
            }
            Err(other) => Err(other.into()),
        }
    }

    /// Delete expired records. Returns how many were removed.
    pub fn prune(&self) -> Result<usize, ControlError> {
        self.store.idem_prune(self.clock.now_ms())
    }
}

/// SHA-256 of the request bytes used for idempotency, lowercase hex. The
/// gateway hashes the client request body (raw bytes) and uses the same hash
/// as the fallback idempotency key when the client sends no `X-Request-ID`.
pub fn hash_request(bytes: &[u8]) -> String {
    to_hex(&Sha256::digest(bytes))
}

fn validate(scope: &str, key: &str, request_hash: &str) -> Result<(), IdempotencyError> {
    if scope.is_empty() || scope.len() > 200 || !scope.bytes().all(is_printable) {
        return Err(IdempotencyError::InvalidKey);
    }
    if key.is_empty() || key.len() > 200 || !key.bytes().all(is_printable) {
        return Err(IdempotencyError::InvalidKey);
    }
    if request_hash.is_empty() {
        return Err(IdempotencyError::InvalidRequestHash);
    }
    Ok(())
}

fn is_printable(byte: u8) -> bool {
    (0x20..=0x7e).contains(&byte)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use super::*;
    use crate::clock::ManualClock;
    use crate::store::MemoryControlStore;

    fn service(clock: Arc<ManualClock>, ttl: Duration) -> Idempotency {
        let store: Arc<dyn ControlStore> = Arc::new(MemoryControlStore::new());
        Idempotency::new(store, clock, ttl)
    }

    #[test]
    fn completion_replays_and_conflicts() {
        let clock = Arc::new(ManualClock::new(1_000));
        let idem = service(clock, Duration::from_secs(5));
        let hash = hash_request(b"{\"model\":\"m\"}");

        assert_eq!(
            idem.lookup("vk_a", "rid-1", &hash).unwrap(),
            IdempotencyLookup::Miss
        );
        let stored = idem
            .store(
                "vk_a",
                "rid-1",
                &hash,
                200,
                "application/json",
                b"ok".to_vec(),
            )
            .unwrap();
        assert_eq!(stored.status, 200);

        match idem.lookup("vk_a", "rid-1", &hash).unwrap() {
            IdempotencyLookup::Replay(record) => {
                assert_eq!(record.status, 200);
                assert_eq!(record.body, b"ok");
                assert_eq!(record.request_hash, hash);
            }
            other => panic!("expected replay, got {other:?}"),
        }

        let other_hash = hash_request(b"{\"model\":\"other\"}");
        assert_eq!(
            idem.lookup("vk_a", "rid-1", &other_hash).unwrap(),
            IdempotencyLookup::Conflict {
                stored_hash: hash.clone()
            }
        );
        assert!(matches!(
            idem.store(
                "vk_a",
                "rid-1",
                &other_hash,
                200,
                "application/json",
                b"other".to_vec()
            ),
            Err(IdempotencyError::Conflict { .. })
        ));

        // Different tenants never share a response.
        assert_eq!(
            idem.lookup("vk_b", "rid-1", &hash).unwrap(),
            IdempotencyLookup::Miss
        );
    }

    #[test]
    fn records_expire_after_ttl_and_can_be_reused() {
        let clock = Arc::new(ManualClock::new(1_000));
        let idem = service(clock.clone(), Duration::from_secs(5));
        let first = hash_request(b"first");
        idem.store("admin", "rid", &first, 200, "", b"1".to_vec())
            .unwrap();
        clock.advance(4_999);
        assert!(matches!(
            idem.lookup("admin", "rid", &first).unwrap(),
            IdempotencyLookup::Replay(_)
        ));
        clock.advance(1);
        assert_eq!(
            idem.lookup("admin", "rid", &first).unwrap(),
            IdempotencyLookup::Miss
        );
        let second = hash_request(b"second");
        idem.store("admin", "rid", &second, 201, "", b"2".to_vec())
            .unwrap();
    }

    #[test]
    fn concurrent_stores_with_different_hashes_leave_one_winner() {
        let clock = Arc::new(ManualClock::new(1_000));
        let idem = Arc::new(service(clock, Duration::from_secs(5)));
        let results = thread::scope(|s| {
            let mut handles = Vec::new();
            for i in 0..8 {
                let idem = Arc::clone(&idem);
                handles.push(s.spawn(move || {
                    let hash = hash_request(format!("body-{i}").as_bytes());
                    idem.store("admin", "race", &hash, 200, "", vec![i as u8])
                        .is_ok()
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(results.iter().filter(|ok| **ok).count(), 1);
    }

    #[test]
    fn invalid_inputs_are_rejected() {
        let clock = Arc::new(ManualClock::new(0));
        let idem = service(clock, Duration::from_secs(5));
        assert!(matches!(
            idem.lookup("", "k", "h"),
            Err(IdempotencyError::InvalidKey)
        ));
        assert!(matches!(
            idem.lookup("s", "", "h"),
            Err(IdempotencyError::InvalidKey)
        ));
        assert!(matches!(
            idem.lookup("s", "k", ""),
            Err(IdempotencyError::InvalidRequestHash)
        ));
        assert_eq!(hash_request(b"x").len(), 64);
    }
}
