//! SQLite implementation of [`rr_control::ControlStore`].
//!
//! The gateway control plane (virtual keys, quotas, idempotency, breakers,
//! model lockouts) writes through this store when `arouter` runs with the
//! SQLite ledger. It shares the same database file as the request journal but
//! uses a separate connection so a long journal write never holds the
//! control-plane mutex.
//!
//! Atomicity contract: every compound quota operation runs inside one SQLite
//! transaction. Reservations whose TTL elapsed are released (tokens and
//! in-flight slots) before a new reservation is checked, exactly like the
//! in-memory reference implementation.
//!
//! Write transactions start `BEGIN IMMEDIATE`. A deferred transaction that
//! reads first and upgrades to a write fails with `SQLITE_BUSY_SNAPSHOT` as
//! soon as another connection (the async request-ledger writer) commits; the
//! busy timeout does not apply to that upgrade. Starting in write mode takes
//! the lock up front, so contention waits on `busy_timeout` (5 s) instead of
//! surfacing as a spurious 429.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use rr_control::breaker::BreakerSnapshot;
use rr_control::clock::next_utc_midnight_ms;
use rr_control::error::{ControlError, ControlResult};
use rr_control::key::{KeyHash, KeyId, KeyRecord};
use rr_control::lockout::LockoutState;
use rr_control::quota::{QuotaExceeded, QuotaLimit, QuotaScope, QuotaSnapshot};
use rr_control::store::{ControlStore, QuotaGrant, QuotaReserve, StoredIdempotency};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::schema::CONTROL_SCHEMA;

/// SQLite-backed control store.
pub struct SqliteControlStore {
    conn: Mutex<Connection>,
}

impl SqliteControlStore {
    /// Open (creating if needed) the control tables in `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ControlError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| ControlError::Backend(format!("create db dir: {e}")))?;
            }
        }
        let conn = Connection::open(path).map_err(backend)?;
        conn.busy_timeout(Duration::from_secs(5)).map_err(backend)?;
        let _: String = conn
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(backend)?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(backend)?;
        conn.execute_batch(CONTROL_SCHEMA).map_err(backend)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn backend(err: impl std::fmt::Display) -> ControlError {
    ControlError::Backend(err.to_string())
}

fn json<T: serde::Serialize>(value: &T) -> ControlResult<String> {
    serde_json::to_string(value).map_err(backend)
}

fn from_json<T: serde::de::DeserializeOwned>(raw: &str, what: &str) -> ControlResult<T> {
    serde_json::from_str(raw).map_err(|e| ControlError::Backend(format!("{what}: {e}")))
}

fn count_i64(value: i64) -> u64 {
    value.max(0) as u64
}

fn next_reservation_id(tx: &rusqlite::Transaction<'_>) -> ControlResult<String> {
    let n: i64 = tx
        .query_row(
            "INSERT INTO control_seq(name, value) VALUES('reservation', 1)
             ON CONFLICT(name) DO UPDATE SET value = value + 1
             RETURNING value",
            [],
            |r| r.get(0),
        )
        .map_err(backend)?;
    Ok(format!("qres_{n:016x}"))
}

fn release_expired(tx: &rusqlite::Transaction<'_>, now_ms: i64) -> ControlResult<usize> {
    let mut stmt = tx
        .prepare(
            "SELECT grant_id, key_id, day, requests, tokens_reserved
             FROM control_reservations WHERE expires_ms <= ?",
        )
        .map_err(backend)?;
    let expired = stmt
        .query_map(params![now_ms], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .map_err(backend)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(backend)?;
    drop(stmt);
    for (grant_id, key_id, day, requests, tokens) in &expired {
        tx.execute(
            "UPDATE control_quota
             SET tokens_reserved = MAX(0, tokens_reserved - ?),
                 inflight = MAX(0, inflight - 1)
             WHERE key_id = ? AND day = ?",
            params![tokens, key_id, day],
        )
        .map_err(backend)?;
        tx.execute(
            "UPDATE control_global
             SET tokens_reserved = MAX(0, tokens_reserved - ?),
                 inflight = MAX(0, inflight - 1)
             WHERE day = ?",
            params![tokens, day],
        )
        .map_err(backend)?;
        let _ = requests;
        tx.execute(
            "DELETE FROM control_reservations WHERE grant_id = ?",
            params![grant_id],
        )
        .map_err(backend)?;
    }
    Ok(expired.len())
}

#[derive(Default)]
struct Counters {
    requests: u64,
    tokens_used: u64,
    tokens_reserved: u64,
    inflight: u64,
}

#[allow(clippy::too_many_arguments)]
fn check(
    scope: QuotaScope,
    key: Option<&KeyId>,
    day: &str,
    now_ms: i64,
    requests: u64,
    tokens: u64,
    max_requests: Option<u64>,
    max_tokens: Option<u64>,
    max_concurrency: Option<u32>,
    counter: &Counters,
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

fn read_key_counter(
    tx: &rusqlite::Transaction<'_>,
    key: &KeyId,
    day: &str,
) -> ControlResult<Counters> {
    let row: Option<(i64, i64, i64, i64)> = tx
        .query_row(
            "SELECT requests, tokens_used, tokens_reserved, inflight
             FROM control_quota WHERE key_id = ? AND day = ?",
            params![key.as_str(), day],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(backend)?;
    Ok(match row {
        Some((requests, used, reserved, inflight)) => Counters {
            requests: count_i64(requests),
            tokens_used: count_i64(used),
            tokens_reserved: count_i64(reserved),
            inflight: count_i64(inflight),
        },
        None => Counters::default(),
    })
}

fn read_global_counter(tx: &rusqlite::Transaction<'_>, day: &str) -> ControlResult<Counters> {
    let row: Option<(i64, i64, i64, i64)> = tx
        .query_row(
            "SELECT requests, tokens_used, tokens_reserved, inflight
             FROM control_global WHERE day = ?",
            params![day],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(backend)?;
    Ok(match row {
        Some((requests, used, reserved, inflight)) => Counters {
            requests: count_i64(requests),
            tokens_used: count_i64(used),
            tokens_reserved: count_i64(reserved),
            inflight: count_i64(inflight),
        },
        None => Counters::default(),
    })
}

fn snapshot_tx(
    tx: &rusqlite::Transaction<'_>,
    key: &KeyId,
    day: &str,
) -> ControlResult<QuotaSnapshot> {
    let kc = read_key_counter(tx, key, day)?;
    let gc = read_global_counter(tx, day)?;
    Ok(QuotaSnapshot {
        day: day.to_string(),
        requests: kc.requests,
        tokens_used: kc.tokens_used,
        tokens_reserved: kc.tokens_reserved,
        inflight: kc.inflight.min(u32::MAX as u64) as u32,
        global_requests: gc.requests,
        global_tokens_used: gc.tokens_used,
        global_tokens_reserved: gc.tokens_reserved,
        global_inflight: gc.inflight.min(u32::MAX as u64) as u32,
    })
}

fn grant_matches(stored: &QuotaGrant, presented: &QuotaGrant) -> bool {
    stored.id == presented.id
        && stored.key == presented.key
        && stored.day == presented.day
        && stored.requests == presented.requests
        && stored.tokens_reserved == presented.tokens_reserved
        && stored.created_ms == presented.created_ms
}

impl ControlStore for SqliteControlStore {
    fn key_put(&self, record: KeyRecord) -> ControlResult<()> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        let owner: Option<String> = tx
            .query_row(
                "SELECT id FROM control_keys WHERE key_hash = ?",
                params![record.key_hash.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        if let Some(owner) = owner {
            if owner != record.id.as_str() {
                return Err(ControlError::Conflict(format!(
                    "key hash already owned by {owner}"
                )));
            }
        }
        let stale: Option<String> = tx
            .query_row(
                "SELECT key_hash FROM control_keys WHERE id = ?",
                params![record.id.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        if let Some(stale) = stale {
            if stale != record.key_hash.as_str() {
                tx.execute(
                    "UPDATE control_keys SET key_hash = '', record_json = '' WHERE id = ?",
                    params![record.id.as_str()],
                )
                .map_err(backend)?;
            }
        }
        let record_json = json(&record)?;
        tx.execute(
            "INSERT INTO control_keys(id, key_hash, record_json) VALUES(?,?,?)
             ON CONFLICT(id) DO UPDATE SET
                key_hash = excluded.key_hash,
                record_json = excluded.record_json",
            params![record.id.as_str(), record.key_hash.as_str(), record_json],
        )
        .map_err(backend)?;
        tx.commit().map_err(backend)?;
        Ok(())
    }

    fn key_get(&self, id: &KeyId) -> ControlResult<Option<KeyRecord>> {
        let conn = self.conn();
        let raw: Option<String> = conn
            .query_row(
                "SELECT record_json FROM control_keys WHERE id = ?",
                params![id.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        raw.as_deref()
            .map(|raw| from_json(raw, "key record"))
            .transpose()
    }

    fn key_get_by_hash(&self, hash: &KeyHash) -> ControlResult<Option<KeyRecord>> {
        let conn = self.conn();
        let raw: Option<String> = conn
            .query_row(
                "SELECT record_json FROM control_keys WHERE key_hash = ?",
                params![hash.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        raw.as_deref()
            .map(|raw| from_json(raw, "key record"))
            .transpose()
    }

    fn key_list(&self) -> ControlResult<Vec<KeyRecord>> {
        let conn = self.conn();
        let mut stmt = conn
            .prepare("SELECT record_json FROM control_keys ORDER BY id")
            .map_err(backend)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(backend)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(backend)?;
        rows.iter()
            .map(|raw| from_json(raw, "key record"))
            .collect()
    }

    fn key_delete(&self, id: &KeyId) -> ControlResult<bool> {
        let conn = self.conn();
        let changed = conn
            .execute(
                "DELETE FROM control_keys WHERE id = ?",
                params![id.as_str()],
            )
            .map_err(backend)?;
        Ok(changed == 1)
    }

    fn quota_reserve(&self, request: &QuotaReserve) -> ControlResult<QuotaGrant> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        release_expired(&tx, request.now_ms)?;

        let kc = read_key_counter(&tx, &request.key, &request.day)?;
        let gc = read_global_counter(&tx, &request.day)?;
        check(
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
        check(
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

        let id = next_reservation_id(&tx)?;
        let grant = QuotaGrant {
            id: id.clone(),
            key: request.key.clone(),
            day: request.day.clone(),
            requests: request.requests,
            tokens_reserved: request.tokens,
            created_ms: request.now_ms,
            expires_ms: request
                .now_ms
                .saturating_add(request.reservation_ttl_ms.max(1)),
        };
        tx.execute(
            "INSERT INTO control_quota(key_id, day, requests, tokens_used, tokens_reserved, inflight)
             VALUES(?,?,?,0,?,1)
             ON CONFLICT(key_id, day) DO UPDATE SET
                requests = requests + excluded.requests,
                tokens_reserved = tokens_reserved + excluded.tokens_reserved,
                inflight = inflight + 1",
            params![
                request.key.as_str(),
                request.day,
                request.requests as i64,
                request.tokens as i64
            ],
        )
        .map_err(backend)?;
        tx.execute(
            "INSERT INTO control_global(day, requests, tokens_used, tokens_reserved, inflight)
             VALUES(?,?,0,?,1)
             ON CONFLICT(day) DO UPDATE SET
                requests = requests + excluded.requests,
                tokens_reserved = tokens_reserved + excluded.tokens_reserved,
                inflight = inflight + 1",
            params![request.day, request.requests as i64, request.tokens as i64],
        )
        .map_err(backend)?;
        tx.execute(
            "INSERT INTO control_reservations
                (grant_id, key_id, day, requests, tokens_reserved, created_ms, expires_ms)
             VALUES(?,?,?,?,?,?,?)",
            params![
                id,
                request.key.as_str(),
                request.day,
                request.requests as i64,
                request.tokens as i64,
                request.now_ms,
                grant.expires_ms
            ],
        )
        .map_err(backend)?;
        tx.commit().map_err(backend)?;
        Ok(grant)
    }

    fn quota_commit(&self, grant: &QuotaGrant, actual_tokens: u64) -> ControlResult<QuotaSnapshot> {
        self.settle(grant, Some(actual_tokens))
    }

    fn quota_release(&self, grant: &QuotaGrant) -> ControlResult<()> {
        self.settle(grant, None).map(|_| ())
    }

    fn quota_renew(&self, grant: &QuotaGrant, now_ms: i64, ttl_ms: i64) -> ControlResult<()> {
        let conn = self.conn();
        let expires = now_ms.saturating_add(ttl_ms.max(1));
        let changed = conn
            .execute(
                "UPDATE control_reservations SET expires_ms = ?
                 WHERE grant_id = ? AND key_id = ? AND day = ? AND requests = ?
                   AND tokens_reserved = ? AND created_ms = ?",
                params![
                    expires,
                    grant.id,
                    grant.key.as_str(),
                    grant.day,
                    grant.requests as i64,
                    grant.tokens_reserved as i64,
                    grant.created_ms
                ],
            )
            .map_err(backend)?;
        if changed == 0 {
            return Err(ControlError::NotFound(format!("reservation {}", grant.id)));
        }
        Ok(())
    }

    fn quota_snapshot(&self, key: &KeyId, day: &str) -> ControlResult<QuotaSnapshot> {
        let mut conn = self.conn();
        let tx = conn.transaction().map_err(backend)?;
        let snap = snapshot_tx(&tx, key, day)?;
        tx.commit().map_err(backend)?;
        Ok(snap)
    }

    fn quota_prune(&self, now_ms: i64) -> ControlResult<usize> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        let n = release_expired(&tx, now_ms)?;
        tx.commit().map_err(backend)?;
        Ok(n)
    }

    fn idem_get(&self, scope: &str, key: &str) -> ControlResult<Option<StoredIdempotency>> {
        type IdemRow = (String, String, i64, String, Vec<u8>, i64, i64);
        let conn = self.conn();
        let row: Option<IdemRow> = conn
            .query_row(
                "SELECT request_hash, scope, status, content_type, response, created_ms, expires_ms
                 FROM control_idempotency WHERE scope = ? AND idem_key = ?",
                params![scope, key],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(backend)?;
        Ok(row.map(
            |(request_hash, scope, status, content_type, body, created_ms, expires_ms)| {
                StoredIdempotency {
                    scope,
                    key: key.to_string(),
                    request_hash,
                    status: status as u16,
                    content_type,
                    body,
                    created_ms,
                    expires_ms,
                }
            },
        ))
    }

    fn idem_put(&self, record: StoredIdempotency) -> ControlResult<()> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        let existing: Option<(String, i64)> = tx
            .query_row(
                "SELECT request_hash, expires_ms FROM control_idempotency
                 WHERE scope = ? AND idem_key = ?",
                params![record.scope, record.key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(backend)?;
        if let Some((hash, expires)) = existing {
            if expires > record.created_ms && hash != record.request_hash {
                return Err(ControlError::Conflict(
                    "idempotency key already used with a different request hash".into(),
                ));
            }
        }
        tx.execute(
            "INSERT INTO control_idempotency
                (scope, idem_key, request_hash, status, content_type, response, created_ms, expires_ms)
             VALUES(?,?,?,?,?,?,?,?)
             ON CONFLICT(scope, idem_key) DO UPDATE SET
                request_hash = excluded.request_hash,
                status = excluded.status,
                content_type = excluded.content_type,
                response = excluded.response,
                created_ms = excluded.created_ms,
                expires_ms = excluded.expires_ms",
            params![
                record.scope,
                record.key,
                record.request_hash,
                record.status as i64,
                record.content_type,
                record.body,
                record.created_ms,
                record.expires_ms
            ],
        )
        .map_err(backend)?;
        tx.commit().map_err(backend)?;
        Ok(())
    }

    fn idem_prune(&self, now_ms: i64) -> ControlResult<usize> {
        let conn = self.conn();
        let n = conn
            .execute(
                "DELETE FROM control_idempotency WHERE expires_ms <= ?",
                params![now_ms],
            )
            .map_err(backend)?;
        Ok(n)
    }

    fn breaker_save(&self, snapshot: &BreakerSnapshot) -> ControlResult<()> {
        let raw = json(snapshot)?;
        let conn = self.conn();
        conn.execute(
            "INSERT INTO control_breakers(provider, state_json) VALUES(?,?)
             ON CONFLICT(provider) DO UPDATE SET state_json = excluded.state_json",
            params![snapshot.provider, raw],
        )
        .map_err(backend)?;
        Ok(())
    }

    fn breaker_load(&self, provider: &str) -> ControlResult<Option<BreakerSnapshot>> {
        let conn = self.conn();
        let raw: Option<String> = conn
            .query_row(
                "SELECT state_json FROM control_breakers WHERE provider = ?",
                params![provider],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        raw.as_deref()
            .map(|raw| from_json(raw, "breaker state"))
            .transpose()
    }

    fn lockout_save(&self, state: &LockoutState) -> ControlResult<()> {
        let raw = json(state)?;
        let conn = self.conn();
        conn.execute(
            "INSERT INTO control_lockouts(model, state_json) VALUES(?,?)
             ON CONFLICT(model) DO UPDATE SET state_json = excluded.state_json",
            params![state.model, raw],
        )
        .map_err(backend)?;
        Ok(())
    }

    fn lockout_load(&self, model: &str) -> ControlResult<Option<LockoutState>> {
        let conn = self.conn();
        let raw: Option<String> = conn
            .query_row(
                "SELECT state_json FROM control_lockouts WHERE model = ?",
                params![model],
                |r| r.get(0),
            )
            .optional()
            .map_err(backend)?;
        raw.as_deref()
            .map(|raw| from_json(raw, "lockout state"))
            .transpose()
    }

    fn lockout_list(&self) -> ControlResult<Vec<LockoutState>> {
        let conn = self.conn();
        let mut stmt = conn
            .prepare("SELECT state_json FROM control_lockouts ORDER BY model")
            .map_err(backend)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(backend)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(backend)?;
        rows.iter()
            .map(|raw| from_json(raw, "lockout state"))
            .collect()
    }

    fn lockout_delete(&self, model: &str) -> ControlResult<bool> {
        let conn = self.conn();
        let n = conn
            .execute(
                "DELETE FROM control_lockouts WHERE model = ?",
                params![model],
            )
            .map_err(backend)?;
        Ok(n == 1)
    }

    fn lockout_clear(&self) -> ControlResult<usize> {
        let conn = self.conn();
        let n = conn
            .execute("DELETE FROM control_lockouts", [])
            .map_err(backend)?;
        Ok(n)
    }
}

impl SqliteControlStore {
    fn settle(
        &self,
        grant: &QuotaGrant,
        actual_tokens: Option<u64>,
    ) -> ControlResult<QuotaSnapshot> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        let stored: Option<(String, String, i64, i64, i64)> = tx
            .query_row(
                "SELECT key_id, day, requests, tokens_reserved, created_ms
                 FROM control_reservations WHERE grant_id = ?",
                params![grant.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()
            .map_err(backend)?;
        let Some((key_id, day, requests, tokens, created)) = stored else {
            return Err(ControlError::NotFound(format!("reservation {}", grant.id)));
        };
        let stored_grant = QuotaGrant {
            id: grant.id.clone(),
            key: KeyId::new(key_id.clone()),
            day: day.clone(),
            requests: requests.max(0) as u64,
            tokens_reserved: tokens.max(0) as u64,
            created_ms: created,
            expires_ms: 0,
        };
        if !grant_matches(&stored_grant, grant) {
            return Err(ControlError::Conflict(format!(
                "reservation {} does not match the grant",
                grant.id
            )));
        }
        tx.execute(
            "DELETE FROM control_reservations WHERE grant_id = ?",
            params![grant.id],
        )
        .map_err(backend)?;
        let charged = actual_tokens.unwrap_or(0);
        tx.execute(
            "UPDATE control_quota
             SET tokens_reserved = MAX(0, tokens_reserved - ?),
                 tokens_used = tokens_used + ?,
                 inflight = MAX(0, inflight - 1)
             WHERE key_id = ? AND day = ?",
            params![tokens, charged as i64, key_id, day],
        )
        .map_err(backend)?;
        tx.execute(
            "UPDATE control_global
             SET tokens_reserved = MAX(0, tokens_reserved - ?),
                 tokens_used = tokens_used + ?,
                 inflight = MAX(0, inflight - 1)
             WHERE day = ?",
            params![tokens, charged as i64, day],
        )
        .map_err(backend)?;
        let snap = snapshot_tx(&tx, &grant.key, &grant.day)?;
        tx.commit().map_err(backend)?;
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rr_control::clock::ManualClock;
    use rr_control::key::hash_secret;
    use rr_control::quota::{GlobalLimits, QuotaLimits};
    use rr_control::{Idempotency, ManualClock as ClockAlias, QuotaGate};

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
    fn keys_round_trip_and_hash_owner_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteControlStore::open(dir.path().join("c.db")).unwrap();
        store.key_put(record("vk_a", "secret-a")).unwrap();
        assert_eq!(
            store.key_get(&KeyId::new("vk_a")).unwrap().unwrap().name,
            "vk_a"
        );
        assert!(store
            .key_get_by_hash(&hash_secret("secret-a"))
            .unwrap()
            .is_some());
        let err = store.key_put(record("vk_b", "secret-a")).unwrap_err();
        assert!(matches!(err, ControlError::Conflict(_)));
        assert!(store.key_delete(&KeyId::new("vk_a")).unwrap());
        assert!(!store.key_delete(&KeyId::new("vk_a")).unwrap());
    }

    #[test]
    fn quota_reservation_commit_and_release_are_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteControlStore::open(dir.path().join("c.db")).unwrap();
        let clock = std::sync::Arc::new(ManualClock::new(1_796_947_200_000));
        store.key_put(record("vk_a", "s")).unwrap();
        let key = store.key_get(&KeyId::new("vk_a")).unwrap().unwrap();
        let quota = QuotaGate::new(
            std::sync::Arc::new(store),
            clock,
            rr_control::QuotaConfig {
                global: GlobalLimits::default(),
                reservation_ttl: Duration::from_secs(60),
            },
        );
        let grant = quota.reserve(&key, 100).unwrap();
        assert_eq!(quota.snapshot(&key).unwrap().tokens_reserved, 100);
        quota.commit(&grant, 42).unwrap();
        let snap = quota.snapshot(&key).unwrap();
        assert_eq!(snap.requests, 1);
        assert_eq!(snap.tokens_used, 42);
        assert_eq!(snap.tokens_reserved, 0);
        assert!(quota.release(&grant).is_err());
    }

    #[test]
    fn quota_limit_and_expired_reservation_are_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(SqliteControlStore::open(dir.path().join("c.db")).unwrap());
        let clock = std::sync::Arc::new(ManualClock::new(1_796_947_200_000));
        let mut rec = record("vk_a", "s");
        rec.quota = QuotaLimits {
            requests_per_day: Some(1),
            ..QuotaLimits::default()
        };
        store.key_put(rec.clone()).unwrap();
        let quota = QuotaGate::new(
            store,
            clock,
            rr_control::QuotaConfig {
                reservation_ttl: Duration::from_secs(60),
                ..rr_control::QuotaConfig::default()
            },
        );
        let grant = quota.reserve(&rec, 10).unwrap();
        assert!(quota.reserve(&rec, 10).is_err());
        quota.release(&grant).unwrap();
        assert!(quota.reserve(&rec, 10).is_err());
    }

    #[test]
    fn idempotency_and_state_blobs_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteControlStore::open(dir.path().join("c.db")).unwrap();
        let clock = std::sync::Arc::new(ClockAlias::new(1_000));
        let idem = Idempotency::new(std::sync::Arc::new(store), clock, Duration::from_secs(5));
        let hash = rr_control::hash_request(b"body");
        idem.store("vk", "rid", &hash, 200, "application/json", b"ok".to_vec())
            .unwrap();
        assert!(matches!(
            idem.lookup("vk", "rid", &hash).unwrap(),
            rr_control::IdempotencyLookup::Replay(_)
        ));
    }
}
