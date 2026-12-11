//! Virtual API keys: generation, SHA-256 storage, scopes, expiry and
//! verification.
//!
//! Invariants:
//! * A generated secret is returned exactly once; [`KeyRecord`] carries only
//!   its SHA-256 hash, so persistence can never leak plaintext.
//! * Verification hashes the presented bearer and looks the record up by hash.
//!   There is no plaintext comparison anywhere.
//! * A key is valid only when enabled, unexpired, holding the endpoint scope,
//!   and (when the record has a model allowlist) allowing the requested model.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::clock::Clock;
use crate::error::ControlError;
use crate::quota::QuotaLimits;
use crate::store::ControlStore;

/// Prefix on every generated virtual key.
pub const KEY_PREFIX: &str = "sk-rr-";
/// Entropy in a generated secret, in bytes.
pub const KEY_ENTROPY_BYTES: usize = 32;

/// Stable virtual-key id (`vk_` + 16 hex), never secret.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KeyId(String);

impl KeyId {
    /// Wrap an existing id.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Borrow as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for KeyId {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl From<String> for KeyId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

/// Hex SHA-256 of a virtual-key secret. This is the only on-disk key identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KeyHash(String);

impl KeyHash {
    /// Wrap an already-hashed value.
    pub fn new(hash: impl Into<String>) -> Self {
        Self(hash.into())
    }

    /// Borrow as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for KeyHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Endpoint capability granted to a virtual key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    /// `/v1/chat/completions`.
    Chat,
    /// `/v1/responses` and `/responses`.
    Responses,
    /// `GET /v1/models`.
    Models,
    /// Management/admin surface. Never implied by an empty scope set.
    Admin,
}

impl Scope {
    /// Scopes an empty [`ScopeSet`] implicitly grants (Go had no scopes, so
    /// migrated keys keep data-plane access).
    pub const DATA_PLANE: [Scope; 3] = [Scope::Chat, Scope::Responses, Scope::Models];

    /// Stable name used in config and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Responses => "responses",
            Self::Models => "models",
            Self::Admin => "admin",
        }
    }
}

/// Set of scopes attached to a key.
pub type ScopeSet = BTreeSet<Scope>;

/// Build the default data-plane scope set.
pub fn data_plane_scopes() -> ScopeSet {
    Scope::DATA_PLANE.iter().copied().collect()
}

/// Persisted key metadata. Deliberately contains no secret.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeyRecord {
    /// Stable id (`vk_...`).
    pub id: KeyId,
    /// Human label.
    pub name: String,
    /// SHA-256 of the secret.
    pub key_hash: KeyHash,
    /// Granted scopes. Empty means [`Scope::DATA_PLANE`] only.
    #[serde(default)]
    pub scopes: ScopeSet,
    /// Model allowlist. Empty (or an entry `"*"`) means every model.
    #[serde(default)]
    pub models: Vec<String>,
    /// Soft revocation; persisted state survives config reloads.
    #[serde(default)]
    pub disabled: bool,
    /// Unix seconds after which the key is invalid.
    #[serde(default)]
    pub expires_at: Option<i64>,
    /// Unix seconds when the key was created.
    #[serde(default)]
    pub created_at: i64,
    /// Daily budgets and concurrency cap.
    #[serde(default)]
    pub quota: QuotaLimits,
    /// Lifetime spend cap in USD cents. Zero means unlimited (Go `budget_usd`).
    #[serde(default)]
    pub budget_cents: i64,
    /// Lifetime spend charged to this key, USD cents.
    #[serde(default)]
    pub spent_cents: i64,
    /// Exclude this key's requests from detailed logging (Go `no_log`).
    #[serde(default)]
    pub no_log: bool,
}

impl KeyRecord {
    /// Whether the record grants `scope`. An empty set grants the three
    /// data-plane scopes but never [`Scope::Admin`].
    pub fn allows_scope(&self, scope: Scope) -> bool {
        if self.scopes.is_empty() {
            return matches!(scope, Scope::Chat | Scope::Responses | Scope::Models);
        }
        self.scopes.contains(&scope)
    }

    /// Whether the record allows `model`. Empty allowlist means all models.
    pub fn allows_model(&self, model: &str) -> bool {
        self.models.is_empty()
            || self
                .models
                .iter()
                .any(|allowed| allowed == "*" || allowed == model)
    }

    /// Whether the expiry instant has passed at `now_ms`.
    pub fn is_expired(&self, now_ms: i64) -> bool {
        match self.expires_at {
            Some(secs) => now_ms >= secs.saturating_mul(1000),
            None => false,
        }
    }
}

/// Specification for [`KeyService::issue`] / [`KeyService::register`].
#[derive(Clone, Debug)]
pub struct NewKey {
    /// Optional explicit id (migration); otherwise one is generated.
    pub id: Option<KeyId>,
    /// Human label.
    pub name: String,
    /// Granted scopes (defaults to the data plane).
    pub scopes: ScopeSet,
    /// Model allowlist (empty means all).
    pub models: Vec<String>,
    /// Expiry in Unix seconds.
    pub expires_at: Option<i64>,
    /// Daily budgets.
    pub quota: QuotaLimits,
    /// Lifetime spend cap in USD cents (zero = unlimited).
    pub budget_cents: i64,
    /// Request-log exclusion.
    pub no_log: bool,
}

impl Default for NewKey {
    fn default() -> Self {
        Self {
            id: None,
            name: String::new(),
            scopes: data_plane_scopes(),
            models: Vec::new(),
            expires_at: None,
            quota: QuotaLimits::default(),
            budget_cents: 0,
            no_log: false,
        }
    }
}

impl NewKey {
    /// Data-plane key with a label.
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }
}

/// A freshly issued key. `secret` is shown once and is not stored.
#[derive(Clone)]
pub struct IssuedKey {
    /// Plaintext bearer. Give it to the client and drop it.
    pub secret: String,
    /// Persisted record (hash only).
    pub record: KeyRecord,
}

impl fmt::Debug for IssuedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssuedKey")
            .field("secret", &self.masked())
            .field("record", &self.record)
            .finish()
    }
}

impl IssuedKey {
    /// Log-safe masked secret.
    pub fn masked(&self) -> String {
        mask_secret(&self.secret)
    }
}

/// Key creation failure.
#[derive(Debug, Error)]
pub enum KeyError {
    /// OS randomness unavailable.
    #[error("randomness unavailable: {0}")]
    Rng(String),
    /// Invalid specification or mismatched stored record.
    #[error("invalid key: {0}")]
    Invalid(String),
    /// Persistence failure.
    #[error(transparent)]
    Control(#[from] ControlError),
}

/// Why a presented bearer was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KeyAuthError {
    /// No bearer value.
    #[error("missing bearer token")]
    Missing,
    /// Hash is not in the store.
    #[error("invalid API key")]
    Unknown,
    /// Administratively disabled.
    #[error("API key disabled")]
    Disabled,
    /// Past its expiry instant.
    #[error("API key expired")]
    Expired,
    /// Missing the endpoint scope.
    #[error("API key lacks scope {}", required.as_str())]
    Scope {
        /// Required scope.
        required: Scope,
    },
    /// Model outside the key's allowlist.
    #[error("model {model:?} is not allowed for this API key")]
    Model {
        /// Requested model.
        model: String,
    },
    /// Lifetime spend cap reached.
    #[error("API key spend budget exhausted: used {used} of {limit} cents")]
    Budget {
        /// Configured cap, USD cents.
        limit: i64,
        /// Spend already charged, USD cents.
        used: i64,
    },
    /// Persistence failure; treat as `500`, never as a bad key.
    #[error(transparent)]
    Control(#[from] ControlError),
}

impl KeyAuthError {
    /// HTTP status the data plane should answer with.
    pub fn http_status(&self) -> u16 {
        match self {
            Self::Missing | Self::Unknown | Self::Disabled | Self::Expired => 401,
            Self::Scope { .. } | Self::Model { .. } => 403,
            Self::Budget { .. } => 429,
            Self::Control(_) => 500,
        }
    }

    /// OpenAI error `type`.
    pub fn error_type(&self) -> &'static str {
        match self {
            Self::Budget { .. } => "rate_limit_error",
            Self::Control(_) => "server_error",
            _ => "invalid_request_error",
        }
    }

    /// Stable OpenAI error `code`.
    pub fn openai_code(&self) -> &'static str {
        match self {
            Self::Missing | Self::Unknown | Self::Disabled | Self::Expired => "unauthorized",
            Self::Scope { .. } | Self::Model { .. } => "forbidden",
            Self::Budget { .. } => "rate_limit",
            Self::Control(_) => "internal_error",
        }
    }
}

/// Virtual-key service over a [`ControlStore`].
pub struct KeyService {
    store: Arc<dyn ControlStore>,
    clock: Arc<dyn Clock>,
}

impl KeyService {
    /// Build over a shared store and injectable clock.
    pub fn new(store: Arc<dyn ControlStore>, clock: Arc<dyn Clock>) -> Self {
        Self { store, clock }
    }

    /// Build over a shared store with the system clock.
    pub fn with_system_clock(store: Arc<dyn ControlStore>) -> Self {
        Self::new(store, Arc::new(crate::clock::SystemClock))
    }

    /// Generate a new secret and persist its hash.
    pub fn issue(&self, spec: NewKey) -> Result<IssuedKey, KeyError> {
        let secret = generate_secret()?;
        let record = self.build_record(&secret, spec)?;
        self.store.key_put(record.clone())?;
        Ok(IssuedKey { secret, record })
    }

    /// Import a known secret (config/legacy migration), persisting only its
    /// hash. The secret is not stored by this crate.
    pub fn register(&self, secret: impl Into<String>, spec: NewKey) -> Result<KeyRecord, KeyError> {
        let secret = secret.into();
        if secret.is_empty() {
            return Err(KeyError::Invalid("secret must not be empty".into()));
        }
        let record = self.build_record(&secret, spec)?;
        self.store.key_put(record.clone())?;
        Ok(record)
    }

    /// Verify a presented bearer for `scope` and, when supplied, `model`.
    pub fn verify(
        &self,
        secret: &str,
        scope: Scope,
        model: Option<&str>,
    ) -> Result<KeyRecord, KeyAuthError> {
        if secret.is_empty() {
            return Err(KeyAuthError::Missing);
        }
        let hash = hash_secret(secret);
        let record = self
            .store
            .key_get_by_hash(&hash)?
            .ok_or(KeyAuthError::Unknown)?;
        if record.disabled {
            return Err(KeyAuthError::Disabled);
        }
        if record.is_expired(self.clock.now_ms()) {
            return Err(KeyAuthError::Expired);
        }
        if record.budget_cents > 0 && record.spent_cents >= record.budget_cents {
            return Err(KeyAuthError::Budget {
                limit: record.budget_cents,
                used: record.spent_cents,
            });
        }
        if !record.allows_scope(scope) {
            return Err(KeyAuthError::Scope { required: scope });
        }
        if let Some(model) = model {
            if !record.allows_model(model) {
                return Err(KeyAuthError::Model {
                    model: model.to_string(),
                });
            }
        }
        Ok(record)
    }

    /// Fetch a record by id.
    pub fn get(&self, id: &KeyId) -> Result<Option<KeyRecord>, ControlError> {
        self.store.key_get(id)
    }

    /// List all keys (records contain hashes, never secrets).
    pub fn list(&self) -> Result<Vec<KeyRecord>, ControlError> {
        self.store.key_list()
    }

    /// Disable or re-enable a key.
    pub fn set_disabled(&self, id: &KeyId, disabled: bool) -> Result<KeyRecord, ControlError> {
        let mut record = self
            .store
            .key_get(id)?
            .ok_or_else(|| ControlError::NotFound(format!("key {id}")))?;
        record.disabled = disabled;
        self.store.key_put(record.clone())?;
        Ok(record)
    }

    /// Delete a key. Returns `false` when it did not exist.
    pub fn delete(&self, id: &KeyId) -> Result<bool, ControlError> {
        self.store.key_delete(id)
    }

    fn build_record(&self, secret: &str, spec: NewKey) -> Result<KeyRecord, KeyError> {
        let id = match spec.id {
            Some(id) => id,
            None => KeyId::new(format!("vk_{}", random_hex(8)?)),
        };
        let now_s = self.clock.now_ms() / 1000;
        Ok(KeyRecord {
            id,
            name: spec.name,
            key_hash: hash_secret(secret),
            scopes: spec.scopes,
            models: spec.models,
            disabled: false,
            expires_at: spec.expires_at,
            created_at: now_s,
            quota: spec.quota,
            budget_cents: spec.budget_cents.max(0),
            spent_cents: 0,
            no_log: spec.no_log,
        })
    }
}

/// SHA-256 of a secret, lowercase hex.
pub fn hash_secret(secret: &str) -> KeyHash {
    KeyHash(to_hex(&Sha256::digest(secret.as_bytes())))
}

/// Constant-time check of a secret against a stored hash.
pub fn verify_secret(secret: &str, expected: &KeyHash) -> bool {
    let actual = hash_secret(secret);
    constant_time_eq(actual.as_str().as_bytes(), expected.as_str().as_bytes())
}

/// Generate a secret: `sk-rr-` followed by 32 random bytes as hex.
pub fn generate_secret() -> Result<String, KeyError> {
    Ok(format!("{KEY_PREFIX}{}", random_hex(KEY_ENTROPY_BYTES)?))
}

/// Mask a secret for logs (`sk-rr-...abcd`).
pub fn mask_secret(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() <= 12 {
        return "****".into();
    }
    let head: String = chars[..6].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}...{tail}")
}

fn random_hex(bytes: usize) -> Result<String, KeyError> {
    let mut buf = vec![0u8; bytes];
    getrandom::getrandom(&mut buf).map_err(|e| KeyError::Rng(e.to_string()))?;
    Ok(to_hex(&buf))
}

pub(crate) fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::clock::ManualClock;
    use crate::store::MemoryControlStore;

    fn service(clock: Arc<ManualClock>) -> KeyService {
        let store: Arc<dyn ControlStore> = Arc::new(MemoryControlStore::new());
        KeyService::new(store, clock)
    }

    #[test]
    fn generated_keys_are_hashed_and_verifiable() {
        let clock = Arc::new(ManualClock::new(1_796_947_200_000));
        let svc = service(clock);
        let issued = svc.issue(NewKey::named("client-a")).unwrap();

        assert!(issued.secret.starts_with(KEY_PREFIX));
        assert_eq!(
            issued.secret.len(),
            KEY_PREFIX.len() + KEY_ENTROPY_BYTES * 2
        );
        assert_eq!(issued.record.key_hash, hash_secret(&issued.secret));
        assert_ne!(issued.record.key_hash.as_str(), issued.secret.as_str());
        assert!(verify_secret(&issued.secret, &issued.record.key_hash));
        assert!(!verify_secret("sk-rr-other", &issued.record.key_hash));
        assert!(
            !format!("{issued:?}").contains(&issued.secret),
            "Debug must never print the full secret"
        );

        let again = svc.issue(NewKey::named("client-b")).unwrap();
        assert_ne!(issued.secret, again.secret);
        assert_ne!(issued.record.id, again.record.id);

        let record = svc
            .verify(&issued.secret, Scope::Chat, Some("any-model"))
            .unwrap();
        assert_eq!(record.id, issued.record.id);
        assert_eq!(
            svc.verify("sk-rr-nope", Scope::Chat, None)
                .unwrap_err()
                .http_status(),
            401
        );
        assert_eq!(
            svc.verify("sk-rr-nope", Scope::Chat, None)
                .unwrap_err()
                .openai_code(),
            "unauthorized"
        );
    }

    #[test]
    fn disabled_and_expired_keys_are_rejected() {
        let clock = Arc::new(ManualClock::new(1_796_947_200_000));
        let svc = service(clock.clone());
        let issued = svc.issue(NewKey::named("short-lived")).unwrap();

        svc.set_disabled(&issued.record.id, true).unwrap();
        assert!(matches!(
            svc.verify(&issued.secret, Scope::Chat, None),
            Err(KeyAuthError::Disabled)
        ));
        svc.set_disabled(&issued.record.id, false).unwrap();
        assert!(svc.verify(&issued.secret, Scope::Chat, None).is_ok());

        let expiring = svc
            .issue(NewKey {
                expires_at: Some((clock.now_ms() / 1000) + 5),
                ..NewKey::named("expiring")
            })
            .unwrap();
        clock.advance(5_001);
        assert!(matches!(
            svc.verify(&expiring.secret, Scope::Chat, None),
            Err(KeyAuthError::Expired)
        ));
    }

    #[test]
    fn scopes_and_model_allowlists_are_enforced() {
        let clock = Arc::new(ManualClock::new(1_796_947_200_000));
        let svc = service(clock);
        let chat_only = svc
            .issue(NewKey {
                scopes: [Scope::Chat].into_iter().collect(),
                models: vec!["fast-model".into()],
                ..NewKey::named("restricted")
            })
            .unwrap();

        assert!(svc
            .verify(&chat_only.secret, Scope::Chat, Some("fast-model"))
            .is_ok());
        assert!(matches!(
            svc.verify(&chat_only.secret, Scope::Models, None),
            Err(KeyAuthError::Scope {
                required: Scope::Models
            })
        ));
        assert!(matches!(
            svc.verify(&chat_only.secret, Scope::Chat, Some("other")),
            Err(KeyAuthError::Model { .. })
        ));

        // Empty scopes keep Go data-plane parity but never grant admin.
        let migrated = svc.issue(NewKey::named("migrated")).unwrap();
        assert!(svc.verify(&migrated.secret, Scope::Chat, None).is_ok());
        assert!(matches!(
            svc.verify(&migrated.secret, Scope::Admin, None),
            Err(KeyAuthError::Scope {
                required: Scope::Admin
            })
        ));
    }

    #[test]
    fn register_hashes_existing_secret_without_storing_it() {
        let clock = Arc::new(ManualClock::new(1_796_947_200_000));
        let svc = service(clock);
        let record = svc
            .register("legacy-secret-value", NewKey::named("legacy"))
            .unwrap();
        assert_eq!(record.key_hash, hash_secret("legacy-secret-value"));
        assert!(svc.verify("legacy-secret-value", Scope::Chat, None).is_ok());
        assert_eq!(mask_secret("sk-rr-0123456789abcdef"), "sk-rr-...cdef");
    }
}
