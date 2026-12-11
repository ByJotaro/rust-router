//! Shared control-plane error type.
//!
//! A [`ControlError::Quota`] carries the full [`QuotaExceeded`] record so the
//! gateway can emit the OpenAI-shaped `429` without re-deriving which budget
//! was hit, what it was, or when it resets. Storage failures stay distinct so
//! a store hiccup is never reported to a client as "quota exhausted".

use thiserror::Error;

use crate::quota::QuotaExceeded;

/// Result alias for control-store operations.
pub type ControlResult<T> = Result<T, ControlError>;

/// Failure from a [`ControlStore`](crate::store::ControlStore) operation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ControlError {
    /// An atomic check-and-reserve refused the request. The payload is the
    /// stable error shape the gateway forwards.
    #[error("{0}")]
    Quota(#[from] QuotaExceeded),
    /// Row or reservation does not exist (for example a committed request
    /// whose reservation already expired).
    #[error("not found: {0}")]
    NotFound(String),
    /// A unique key was reused with conflicting data (hash collision or
    /// idempotency key with a different request hash).
    #[error("conflict: {0}")]
    Conflict(String),
    /// Persistence layer failure (SQLite, IO, serialization).
    #[error("control store: {0}")]
    Backend(String),
}

impl ControlError {
    /// True when this is a quota refusal rather than a storage failure.
    pub fn is_quota(&self) -> bool {
        matches!(self, Self::Quota(_))
    }

    /// Borrow the quota record when this is a quota refusal.
    pub fn quota(&self) -> Option<&QuotaExceeded> {
        match self {
            Self::Quota(q) => Some(q),
            _ => None,
        }
    }

    /// HTTP status the gateway should answer with.
    pub fn http_status(&self) -> u16 {
        match self {
            Self::Quota(q) => q.http_status(),
            Self::NotFound(_) => 404,
            Self::Conflict(_) => 409,
            Self::Backend(_) => 500,
        }
    }
}
