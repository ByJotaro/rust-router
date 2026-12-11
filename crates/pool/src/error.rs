//! Pool error classes shared by the manager and both API versions.

use std::fmt;

/// Machine-readable failure kinds. The API maps them to the Go v1 text
/// envelope (`{"error":{"code":"Conflict","message":"..."}}`) and to the
/// structured v2 codes (`POOL_NOT_ENABLED`, `NO_HEALTHY_BACKEND`, ...).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolErrorKind {
    PoolDisabled,
    NoHealthy,
    UnknownLease,
    BadRequest,
    NotFound,
    Busy,
    StaticLane,
    MethodNotAllowed,
}

#[derive(Clone, Debug)]
pub struct PoolError {
    pub kind: PoolErrorKind,
    pub message: String,
}

impl PoolError {
    pub fn new(kind: PoolErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn disabled() -> Self {
        Self::new(PoolErrorKind::PoolDisabled, "pool not enabled")
    }

    pub fn no_healthy() -> Self {
        Self::new(PoolErrorKind::NoHealthy, "no healthy pool backend")
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(PoolErrorKind::BadRequest, message)
    }
}

impl fmt::Display for PoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PoolError {}

impl From<serde_json::Error> for PoolError {
    fn from(err: serde_json::Error) -> Self {
        Self::bad_request(err.to_string())
    }
}
