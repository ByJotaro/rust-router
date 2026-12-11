//! Adapter errors.
//!
//! Every conversion returns [`Result`] with an [`AdapterError`]; malformed or
//! unsupported client input is reported explicitly instead of being ignored
//! or panicking. A JSON syntax error is separated from a semantic validation
//! error so the gateway can pick `invalid_request_error` wording.

use thiserror::Error;

/// Class of an adapter failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// The request is valid JSON but not a valid Responses request.
    InvalidRequest,
    /// A Responses feature this stateless gateway cannot honour.
    Unsupported,
    /// The bytes are not JSON at all.
    InvalidJson,
}

/// One adapter failure with a human-readable message.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind:?}: {message}")]
pub struct AdapterError {
    pub kind: ErrorKind,
    pub message: String,
}

impl AdapterError {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self {
            kind: ErrorKind::InvalidRequest,
            message: message.into(),
        }
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self {
            kind: ErrorKind::Unsupported,
            message: message.into(),
        }
    }

    pub fn json(err: serde_json::Error) -> Self {
        Self {
            kind: ErrorKind::InvalidJson,
            message: err.to_string(),
        }
    }

    /// Suggested client-facing HTTP status. All adapter failures are request
    /// errors: the caller sent something this gateway cannot translate.
    pub fn http_status(&self) -> u16 {
        400
    }

    /// OpenAI error `type` for this class.
    pub fn error_type(&self) -> &'static str {
        match self.kind {
            ErrorKind::InvalidJson | ErrorKind::InvalidRequest | ErrorKind::Unsupported => {
                "invalid_request_error"
            }
        }
    }

    /// OpenAI error `code` for this class.
    pub fn error_code(&self) -> &'static str {
        match self.kind {
            ErrorKind::Unsupported => "unsupported_feature",
            ErrorKind::InvalidRequest | ErrorKind::InvalidJson => "invalid_request",
        }
    }
}
