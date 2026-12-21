//! Gateway errors and their mapping onto the shared gate taxonomy.
//!
//! The gateway talks to providers directly, but the *reason* a request failed
//! is the same taxonomy the gate transport publishes (shape, session, group,
//! account, short window, transport, empty pool). Mapping here keeps error
//! attribution identical no matter which layer answered.

use std::fmt;

use rr_common::{GateError, GateErrorKind};

/// A routing/upstream failure visible to the OpenAI handler.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatewayError {
    /// No provider advertises the requested model (honest 404, never a
    /// wildcard guess).
    NoCandidates { model: String },
    /// The model is cooling down after repeated failures.
    ModelLocked { model: String },
    /// Every attempt ended with a non-2xx upstream verdict.
    Upstream {
        status: u16,
        message: String,
        retry_after: Option<String>,
        attempts: u32,
        retry_ms: u64,
    },
    /// TCP/TLS/HTTP failure before an upstream verdict.
    Transport(String),
    /// The request itself is unusable.
    BadRequest(String),
    /// Missing or invalid bearer token.
    Unauthorized(String),
    /// Authenticated caller lacks permission for this scope or model.
    Forbidden(String),
    /// The redirect chain is too long or unresolvable.
    Redirect(String),
}

impl GatewayError {
    pub fn upstream(status: u16, message: impl Into<String>) -> Self {
        GatewayError::Upstream {
            status,
            message: message.into(),
            retry_after: None,
            attempts: 1,
            retry_ms: 0,
        }
    }

    /// Map the failure onto the shared gate taxonomy. The kind is a
    /// recovery hint, not a restatement of the HTTP code: a daily allowance
    /// ("account") and a short rolling window both answer 429 but need
    /// different client behaviour.
    pub fn gate_error(&self) -> GateError {
        let retry_after_s = |ra: &Option<String>| {
            ra.as_deref()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|n| *n > 0)
        };
        let retry = |ra: &Option<String>| retry_after_s(ra);
        match self {
            GatewayError::NoCandidates { .. } => GateError {
                kind: GateErrorKind::Shape,
                status: 404,
                retry_after_s: None,
                body: "no provider serves model".to_string(),
                lane_id: None,
            },
            GatewayError::ModelLocked { model } => GateError {
                kind: GateErrorKind::ShortWindow,
                status: 429,
                retry_after_s: Some(30),
                body: format!("model {model} is locked after repeated failures"),
                lane_id: None,
            },
            GatewayError::Upstream {
                status,
                message,
                retry_after,
                ..
            } => {
                let lower = message.to_lowercase();
                let kind = match *status {
                    400 | 401 | 404 => GateErrorKind::Shape,
                    403 => {
                        if lower.contains("account gate:")
                            || lower.contains("benefits_restricted")
                            || lower.contains("free text use")
                        {
                            GateErrorKind::Account
                        } else {
                            GateErrorKind::Session
                        }
                    }
                    429 => {
                        let retry_after = retry_after_s(retry_after);
                        let day_scale = retry_after
                            .map(|s| s >= rr_gate::QUOTA_WALL_MIN_RA)
                            .unwrap_or(false)
                            || lower.contains("daily")
                            || lower.contains("per day")
                            || lower.contains("quota");
                        if day_scale {
                            GateErrorKind::Account
                        } else if retry_after
                            .is_some_and(|s| s <= rr_gate::SHORT_WINDOW_MAX_RA)
                        {
                            GateErrorKind::ShortWindow
                        } else {
                            GateErrorKind::Session
                        }
                    }
                    503 if lower.contains("no usable egress")
                        || lower.contains("pool exhausted")
                        || lower.contains("no ready egress") =>
                    {
                        GateErrorKind::PoolEmpty
                    }
                    _ => GateErrorKind::Transport,
                };
                GateError {
                    kind,
                    status: *status,
                    retry_after_s: retry(retry_after),
                    body: message.clone(),
                    lane_id: None,
                }
            }
            GatewayError::Transport(msg) => GateError {
                kind: GateErrorKind::Transport,
                status: 502,
                retry_after_s: None,
                body: msg.clone(),
                lane_id: None,
            },
            GatewayError::BadRequest(msg) => GateError {
                kind: GateErrorKind::Shape,
                status: 400,
                retry_after_s: None,
                body: msg.clone(),
                lane_id: None,
            },
            GatewayError::Unauthorized(msg) => GateError {
                kind: GateErrorKind::Shape,
                status: 401,
                retry_after_s: None,
                body: msg.clone(),
                lane_id: None,
            },
            GatewayError::Forbidden(msg) => GateError {
                kind: GateErrorKind::Shape,
                status: 403,
                retry_after_s: None,
                body: msg.clone(),
                lane_id: None,
            },
            GatewayError::Redirect(msg) => GateError {
                kind: GateErrorKind::Transport,
                status: 502,
                retry_after_s: None,
                body: msg.clone(),
                lane_id: None,
            },
        }
    }

    /// OpenAI-facing (status, code, type).
    pub fn http_parts(&self) -> (u16, &'static str, &'static str) {
        match self {
            GatewayError::NoCandidates { .. } => (404, "model_not_found", "invalid_request_error"),
            GatewayError::ModelLocked { .. } => (429, "model_locked", "rate_limit_error"),
            GatewayError::BadRequest(_) => (400, "invalid_request", "invalid_request_error"),
            GatewayError::Unauthorized(_) => (401, "unauthorized", "invalid_request_error"),
            GatewayError::Forbidden(_) => (403, "forbidden", "invalid_request_error"),
            GatewayError::Transport(_) | GatewayError::Redirect(_) => {
                (502, "upstream_error", "server_error")
            }
            GatewayError::Upstream {
                status, message, ..
            } => {
                let lower = message.to_lowercase();
                match *status {
                    403 => {
                        if lower.contains("account gate:") {
                            (403, "account_gate", "invalid_request_error")
                        } else if lower.contains("benefits_restricted")
                            || lower.contains("free text use")
                        {
                            (403, "account_benefits_restricted", "invalid_request_error")
                        } else {
                            (403, "region_error", "invalid_request_error")
                        }
                    }
                    429 => (429, "rate_limit", "rate_limit_error"),
                    408 | 524 => (504, "gateway_timeout", "timeout_error"),
                    401 => (401, "unauthorized", "invalid_request_error"),
                    404 => (404, "model_not_found", "invalid_request_error"),
                    400 if lower.contains("context_length_exceeded")
                        || lower.contains("maximum context length")
                        || lower.contains("context window") =>
                    {
                        (400, "context_length_exceeded", "invalid_request_error")
                    }
                    s if (500..600).contains(&s) => (*status, "upstream_error", "server_error"),
                    s if (400..500).contains(&s) => {
                        (*status, "upstream_error", "invalid_request_error")
                    }
                    _ => (502, "upstream_error", "upstream_error"),
                }
            }
        }
    }

    pub fn message(&self) -> String {
        match self {
            GatewayError::NoCandidates { .. } => "no provider serves model".to_string(),
            GatewayError::ModelLocked { model } => {
                format!("model {model} is locked after repeated failures")
            }
            GatewayError::Upstream { message, .. } => message.clone(),
            GatewayError::Transport(msg)
            | GatewayError::BadRequest(msg)
            | GatewayError::Unauthorized(msg)
            | GatewayError::Forbidden(msg)
            | GatewayError::Redirect(msg) => msg.clone(),
        }
    }

    /// Retry-After value advertised to our own client. Long upstream values
    /// (a day-scale free-tier clock) become 30 s: a client with a retry cap
    /// treats anything longer as terminal and gives up after one attempt.
    /// Genuinely short upstream hints (1-2 s) are preserved.
    pub fn client_retry_after(&self) -> Option<String> {
        let (status, upstream) = match self {
            GatewayError::ModelLocked { .. } => (429, None),
            GatewayError::Upstream {
                status,
                retry_after,
                ..
            } => (*status, retry_after.as_deref()),
            _ => return None,
        };
        client_retry_after(status, upstream)
    }
}

/// The one Retry-After contract shared by every error writer.
pub fn client_retry_after(status: u16, upstream: Option<&str>) -> Option<String> {
    if status != 429 && status != 503 {
        return upstream.map(str::to_string);
    }
    if let Some(raw) = upstream {
        if let Ok(n) = raw.trim().parse::<u64>() {
            if n == 1 || n == 2 {
                return Some(raw.to_string());
            }
        }
    }
    Some("30".to_string())
}

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for GatewayError {}

impl From<GatewayError> for GateError {
    fn from(e: GatewayError) -> Self {
        e.gate_error()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_429_maps_to_account_and_short_429_to_window() {
        let long = GatewayError::Upstream {
            status: 429,
            message: "too many requests".into(),
            retry_after: Some("7200".into()),
            attempts: 1,
            retry_ms: 0,
        };
        assert_eq!(long.gate_error().kind, GateErrorKind::Account);
        assert_eq!(long.client_retry_after().as_deref(), Some("30"));

        let short = GatewayError::Upstream {
            status: 429,
            message: "slow down".into(),
            retry_after: Some("2".into()),
            attempts: 1,
            retry_ms: 0,
        };
        assert_eq!(short.gate_error().kind, GateErrorKind::ShortWindow);
        assert_eq!(short.client_retry_after().as_deref(), Some("2"));
    }

    #[test]
    fn region_forbidden_is_session_not_shape() {
        let e = GatewayError::upstream(403, "RegionError: not available in this region");
        assert_eq!(e.gate_error().kind, GateErrorKind::Session);
        assert_eq!(
            e.http_parts(),
            (403, "region_error", "invalid_request_error")
        );
    }

    #[test]
    fn context_overflow_maps_to_openai_code() {
        let e = GatewayError::upstream(400, "maximum context length is 32768 tokens");
        assert_eq!(
            e.http_parts(),
            (400, "context_length_exceeded", "invalid_request_error")
        );
    }

    #[test]
    fn pool_503_maps_to_pool_empty() {
        let e = GatewayError::upstream(503, "no ready egress in pool");
        assert_eq!(e.gate_error().kind, GateErrorKind::PoolEmpty);
    }
}
