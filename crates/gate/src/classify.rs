//! Upstream refusal classification.
//!
//! A bare `429` is not a diagnosis. The gate reuses `FreeUsageLimitError` for
//! three different verdicts and names the recovery window in `Retry-After`,
//! so the classifier separates:
//!
//! * a shape refusal (`403 FreeTierError`, "used from within OpenCode") — the
//!   body was never admitted, the lane is healthy;
//! * an account gate (`403`, benefits/billing/region markers);
//! * a short rate-limit window (`429`, `Retry-After` up to 10 s) — retry the
//!   same lane;
//! * a day-scale refusal (`429 FreeUsageLimitError`, `Retry-After` >= 30 min)
//!   — a verdict on the session/egress identity, not a body problem;
//! * transport failures (`408`, `5xx`).

use rr_common::{GateError, GateErrorKind};
use rr_net::{Headers, ResponseHead};

/// `Retry-After` values at or above this are day-scale, not a rolling window.
pub const QUOTA_WALL_MIN_RA: u64 = 1800;

/// A short window the same lane can serve immediately after.
pub const SHORT_WINDOW_MAX_RA: u64 = 10;

/// The measured refusal family. `kind` carries the pool-action semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// `429 FreeUsageLimitError`, no day-scale window named.
    FreeUsageLimit,
    /// `429 FreeUsageLimitError` with a >= 30 min `Retry-After`.
    DayScale,
    /// `403` account/benefit/region/billing verdict.
    AccountGate,
    /// `403` shape verdict (`FreeTierError`, "used from within OpenCode",
    /// `MissingSessionID`) or a 429 for a body without gate shape.
    ShapeGate,
    /// `429` with a `Retry-After` of at most 10 s: retry the same lane.
    ShortWindow,
    /// A gate-shaped `429` that names neither a short window nor a
    /// session-free wall: the lane's address is spent (Go recovery pool).
    Group,
    /// `408`/`5xx` before an upstream verdict.
    Transport,
    /// Any other 4xx.
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Classified {
    pub refusal: Refusal,
    pub kind: GateErrorKind,
    pub status: u16,
    pub retry_after_s: Option<u64>,
}

impl Classified {
    pub fn into_gate_error(self, body: &[u8], lane_id: Option<String>) -> GateError {
        GateError {
            kind: self.kind,
            status: self.status,
            retry_after_s: self.retry_after_s,
            body: String::from_utf8_lossy(body).into_owned(),
            lane_id,
        }
    }
}

/// Classify one upstream response. `shape_ok` is the caller's verdict that
/// the request carried the full gate shape; a shape-less 429 must not be
/// charged to the lane.
pub fn classify(status: u16, headers: &Headers, body: &[u8], shape_ok: bool) -> Option<Classified> {
    if status < 400 {
        return None;
    }
    let retry_after_s = headers.get("Retry-After").and_then(parse_retry_after_secs);
    let lower = String::from_utf8_lossy(body).to_ascii_lowercase();

    let (refusal, kind) = match status {
        403 => {
            if is_shape_body(&lower) {
                (Refusal::ShapeGate, GateErrorKind::Shape)
            } else if is_account_body(&lower) {
                (Refusal::AccountGate, GateErrorKind::Account)
            } else {
                // A 403 with no recognisable body is still a terminal gate
                // verdict (the body was refused), never an egress burn.
                (Refusal::ShapeGate, GateErrorKind::Shape)
            }
        }
        429 => {
            if !shape_ok {
                (Refusal::ShapeGate, GateErrorKind::Shape)
            } else if is_free_usage_limit(body) {
                match retry_after_s {
                    Some(ra) if ra >= QUOTA_WALL_MIN_RA => {
                        (Refusal::DayScale, GateErrorKind::Session)
                    }
                    Some(ra) if ra <= SHORT_WINDOW_MAX_RA => {
                        (Refusal::ShortWindow, GateErrorKind::ShortWindow)
                    }
                    // No window named: the lane/session pair is refused,
                    // but only a day-scale RA proves the account's clock.
                    // The Go sweep walks on and recovery-probes the lane.
                    None => (Refusal::FreeUsageLimit, GateErrorKind::Session),
                    Some(_) => (Refusal::FreeUsageLimit, GateErrorKind::Session),
                }
            } else {
                // A plain 429 with gate shape is an egress verdict in the
                // live sweep: mark the lane and walk on, never retry it.
                (Refusal::Group, GateErrorKind::Group)
            }
        }
        401 | 402 | 407 => (Refusal::AccountGate, GateErrorKind::Account),
        408 | 500..=599 => (Refusal::Transport, GateErrorKind::Transport),
        400 | 404 | 405 | 422 => (Refusal::ShapeGate, GateErrorKind::Shape),
        _ => (Refusal::Other, GateErrorKind::Shape),
    };
    Some(Classified {
        refusal,
        kind,
        status,
        retry_after_s,
    })
}

/// Classify an already-parsed response head.
pub fn classify_response(head: &ResponseHead, body: &[u8], shape_ok: bool) -> Option<Classified> {
    classify(head.status, &head.headers, body, shape_ok)
}

/// `Retry-After` as whole seconds. HTTP-date values are not parsed: the gate
/// always names seconds, and the Go router ignored dates here too.
pub fn parse_retry_after_secs(value: &str) -> Option<u64> {
    let n: u64 = value.trim().parse().ok()?;
    (n > 0).then_some(n)
}

/// The gate's free-tier refusal body.
pub fn is_free_usage_limit(body: &[u8]) -> bool {
    body.windows(b"FreeUsageLimitError".len())
        .any(|w| w == b"FreeUsageLimitError")
        || body
            .windows(b"Free usage limit".len())
            .any(|w| w == b"Free usage limit")
}

fn is_shape_body(lower: &str) -> bool {
    lower.contains("freetiererror")
        || lower.contains("used from within opencode")
        || lower.contains("missingsessionid")
        || lower.contains("free tier")
}

fn is_account_body(lower: &str) -> bool {
    lower.contains("benefits_restricted")
        || lower.contains("account_gate")
        || lower.contains("account gate")
        || lower.contains("billing")
        || lower.contains("insufficient")
        || lower.contains("region")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(ra: Option<&str>) -> Headers {
        let mut h = Headers::new();
        h.push("Content-Type", "application/json");
        if let Some(ra) = ra {
            h.push("Retry-After", ra);
        }
        h
    }

    #[test]
    fn day_scale_free_usage_is_a_session_verdict() {
        let body = br#"{"type":"error","error":{"type":"FreeUsageLimitError","message":"Free usage limit reached"}}"#;
        let c = classify(429, &headers(Some("21877")), body, true).unwrap();
        assert_eq!(c.refusal, Refusal::DayScale);
        assert_eq!(c.kind, GateErrorKind::Session);
        assert_eq!(c.retry_after_s, Some(21877));
        let ge = c.into_gate_error(body, Some("lane-1".into()));
        assert_eq!(ge.kind, GateErrorKind::Session);
        assert_eq!(ge.lane_id.as_deref(), Some("lane-1"));
    }

    #[test]
    fn short_free_usage_window_retries_the_same_lane() {
        let body = br#"{"error":{"type":"FreeUsageLimitError"}}"#;
        let c = classify(429, &headers(Some("1")), body, true).unwrap();
        assert_eq!(c.refusal, Refusal::ShortWindow);
        assert_eq!(c.kind, GateErrorKind::ShortWindow);
        assert_eq!(c.retry_after_s, Some(1));
    }

    #[test]
    fn free_usage_without_a_window_is_a_lane_verdict() {
        let body = br#"{"error":{"type":"FreeUsageLimitError"}}"#;
        let c = classify(429, &headers(None), body, true).unwrap();
        assert_eq!(c.refusal, Refusal::FreeUsageLimit);
        assert_eq!(c.kind, GateErrorKind::Session);

        let c = classify(429, &headers(Some("600")), body, true).unwrap();
        assert_eq!(c.refusal, Refusal::FreeUsageLimit);
        assert_eq!(c.retry_after_s, Some(600));
    }

    #[test]
    fn shape_refusals_are_never_lane_burns() {
        let tier = br#"{"type":"error","error":{"type":"FreeTierError","message":"can only be used from within OpenCode"}}"#;
        let c = classify(403, &headers(None), tier, true).unwrap();
        assert_eq!(c.refusal, Refusal::ShapeGate);
        assert_eq!(c.kind, GateErrorKind::Shape);

        let plain = br#"{"error":{"message":"used from within OpenCode"}}"#;
        assert_eq!(
            classify(403, &headers(None), plain, true).unwrap().refusal,
            Refusal::ShapeGate
        );

        // A 429 for a body that never carried gate shape is the body's fault.
        let c = classify(429, &headers(Some("30000")), tier, false).unwrap();
        assert_eq!(c.refusal, Refusal::ShapeGate);
        assert_eq!(c.kind, GateErrorKind::Shape);
    }

    #[test]
    fn account_gate_403_is_an_account_verdict() {
        let body = br#"{"error":{"message":"account benefits_restricted: Free text use is temporarily restricted"}}"#;
        let c = classify(403, &headers(None), body, true).unwrap();
        assert_eq!(c.refusal, Refusal::AccountGate);
        assert_eq!(c.kind, GateErrorKind::Account);
    }

    #[test]
    fn plain_429_is_an_egress_verdict_and_5xx_is_transport() {
        // The live sweep never retries a gate-shaped plain 429 on the same
        // lane: it leaves the serving set and the recovery probe decides.
        let c = classify(429, &headers(None), b"Too Many Requests", true).unwrap();
        assert_eq!(c.refusal, Refusal::Group);
        assert_eq!(c.kind, GateErrorKind::Group);
        assert_eq!(
            classify(503, &headers(None), b"", true).unwrap().kind,
            GateErrorKind::Transport
        );
        assert!(classify(200, &headers(None), b"{}", true).is_none());
    }

    #[test]
    fn retry_after_parsing_is_strict_seconds() {
        assert_eq!(parse_retry_after_secs(" 12 "), Some(12));
        assert_eq!(parse_retry_after_secs("0"), None);
        assert_eq!(parse_retry_after_secs("-3"), None);
        assert_eq!(
            parse_retry_after_secs("Wed, 21 Oct 2015 07:28:00 GMT"),
            None
        );
    }
}
