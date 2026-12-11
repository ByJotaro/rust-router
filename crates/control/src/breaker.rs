//! Per-provider circuit breaker with lazy half-open recovery.
//!
//! State machine (Go parity):
//! * `closed` — requests flow; consecutive failures arm the circuit.
//! * `open` — requests are refused until `opened_until_ms`; then exactly one
//!   trial probe is promoted to `half_open`.
//! * `half_open` — one probe in flight at a time; `half_open_successes`
//!   successes close the circuit, any failure reopens it.
//!
//! `max_failures < 0` builds a permanently disabled breaker (the Go escape
//! hatch for providers that must never trip), which always allows.
//!
//! Every state change returns a [`BreakerTransition`] with a stable
//! [`BreakerReason`], so operators can log why the circuit moved.

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Default consecutive failures before opening.
pub const DEFAULT_MAX_FAILURES: i32 = 5;
/// Default time an open circuit waits before a probe.
pub const DEFAULT_RECOVERY: Duration = Duration::from_secs(30);
/// Default half-open successes before closing.
pub const DEFAULT_HALF_OPEN_SUCCESSES: u32 = 2;

/// Circuit state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakerState {
    /// Healthy.
    #[default]
    Closed,
    /// Refusing requests.
    Open,
    /// One trial probe at a time.
    HalfOpen,
}

impl BreakerState {
    /// Stable string used by persisted rows and the status API.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

/// Breaker tuning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakerConfig {
    /// Consecutive failures that open the circuit. Negative disables it.
    pub max_failures: i32,
    /// How long `open` lasts before a probe is allowed.
    pub recovery: Duration,
    /// Successes needed in `half_open` to close.
    pub half_open_successes: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            max_failures: DEFAULT_MAX_FAILURES,
            recovery: DEFAULT_RECOVERY,
            half_open_successes: DEFAULT_HALF_OPEN_SUCCESSES,
        }
    }
}

impl BreakerConfig {
    fn normalized(mut self) -> Self {
        if self.max_failures == 0 {
            self.max_failures = DEFAULT_MAX_FAILURES;
        }
        if self.recovery.is_zero() {
            self.recovery = DEFAULT_RECOVERY;
        }
        if self.half_open_successes == 0 {
            self.half_open_successes = DEFAULT_HALF_OPEN_SUCCESSES;
        }
        self
    }
}

/// Why the circuit moved.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakerReason {
    /// Consecutive failures reached the threshold.
    ConsecutiveFailures,
    /// Open cooldown elapsed; a trial probe was admitted.
    RecoveryElapsed,
    /// Enough half-open successes to close.
    HalfOpenSuccess,
    /// The half-open probe failed; reopen.
    HalfOpenFailure,
    /// A request that started before the circuit opened succeeded.
    SuccessWhileOpen,
    /// Operator reset.
    ManualReset,
}

impl BreakerReason {
    /// Stable name for logs and status payloads.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConsecutiveFailures => "consecutive_failures",
            Self::RecoveryElapsed => "recovery_elapsed",
            Self::HalfOpenSuccess => "half_open_success",
            Self::HalfOpenFailure => "half_open_failure",
            Self::SuccessWhileOpen => "success_while_open",
            Self::ManualReset => "manual_reset",
        }
    }
}

/// Result of asking the breaker to admit a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakerPermit {
    /// Normal request while closed.
    Allowed,
    /// Single trial while half-open.
    Probe,
    /// Refused until `until_ms`; equal to `now` when a half-open probe is
    /// already in flight (no cooldown, no Retry-After).
    Denied {
        /// Cooldown end, or the check instant for a busy probe.
        until_ms: i64,
    },
}

impl BreakerPermit {
    /// True for [`Self::Allowed`] and [`Self::Probe`].
    pub fn is_allowed(self) -> bool {
        !matches!(self, Self::Denied { .. })
    }
}

/// One explicit transition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerTransition {
    /// Provider name.
    pub provider: String,
    /// Previous state.
    pub from: BreakerState,
    /// New state.
    pub to: BreakerState,
    /// Why.
    pub reason: BreakerReason,
    /// Transition time, Unix ms.
    pub at_ms: i64,
    /// Open-until after the transition (absent when closed).
    pub opened_until_ms: Option<i64>,
    /// Consecutive failures after the transition.
    pub consecutive_failures: u32,
}

/// Persisted breaker state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerSnapshot {
    /// Provider name.
    pub provider: String,
    /// State.
    pub state: BreakerState,
    /// Total failures since the last success.
    pub failures: u32,
    /// Half-open successes accumulated.
    pub successes: u32,
    /// Consecutive failures.
    pub consecutive_failures: u32,
    /// Cooldown end when open.
    pub opened_until_ms: Option<i64>,
    /// Last failure text (sanitized by the caller).
    #[serde(default)]
    pub last_error: String,
    /// Last update, Unix ms.
    #[serde(default)]
    pub updated_ms: i64,
}

/// Decision returned by [`Breaker::check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BreakerDecision {
    /// Admit, probe or deny.
    pub permit: BreakerPermit,
    /// Set when the check itself changed state (open → half-open).
    pub transition: Option<BreakerTransition>,
}

#[derive(Clone, Debug)]
struct Inner {
    state: BreakerState,
    failures: u32,
    successes: u32,
    consecutive_failures: u32,
    opened_until_ms: Option<i64>,
    last_error: String,
    half_open_probe: bool,
    updated_ms: i64,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            state: BreakerState::Closed,
            failures: 0,
            successes: 0,
            consecutive_failures: 0,
            opened_until_ms: None,
            last_error: String::new(),
            half_open_probe: false,
            updated_ms: 0,
        }
    }
}

/// One provider's circuit. Safe for concurrent use; every method takes
/// wall-clock milliseconds so tests are deterministic.
pub struct Breaker {
    provider: String,
    config: BreakerConfig,
    inner: Mutex<Inner>,
}

impl Breaker {
    /// Create a closed breaker.
    pub fn new(provider: impl Into<String>, config: BreakerConfig) -> Self {
        Self {
            provider: provider.into(),
            config: config.normalized(),
            inner: Mutex::new(Inner::default()),
        }
    }

    /// Restore a persisted snapshot.
    pub fn restore(snapshot: BreakerSnapshot, config: BreakerConfig) -> Self {
        let inner = Inner {
            state: snapshot.state,
            failures: snapshot.failures,
            successes: snapshot.successes,
            consecutive_failures: snapshot.consecutive_failures,
            opened_until_ms: snapshot.opened_until_ms,
            last_error: snapshot.last_error,
            half_open_probe: false,
            updated_ms: snapshot.updated_ms,
        };
        Self {
            provider: snapshot.provider,
            config: config.normalized(),
            inner: Mutex::new(inner),
        }
    }

    /// Provider name.
    pub fn provider(&self) -> &str {
        &self.provider
    }

    /// Effective (normalized) config.
    pub fn config(&self) -> &BreakerConfig {
        &self.config
    }

    /// True when `max_failures < 0`.
    pub fn is_disabled(&self) -> bool {
        self.config.max_failures < 0
    }

    /// Ask whether a request may proceed. May promote `open` to `half_open`
    /// and reserve the single probe slot.
    pub fn check(&self, now_ms: i64) -> BreakerDecision {
        if self.is_disabled() {
            return BreakerDecision {
                permit: BreakerPermit::Allowed,
                transition: None,
            };
        }
        let mut inner = self.lock();
        match inner.state {
            BreakerState::Closed => BreakerDecision {
                permit: BreakerPermit::Allowed,
                transition: None,
            },
            BreakerState::Open => match inner.opened_until_ms {
                Some(until) if now_ms <= until => BreakerDecision {
                    permit: BreakerPermit::Denied { until_ms: until },
                    transition: None,
                },
                // A missing cooldown end (legacy/corrupt row) means elapsed,
                // matching Go's Load of an empty opened_until.
                _ => {
                    inner.state = BreakerState::HalfOpen;
                    inner.successes = 0;
                    inner.half_open_probe = true;
                    inner.updated_ms = now_ms;
                    let transition = self.transition(
                        BreakerState::Open,
                        BreakerReason::RecoveryElapsed,
                        now_ms,
                        &inner,
                    );
                    BreakerDecision {
                        permit: BreakerPermit::Probe,
                        transition: Some(transition),
                    }
                }
            },
            BreakerState::HalfOpen => {
                if inner.half_open_probe {
                    BreakerDecision {
                        // No cooldown here: a probe is already in flight. The
                        // gateway should not emit Retry-After for this denial.
                        permit: BreakerPermit::Denied { until_ms: now_ms },
                        transition: None,
                    }
                } else {
                    inner.half_open_probe = true;
                    inner.updated_ms = now_ms;
                    BreakerDecision {
                        permit: BreakerPermit::Probe,
                        transition: None,
                    }
                }
            }
        }
    }

    /// Record a success. Returns the transition when the state changed.
    pub fn record_success(&self, now_ms: i64) -> Option<BreakerTransition> {
        if self.is_disabled() {
            return None;
        }
        let mut inner = self.lock();
        let from = inner.state;
        inner.failures = 0;
        inner.last_error.clear();
        inner.half_open_probe = false;
        inner.updated_ms = now_ms;
        match from {
            BreakerState::HalfOpen => {
                inner.successes = inner.successes.saturating_add(1);
                if inner.successes >= self.config.half_open_successes {
                    inner.state = BreakerState::Closed;
                    inner.consecutive_failures = 0;
                    inner.successes = 0;
                    inner.opened_until_ms = None;
                    Some(self.transition(from, BreakerReason::HalfOpenSuccess, now_ms, &inner))
                } else {
                    None
                }
            }
            BreakerState::Open => {
                inner.state = BreakerState::Closed;
                inner.consecutive_failures = 0;
                inner.successes = 0;
                inner.opened_until_ms = None;
                Some(self.transition(from, BreakerReason::SuccessWhileOpen, now_ms, &inner))
            }
            BreakerState::Closed => {
                inner.consecutive_failures = 0;
                None
            }
        }
    }

    /// Record a failure. `error` is stored for status (callers must sanitize
    /// it; it is never sent to clients by this crate).
    pub fn record_failure(
        &self,
        now_ms: i64,
        error: impl Into<String>,
    ) -> Option<BreakerTransition> {
        if self.is_disabled() {
            return None;
        }
        let mut inner = self.lock();
        let from = inner.state;
        inner.failures = inner.failures.saturating_add(1);
        inner.consecutive_failures = inner.consecutive_failures.saturating_add(1);
        inner.last_error = error.into();
        inner.updated_ms = now_ms;

        if from == BreakerState::HalfOpen {
            inner.half_open_probe = false;
            self.open(&mut inner, now_ms);
            return Some(self.transition(from, BreakerReason::HalfOpenFailure, now_ms, &inner));
        }
        if (inner.consecutive_failures as i32) >= self.config.max_failures.max(1) {
            self.open(&mut inner, now_ms);
            return Some(self.transition(from, BreakerReason::ConsecutiveFailures, now_ms, &inner));
        }
        None
    }

    /// Operator reset to closed.
    pub fn reset(&self, now_ms: i64, reason: BreakerReason) -> BreakerTransition {
        let mut inner = self.lock();
        let from = inner.state;
        inner.state = BreakerState::Closed;
        inner.failures = 0;
        inner.successes = 0;
        inner.consecutive_failures = 0;
        inner.opened_until_ms = None;
        inner.last_error.clear();
        inner.half_open_probe = false;
        inner.updated_ms = now_ms;
        self.transition(from, reason, now_ms, &inner)
    }

    /// Current persisted shape.
    pub fn snapshot(&self) -> BreakerSnapshot {
        let inner = self.lock();
        BreakerSnapshot {
            provider: self.provider.clone(),
            state: inner.state,
            failures: inner.failures,
            successes: inner.successes,
            consecutive_failures: inner.consecutive_failures,
            opened_until_ms: inner.opened_until_ms,
            last_error: inner.last_error.clone(),
            updated_ms: inner.updated_ms,
        }
    }

    /// Cooldown end while open.
    pub fn opened_until(&self) -> Option<i64> {
        let inner = self.lock();
        if inner.state == BreakerState::Open {
            inner.opened_until_ms
        } else {
            None
        }
    }

    fn open(&self, inner: &mut Inner, now_ms: i64) {
        inner.state = BreakerState::Open;
        inner.successes = 0;
        inner.half_open_probe = false;
        inner.opened_until_ms = Some(now_ms.saturating_add(duration_ms(self.config.recovery)));
    }

    fn transition(
        &self,
        from: BreakerState,
        reason: BreakerReason,
        at_ms: i64,
        inner: &Inner,
    ) -> BreakerTransition {
        BreakerTransition {
            provider: self.provider.clone(),
            from,
            to: inner.state,
            reason,
            at_ms,
            opened_until_ms: inner.opened_until_ms,
            consecutive_failures: inner.consecutive_failures,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn duration_ms(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn breaker() -> Breaker {
        Breaker::new(
            "p1",
            BreakerConfig {
                max_failures: 3,
                recovery: Duration::from_millis(1_000),
                half_open_successes: 2,
            },
        )
    }

    #[test]
    fn opens_half_opens_and_closes() {
        let b = breaker();
        assert_eq!(b.check(0).permit, BreakerPermit::Allowed);
        assert!(b.record_failure(0, "boom-1").is_none());
        assert!(b.record_failure(1, "boom-2").is_none());
        let opened = b.record_failure(2, "boom-3").expect("threshold opens");
        assert_eq!(opened.from, BreakerState::Closed);
        assert_eq!(opened.to, BreakerState::Open);
        assert_eq!(opened.reason, BreakerReason::ConsecutiveFailures);
        assert_eq!(opened.opened_until_ms, Some(1_002));

        assert_eq!(
            b.check(1_002).permit,
            BreakerPermit::Denied { until_ms: 1_002 }
        );
        let promoted = b.check(1_003);
        assert_eq!(promoted.permit, BreakerPermit::Probe);
        let transition = promoted.transition.expect("open to half-open");
        assert_eq!(transition.reason, BreakerReason::RecoveryElapsed);
        assert_eq!(transition.to, BreakerState::HalfOpen);
        assert_eq!(
            b.check(1_003).permit,
            BreakerPermit::Denied { until_ms: 1_003 },
            "only one probe in flight; no cooldown remains"
        );
        assert_eq!(b.opened_until(), None, "no Retry-After in half-open");
        assert_eq!(
            b.snapshot().opened_until_ms,
            Some(1_002),
            "persisted row keeps the historical cooldown, like Go's Row()"
        );

        assert!(b.record_success(1_004).is_none(), "1 of 2 successes");
        assert_eq!(b.check(1_004).permit, BreakerPermit::Probe);
        let closed = b.record_success(1_005).expect("second success closes");
        assert_eq!(closed.to, BreakerState::Closed);
        assert_eq!(closed.reason, BreakerReason::HalfOpenSuccess);
        assert_eq!(b.check(1_006).permit, BreakerPermit::Allowed);
        assert_eq!(b.snapshot().consecutive_failures, 0);
    }

    #[test]
    fn half_open_failure_reopens_and_extends() {
        let b = breaker();
        b.record_failure(0, "a");
        b.record_failure(1, "b");
        b.record_failure(2, "c");
        assert_eq!(b.check(1_003).permit, BreakerPermit::Probe);
        let reopened = b.record_failure(1_004, "probe failed").expect("reopen");
        assert_eq!(reopened.from, BreakerState::HalfOpen);
        assert_eq!(reopened.to, BreakerState::Open);
        assert_eq!(reopened.reason, BreakerReason::HalfOpenFailure);
        assert_eq!(reopened.opened_until_ms, Some(2_004));
        assert_eq!(
            b.check(1_005).permit,
            BreakerPermit::Denied { until_ms: 2_004 }
        );
    }

    #[test]
    fn success_while_open_closes() {
        let b = breaker();
        b.record_failure(0, "a");
        b.record_failure(1, "b");
        b.record_failure(2, "c");
        let transition = b.record_success(3).expect("late success");
        assert_eq!(transition.from, BreakerState::Open);
        assert_eq!(transition.reason, BreakerReason::SuccessWhileOpen);
        assert_eq!(b.check(4).permit, BreakerPermit::Allowed);
    }

    #[test]
    fn disabled_breaker_always_allows() {
        let b = Breaker::new(
            "p2",
            BreakerConfig {
                max_failures: -1,
                ..BreakerConfig::default()
            },
        );
        for i in 0..100 {
            assert!(b.record_failure(i, "ignored").is_none());
        }
        assert!(b.check(1_000_000).permit.is_allowed());
        assert_eq!(b.snapshot().state, BreakerState::Closed);
        assert!(b.is_disabled());
    }

    #[test]
    fn snapshot_restore_preserves_open_cooldown() {
        let b = breaker();
        b.record_failure(0, "a");
        b.record_failure(1, "b");
        b.record_failure(2, "c");
        let restored = Breaker::restore(b.snapshot(), b.config().clone());
        assert_eq!(
            restored.check(500).permit,
            BreakerPermit::Denied { until_ms: 1_002 }
        );
        assert_eq!(restored.check(1_003).permit, BreakerPermit::Probe);
        let reset = restored.reset(1_004, BreakerReason::ManualReset);
        assert_eq!(reset.reason, BreakerReason::ManualReset);
        assert_eq!(restored.check(1_005).permit, BreakerPermit::Allowed);
    }

    #[test]
    fn open_without_cooldown_treats_it_as_elapsed() {
        let b = breaker();
        let mut snapshot = b.snapshot();
        snapshot.state = BreakerState::Open;
        snapshot.opened_until_ms = None;
        let restored = Breaker::restore(snapshot, b.config().clone());
        assert_eq!(
            restored.check(10).permit,
            BreakerPermit::Probe,
            "an open row with no cooldown end is treated as elapsed"
        );
        assert_eq!(
            restored.check(11).permit,
            BreakerPermit::Denied { until_ms: 11 }
        );
    }

    #[test]
    fn consecutive_failures_reset_on_success() {
        let b = breaker();
        b.record_failure(0, "a");
        b.record_failure(1, "b");
        b.record_success(2);
        b.record_failure(3, "c");
        b.record_failure(4, "d");
        assert!(
            b.record_failure(5, "e").is_some(),
            "three new failures open"
        );
    }
}
