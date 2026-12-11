//! UTC clock used by every control decision.
//!
//! Time is injected so tests can cross a UTC midnight or a breaker recovery
//! boundary without sleeping. Production code uses [`SystemClock`].
//!
//! Daily quotas are keyed by the UTC civil day (`YYYY-MM-DD`), matching the
//! Go daemon's `daily_usage` day key and the 24 h idempotency TTL convention.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// Milliseconds in one UTC day.
pub const DAY_MS: i64 = 86_400_000;

/// Source of wall-clock time in Unix milliseconds.
pub trait Clock: Send + Sync {
    /// Current UTC time in Unix milliseconds.
    fn now_ms(&self) -> i64;
}

impl<T: Clock + ?Sized> Clock for Arc<T> {
    fn now_ms(&self) -> i64 {
        (**self).now_ms()
    }
}

/// Real time.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// Manually advanced clock for tests and deterministic simulations.
#[derive(Debug, Default)]
pub struct ManualClock {
    ms: AtomicI64,
}

impl ManualClock {
    /// Create a clock frozen at `ms`.
    pub fn new(ms: i64) -> Self {
        Self {
            ms: AtomicI64::new(ms),
        }
    }

    /// Move the clock to `ms`.
    pub fn set(&self, ms: i64) {
        self.ms.store(ms, Ordering::SeqCst);
    }

    /// Advance by `delta_ms` (may be negative).
    pub fn advance(&self, delta_ms: i64) {
        self.ms.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> i64 {
        self.ms.load(Ordering::SeqCst)
    }
}

/// UTC civil day (`YYYY-MM-DD`) containing `ms`.
pub fn utc_day_from_ms(ms: i64) -> String {
    let (y, m, d) = civil_from_days(ms.div_euclid(DAY_MS));
    format!("{y:04}-{m:02}-{d:02}")
}

/// First millisecond of the next UTC day after `ms`.
pub fn next_utc_midnight_ms(ms: i64) -> i64 {
    (ms.div_euclid(DAY_MS) + 1) * DAY_MS
}

/// Howard Hinnant's `civil_from_days` for days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_days_and_midnight() {
        // 2026-12-11T00:00:00Z
        let t = 1_796_947_200_000;
        assert_eq!(utc_day_from_ms(t), "2026-12-11");
        assert_eq!(next_utc_midnight_ms(t), t + DAY_MS);
        assert_eq!(utc_day_from_ms(t + DAY_MS - 1), "2026-12-11");
        assert_eq!(utc_day_from_ms(t + DAY_MS), "2026-12-12");
        assert_eq!(utc_day_from_ms(0), "1970-01-01");
    }

    #[test]
    fn manual_clock_moves() {
        let c = ManualClock::new(10);
        assert_eq!(c.now_ms(), 10);
        c.advance(5);
        assert_eq!(c.now_ms(), 15);
        c.set(1);
        assert_eq!(c.now_ms(), 1);
    }
}
