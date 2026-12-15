//! Per-model lockout: repeated failures across providers take a model out of
//! service for a cooldown, with a spaced half-open probe so a recovered model
//! unlocks instead of answering 429 for the whole lockout window.
//!
//! Semantics preserved from the Go `internal/lockout`:
//! * failures are kept in a sliding window; stale ones never count;
//! * reaching `max_failures` inside the window locks the model for
//!   `lockout`, and the first probe waits one `probe_interval`;
//! * while locked, a failure (including a failed probe) extends the lock;
//! * a success clears the model's history entirely.
//!
//! `max_failures < 0` disables the tracker.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::ControlResult;
use crate::store::ControlStore;

/// Default failures inside the window before locking.
pub const DEFAULT_MAX_FAILURES: i32 = 10;
/// Default sliding window.
pub const DEFAULT_WINDOW: Duration = Duration::from_secs(300);
/// Default lock duration.
pub const DEFAULT_LOCKOUT: Duration = Duration::from_secs(900);
/// Default spacing between half-open probes.
pub const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_secs(5);

/// Lockout tuning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockoutConfig {
    /// Failures inside `window` that trigger a lock. Negative disables.
    pub max_failures: i32,
    /// Sliding failure window.
    pub window: Duration,
    /// How long the model stays locked.
    pub lockout: Duration,
    /// One probe is admitted per interval while locked.
    pub probe_interval: Duration,
}

impl Default for LockoutConfig {
    fn default() -> Self {
        Self {
            max_failures: DEFAULT_MAX_FAILURES,
            window: DEFAULT_WINDOW,
            lockout: DEFAULT_LOCKOUT,
            probe_interval: DEFAULT_PROBE_INTERVAL,
        }
    }
}

impl LockoutConfig {
    fn normalized(mut self) -> Self {
        if self.max_failures == 0 {
            self.max_failures = DEFAULT_MAX_FAILURES;
        }
        if self.window.is_zero() {
            self.window = DEFAULT_WINDOW;
        }
        if self.lockout.is_zero() {
            self.lockout = DEFAULT_LOCKOUT;
        }
        // A zero probe interval is meaningful: it means "no probe wait"
        // (every locked request is let through instead of queued), so keep
        // it. Only the struct default supplies the 5 s fallback.
        self
    }
}

/// Admission decision for one model.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LockoutDecision {
    /// Model is usable.
    Allowed,
    /// Lock is active but the probe slot is open to this request.
    Probe {
        /// Lock end if the probe fails.
        until_ms: i64,
    },
    /// Refused until `until_ms`.
    Denied {
        /// Lock end.
        until_ms: i64,
        /// Milliseconds until then (never negative).
        retry_after_ms: i64,
    },
}

/// What happened to a model's lockout state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LockoutEvent {
    /// Threshold reached; model locked.
    Locked,
    /// A failure while locked extended the lock.
    Extended,
    /// One half-open probe was admitted.
    ProbeGranted,
    /// Lock elapsed without a probe.
    UnlockedExpired,
    /// A successful request cleared the model.
    UnlockedSuccess,
}

impl LockoutEvent {
    /// Stable name for logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Extended => "extended",
            Self::ProbeGranted => "probe_granted",
            Self::UnlockedExpired => "unlocked_expired",
            Self::UnlockedSuccess => "unlocked_success",
        }
    }
}

/// Explicit lockout transition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockoutTransition {
    /// Model.
    pub model: String,
    /// Event.
    pub event: LockoutEvent,
    /// Event time, Unix ms.
    pub at_ms: i64,
    /// Lock end after the event (absent when unlocked).
    pub locked_until_ms: Option<i64>,
    /// Failures observed in the window at the event.
    pub recent_failures: u32,
}

/// Result of [`ModelLockout::check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockoutCheck {
    /// Admission decision.
    pub decision: LockoutDecision,
    /// Set when the check unlocked an expired model or granted a probe.
    pub transition: Option<LockoutTransition>,
}

/// Status snapshot for one model.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockoutSnapshot {
    /// Model.
    pub model: String,
    /// Active lock end.
    pub locked_until_ms: Option<i64>,
    /// Failures in the sliding window.
    pub recent_failures: u32,
    /// Last recorded failure text.
    pub last_error: String,
}

/// Raw persisted lockout state for one model.
///
/// [`LockoutSnapshot`] is the public status shape (active lock end, count);
/// this carries the exact sliding window and probe timestamp needed to resume
/// after a restart. `locked_until_ms == 0` means no active lock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockoutState {
    /// Model.
    pub model: String,
    /// Failure instants inside the window, oldest first, Unix ms.
    pub failures: Vec<i64>,
    /// Lock end, Unix ms; `0` when unlocked.
    pub locked_until_ms: i64,
    /// Last half-open probe instant, Unix ms; `0` when none.
    pub last_probe_ms: i64,
    /// Last recorded failure text.
    pub last_error: String,
}

#[derive(Clone, Debug, Default)]
struct Entry {
    failures: VecDeque<i64>,
    locked_until_ms: i64,
    last_probe_ms: i64,
    last_error: String,
}

/// Sliding-window lockout tracker for all models.
pub struct ModelLockout {
    config: LockoutConfig,
    entries: Mutex<BTreeMap<String, Entry>>,
}

impl ModelLockout {
    /// Create an empty tracker.
    pub fn new(config: LockoutConfig) -> Self {
        Self {
            config: config.normalized(),
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Effective config.
    pub fn config(&self) -> &LockoutConfig {
        &self.config
    }

    /// True when `max_failures < 0`.
    pub fn is_disabled(&self) -> bool {
        self.config.max_failures < 0
    }

    /// Whether `model` may be attempted now. While locked this admits one
    /// probe per `probe_interval`.
    pub fn check(&self, model: &str, now_ms: i64) -> LockoutCheck {
        if self.is_disabled() {
            return LockoutCheck {
                decision: LockoutDecision::Allowed,
                transition: None,
            };
        }
        let mut entries = self.lock();
        let Some(entry) = entries.get_mut(model) else {
            return LockoutCheck {
                decision: LockoutDecision::Allowed,
                transition: None,
            };
        };
        prune(entry, now_ms, &self.config);

        if entry.locked_until_ms > now_ms {
            let until = entry.locked_until_ms;
            if now_ms.saturating_sub(entry.last_probe_ms) >= duration_ms(self.config.probe_interval)
            {
                entry.last_probe_ms = now_ms;
                let transition = make_transition(
                    model,
                    LockoutEvent::ProbeGranted,
                    now_ms,
                    Some(until),
                    entry.failures.len(),
                );
                return LockoutCheck {
                    decision: LockoutDecision::Probe { until_ms: until },
                    transition: Some(transition),
                };
            }
            return LockoutCheck {
                decision: LockoutDecision::Denied {
                    until_ms: until,
                    retry_after_ms: until.saturating_sub(now_ms),
                },
                transition: None,
            };
        }

        if entry.locked_until_ms != 0 {
            // Lock elapsed without a successful probe: forget the entry.
            let recent = entry.failures.len();
            entries.remove(model);
            return LockoutCheck {
                decision: LockoutDecision::Allowed,
                transition: Some(make_transition(
                    model,
                    LockoutEvent::UnlockedExpired,
                    now_ms,
                    None,
                    recent,
                )),
            };
        }

        LockoutCheck {
            decision: LockoutDecision::Allowed,
            transition: None,
        }
    }

    /// Record a failed attempt. Locks on threshold, extends while locked.
    pub fn record_failure(
        &self,
        model: &str,
        error: impl Into<String>,
        now_ms: i64,
    ) -> Option<LockoutTransition> {
        if self.is_disabled() {
            return None;
        }
        let mut entries = self.lock();
        let entry = entries.entry(model.to_string()).or_default();
        prune(entry, now_ms, &self.config);
        entry.failures.push_back(now_ms);
        entry.last_error = error.into();

        if entry.locked_until_ms > now_ms {
            entry.locked_until_ms = now_ms.saturating_add(duration_ms(self.config.lockout));
            return Some(make_transition(
                model,
                LockoutEvent::Extended,
                now_ms,
                Some(entry.locked_until_ms),
                entry.failures.len(),
            ));
        }

        if entry.failures.len() as i32 >= self.config.max_failures {
            let observed = entry.failures.len();
            entry.locked_until_ms = now_ms.saturating_add(duration_ms(self.config.lockout));
            entry.last_probe_ms = now_ms;
            entry.failures.clear();
            return Some(make_transition(
                model,
                LockoutEvent::Locked,
                now_ms,
                Some(entry.locked_until_ms),
                observed,
            ));
        }
        None
    }

    /// Record a success: clear the model's history and any lock.
    pub fn record_success(&self, model: &str, now_ms: i64) -> Option<LockoutTransition> {
        if self.is_disabled() {
            return None;
        }
        let mut entries = self.lock();
        let entry = entries.remove(model)?;
        if entry.locked_until_ms == 0 && entry.failures.is_empty() {
            return None;
        }
        Some(make_transition(
            model,
            LockoutEvent::UnlockedSuccess,
            now_ms,
            None,
            entry.failures.len(),
        ))
    }

    /// Clear every model. Callers use this when the egress pool was rebuilt
    /// and the failures describe an outage that no longer exists. Returns how
    /// many models were cleared.
    pub fn reset_all(&self) -> usize {
        let mut entries = self.lock();
        let count = entries.len();
        entries.clear();
        count
    }

    /// Active lock end for `model`, if locked at `now_ms`.
    pub fn locked_until(&self, model: &str, now_ms: i64) -> Option<i64> {
        let entries = self.lock();
        entries
            .get(model)
            .filter(|entry| entry.locked_until_ms > now_ms)
            .map(|entry| entry.locked_until_ms)
    }

    /// Snapshot of every model with a lock or live failures, pruning stale
    /// failures first.
    pub fn snapshot(&self, now_ms: i64) -> Vec<LockoutSnapshot> {
        let mut entries = self.lock();
        let mut expired = Vec::new();
        for (model, entry) in entries.iter_mut() {
            prune(entry, now_ms, &self.config);
            if entry.locked_until_ms > 0 && entry.locked_until_ms <= now_ms {
                expired.push(model.clone());
            }
        }
        for model in expired {
            entries.remove(&model);
        }
        entries
            .iter()
            .filter(|(_, entry)| entry.locked_until_ms != 0 || !entry.failures.is_empty())
            .map(|(model, entry)| LockoutSnapshot {
                model: model.clone(),
                locked_until_ms: (entry.locked_until_ms > 0).then_some(entry.locked_until_ms),
                recent_failures: entry.failures.len().min(u32::MAX as usize) as u32,
                last_error: entry.last_error.clone(),
            })
            .collect()
    }

    /// Export exactly what a restart needs for `model`, pruning stale failures.
    ///
    /// Returns `None` when the model has no live failures or active lock (an
    /// expired lock is treated as gone, matching [`Self::check`]).
    pub fn export_state(&self, model: &str, now_ms: i64) -> Option<LockoutState> {
        let mut entries = self.lock();
        let entry = entries.get_mut(model)?;
        prune(entry, now_ms, &self.config);
        entry_state(model, entry, now_ms)
    }

    /// Export every model that would survive a restart.
    pub fn export_states(&self, now_ms: i64) -> Vec<LockoutState> {
        let mut entries = self.lock();
        let mut out = Vec::new();
        for (model, entry) in entries.iter_mut() {
            prune(entry, now_ms, &self.config);
            if let Some(state) = entry_state(model, entry, now_ms) {
                out.push(state);
            }
        }
        out
    }

    /// Replace the in-memory state for `state.model` (startup restore).
    ///
    /// This does not persist anything by itself; use [`Self::persist`] after a
    /// mutation or [`Self::load`] to hydrate from a store.
    pub fn import_state(&self, state: LockoutState) {
        let mut entries = self.lock();
        entries.insert(
            state.model.clone(),
            Entry {
                failures: state.failures.into_iter().collect(),
                locked_until_ms: state.locked_until_ms,
                last_probe_ms: state.last_probe_ms,
                last_error: state.last_error,
            },
        );
    }

    /// Persist the current state for `model`, deleting the row when the model
    /// has no live failures or lock. Call after `record_failure`,
    /// `record_success`, `check`, and any probe admission.
    pub fn persist(&self, store: &dyn ControlStore, model: &str, now_ms: i64) -> ControlResult<()> {
        match self.export_state(model, now_ms) {
            Some(state) => store.lockout_save(&state),
            None => {
                store.lockout_delete(model)?;
                Ok(())
            }
        }
    }

    /// Hydrate every persisted model into this tracker (startup).
    pub fn load(&self, store: &dyn ControlStore) -> ControlResult<usize> {
        let states = store.lockout_list()?;
        let count = states.len();
        for state in states {
            self.import_state(state);
        }
        Ok(count)
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Entry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn prune(entry: &mut Entry, now_ms: i64, config: &LockoutConfig) {
    let cutoff = now_ms.saturating_sub(duration_ms(config.window));
    while let Some(front) = entry.failures.front() {
        if *front > cutoff {
            break;
        }
        entry.failures.pop_front();
    }
}

fn make_transition(
    model: &str,
    event: LockoutEvent,
    at_ms: i64,
    locked_until_ms: Option<i64>,
    recent_failures: usize,
) -> LockoutTransition {
    LockoutTransition {
        model: model.to_string(),
        event,
        at_ms,
        locked_until_ms,
        recent_failures: recent_failures.min(u32::MAX as usize) as u32,
    }
}

fn entry_state(model: &str, entry: &Entry, now_ms: i64) -> Option<LockoutState> {
    if entry.locked_until_ms > 0 && entry.locked_until_ms <= now_ms {
        return None;
    }
    if entry.locked_until_ms == 0 && entry.failures.is_empty() {
        return None;
    }
    Some(LockoutState {
        model: model.to_string(),
        failures: entry.failures.iter().copied().collect(),
        locked_until_ms: entry.locked_until_ms,
        last_probe_ms: entry.last_probe_ms,
        last_error: entry.last_error.clone(),
    })
}

fn duration_ms(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryControlStore;

    fn tracker() -> ModelLockout {
        ModelLockout::new(LockoutConfig {
            max_failures: 3,
            window: Duration::from_secs(60),
            lockout: Duration::from_secs(10),
            probe_interval: Duration::from_secs(5),
        })
    }

    #[test]
    fn locks_on_threshold_probes_and_unlocks_on_success() {
        let t = tracker();
        assert_eq!(t.check("m", 0).decision, LockoutDecision::Allowed);
        assert!(t.record_failure("m", "e1", 0).is_none());
        assert!(t.record_failure("m", "e2", 1_000).is_none());
        let locked = t.record_failure("m", "e3", 2_000).expect("threshold locks");
        assert_eq!(locked.event, LockoutEvent::Locked);
        assert_eq!(locked.recent_failures, 3);
        assert_eq!(locked.locked_until_ms, Some(12_000));

        assert_eq!(
            t.check("m", 3_000).decision,
            LockoutDecision::Denied {
                until_ms: 12_000,
                retry_after_ms: 9_000
            }
        );
        let probe = t.check("m", 7_000);
        assert_eq!(probe.decision, LockoutDecision::Probe { until_ms: 12_000 });
        assert_eq!(probe.transition.unwrap().event, LockoutEvent::ProbeGranted);
        assert!(matches!(
            t.check("m", 7_100).decision,
            LockoutDecision::Denied { .. }
        ));

        let extended = t
            .record_failure("m", "probe failed", 7_100)
            .expect("failed probe extends");
        assert_eq!(extended.event, LockoutEvent::Extended);
        assert_eq!(extended.locked_until_ms, Some(17_100));
        assert_eq!(t.locked_until("m", 12_000), Some(17_100));

        let unlocked = t.record_success("m", 17_200).expect("success unlocks");
        assert_eq!(unlocked.event, LockoutEvent::UnlockedSuccess);
        assert_eq!(t.check("m", 17_300).decision, LockoutDecision::Allowed);
        assert!(t.snapshot(17_300).is_empty());
    }

    #[test]
    fn expired_lock_unlocks_without_a_probe() {
        let t = tracker();
        t.record_failure("m", "e", 0);
        t.record_failure("m", "e", 100);
        t.record_failure("m", "e", 200);
        let check = t.check("m", 10_201);
        assert_eq!(check.decision, LockoutDecision::Allowed);
        assert_eq!(
            check.transition.unwrap().event,
            LockoutEvent::UnlockedExpired
        );
        assert_eq!(t.check("m", 10_202).decision, LockoutDecision::Allowed);
    }

    #[test]
    fn failures_slide_out_of_the_window() {
        let t = ModelLockout::new(LockoutConfig {
            max_failures: 3,
            window: Duration::from_secs(10),
            lockout: Duration::from_secs(60),
            probe_interval: Duration::from_secs(5),
        });
        t.record_failure("m", "old", 0);
        t.record_failure("m", "e", 9_000);
        assert!(
            t.record_failure("m", "e", 10_500).is_none(),
            "the 0 ms failure has left the 10 s window, leaving two"
        );
        let locked = t
            .record_failure("m", "e", 10_600)
            .expect("three failures now inside the window");
        assert_eq!(locked.event, LockoutEvent::Locked);
    }

    #[test]
    fn success_clears_the_failure_history() {
        let t = tracker();
        t.record_failure("m", "e", 0);
        t.record_failure("m", "e", 1_000);
        t.record_success("m", 2_000);
        t.record_failure("m", "e", 3_000);
        t.record_failure("m", "e", 4_000);
        assert!(
            t.record_failure("m", "e", 5_000).is_some(),
            "three fresh failures lock"
        );
    }

    #[test]
    fn disabled_tracker_always_allows() {
        let t = ModelLockout::new(LockoutConfig {
            max_failures: -1,
            ..LockoutConfig::default()
        });
        for i in 0..100 {
            assert!(t.record_failure("m", "ignored", i).is_none());
        }
        assert_eq!(t.check("m", 1_000).decision, LockoutDecision::Allowed);
        assert!(t.is_disabled());
    }

    #[test]
    fn persisted_lock_survives_into_a_fresh_tracker() {
        let store = MemoryControlStore::new();
        let t = tracker();
        assert!(t.record_failure("m", "e1", 0).is_none());
        assert!(t.record_failure("m", "e2", 1_000).is_none());
        assert!(t.record_failure("m", "e3", 2_000).is_some());
        t.persist(&store, "m", 2_500).unwrap();
        assert!(store.lockout_load("m").unwrap().is_some());

        let restored = ModelLockout::new(t.config().clone());
        assert_eq!(restored.load(&store).unwrap(), 1);
        assert!(matches!(
            restored.check("m", 2_500).decision,
            LockoutDecision::Denied {
                until_ms: 12_000,
                ..
            }
        ));
        // Once the lock expires, persisting the model deletes its row.
        restored.persist(&store, "m", 12_001).unwrap();
        assert!(store.lockout_load("m").unwrap().is_none());
    }
}
