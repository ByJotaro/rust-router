//! Honest control-plane state for the Go-compatible v1 surfaces.
//!
//! The WARP account registry, endpoint scanner and daemon log collector are
//! not part of this build (there is no raw WARP driver here). Instead of
//! inventing accounts, endpoints or log lines:
//!   * read endpoints return empty arrays / empty strings;
//!   * write endpoints return a real `Job` in the `failed` state explaining
//!     what is missing, or a 400 for an unknown id;
//!   * activity and logs only contain events this process actually produced.
//!
//! When `crates/warp` is wired in, these stores are the place to attach the
//! real registry/scanner/log source without changing the wire shapes.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

const ACTIVITY_CAP: usize = 500;
const LOG_CAP: usize = 500;

#[derive(Clone, Debug, Serialize)]
pub struct Job {
    pub id: String,
    pub kind: String,
    pub state: String,
    pub message: String,
    pub progress: i32,
    pub created: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ActivityEntry {
    pub time: String,
    pub action: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub detail: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub err: String,
}

struct Inner {
    jobs: HashMap<String, Job>,
    activity: VecDeque<ActivityEntry>,
    logs: VecDeque<String>,
    seq: u64,
}

/// Shared, process-local control state. Cheap to clone through an `Arc`.
pub struct Control {
    inner: Mutex<Inner>,
    next_job: AtomicU64,
}

impl Default for Control {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Inner {
                jobs: HashMap::new(),
                activity: VecDeque::new(),
                logs: VecDeque::new(),
                seq: 0,
            }),
            next_job: AtomicU64::new(1),
        }
    }
}

impl Control {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_activity(
        &self,
        action: impl Into<String>,
        detail: impl Into<String>,
        ok: bool,
        err: impl Into<String>,
    ) {
        let entry = ActivityEntry {
            time: rfc3339_now(),
            action: action.into(),
            detail: detail.into(),
            ok,
            err: err.into(),
        };
        let mut inner = lock(&self.inner);
        inner.seq += 1;
        push_capped(&mut inner.activity, entry, ACTIVITY_CAP);
    }

    pub fn activity(&self, n: usize) -> Vec<ActivityEntry> {
        let inner = lock(&self.inner);
        let take = n.min(inner.activity.len());
        inner
            .activity
            .iter()
            .skip(inner.activity.len() - take)
            .cloned()
            .collect()
    }

    pub fn log_line(&self, line: impl Into<String>) {
        let mut inner = lock(&self.inner);
        push_capped(&mut inner.logs, line.into(), LOG_CAP);
    }

    pub fn logs(&self, n: usize) -> Vec<String> {
        let inner = lock(&self.inner);
        let take = n.min(inner.logs.len());
        inner
            .logs
            .iter()
            .skip(inner.logs.len() - take)
            .cloned()
            .collect()
    }

    /// A real job record for work this build cannot perform. The job ends
    /// `failed` immediately, so a 202 never claims work is still running.
    pub fn failed_job(&self, kind: &str, prefix: &str, message: impl Into<String>) -> Job {
        let seq = self.next_job.fetch_add(1, Ordering::Relaxed);
        let job = Job {
            id: format!("{prefix}-{seq}"),
            kind: kind.to_string(),
            state: "failed".to_string(),
            message: message.into(),
            progress: 0,
            created: rfc3339_now(),
        };
        lock(&self.inner).jobs.insert(job.id.clone(), job.clone());
        job
    }

    pub fn job(&self, id: &str) -> Option<Job> {
        lock(&self.inner).jobs.get(id).cloned()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

fn push_capped<T>(ring: &mut VecDeque<T>, item: T, cap: usize) {
    if ring.len() >= cap {
        ring.pop_front();
    }
    ring.push_back(item);
}

/// RFC3339 with nanoseconds (`2026-12-11T10:00:00.123456789Z`), matching the
/// Go activity/job timestamps without pulling a date-time dependency.
pub fn rfc3339_now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as i64;
    let nanos = now.subsec_nanos();
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{nanos:09}Z",
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60
    )
}

/// Howard Hinnant's days-since-epoch to civil date, valid for our range.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year, month as u32, day as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_are_rfc3339_utc() {
        let stamp = rfc3339_now();
        assert_eq!(stamp.len(), 30, "{stamp}");
        assert_eq!(&stamp[4..5], "-");
        assert_eq!(&stamp[10..11], "T");
        assert!(stamp.ends_with('Z'));
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_000), (2024, 10, 4));
    }

    #[test]
    fn failed_job_is_visible_and_capped_activity_is_oldest_first() {
        let control = Control::new();
        let job = control.failed_job("scan", "scan", "unavailable");
        assert_eq!(control.job(&job.id).unwrap().state, "failed");
        for i in 0..(ACTIVITY_CAP + 5) {
            control.record_activity(format!("a{i}"), "", true, "");
        }
        let tail = control.activity(3);
        assert_eq!(tail.len(), 3);
        assert_eq!(tail[0].action, format!("a{}", ACTIVITY_CAP + 2));
        assert_eq!(tail[2].action, format!("a{}", ACTIVITY_CAP + 4));
    }
}
