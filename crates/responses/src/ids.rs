//! Response/item identifiers.
//!
//! OpenAI ids are opaque strings; the adapter only has to keep them unique
//! and prefixed. A process-wide atomic counter plus the wall clock gives a
//! collision-free value without pulling in a random-number dependency.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn token() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{now:016x}{seq:016x}")
}

fn prefixed(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 32);
    out.push_str(prefix);
    out.push_str(&token());
    out
}

pub fn response_id() -> String {
    prefixed("resp_")
}

pub fn message_id() -> String {
    prefixed("msg_")
}

pub fn function_call_id() -> String {
    prefixed("fc_")
}

pub fn call_id() -> String {
    prefixed("call_")
}

pub fn chat_completion_id() -> String {
    prefixed("chatcmpl-")
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
