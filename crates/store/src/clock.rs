//! UTC time helpers.
//!
//! The store deliberately has no calendar dependency: every timestamp that
//! crosses a process boundary is RFC3339 UTC and every retention window is a
//! whole number of seconds. The civil-date conversion below is the standard
//! days-from-epoch algorithm (Howard Hinnant's `civil_from_days`).

use std::time::{SystemTime, UNIX_EPOCH};

pub const DAY_SECS: i64 = 86_400;

/// Unix milliseconds.
pub fn now_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(_) => 0,
    }
}

/// Unix seconds.
pub fn now_s() -> i64 {
    now_ms() / 1000
}

/// Current time as `YYYY-MM-DDTHH:MM:SSZ`.
pub fn now_rfc3339() -> String {
    rfc3339_from_unix_s(now_s())
}

/// Convert unix seconds to `YYYY-MM-DDTHH:MM:SSZ`.
pub fn rfc3339_from_unix_s(secs: i64) -> String {
    let days = secs.div_euclid(DAY_SECS);
    let sod = secs.rem_euclid(DAY_SECS);
    let (y, m, d) = civil_from_days(days);
    let (h, min, s) = (sod / 3600, (sod % 3600) / 60, sod % 60);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}Z")
}

/// Convert unix seconds to the UTC calendar day `YYYY-MM-DD`.
pub fn day_from_unix_s(secs: i64) -> String {
    let (y, m, d) = civil_from_days(secs.div_euclid(DAY_SECS));
    format!("{y:04}-{m:02}-{d:02}")
}

/// Extract the `YYYY-MM-DD` prefix of a canonical RFC3339 timestamp.
pub fn day_from_ts(ts: &str) -> Option<String> {
    let b = ts.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    if !b[..4].iter().all(u8::is_ascii_digit)
        || !b[5..7].iter().all(u8::is_ascii_digit)
        || !b[8..10].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    Some(ts[..10].to_string())
}

/// Normalize a Go RFC3339 timestamp to `YYYY-MM-DDTHH:MM:SSZ` when it already
/// carries a `Z` suffix; otherwise return it unchanged. Imports use SQLite's
/// `strftime` for offset-bearing values, so this only needs the common case.
pub fn normalize_z(ts: &str) -> String {
    let t = ts.trim();
    if t.len() >= 20 && t.as_bytes()[10] == b'T' && t.ends_with('Z') {
        let mut out = t[..19].to_string();
        out.push('Z');
        out
    } else {
        t.to_string()
    }
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_known_dates() {
        assert_eq!(rfc3339_from_unix_s(0), "1970-01-01T00:00:00Z");
        assert_eq!(day_from_unix_s(0), "1970-01-01");
        // 2026-12-11T00:00:00Z
        let t = 1_796_947_200;
        assert_eq!(rfc3339_from_unix_s(t), "2026-12-11T00:00:00Z");
        assert_eq!(
            day_from_ts("2026-12-11T23:59:59Z").as_deref(),
            Some("2026-12-11")
        );
        assert_eq!(
            normalize_z("2026-12-11T01:02:03.456Z"),
            "2026-12-11T01:02:03Z"
        );
        assert_eq!(
            normalize_z("2026-12-11T01:02:03+03:00"),
            "2026-12-11T01:02:03+03:00"
        );
    }
}
