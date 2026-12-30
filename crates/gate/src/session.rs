//! Synthetic `ses_*` and `msg_*` identities matching the official OpenCode
//! 2.6.6 `Identifier` generator (`packages/schema/src/identifier.ts`).
//!
//! The CLI keeps one module-level clock shared by ascending and descending
//! ids:
//!
//! ```text
//! current = Date.now() * 0x1000 + counter
//! ```
//!
//! `counter` resets to 0 when the millisecond changes and increments before
//! each id. The 12-hex clock half is the low 48 bits of `~current` for a
//! descending id (`ses_`) and of `current` for an ascending id (`msg_`). The
//! remaining 14 characters are fourteen OS-random bytes mapped into
//! `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz` with
//! `byte % 62`.

use std::sync::Mutex;

const CHARS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const TAIL_LEN: usize = 14;
const CLOCK_MASK: u128 = (1 << 48) - 1;

struct Clock {
    last_ms: i64,
    counter: u64,
}

static CLOCK: Mutex<Clock> = Mutex::new(Clock {
    last_ms: 0,
    counter: 0,
});

fn next_counter(unix_ms: i64) -> u64 {
    let mut clock = CLOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if unix_ms != clock.last_ms {
        clock.last_ms = unix_ms;
        clock.counter = 0;
    }
    clock.counter = clock.counter.saturating_add(1);
    clock.counter
}

/// The 12-hex clock half of one identifier.
///
/// `descending` produces the CLI's `~current` form used by session ids;
/// `ascending` produces `current`, used by message ids. Both take the low 48
/// bits, matching the six bytes the CLI emits.
pub fn identifier_hex12(unix_ms: i64, counter: u64, descending: bool) -> String {
    let ms = u128::try_from(unix_ms).unwrap_or(0);
    let current = ((ms << 12) + u128::from(counter)) & CLOCK_MASK;
    let value = if descending {
        (!current) & CLOCK_MASK
    } else {
        current
    };
    let mut out = String::with_capacity(12);
    for shift in (0..6).rev() {
        use std::fmt::Write as _;
        let _ = write!(out, "{:02x}", ((value >> (shift * 8)) & 0xff) as u8);
    }
    out
}

fn random_tail() -> String {
    let mut bytes = [0u8; TAIL_LEN];
    if getrandom::getrandom(&mut bytes).is_err() {
        // An OS RNG failure must not produce a malformed identifier. Mix a
        // process-local state as a last-resort fallback.
        static FALLBACK: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0x9E37_79B9_7F4A_7C15);
        let mut x = FALLBACK.fetch_add(0x9E37_79B9_7F4A_7C15, std::sync::atomic::Ordering::Relaxed);
        for byte in &mut bytes {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *byte = x as u8;
        }
    }
    bytes
        .iter()
        .map(|byte| CHARS[(*byte as usize) % CHARS.len()] as char)
        .collect()
}

/// One identifier with the CLI's clock half and a fresh random tail.
pub fn identifier(prefix: &str, unix_ms: i64, descending: bool) -> String {
    let counter = next_counter(unix_ms);
    format!(
        "{prefix}{}{}",
        identifier_hex12(unix_ms, counter, descending),
        random_tail()
    )
}

/// Mint one `ses_` id. `seed` is accepted for call-site compatibility; the
/// official generator's tail is random and its clock is global, not seeded.
pub fn mint_session(_seed: &str, unix_ms: i64) -> String {
    identifier("ses_", unix_ms, true)
}

/// Mint one ascending CLI id (`msg_...`). `seed` is kept for call-site
/// compatibility; the official generator is clock- and random-based.
pub fn mint_cli_id(prefix: &str, _seed: &str, unix_ms: i64) -> String {
    identifier(prefix, unix_ms, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-11T00:00:00Z
    const NOW_MS: i64 = 1_796_947_200_000;

    #[test]
    fn clock_half_matches_official_formula() {
        // ~((NOW_MS << 12) + 1) low 48 bits
        assert_eq!(identifier_hex12(NOW_MS, 1, true), "d9d99b7ffffe");
        assert_eq!(identifier_hex12(NOW_MS, 2, true), "d9d99b7ffffd");
        assert_eq!(identifier_hex12(NOW_MS, 1, false), "262664800001");
        assert_eq!(identifier_hex12(NOW_MS, 2, false), "262664800002");
    }

    #[test]
    fn session_shape_is_cli_exact() {
        let id = mint_session("proxy|203.0.113.7", NOW_MS);
        assert_eq!(id.len(), 30, "{id}");
        assert!(id.starts_with("ses_"), "{id}");
        let tail = &id[4 + 12..];
        assert_eq!(tail.len(), TAIL_LEN);
        assert!(tail
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase() || b.is_ascii_lowercase()));
    }

    #[test]
    fn ids_are_unique_and_counter_advances_inside_one_ms() {
        let a = mint_session("same", NOW_MS);
        let b = mint_session("same", NOW_MS);
        assert_ne!(a, b);
        let c = mint_cli_id("msg_", "same", NOW_MS);
        assert_ne!(a, c);
        assert!(c.starts_with("msg_"));
        assert_eq!(c.len(), 30);
    }

    #[test]
    fn request_id_is_ascending_and_cli_shaped() {
        let id = mint_cli_id("msg_", "ses_abc", NOW_MS);
        assert_eq!(id.len(), 30, "{id}");
        assert!(id.starts_with("msg_"), "{id}");
        let hex = &id[4..16];
        let value = u64::from_str_radix(hex, 16).unwrap();
        assert_eq!(value >> 12, (NOW_MS as u64) & 0xF_FFFF_FFFF);
    }
}
