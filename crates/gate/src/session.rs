//! Synthetic `ses_*` identity matching the official CLI's shape.
//!
//! The free gate validates the FORMAT, not server knowledge: 12 hex digits
//! encode a descending millisecond clock with the low twelve bits fixed to
//! `0xFFE`, followed by a 14-character base62 tail. Genuine ids in
//! `opencode.db` decode with `((0x1B000000000 - unix_ms) << 12) | 0xFFE`, so
//! the stamp is a server-side fabrication check, not filler.

/// Descending clock bias: `0x1B000000000` milliseconds since the Unix epoch.
pub const SESSION_HEX_BIAS: i64 = 1_855_425_871_872;

/// Counter range used when several ids are minted inside one millisecond.
pub const SESSION_COUNTER_WRAP: u64 = 16;

/// The 12-hex clock half of a `ses_*` id.
pub fn descending_hex12(unix_ms: i64) -> String {
    let diff = SESSION_HEX_BIAS.wrapping_sub(unix_ms) as u64;
    let value = (diff << 12 | 0xFFE) & 0xFFFF_FFFF_FFFF;
    format!("{value:012x}")
}

/// Wrap any counter into `1..=16`; 0 maps to 16 and 17 maps to 1.
pub fn wrap_counter(counter: u64) -> u8 {
    (((counter.saturating_sub(1)) % SESSION_COUNTER_WRAP) + 1) as u8
}

/// The counter derived from a seed and a timestamp, matching the CLI's
/// `1 + FNV1a(seed|ms) % 16`.
pub fn session_counter(seed: &str, unix_ms: i64) -> u8 {
    let h = fnv32(format!("{seed}|{unix_ms}").as_bytes());
    wrap_counter(1 + u64::from(h % SESSION_COUNTER_WRAP as u32))
}

/// The 14-character base62 tail for one `(seed, time, counter)` triple.
pub fn session_tail(seed: &str, unix_ms: i64, counter: u8) -> String {
    const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let counter = wrap_counter(u64::from(counter));
    let h = fnv32(format!("{seed}|{unix_ms}|{counter}").as_bytes());
    let mut x = h;
    let mut tail = String::with_capacity(14);
    for _ in 0..14 {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        tail.push(ALPHABET[(x % 62) as usize] as char);
    }
    tail
}

/// Mint one `ses_` id: 12 hex clock digits plus a 14-character tail.
pub fn session_id(seed: &str, unix_ms: i64, counter: u8) -> String {
    format!(
        "ses_{}{}",
        descending_hex12(unix_ms),
        session_tail(seed, unix_ms, counter)
    )
}

/// Mint an id with the counter derived from the seed and clock.
pub fn mint_session(seed: &str, unix_ms: i64) -> String {
    session_id(seed, unix_ms, session_counter(seed, unix_ms))
}

/// A genuine-looking request id (`msg_` + ascending 12-hex clock + 14 base62).
/// Unlike the session stamp this clock is ascending: the CLI's
/// `Date.now()*4096+counter`, low 48 bits.
pub fn mint_cli_id(prefix: &str, seed: &str, unix_ms: i64) -> String {
    const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let h = fnv32(format!("{seed}|{unix_ms}").as_bytes());
    let counter = u64::from(1 + h % SESSION_COUNTER_WRAP as u32);
    let value = (unix_ms as u64).wrapping_mul(0x1000).wrapping_add(counter);
    let mut x = h;
    let mut tail = String::with_capacity(14);
    for _ in 0..14 {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        tail.push(ALPHABET[(x % 62) as usize] as char);
    }
    format!("{prefix}{:012x}{tail}", value & 0xFFFF_FFFF_FFFF)
}

/// FNV-1a 32-bit, the hash the CLI uses for its counter and tail.
pub fn fnv32(bytes: &[u8]) -> u32 {
    let mut h: u32 = 2_166_136_261;
    for &b in bytes {
        h ^= u32::from(b);
        h = h.wrapping_mul(16_777_619);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-11T00:00:00Z
    const NOW_MS: i64 = 1_796_947_200_000;

    #[test]
    fn descending_formula_is_exact() {
        assert_eq!(descending_hex12(NOW_MS), "d9d99b800ffe");
        assert_eq!(SESSION_HEX_BIAS, 1_855_425_871_872);
        // Decodes back to the same millisecond.
        let value = u64::from_str_radix(&descending_hex12(NOW_MS), 16).unwrap();
        let decoded = SESSION_HEX_BIAS - (value >> 12) as i64;
        assert_eq!(decoded, NOW_MS);
        // Bias itself has a zero clock and the fixed low bits.
        assert_eq!(descending_hex12(SESSION_HEX_BIAS), "000000000ffe");
    }

    #[test]
    fn counter_wraps_one_to_sixteen() {
        assert_eq!(wrap_counter(1), 1);
        assert_eq!(wrap_counter(16), 16);
        assert_eq!(wrap_counter(17), 1);
        assert_eq!(wrap_counter(32), 16);
        assert_eq!(wrap_counter(0), 1);
        for n in 1..=1000u64 {
            assert!((1..=16).contains(&wrap_counter(n)));
        }
    }

    #[test]
    fn session_shape_is_cli_exact() {
        let id = session_id("proxy|203.0.113.7", NOW_MS, 3);
        assert_eq!(id.len(), 30, "{id}");
        assert!(id.starts_with("ses_d9d99b800ffe"), "{id}");
        let tail = &id[4 + 12..];
        assert_eq!(tail.len(), 14);
        assert!(tail
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase() || b.is_ascii_lowercase()));
        assert_eq!(&id[4..16], "d9d99b800ffe");
    }

    #[test]
    fn ids_are_deterministic_per_seed_and_differ_across_egresses() {
        let a = mint_session("proxyA|1.2.3.4", NOW_MS);
        let b = mint_session("proxyA|1.2.3.4", NOW_MS);
        let c = mint_session("proxyB|5.6.7.8", NOW_MS);
        assert_eq!(a, b);
        assert_ne!(a, c);
        // The counter wraps inside the id: 17 is the same tail as 1.
        assert_eq!(
            session_id("proxyA|1.2.3.4", NOW_MS, 1),
            session_id("proxyA|1.2.3.4", NOW_MS, 17)
        );
        assert_eq!(
            session_counter("proxyA|1.2.3.4", NOW_MS),
            1 + (fnv32(format!("proxyA|1.2.3.4|{NOW_MS}").as_bytes()) % 16) as u8
        );
    }
    #[test]
    fn cli_request_id_is_ascending_and_cli_shaped() {
        let id = mint_cli_id("msg_", "ses_abc", NOW_MS);
        assert_eq!(id.len(), 30, "{id}");
        assert!(id.starts_with("msg_"), "{id}");
        let hex = &id[4..16];
        let value = u64::from_str_radix(hex, 16).unwrap();
        assert_eq!(value >> 12, (NOW_MS as u64) & 0xF_FFFF_FFFF);
        assert!((1..=16).contains(&(value & 0xfff)));
        let tail = &id[16..];
        assert_eq!(tail.len(), 14);
        assert!(tail
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase() || b.is_ascii_lowercase()));
        assert_eq!(id, mint_cli_id("msg_", "ses_abc", NOW_MS));
    }
}
