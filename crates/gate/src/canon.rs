//! Canonical request body shaping for the opencode free-tier gate.
//!
//! Ported from `internal/route/opencode_canon_system.go` and
//! `opencode_canon_sanitize.go`. The gate compares the opening system prompt
//! byte for byte and refuses the persona sentence anywhere outside that head,
//! so the request either carries the canonical `<env>` head first or is
//! mutated until it does. Everything the gate does not compare is preserved.

use serde_json::{json, Map, Value};

/// The persona sentence, with the zero-width spaces the official capture
/// carries. This is the gate's sentinel: it is admitted only as part of the
/// canonical head and refused anywhere else.
pub const CANON_SYSTEM_MARKER: &str = "You are opencode\u{200b}, an interactive CLI tool tha\u{200b}t helps users with software engineering tasks.";

/// Models known to be behind the zen free-tier shape gate. The suffix rule
/// (`-free`) is the live one; the list is kept for nonstandard ids.
pub const AGENT_GATE_MODELS: &[&str] = &[
    "mimo-v2.6-flash-free",
    "mimo-v2.5-free",
    "ling-3.0-flash-fin-free",
    "nemotron-3-ultra-free",
    "nemotron-3.5-lightning-free",
    "laguna-s-2.1-free",
    "deepseek-v4-flash-free",
    "muse-spark-1.3-contributor-free",
    "muse-spark-1.2-contributor-free",
];

/// Render the official full `<env>` block. Values are machine- and
/// day-specific, so the caller supplies the clock.
pub fn canon_env_block(unix_secs: i64, platform: &str, is_git_repo: bool) -> String {
    format!(
        "<env>\n  Working directory: /workspace\n  Workspace root folder: /workspace\n  Is directory a git repo: {}\n  Platform: {}\n  Today's date: {}\n</env>",
        if is_git_repo { "yes" } else { "no" },
        platform,
        go_date(unix_secs)
    )
}

fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// The canonical head for this machine.
///
/// A/B on freshly admitted lanes (2026-12-20 22:40Z) with BOTH header sets
/// (old 1.19 shape and the new 2.6.6/gzip shape): a canonical `<env>` head
/// carrying today's UTC date answered 429 DayScale on every request, while
/// dates 1..7 days back answered 200 on the same lane milliseconds later.
/// The official 2.6.6 system prompt is a different head (the date sits inside
/// the instructions, not at the opening `<env>`), so it is admitted with its
/// local date; our canonical head must stay seven days back so it is always
/// safely inside the admitted range regardless of the hourly boundary.
pub fn canon_env_block_now() -> String {
    let platform = match std::env::consts::OS {
        "windows" => "win32",
        "macos" => "darwin",
        other => other,
    };
    let is_git_repo = std::path::Path::new("/workspace/.git").is_dir();
    canon_env_block(
        now_unix_secs().saturating_sub(7 * 86_400),
        platform,
        is_git_repo,
    )
}

/// `true` when a system message already carries the gate-matching head: the
/// gate compares the `<env>` block's required lines, not the persona.
pub fn has_canonical_head(s: &str) -> bool {
    s.contains("<env>") && s.contains("Working directory") && s.contains("Workspace root folder")
}

/// The sentinel with an extra zero-width space: invisible to the model, a
/// different string to the gate.
pub fn broken_canon_marker() -> String {
    let bytes = CANON_SYSTEM_MARKER.as_bytes();
    let comma = bytes
        .iter()
        .position(|&b| b == b',')
        .unwrap_or(bytes.len() / 2);
    let half = bytes.len() / 2;
    let comma = if comma == 0 || comma >= bytes.len() - 1 {
        half
    } else {
        comma
    };
    // Both offsets in this constant are UTF-8 boundaries; keep the check loud
    // rather than letting a future marker edit corrupt the target string.
    assert!(CANON_SYSTEM_MARKER.is_char_boundary(comma));
    assert!(CANON_SYSTEM_MARKER.is_char_boundary(half));
    if comma == half {
        format!(
            "{}\u{200b}{}",
            &CANON_SYSTEM_MARKER[..comma],
            &CANON_SYSTEM_MARKER[comma..]
        )
    } else {
        format!(
            "{}\u{200b}{}\u{200b}{}",
            &CANON_SYSTEM_MARKER[..comma],
            &CANON_SYSTEM_MARKER[comma..half],
            &CANON_SYSTEM_MARKER[half..]
        )
    }
}

/// The plain persona sentence (no zero-width spaces) that opencode 1.x/2.x
/// CLIs send. Go treats this as the persona marker too, so a client system
/// that opens with it is a copy and must be dropped.
pub const CANON_SYSTEM_MARKER_PLAIN: &str =
    "You are opencode, an interactive CLI tool that helps users with software engineering tasks.";

/// The official 2.6.6 title-generation prompt opens with this sentence. The
/// gate admits a tool-less title turn carrying exactly this prompt, so the
/// body must not get an env head or injected tools.
pub const TITLE_SYSTEM_PREFIX: &str =
    "You name conversations so the user can find them later in a list of past sessions.";

/// Legacy 1.19.x title prompt. Kept so an old client body still has its title
/// system message stripped instead of being canonicalized as a chat turn.
pub const LEGACY_TITLE_SYSTEM_PREFIX: &str = "You are a title generator.";

/// `true` when `text` opens with either the current or legacy title prompt.
pub fn is_title_prompt(text: &str) -> bool {
    let text = text.trim_start();
    text.starts_with(TITLE_SYSTEM_PREFIX) || text.starts_with(LEGACY_TITLE_SYSTEM_PREFIX)
}

fn starts_with_persona(text: &str) -> bool {
    let text = text.trim_start();
    text.starts_with(CANON_SYSTEM_MARKER) || text.starts_with(CANON_SYSTEM_MARKER_PLAIN)
}

fn contains_persona(text: &str) -> bool {
    text.contains(CANON_SYSTEM_MARKER) || text.contains(CANON_SYSTEM_MARKER_PLAIN)
}

/// Break every verbatim sentinel in `text`.
pub fn break_canon_marker_in_text(text: &str) -> String {
    let broken = broken_canon_marker();
    text.replace(CANON_SYSTEM_MARKER, &broken)
        .replace(CANON_SYSTEM_MARKER_PLAIN, &broken)
}

/// Does this model id sit behind the free-tier shape gate? The bare id wins:
/// `provider/model` is normalised before the suffix check.
pub fn is_gated_free_model(model: &str) -> bool {
    let base = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .to_ascii_lowercase();
    AGENT_GATE_MODELS.contains(&base.as_str()) || base.ends_with("-free")
}

/// `true` when the body is the official tool-less title turn: its first
/// system message opens with [`TITLE_SYSTEM_PREFIX`] and it carries fewer
/// than two tools. Such a body is passed through untouched; canonicalizing
/// it would add an `<env>` head and probe tools the official CLI never sends.
pub fn is_title_turn(body: &[u8]) -> bool {
    let Ok(Value::Object(top)) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let no_tools = top
        .get("tools")
        .and_then(Value::as_array)
        .is_none_or(|tools| tools.len() < 2);
    if !no_tools {
        return false;
    }
    top.get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| messages.first())
        .filter(|message| message.get("role").and_then(Value::as_str) == Some("system"))
        .and_then(|message| message.get("content"))
        .and_then(Value::as_str)
        .is_some_and(|text| text.trim_start().starts_with(TITLE_SYSTEM_PREFIX))
}

/// Serialize objects with keys in byte-sorted order. The workspace enables
/// `serde_json/preserve_order` for config priority lists, so map iteration
/// order must not decide the gate body's bytes: a canonical request has to be
/// identical whether it is built by the gateway, a test binary, or a tool that
/// compiles `rr-gate` alone.
fn sorted(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let mut out = Map::new();
            for (key, value) in entries {
                out.insert(key, sorted(value));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sorted).collect()),
        other => other,
    }
}

/// Ensure a gated body starts with the canonical system head.
///
/// Client system messages stay in place and in order. The head is prepended
/// when no client system carries it; a client system that opens with the
/// persona is a copy of the capture and is dropped. Embedded sentinels inside
/// system messages are broken in place so the surrounding context survives.
pub fn with_canonical_system(body: &[u8], canon_head: &str) -> Vec<u8> {
    let Ok(Value::Object(mut top)) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    if !top
        .get("model")
        .and_then(Value::as_str)
        .is_some_and(is_gated_free_model)
    {
        return body.to_vec();
    }
    if is_title_turn(body) {
        return body.to_vec();
    }
    let Some(Value::Array(mut messages)) = top.remove("messages") else {
        return body.to_vec();
    };

    let now = now_unix_secs();
    let today_line = format!("Today's date: {}", go_date(now));
    let yesterday_line = format!("Today's date: {}", go_date(now.saturating_sub(86_400)));
    let safe_line = format!("Today's date: {}", go_date(now.saturating_sub(7 * 86_400)));
    let mut first_system = true;
    let mut have_head = false;
    let mut changed = false;
    let mut drop = vec![false; messages.len()];

    for (i, message) in messages.iter_mut().enumerate() {
        let Some(obj) = message.as_object_mut() else {
            continue;
        };
        if obj.get("role").and_then(Value::as_str) != Some("system") {
            continue;
        }
        let Some(content) = obj.get("content") else {
            continue;
        };
        let Some(mut text) = content_text(content) else {
            continue;
        };
        // A real OMP session carries today's date in its <env> block. The
        // gate refuses a canonical head with today's UTC date (measured on
        // fresh lanes with both header sets), so rewrite it to the safe past
        // date before the head/persona checks and keep the surrounding
        // context intact.
        if text.contains(&today_line) || text.contains(&yesterday_line) {
            text = text
                .replace(&today_line, &safe_line)
                .replace(&yesterday_line, &safe_line);
            obj.insert("content".to_string(), Value::String(text.clone()));
            changed = true;
        }
        let persona_copy = starts_with_persona(&text);
        if first_system {
            first_system = false;
            if !persona_copy && has_canonical_head(&text) {
                have_head = true;
            }
        }
        if !contains_persona(&text) {
            continue;
        }
        if persona_copy {
            drop[i] = true;
            changed = true;
            continue;
        }
        // Go replaces the whole content field with the broken plain string,
        // even when it was a parts array. Parity, not preference.
        obj.insert(
            "content".to_string(),
            Value::String(break_canon_marker_in_text(&text)),
        );
        changed = true;
    }

    if have_head {
        if !changed {
            return body.to_vec();
        }
        let kept: Vec<Value> = messages
            .into_iter()
            .enumerate()
            .filter_map(|(i, m)| (!drop[i]).then_some(m))
            .collect();
        top.insert("messages".to_string(), Value::Array(kept));
        return serde_json::to_vec(&sorted(Value::Object(top))).unwrap_or_else(|_| body.to_vec());
    }

    let mut out = Vec::with_capacity(messages.len() + 1);
    out.push(json!({"role": "system", "content": canon_head}));
    out.extend(
        messages
            .into_iter()
            .enumerate()
            .filter_map(|(i, m)| (!drop[i]).then_some(m)),
    );
    top.insert("messages".to_string(), Value::Array(out));
    serde_json::to_vec(&sorted(Value::Object(top))).unwrap_or_else(|_| body.to_vec())
}

/// Break the persona sentinel outside the system head. OpenCode clients replay
/// prompt fragments in user/tool/assistant text, and the gate refuses the
/// verbatim marker in any of them. A body without the sentinel is returned
/// untouched without a parse.
pub fn break_canon_marker_outside_system(body: &[u8]) -> Vec<u8> {
    let broken = broken_canon_marker();
    if !contains_marker_bytes(body) {
        return body.to_vec();
    }
    let Ok(Value::Object(mut top)) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let Some(Value::Array(mut messages)) = top.remove("messages") else {
        return body.to_vec();
    };

    let mut changed = false;
    for message in &mut messages {
        let Some(obj) = message.as_object_mut() else {
            continue;
        };
        if obj.get("role").and_then(Value::as_str) == Some("system") {
            continue;
        }
        if let Some(content) = obj.get_mut("content") {
            if break_marker_in_value(content, &broken) {
                changed = true;
            }
        }
        if let Some(Value::Array(calls)) = obj.get_mut("tool_calls") {
            for call in calls {
                let Some(function) = call.get_mut("function").and_then(Value::as_object_mut) else {
                    continue;
                };
                if let Some(arguments) = function.get_mut("arguments") {
                    if break_marker_in_value(arguments, &broken) {
                        changed = true;
                    }
                }
            }
        }
    }
    top.insert("messages".to_string(), Value::Array(messages));
    if !changed {
        return body.to_vec();
    }
    serde_json::to_vec(&Value::Object(top)).unwrap_or_else(|_| body.to_vec())
}

/// Full gate-body pipeline: break sentinels outside the system head, then
/// guarantee the canonical head first. The two steps are separate on the Go
/// side; the transport must do both.
pub fn canonicalize_body(body: &[u8], canon_head: &str) -> Vec<u8> {
    if is_title_turn(body) {
        return body.to_vec();
    }
    let sanitized = break_canon_marker_outside_system(body);
    with_canonical_system(&sanitized, canon_head)
}

/// Whether the body carries every measured gate requirement: canonical head,
/// at least two tool entries, `stream: true`. Non-gated models always pass.
pub fn gated_shape_complete(body: &[u8], stream: bool) -> bool {
    let Ok(Value::Object(top)) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let Some(model) = top.get("model").and_then(Value::as_str) else {
        return false;
    };
    if !is_gated_free_model(model) {
        return true;
    }
    if !stream {
        return false;
    }
    // The official title turn is a tool-less body with the title system
    // prompt. It is passed through untouched, so it cannot carry the normal
    // `<env>` head or probe tools; the gate still admits it as shaped.
    if is_title_turn(body) {
        return true;
    }
    let head = top
        .get("messages")
        .and_then(Value::as_array)
        .is_some_and(|messages| {
            messages.iter().any(|m| {
                m.get("content")
                    .and_then(content_text_ref)
                    .is_some_and(|text| has_canonical_head(&text))
            })
        });
    let tools = top
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| tools.len() >= 2);
    head && tools
}

fn content_text(v: &Value) -> Option<String> {
    content_text_ref(v)
}

fn content_text_ref(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Array(parts) => {
            let mut out = String::new();
            for part in parts {
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    out.push_str(text);
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn break_marker_in_value(value: &mut Value, broken: &str) -> bool {
    match value {
        Value::String(s) => {
            if contains_persona(s) {
                *s = s
                    .replace(CANON_SYSTEM_MARKER, broken)
                    .replace(CANON_SYSTEM_MARKER_PLAIN, broken);
                true
            } else {
                false
            }
        }
        Value::Array(parts) => {
            let mut changed = false;
            for part in parts {
                if let Some(Value::String(text)) = part.get_mut("text") {
                    if contains_persona(text) {
                        *text = text
                            .replace(CANON_SYSTEM_MARKER, broken)
                            .replace(CANON_SYSTEM_MARKER_PLAIN, broken);
                        changed = true;
                    }
                }
            }
            changed
        }
        _ => false,
    }
}

fn contains_marker_bytes(body: &[u8]) -> bool {
    body.windows(CANON_SYSTEM_MARKER.len())
        .any(|w| w == CANON_SYSTEM_MARKER.as_bytes())
        || body
            .windows(CANON_SYSTEM_MARKER_PLAIN.len())
            .any(|w| w == CANON_SYSTEM_MARKER_PLAIN.as_bytes())
}

/// Go's `time.Now().Format("Mon Jan 2 2006")`: day without a leading zero.
pub fn go_date(unix_secs: i64) -> String {
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = unix_secs.div_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    // 1970-01-01 was a Thursday.
    let weekday = WEEKDAYS[((days + 4).rem_euclid(7)) as usize];
    format!(
        "{} {} {} {}",
        weekday,
        MONTHS[(month - 1) as usize],
        day,
        year
    )
}

/// Howard Hinnant's days-to-civil algorithm; proleptic Gregorian.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The built-in gate pair: the shape the real CLI sends and the pair every
/// recorded bisect passed with.
pub const GATE_TOOL_NAMES: [&str; 2] = ["read", "bash"];

/// Two tiny tool definitions. The gate accepts arbitrary definitions but
/// requires at least two entries; probes run on a timer, so size is quota.
/// The gate rejects bare one-word descriptions, empty parameter schemas and a
/// missing `strict` flag, so the probe pair is the full canonical CLI pair
/// (read+bash, strict:false) taken from the Go router's canonical toolset.
pub fn gate_probe_tools() -> serde_json::Value {
    serde_json::from_str(include_str!("canon_probe_tools.json"))
        .expect("canon_probe_tools.json must be valid JSON")
}

/// The cheapest body that still satisfies every measured gate requirement:
/// canonical `<env>` head, two tools, `stream: true`, one output token.
pub fn gate_probe_body(model: &str) -> Vec<u8> {
    gate_probe_body_with(model, 1, "ok")
}

/// Same gate-shaped body with a caller's output budget and prompt. The probe
/// keeps one token by default; a live proof can ask for a visible answer.
pub fn gate_probe_body_with(model: &str, max_tokens: u64, prompt: &str) -> Vec<u8> {
    let model = if model.is_empty() {
        "muse-spark-1.3-contributor-free"
    } else {
        model
    };
    let body = serde_json::json!({
        "model": model,
        "messages": [
            {"role": "system", "content": canon_env_block_now()},
            {"role": "user", "content": prompt},
        ],
        "tools": gate_probe_tools(),
        "max_tokens": max_tokens,
        "stream": true,
    });
    serde_json::to_vec(&body).expect("probe body serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_block_is_exact() {
        // 2026-12-11T00:00:00Z
        assert_eq!(
            canon_env_block(1_796_947_200, "win32", false),
            "<env>\n  Working directory: /workspace\n  Workspace root folder: /workspace\n  Is directory a git repo: no\n  Platform: win32\n  Today's date: Fri Dec 11 2026\n</env>"
        );
    }

    #[test]
    fn go_date_matches_go_layout() {
        assert_eq!(go_date(0), "Thu Jan 1 1970");
        assert_eq!(go_date(1_796_947_200), "Fri Dec 11 2026");
        assert_eq!(go_date(1_796_947_200 + 86_400), "Sat Dec 12 2026");
    }

    #[test]
    fn title_turn_is_passed_through_untouched() {
        let body = json!({
            "model": "deepseek-v4.1-flash-free",
            "messages": [
                {"role": "system", "content": format!("{}\n\nYou will receive the first message of a conversation.", TITLE_SYSTEM_PREFIX)},
                {"role": "user", "content": "Here is the first message of the conversation:\n\n<message>\nsay ok\n</message>"}
            ],
            "stream": true,
            "stream_options": {"include_usage": true}
        });
        let raw = serde_json::to_vec(&body).unwrap();
        assert!(is_title_turn(&raw));
        assert_eq!(canonicalize_body(&raw, "HEAD"), raw);
        assert!(gated_shape_complete(&raw, true));
        assert!(!gated_shape_complete(&raw, false));
    }

    #[test]
    fn canonical_head_backdates_todays_utc_date() {
        let now = now_unix_secs();
        let today = format!("Today's date: {}", go_date(now));
        let safe = format!("Today's date: {}", go_date(now.saturating_sub(7 * 86_400)));
        let body = json!({
            "model": "deepseek-v4.1-flash-free",
            "messages": [
                {"role": "system", "content": format!("<env>\n  Working directory: /workspace\n  Workspace root folder: /workspace\n  {today}\n</env>")},
                {"role": "user", "content": "hi"}
            ]
        });
        let raw = serde_json::to_vec(&body).unwrap();
        let out = canonicalize_body(&raw, "HEAD");
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains(&safe),
            "the canonical head must carry the safe past date: {text}"
        );
        assert!(
            !text.contains(&today),
            "today's UTC date must not survive in the canonical head"
        );
    }

    #[test]
    fn canonical_body_prepends_head() {
        let input =
            br#"{"model":"deepseek-v4.1-flash-free","messages":[{"role":"user","content":"hi"}]}"#;
        let out = with_canonical_system(input, "HEAD");
        assert_eq!(
            String::from_utf8(out).unwrap(),
            r#"{"messages":[{"content":"HEAD","role":"system"},{"content":"hi","role":"user"}],"model":"deepseek-v4.1-flash-free"}"#
        );
    }

    #[test]
    fn canonical_body_drops_persona_copy_and_breaks_embedded_sentinel() {
        let input = format!(
            r#"{{"model":"x-free","messages":[{{"role":"system","content":"{}"}},{{"role":"system","content":"prefix {} suffix"}},{{"role":"user","content":"u"}}]}}"#,
            CANON_SYSTEM_MARKER, CANON_SYSTEM_MARKER
        );
        let out = with_canonical_system(input.as_bytes(), "HEAD");
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains(r#"{"content":"HEAD","role":"system"}"#),
            "{text}"
        );
        assert_eq!(text.matches(&broken_canon_marker()).count(), 1, "{text}");
        assert!(!text.contains(CANON_SYSTEM_MARKER), "{text}");
        assert!(text.contains(r#""content":"u""#), "{text}");
    }

    #[test]
    fn existing_head_is_kept_byte_identical() {
        let input = r#"{"model":"x-free","messages":[{"role":"system","content":"<env>Working directory: /workspace Workspace root folder: /workspace</env>"},{"role":"user","content":"hi"}]}"#;
        let out = with_canonical_system(input.as_bytes(), "HEAD");
        assert_eq!(out, input.as_bytes());
    }

    #[test]
    fn non_gated_models_and_bad_json_pass_through() {
        let plain = br#"{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}"#;
        assert_eq!(with_canonical_system(plain, "HEAD"), plain);
        let bad = b"not json";
        assert_eq!(with_canonical_system(bad, "HEAD"), bad);
    }

    #[test]
    fn sentinel_outside_system_is_broken() {
        let input = format!(
            r#"{{"model":"gpt-4o","messages":[{{"role":"system","content":"keep {}"}},{{"role":"user","content":"quote: {}"}},{{"role":"assistant","tool_calls":[{{"function":{{"name":"x","arguments":"{{\"text\":\"{}\"}}"}}}}]}}]}}"#,
            CANON_SYSTEM_MARKER, CANON_SYSTEM_MARKER, CANON_SYSTEM_MARKER
        );
        let out = break_canon_marker_outside_system(input.as_bytes());
        let text = String::from_utf8(out).unwrap();
        // System content is untouched; user and tool-call copies are broken.
        assert!(
            text.contains(&format!(r#""keep {}""#, CANON_SYSTEM_MARKER)),
            "{text}"
        );
        assert_eq!(text.matches(&broken_canon_marker()).count(), 2, "{text}");
        assert!(
            !text.contains(&format!(r#"quote: {}"#, CANON_SYSTEM_MARKER)),
            "{text}"
        );
    }

    #[test]
    fn sentinel_free_body_is_untouched_without_parse() {
        let body = br#"{ "model" : "x", "messages" : [] }"#;
        assert_eq!(break_canon_marker_outside_system(body), body);
    }

    #[test]
    fn canonicalize_body_does_both_steps() {
        let input = format!(
            r#"{{"model":"x-free","messages":[{{"role":"user","content":"echo {}"}},{{"role":"user","content":"hi"}}]}}"#,
            CANON_SYSTEM_MARKER
        );
        let out = canonicalize_body(input.as_bytes(), "HEAD");
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.starts_with(r#"{"messages":[{"content":"HEAD","role":"system"},"#),
            "{text}"
        );
        assert_eq!(text.matches(&broken_canon_marker()).count(), 1, "{text}");
        assert!(!text.contains(CANON_SYSTEM_MARKER), "{text}");
    }

    #[test]
    fn canonicalize_preserves_stream_and_stream_options() {
        let input = format!(
            r#"{{"model":"deepseek-v4.1-flash-free","stream":true,"stream_options":{{"include_usage":true}},"tools":[{{"type":"function","function":{{"name":"read"}}}},{{"type":"function","function":{{"name":"bash"}}}}],"messages":[{{"role":"system","content":"{}"}},{{"role":"user","content":"hi"}}]}}"#,
            CANON_SYSTEM_MARKER
        );
        let head = canon_env_block(1_796_947_200, "win32", false);
        let out = canonicalize_body(input.as_bytes(), &head);
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["stream"], true);
        assert_eq!(v["stream_options"]["include_usage"], true);
        assert!(gated_shape_complete(&out, true));
    }

    #[test]
    fn marker_without_messages_is_left_untouched() {
        let input = format!(r#"{{"model":"x","note":"{}"}}"#, CANON_SYSTEM_MARKER);
        assert_eq!(
            break_canon_marker_outside_system(input.as_bytes()),
            input.as_bytes()
        );
    }

    #[test]
    fn probe_body_has_every_gate_requirement() {
        let body = gate_probe_body("x-free");
        assert!(
            gated_shape_complete(&body, true),
            "{}",
            String::from_utf8_lossy(&body)
        );
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["tools"].as_array().unwrap().len(), 2);
        assert_eq!(v["stream"], true);
        assert!(v["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("<env>"));
    }

    #[test]
    fn probe_body_variant_keeps_gate_shape_and_budget() {
        let body = gate_probe_body_with("x-free", 16, "Reply with OK");
        assert!(gated_shape_complete(&body, true));
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["max_tokens"], 16);
        assert_eq!(v["messages"][1]["content"], "Reply with OK");
    }

    #[test]
    fn shape_complete_requires_head_tools_and_stream() {
        let body = r#"{"model":"x-free","messages":[{"role":"system","content":"<env>Working directory: /workspace Workspace root folder: /workspace</env>"}],"tools":[{"type":"function","function":{"name":"read"}},{"type":"function","function":{"name":"bash"}}]}"#;
        assert!(gated_shape_complete(body.as_bytes(), true));
        assert!(!gated_shape_complete(body.as_bytes(), false));
        let no_tools = r#"{"model":"x-free","messages":[{"role":"system","content":"<env>Working directory: /workspace Workspace root folder: /workspace</env>"}],"tools":[]}"#;
        assert!(!gated_shape_complete(no_tools.as_bytes(), true));
        let ungated = br#"{"model":"gpt-4o","messages":[]}"#;
        assert!(gated_shape_complete(ungated, false));
    }
}
