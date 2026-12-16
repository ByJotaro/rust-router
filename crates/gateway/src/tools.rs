//! Tool-call request/response helpers shared by the stream and non-stream
//! paths.
//!
//! The router relays what the model produced, but a client can only execute
//! tools it declared. Models invent names for capabilities they were not
//! given; relaying such a call turns a recoverable turn into the client's
//! "requested unavailable tool" failure. These helpers implement the same
//! filter rule on both paths.

use std::borrow::Cow;
use std::collections::HashSet;

use serde_json::{json, Map, Value};

/// The set of function names the client declared, or `None` when filtering
/// must fail open.
///
/// * unparseable body -> `None` (cannot know what was declared);
/// * a parseable body with no tools (absent or `[]`) -> `Some(empty)`: every
///   call is foreign, including the read/bash pair the gate injects for
///   `-free` models, and a tool-less client cannot run any of them;
/// * a non-empty array with no readable name -> `None` (unknown shape must not
///   silently drop every declared call).
pub fn declared_tool_names(body: &[u8]) -> Option<HashSet<String>> {
    if body.is_empty() {
        return None;
    }
    let doc: Value = serde_json::from_slice(body).ok()?;
    let tools = doc
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut set = HashSet::with_capacity(tools.len());
    for tool in &tools {
        // Flat Responses shape carries `name` at top level; chat shape under
        // `function.name`. Both are routable.
        let name = tool
            .get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .or_else(|| tool.get("name").and_then(Value::as_str))
            .unwrap_or("");
        if !name.is_empty() {
            set.insert(name.to_string());
        }
    }
    if !tools.is_empty() && set.is_empty() {
        // Unknown tool shape: failing open is safer than dropping every call
        // the client declared.
        return None;
    }
    Some(set)
}

/// True when the client declared at least one tool (agent turn).
pub fn is_agent_body(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| {
            v.get("tools")
                .and_then(Value::as_array)
                .map(|t| !t.is_empty())
        })
        .unwrap_or(false)
}

/// Drop `choices[].message.tool_calls` whose function name the client never
/// declared. A body with nothing to drop is returned byte-exact: rebuilding
/// would reorder fields and reserialize numbers for every plain answer.
pub fn filter_declared_tool_calls<'a>(
    data: &'a [u8],
    allowed: Option<&HashSet<String>>,
) -> Cow<'a, [u8]> {
    let (Some(allowed), false) = (allowed, data.is_empty()) else {
        return Cow::Borrowed(data);
    };
    let Ok(mut doc) = serde_json::from_slice::<Value>(data) else {
        return Cow::Borrowed(data);
    };
    let mut changed = false;
    if let Some(choices) = doc.get_mut("choices").and_then(Value::as_array_mut) {
        for choice in choices.iter_mut() {
            let Some(cm) = choice.as_object_mut() else {
                continue;
            };
            let Some(msg) = cm.get_mut("message").and_then(Value::as_object_mut) else {
                continue;
            };
            let Some(calls) = msg.get_mut("tool_calls").and_then(Value::as_array_mut) else {
                continue;
            };
            if calls.is_empty() {
                continue;
            }
            let mut kept = Vec::with_capacity(calls.len());
            let mut dropped = false;
            for tc in calls.drain(..) {
                let name = tc
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if allowed.contains(name) {
                    kept.push(tc);
                } else {
                    dropped = true;
                }
            }
            if !dropped {
                continue;
            }
            changed = true;
            if kept.is_empty() {
                msg.remove("tool_calls");
                if cm.get("finish_reason").and_then(Value::as_str) == Some("tool_calls") {
                    cm.insert("finish_reason".into(), Value::String("stop".into()));
                }
            } else {
                msg.insert("tool_calls".into(), Value::Array(kept));
            }
        }
    }
    if !changed {
        return Cow::Borrowed(data);
    }
    match serde_json::to_vec(&doc) {
        Ok(v) => Cow::Owned(v),
        Err(_) => Cow::Borrowed(data),
    }
}

/// An HTTP-2xx body with no visible content and no tool calls is a think-only
/// answer, not a success: clients read it as an empty stop.
pub fn think_only_body(data: &[u8]) -> bool {
    let Ok(v) = serde_json::from_slice::<Value>(data) else {
        return false;
    };
    let Some(choice) = v
        .get("choices")
        .and_then(|c| c.as_array())
        .and_then(|c| c.first())
    else {
        return false;
    };
    let Some(msg) = choice.get("message") else {
        return false;
    };
    let content_empty = msg
        .get("content")
        .map(|c| c.is_null() || c.as_str() == Some(""))
        .unwrap_or(true);
    let calls_empty = msg
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(|c| c.is_empty())
        .unwrap_or(true);
    content_empty && calls_empty
}

/// Final-attempt safety net: put the reasoning text the upstream did send
/// into `choices[0].message.content` so a reasoning-only stop is not an empty
/// answer. Tool-call turns and structured content blocks are left untouched.
pub fn fill_reasoning_as_answer(data: &[u8]) -> Vec<u8> {
    let Ok(mut doc) = serde_json::from_slice::<Value>(data) else {
        return data.to_vec();
    };
    let Some(choice) = doc
        .get_mut("choices")
        .and_then(Value::as_array_mut)
        .and_then(|c| c.first_mut())
    else {
        return data.to_vec();
    };
    let msg = if choice.get("message").map(Value::is_object).unwrap_or(false) {
        choice.get_mut("message").and_then(Value::as_object_mut)
    } else {
        choice.as_object_mut()
    };
    let Some(msg) = msg else {
        return data.to_vec();
    };
    if msg
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(|c| !c.is_empty())
        .unwrap_or(false)
    {
        return data.to_vec();
    }
    match msg.get("content") {
        Some(Value::Null) | None => {}
        Some(Value::String(s)) if s.is_empty() => {}
        Some(_) => return data.to_vec(),
    }
    let reason = msg
        .get("reasoning_content")
        .and_then(Value::as_str)
        .or_else(|| msg.get("reasoning").and_then(Value::as_str))
        .unwrap_or("")
        .trim();
    if reason.is_empty() {
        return data.to_vec();
    }
    msg.insert("content".into(), Value::String(reason.to_string()));
    serde_json::to_vec(&doc).unwrap_or_else(|_| data.to_vec())
}

/// The retry body after an attempt produced no visible answer.
///
/// An agent turn keeps its exact shape (tools, reasoning policy, max_tokens)
/// and only gets one "execute now" user turn: replacing an agent body with a
/// plain-text prompt drops its tool list and makes the model write prose.
pub fn retry_body_after_empty(body: &[u8]) -> Vec<u8> {
    if is_agent_body(body) {
        nudge_agent_body(body)
    } else {
        forced_answer_body(body)
    }
}

/// Raise the output cap for the opencode free gate and never ship both
/// `max_tokens` and `max_completion_tokens`: the gate answers 422 when both
/// are present. Mirrors the Go gateway policy (compaction calls with a small
/// cap were finishing with zero output once reasoning consumed it).
///
/// The floor is only a floor, never a local limit. On 2026-12-16 the old
/// byte-based room estimate (body.len()/4 against a 262,144-token window)
/// collapsed a 166,846-token OMP prompt to a 1024-token output cap: all 1024
/// tokens went to reasoning, the assistant message was empty and the
/// following `write` call arrived with arguments `{}` (stop_reason length).
/// A caller cap at or above `floor` now passes through exactly as sent. No
/// local context/output cap is computed here: the provider enforces its own
/// wall (measured 327,680 tokens for opencode/deepseek-v4.1-flash-free:
/// 324,618 prompt tokens accepted, ~331k rejected as context_length_exceeded;
/// max_tokens is not summed with the prompt).
pub fn normalize_gate_output_cap(body: &[u8], floor: u64) -> Vec<u8> {
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let Some(obj) = doc.as_object_mut() else {
        return body.to_vec();
    };
    let had_both = obj.contains_key("max_tokens") && obj.contains_key("max_completion_tokens");
    if had_both {
        // The gate answers 422 when both fields are present; keep the
        // OpenAI-style `max_completion_tokens` and drop the legacy field.
        obj.remove("max_tokens");
    }
    let key = if obj.contains_key("max_completion_tokens") {
        "max_completion_tokens"
    } else {
        "max_tokens"
    };
    let below_floor = obj
        .get(key)
        .and_then(Value::as_u64)
        .map_or(true, |cap| cap < floor);
    if below_floor {
        obj.insert(key.into(), Value::from(floor));
    } else if !had_both {
        // Nothing to rewrite: pass the client's bytes through untouched.
        return body.to_vec();
    }
    serde_json::to_vec(&doc).unwrap_or_else(|_| body.to_vec())
}

fn forced_answer_body(body: &[u8]) -> Vec<u8> {
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let Some(obj) = doc.as_object_mut() else {
        return body.to_vec();
    };
    let msgs = obj
        .entry("messages")
        .or_insert_with(|| Value::Array(Vec::new()));
    if let Some(arr) = msgs.as_array_mut() {
        arr.push(json!({
            "role": "user",
            "content": "(internal continuation) The previous turn produced no visible answer. \
                        Reply now with the final answer as plain text."
        }));
    } else {
        return body.to_vec();
    }
    serde_json::to_vec(&doc).unwrap_or_else(|_| body.to_vec())
}

fn nudge_agent_body(body: &[u8]) -> Vec<u8> {
    const NUDGE: &str = "No tool call has been made yet. Continue the task now by calling the next tool. \
                         Do not restate the plan and do not describe what you will do — execute it.";
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let Some(obj) = doc.as_object_mut() else {
        return body.to_vec();
    };
    let msgs = obj
        .entry("messages")
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(arr) = msgs.as_array_mut() else {
        return body.to_vec();
    };
    if let Some(Value::Object(last)) = arr.last() {
        if last.get("content").and_then(Value::as_str) == Some(NUDGE) {
            return body.to_vec();
        }
    }
    arr.push(json!({"role": "user", "content": NUDGE}));
    serde_json::to_vec(&doc).unwrap_or_else(|_| body.to_vec())
}

/// Replace the top-level `model` value without touching any other byte of the
/// request. The provider sees its own (unpinned) id; the client's body
/// otherwise stays exactly as sent.
pub fn set_model(body: &[u8], model: &str) -> Vec<u8> {
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let Some(obj) = doc.as_object_mut() else {
        return body.to_vec();
    };
    if !obj.contains_key("model") {
        return body.to_vec();
    }
    obj.insert("model".into(), Value::String(model.to_string()));
    serde_json::to_vec(&doc).unwrap_or_else(|_| body.to_vec())
}

/// True when the body already carries an explicit reasoning parameter. Used
/// only for diagnostics: this gateway never injects or rewrites effort.
pub fn has_explicit_reasoning(body: &[u8]) -> bool {
    let Ok(v) = serde_json::from_slice::<Map<String, Value>>(body) else {
        return false;
    };
    [
        "reasoning",
        "reasoning_effort",
        "reasoning_level",
        "thinking",
        "reasoning_config",
        "thinking_level",
    ]
    .iter()
    .any(|k| v.contains_key(*k))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn drops_foreign_name() {
        let input = br#"{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"1","type":"function","function":{"name":"get_time","arguments":"{}"}},{"id":"2","type":"function","function":{"name":"add_numbers","arguments":"{\"a\":1}"}}]},"finish_reason":"tool_calls"}]}"#;
        let out = filter_declared_tool_calls(input, Some(&set(&["get_time"])));
        let v: Value = serde_json::from_slice(&out).unwrap();
        let calls = v["choices"][0]["message"]["tool_calls"].as_array().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "get_time");
        assert_eq!(v["choices"][0]["finish_reason"], "tool_calls");
    }

    #[test]
    fn empty_after_filter_becomes_stop() {
        let input = br#"{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"2","type":"function","function":{"name":"add_numbers","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#;
        let out = filter_declared_tool_calls(input, Some(&set(&["get_time"])));
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert!(v["choices"][0]["message"].get("tool_calls").is_none());
        assert_eq!(v["choices"][0]["finish_reason"], "stop");
    }

    #[test]
    fn clean_body_is_byte_exact() {
        let input = br#"{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"total_tokens":3}}"#;
        assert_eq!(
            filter_declared_tool_calls(input, Some(&set(&["get_time"]))).as_ref(),
            input
        );
        assert_eq!(filter_declared_tool_calls(input, None).as_ref(), input);
    }

    #[test]
    fn empty_non_nil_set_drops_every_call() {
        let input = br#"{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"1","type":"function","function":{"name":"bash","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#;
        let out = filter_declared_tool_calls(input, Some(&HashSet::new()));
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert!(v["choices"][0]["message"].get("tool_calls").is_none());
    }

    #[test]
    fn declares_flat_and_chat_names() {
        let body = br#"{"tools":[{"type":"function","name":"flat"},{"type":"function","function":{"name":"nested"}}]}"#;
        let names = declared_tool_names(body).unwrap();
        assert!(names.contains("flat") && names.contains("nested"));
        let empty = declared_tool_names(br#"{"tools":[]}"#).unwrap();
        assert!(empty.is_empty());
        let absent = declared_tool_names(br#"{"model":"m","messages":[]}"#).unwrap();
        assert!(absent.is_empty());
        assert!(declared_tool_names(br#"not json"#).is_none());
    }

    #[test]
    fn reasoning_fill_keeps_tool_turns_untouched() {
        let text = br#"{"choices":[{"message":{"role":"assistant","content":"","reasoning_content":" plan "},"finish_reason":"stop"}]}"#;
        let v: Value = serde_json::from_slice(&fill_reasoning_as_answer(text)).unwrap();
        assert_eq!(v["choices"][0]["message"]["content"], "plan");
        let call = br#"{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"1","function":{"name":"x","arguments":"{}"}}],"reasoning_content":"plan"},"finish_reason":"tool_calls"}]}"#;
        let v: Value = serde_json::from_slice(&fill_reasoning_as_answer(call)).unwrap();
        assert!(v["choices"][0]["message"]["content"].is_null());
    }

    #[test]
    fn gate_output_cap_never_ships_both_fields() {
        let both = br#"{"model":"m","max_tokens":100,"max_completion_tokens":200}"#;
        let v: Value = serde_json::from_slice(&normalize_gate_output_cap(both, 32_000)).unwrap();
        assert!(v.get("max_tokens").is_none());
        assert_eq!(v["max_completion_tokens"], 32_000);
        let small = br#"{"model":"m","max_tokens":16}"#;
        let v: Value = serde_json::from_slice(&normalize_gate_output_cap(small, 32_000)).unwrap();
        assert_eq!(v["max_tokens"], 32_000);
        let absent = br#"{"model":"m","messages":[]}"#;
        let v: Value = serde_json::from_slice(&normalize_gate_output_cap(absent, 32_000)).unwrap();
        assert_eq!(v["max_tokens"], 32_000);
        let big = br#"{"model":"m","max_completion_tokens":40000}"#;
        let v: Value = serde_json::from_slice(&normalize_gate_output_cap(big, 32_000)).unwrap();
        assert_eq!(v["max_completion_tokens"], 40_000);
        // The floor is not a limit: the old byte/context estimate over-counts
        // Cyrillic text, so a huge body must not drag a 32000 cap down...
        let huge = format!(
            r#"{{"model":"m","max_tokens":32000,"messages":[{{"role":"user","content":"{}"}}]}}"#,
            "я".repeat(700_000)
        );
        let v: Value =
            serde_json::from_slice(&normalize_gate_output_cap(huge.as_bytes(), 32_000)).unwrap();
        assert_eq!(v["max_tokens"], 32_000);
        // ...and a cap above the floor must pass through byte-for-byte.
        let huge_big = huge.replace(r#""max_tokens":32000"#, r#""max_tokens":40000"#);
        let out = normalize_gate_output_cap(huge_big.as_bytes(), 32_000);
        assert_eq!(out, huge_big.as_bytes());
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["max_tokens"], 40_000);
        let invalid = b"not json";
        assert_eq!(normalize_gate_output_cap(invalid, 32_000), invalid);
        let non_object = br#"[1,2,3]"#;
        assert_eq!(normalize_gate_output_cap(non_object, 32_000), non_object);
    }
}
